require "json"
require "../src/querious-tiered-storage"

struct BenchResult
  include JSON::Serializable

  getter name : String
  getter iterations : Int32
  getter min_ms : Float64
  getter median_ms : Float64
  getter p95_ms : Float64
  getter ops_per_sec : Float64
  getter items_per_sec : Float64
  getter unit : String

  def initialize(
    @name : String,
    @iterations : Int32,
    @min_ms : Float64,
    @median_ms : Float64,
    @p95_ms : Float64,
    @ops_per_sec : Float64,
    @items_per_sec : Float64,
    @unit : String,
  )
  end
end

struct BenchReport
  include JSON::Serializable

  getter shard : String
  getter benchmarks : Array(BenchResult)

  def initialize(@shard : String, @benchmarks : Array(BenchResult))
  end
end

def compute_result(
  name : String,
  items_per_iter : Int64,
  unit : String,
  samples : Array(Float64),
) : BenchResult
  samples.sort!
  min_ms = samples.first
  median_ms = if samples.size.odd?
                samples[samples.size // 2]
              else
                (samples[samples.size // 2 - 1] + samples[samples.size // 2]) / 2.0
              end
  p95_idx = Math.min(samples.size - 1, ((samples.size - 1) * 0.95).ceil.to_i)
  p95_ms = samples[p95_idx]

  safe_median = median_ms > 0.0 ? median_ms : 1e-6
  ops_per_sec = 1000.0 / safe_median
  items_per_sec = items_per_iter.to_f64 * ops_per_sec

  BenchResult.new(
    name: name,
    iterations: samples.size,
    min_ms: min_ms.round(3),
    median_ms: median_ms.round(3),
    p95_ms: p95_ms.round(3),
    ops_per_sec: ops_per_sec.round(1),
    items_per_sec: items_per_sec.round(1),
    unit: unit,
  )
end

def run_bench(
  name : String,
  items_per_iter : Int64,
  unit : String,
  warmup : Int32 = 2,
  iterations : Int32 = 10,
  &
) : BenchResult
  warmup.times { yield }

  samples = Array(Float64).new(iterations)
  iterations.times do
    t0 = Time.instant
    yield
    samples << (Time.instant - t0).total_milliseconds
  end

  compute_result(name, items_per_iter, unit, samples)
end

def emit_report(report : BenchReport, json_mode : Bool) : Nil
  if json_mode
    puts report.to_json
  else
    puts "Benchmark Report: #{report.shard}"
    puts sprintf("%-36s %6s %10s %10s %10s %12s %16s %s",
      "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Ops/s", "Throughput", "Unit")
    puts "-" * 116
    report.benchmarks.each do |b|
      puts sprintf("%-36s %6d %10.3f %10.3f %10.3f %12.1f %16.1f %s",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.ops_per_sec, b.items_per_sec, b.unit)
    end
  end
end

json_mode = ARGV.includes?("--json")
results = [] of BenchResult
sink = 0_i64

pool = Querious::Columnar::MemoryPool.new
schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
  Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("body", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
])

num_batches = 25
batch_rows = 2_000
total_rows = num_batches * batch_rows
services = ["auth", "billing", "checkout", "gateway", "search", "ingestion"]
bodies = [
  "request completed within slo budget on primary cluster",
  "upstream connection timeout retrying circuit breaker",
  "payment settled cleanly for customer invoice",
  "cache miss fetched cold vortex segment from store",
]

batches = Array(Querious::Columnar::RecordBatch).new(num_batches) do |bi|
  base = bi * batch_rows
  timestamps = Array(Int64).new(batch_rows) { |r| 1_700_000_000_000_000_000_i64 + (base + r).to_i64 * 1_000_000_i64 }
  trace_ids = Array(String).new(batch_rows) { |r| sprintf("trace-%08x", base + r) }
  svcs = Array(String).new(batch_rows) { |r| services[(base + r) % services.size] }
  msgs = Array(String).new(batch_rows) { |r| bodies[(base + r) % bodies.size] }
  latencies = Array(Int64).new(batch_rows) { |r| (((base + r) * 13) % 850 + 5).to_i64 }

  Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(timestamps, pool: pool, data_type: schema[0].data_type),
    Querious::Columnar::Utf8ViewArray.from_values(trace_ids, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(svcs, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(msgs, pool: pool),
    Querious::Columnar::Int64Array.from_values(latencies, pool: pool),
  ] of Querious::Columnar::ColumnArray)
end
wal_payloads = Array(Bytes).new(num_batches) { |bi| Bytes.new(4096) { |j| ((bi * 31 + j) & 0xFF).to_u8 } }

begin
  # --- 1. tiered_hot_ingest_50k ---
  begin
    warmup = 2
    iterations = 10
    samples = Array(Float64).new(iterations)

    (warmup + iterations).times do |run_idx|
      store = Querious::IOStore::MemoryObjectStore.new
      wal = Querious::Tiered::ObjectWal.new(store, node_id: "bench-node", max_segment_bytes: 16_i64 * 1024 * 1024)
      cfg = Querious::Tiered::TieredConfig.new(
        table_name: "events",
        node_id: "bench-node",
        time_column: "ts",
        bloom_columns: ["trace_id"],
        trigram_columns: ["body"],
        cold_format: Querious::Tiered::ColdFormat::Vortex,
        hot_max_rows: 100_000_i64,
        auto_flush: false,
      )
      tbl = Querious::Tiered::TieredTable.new(schema, store, cfg, wal: wal)
      begin
        t0 = Time.instant
        num_batches.times do |bi|
          seq = wal.append("events", wal_payloads[bi], timestamp_ns: 1_700_000_000_000_000_000_i64 + bi.to_i64)
          tbl.append(batches[bi], wal_seq: seq)
        end
        elapsed_ms = (Time.instant - t0).total_milliseconds
        samples << elapsed_ms if run_idx >= warmup
        raise "Expected #{total_rows} hot rows" unless tbl.stats.hot_rows == total_rows.to_i64
        sink &+= tbl.stats.hot_rows
      ensure
        tbl.release
      end
    end

    results << compute_result("tiered_hot_ingest_50k", total_rows.to_i64, "rows/s", samples)
  end

  # --- 2. tiered_flush_vortex_50k ---
  begin
    warmup = 2
    iterations = 7
    samples = Array(Float64).new(iterations)

    (warmup + iterations).times do |run_idx|
      store = Querious::IOStore::MemoryObjectStore.new
      cfg = Querious::Tiered::TieredConfig.new(
        table_name: "events",
        node_id: "bench-node",
        time_column: "ts",
        bloom_columns: ["trace_id"],
        trigram_columns: ["body"],
        cold_format: Querious::Tiered::ColdFormat::Vortex,
        use_manifest: true,
        write_companion_index: true,
        write_fts_index: false,
      )
      tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
      begin
        num_batches.times do |bi|
          tbl.append(batches[bi], wal_seq: (bi + 1).to_u64)
        end

        t0 = Time.instant
        flushed = tbl.flush_to_cold(pool)
        elapsed_ms = (Time.instant - t0).total_milliseconds
        samples << elapsed_ms if run_idx >= warmup
        raise "Expected #{total_rows} flushed rows, got #{flushed}" unless flushed == total_rows.to_i64
        sink &+= flushed
      ensure
        tbl.release
      end
    end

    results << compute_result("tiered_flush_vortex_50k", total_rows.to_i64, "rows/s", samples)
  end

  # --- 3. manifest_prune_50k_files ---
  begin
    num_files = 50_000
    tenants = ["acme", "globex", "initech", "umbrella"]
    entries = Array(Querious::Tiered::ManifestFileEntry).new(num_files) do |i|
      svc = "svc-#{i % 25}"
      base_ts = 1_700_000_000_000_000_000_i64 + (i // 100).to_i64 * 60_000_000_000_i64
      status_min = (i % 10 == 0) ? 500_i64 : 200_i64
      status_max = (i % 10 == 0) ? 504_i64 : 204_i64
      lat_base = (i % 20).to_i64 * 50_i64
      Querious::Tiered::ManifestFileEntry.new(
        path: "cold/part-#{i}.vortex",
        tenant_id: tenants[i % tenants.size],
        format: "vortex",
        min_time_ns: base_ts,
        max_time_ns: base_ts + 59_000_000_000_i64,
        row_count: 50_000_i64,
        size_bytes: 1_048_576_i64,
        column_stats: {
          "service"    => Querious::Tiered::ColumnStatSummary.new(min_str: svc, max_str: svc, null_count: 0_i64),
          "status"     => Querious::Tiered::ColumnStatSummary.new(min_i64: status_min, max_i64: status_max, null_count: 0_i64),
          "latency_ms" => Querious::Tiered::ColumnStatSummary.new(min_i64: lat_base, max_i64: lat_base + 49_i64, null_count: 0_i64),
        },
      )
    end
    manifest = Querious::Tiered::TableManifest.new(snapshot_id: 1_u64, files: entries)

    filters = [
      Querious::BinaryExpr.new(
        Querious::ColumnExpr.new("ts"),
        Querious::BinaryOp::Gte,
        Querious::LiteralExpr.new(Querious::ScalarValue.new(Querious::Columnar::DataType.int64, 1_700_000_000_000_000_000_i64 + 100_i64 * 60_000_000_000_i64)),
      ).as(Querious::LogicalExpr),
      Querious::BinaryExpr.new(
        Querious::ColumnExpr.new("service"),
        Querious::BinaryOp::Eq,
        Querious::LiteralExpr.new(Querious::ScalarValue.new(Querious::Columnar::DataType.utf8_view, "svc-10")),
      ).as(Querious::LogicalExpr),
      Querious::BinaryExpr.new(
        Querious::ColumnExpr.new("status"),
        Querious::BinaryOp::Gte,
        Querious::LiteralExpr.new(Querious::ScalarValue.new(Querious::Columnar::DataType.int64, 500_i64)),
      ).as(Querious::LogicalExpr),
    ]

    results << run_bench("manifest_prune_50k_files", num_files.to_i64, "files/s", warmup: 2, iterations: 12) do
      zm = Querious::Tiered::ManifestZoneMapFilter.compile(filters, time_column: "ts")
      matched = 0_i64
      pruned = 0_i64
      manifest.files.each do |entry|
        if zm.might_match?(entry)
          matched += 1_i64
        else
          pruned += 1_i64
        end
      end
      raise "Expected pruning" unless pruned > 40_000_i64 && matched > 0_i64
      sink &+= matched + pruned
    end
  end
ensure
  batches.each(&.release)
  pool.trim_cache
end

raise "Memory leak detected: #{pool.used_bytes} bytes / #{pool.live_allocations} live" unless pool.used_bytes == 0_i64 && pool.live_allocations == 0_i64
raise "Unexpected sink" if sink == -1_i64
emit_report(BenchReport.new("querious-tiered-storage", results), json_mode)
