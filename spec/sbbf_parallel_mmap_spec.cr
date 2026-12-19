require "./spec_helper"
require "file_utils"

private def make_v3_schema : Querious::Columnar::Schema
  Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
    Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("body", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("status_code", Querious::Columnar::DataType.int32, nullable: false),
  ])
end

private def make_v3_batch(
  schema : Querious::Columnar::Schema,
  pool : Querious::Columnar::MemoryPool,
  row_offset : Int32,
  row_count : Int32,
  body_template : String = "request completed smoothly on cluster",
) : Querious::Columnar::RecordBatch
  ts = Array(Int64).new(row_count) { |i| 1_700_000_000_000_000_000_i64 + (row_offset + i).to_i64 * 1_000_000_i64 }
  traces = Array(String).new(row_count) { |i| sprintf("trace-%08x", row_offset + i) }
  services = Array(String).new(row_count) { |i| "svc-#{(row_offset + i) % 5}" }
  bodies = Array(String?).new(row_count) { |i| (i % 17 == 0) ? nil : "#{body_template} item-#{row_offset + i}" }
  latencies = Array(Int64).new(row_count) { |i| ((row_offset + i) % 500 + 10).to_i64 }
  statuses = Array(Int32).new(row_count) { |i| (i % 10 == 0) ? 500 : 200 }

  Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: schema[0].data_type),
    Querious::Columnar::Utf8ViewArray.from_values(traces, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(services, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_nullable(bodies, pool: pool),
    Querious::Columnar::Int64Array.from_values(latencies, pool: pool),
    Querious::Columnar::Int32Array.from_values(statuses, pool: pool),
  ] of Querious::Columnar::ColumnArray)
end

describe "CompanionIndex v3 SBBF, Parallel Flush & Mmap Cold Reads" do
  describe "CompanionIndex v3 SplitBlockBloomFilter (.cidx)" do
    it "writes v3 SBBF format, round-trips via to_bytes/read_from, and prunes accurately across types" do
      with_checked_pool do |pool|
        schema = make_v3_schema
        batch = make_v3_batch(schema, pool, 0, 256, body_template: "upstream timeout on gateway")
        begin
          cidx = Querious::Tiered::CompanionIndex.build(
            batch,
            bloom_cols: ["trace_id", "latency_ms", "status_code"],
            trigram_cols: ["body"],
            time_col: "ts",
            file_size_bytes: 8192_i64,
          )

          cidx.sbbf_filters.has_key?("trace_id").should be_true
          cidx.sbbf_filters.has_key?("latency_ms").should be_true
          cidx.sbbf_filters.has_key?("status_code").should be_true
          cidx.bloom_filters.should be_empty

          # Header version must be FORMAT_VERSION_V3 (3)
          raw = cidx.to_bytes
          raw[0, 4].should eq(Querious::Tiered::CompanionIndex::MAGIC)
          IO::ByteFormat::LittleEndian.decode(UInt16, raw[4, 2]).should eq(Querious::Tiered::CompanionIndex::FORMAT_VERSION_V3)

          # Round-trip via both from_bytes and read_from
          restored = Querious::Tiered::CompanionIndex.from_bytes(raw)
          restored_io = Querious::Tiered::CompanionIndex.read_from(IO::Memory.new(raw, writable: false))

          [restored, restored_io].each do |idx|
            idx.sbbf_filters.size.should eq(3)
            idx.bloom_filters.should be_empty
            idx.row_count.should eq(256_i64)
            idx.file_size_bytes.should eq(8192_i64)
            idx.min_time_ns.should eq(1_700_000_000_000_000_000_i64)
            idx.max_time_ns.should eq(1_700_000_000_255_000_000_i64)

            # Zero false negatives on all inserted trace_ids
            256.times do |i|
              tid = sprintf("trace-%08x", i)
              idx.might_contain?("trace_id", tid).should be_true
            end

            # High-selectivity rejection on absent trace_ids
            absent_hits = 0
            200.times do |i|
              absent_hits += 1 if idx.might_contain?("trace_id", sprintf("absent-%08x", i))
            end
            absent_hits.should be < 15

            # Numeric SBBF checks including cross-width Int64 literal on Int32 column
            idx.might_contain?("latency_ms", 10_i64).should be_true
            idx.might_contain?("latency_ms", 999_999_i64).should be_false
            idx.might_contain?("status_code", 200).should be_true
            idx.might_contain?("status_code", 500_i64).should be_true
            idx.might_contain?("status_code", 404_i64).should be_false
            # Out-of-range Int64 literal against Int32 column is provably absent
            idx.might_contain?("status_code", 5_000_000_000_i64).should be_false

            # LogicalExpr prune? & matches_filters?
            idx.prune?([Querious.col("trace_id").eq("trace-00000010")]).should be_false
            idx.prune?([Querious.col("trace_id").eq("trace-ffffffff")]).should be_true
            idx.prune?([Querious.col("status_code").eq(200_i64)]).should be_false
            idx.prune?([Querious.col("status_code").eq(404_i64)]).should be_true

            # Pre-compiled CompanionIndexFilter with LIKE & equality
            like_match = Querious::LikeExpr.new(
              Querious::ColumnExpr.new("body"),
              Querious::LiteralExpr.new(Querious::ScalarValue.new(Querious::Columnar::DataType.utf8_view, "%gateway%")),
            ).as(Querious::LogicalExpr)
            like_miss = Querious::LikeExpr.new(
              Querious::ColumnExpr.new("body"),
              Querious::LiteralExpr.new(Querious::ScalarValue.new(Querious::Columnar::DataType.utf8_view, "%kubernetes%")),
            ).as(Querious::LogicalExpr)
            idx.matches_filters?([like_match]).should be_true
            idx.matches_filters?([like_miss]).should be_false
          end
        ensure
          batch.release
        end
      end
    end

    it "decodes legacy v1 and v2 .cidx payloads with full BloomFilter fallback compatibility" do
      bf = Querious::Tiered::CompanionIndex::BloomFilter.for_items(128)
      bf.add("trace-legacy-1")
      bf.add("trace-legacy-2")
      bf.add("42")

      ti = Querious::Tiered::TrigramIndex.for_rows(128)
      ti.add_text("legacy connection reset by peer")

      legacy_idx = Querious::Tiered::CompanionIndex.new(
        time_column: "ts",
        min_time_ns: 1000_i64,
        max_time_ns: 2000_i64,
        row_count: 2_i64,
        file_size_bytes: 512_i64,
        bloom_filters: {"trace_id" => bf, "latency_ms" => bf},
        trigram_indexes: {"body" => ti},
      )

      [Querious::Tiered::CompanionIndex::FORMAT_VERSION_V1, Querious::Tiered::CompanionIndex::FORMAT_VERSION_V2].each do |ver|
        raw = legacy_idx.to_bytes(version: ver)
        IO::ByteFormat::LittleEndian.decode(UInt16, raw[4, 2]).should eq(ver)

        decoded = Querious::Tiered::CompanionIndex.from_bytes(raw)
        decoded.sbbf_filters.should be_empty
        decoded.bloom_filters.has_key?("trace_id").should be_true
        decoded.row_count.should eq(2_i64)
        decoded.min_time_ns.should eq(1000_i64)
        decoded.max_time_ns.should eq(2000_i64)

        # Probes fall back cleanly to legacy FNV-1a BloomFilter
        decoded.bloom_might_contain?("trace_id", "trace-legacy-1").should be_true
        decoded.bloom_might_contain?("trace_id", "trace-missing-99").should be_false
        decoded.bloom_might_contain?("latency_ms", 42_i64).should be_true
        decoded.bloom_might_contain?("latency_ms", 9999_i64).should be_false
        decoded.trigram_might_contain?("body", "connection").should be_true
        decoded.trigram_might_contain?("body", "deadlock").should be_false

        decoded.prune?([Querious.col("trace_id").eq("trace-legacy-2")]).should be_false
        decoded.prune?([Querious.col("trace_id").eq("trace-absent")]).should be_true
        decoded.prune?([Querious.col("ts") > 3000_i64]).should be_true
      end

      # Unsupported version raises clearly
      bad = legacy_idx.to_bytes(version: Querious::Tiered::CompanionIndex::FORMAT_VERSION_V2).dup
      IO::ByteFormat::LittleEndian.encode(99_u16, bad[4, 2])
      expect_raises(Querious::Error, /Unsupported CompanionIndex version 99/) do
        Querious::Tiered::CompanionIndex.from_bytes(bad)
      end
    end
  end

  describe "Parallel Cold-Tier Flushing (batch >= 4096 rows)" do
    it "flushes Vortex + v3 SBBF .cidx + .fts + column_stats concurrently with exact results and zero leaks" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_v3_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "spans_parallel",
          node_id: "node-p1",
          time_column: "ts",
          bloom_columns: ["trace_id", "latency_ms"],
          trigram_columns: ["body"],
          fts_columns: ["body"],
          cold_format: Querious::Tiered::ColdFormat::Vortex,
          write_companion_index: true,
          write_fts_index: true,
          use_manifest: true,
          sort_columns: ["ts"],
        )

        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        Querious::Search.register_all(session)
        session.register_table("spans_parallel", tbl)

        begin
          # Ingest 2 batches of 5,000 rows each -> triggers parallel flush (>= 4096 rows)
          b1 = make_v3_batch(schema, pool, 0, 5_000, body_template: "alpha gateway payment settled")
          tbl.append(b1, wal_seq: 1_u64)
          b1.release
          tbl.flush_to_cold(pool).should eq(5_000_i64)

          b2 = make_v3_batch(schema, pool, 5_000, 5_000, body_template: "beta redis circuit breaker tripped")
          tbl.append(b2, wal_seq: 2_u64)
          b2.release
          tbl.flush_to_cold(pool).should eq(5_000_i64)

          manifest = tbl.latest_manifest.not_nil!
          manifest.files.size.should eq(2)
          manifest.files.each do |entry|
            entry.cidx_path.should_not be_nil
            entry.fts_index_path.should_not be_nil
            entry.min_time_ns.should_not be_nil
            entry.max_time_ns.should_not be_nil
            entry.column_stats.has_key?("trace_id").should be_true

            # Verify .cidx written on disk is v3 SBBF with accurate time bounds
            cidx = tbl.load_companion_index(entry.path).not_nil!
            cidx.sbbf_filters.has_key?("trace_id").should be_true
            cidx.min_time_ns.should eq(entry.min_time_ns)
            cidx.max_time_ns.should eq(entry.max_time_ns)
          end

          # Point lookup prunes 1 of 2 cold files via v3 SBBF
          target_trace = sprintf("trace-%08x", 7_777)
          q_pt = session.sql("SELECT trace_id, latency_ms FROM spans_parallel WHERE trace_id = '#{target_trace}'")
          phys_pt = session.create_physical_plan(q_pt)
          phys_pt.explain.should contain("cold_files=1/2 pruned=1")
          rows_pt = session.collect(q_pt)
          rows_pt.sum(&.row_count).should eq(1)
          rows_pt.each(&.release)

          # FTS query prunes 1 of 2 cold files via .fts / trigram
          q_fts = session.sql("SELECT COUNT(*) FROM spans_parallel WHERE fts_match(body, 'redis')")
          phys_fts = session.create_physical_plan(q_fts)
          phys_fts.explain.should contain("cold_files=1/2 pruned=1")
          rows_fts = session.collect(q_fts)
          rows_fts.sum(&.row_count).should eq(1)
          rows_fts.each(&.release)
        ensure
          tbl.release
        end
      end
    end
  end

  describe "Zero-Copy Mmap LocalObjectStore Reads & Cold Point Lookup Acceleration" do
    it "serves LocalObjectStore cold scans via cached MmapSliceIO, prunes via SBBF, and releases cleanly" do
      tmp_dir = File.tempname("querious_tiered_mmap_spec")
      Dir.mkdir_p(tmp_dir)
      begin
        with_checked_pool do |pool|
          store = Querious::IOStore::LocalObjectStore.new(tmp_dir, durable: false)
          schema = make_v3_schema
          cfg = Querious::Tiered::TieredConfig.new(
            table_name: "local_traces",
            node_id: "local-1",
            time_column: "ts",
            bloom_columns: ["trace_id"],
            trigram_columns: ["body"],
            cold_format: Querious::Tiered::ColdFormat::Vortex,
            use_manifest: true,
            write_companion_index: true,
            write_fts_index: false,
            enable_mmap: true,
          )

          tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session.register_table("local_traces", tbl)

          begin
            tbl.mmap_enabled?.should be_true

            # Flush 8 distinct cold files (100 rows each -> 800 rows total)
            8.times do |fi|
              b = make_v3_batch(schema, pool, fi * 100, 100, body_template: "segment-#{fi} trace log")
              tbl.append(b, wal_seq: (fi + 1).to_u64)
              b.release
              tbl.flush_to_cold(pool).should eq(100_i64)
            end

            tbl.reset_cidx_reads_count
            target_trace = sprintf("trace-%08x", 542)

            # Query 1: warms .cidx cache + mmap cache; SBBF prunes 7 of 8 files!
            q1 = session.sql("SELECT trace_id, latency_ms FROM local_traces WHERE trace_id = '#{target_trace}'")
            phys1 = session.create_physical_plan(q1)
            phys1.explain.should contain("cold_files=1/8 pruned=7")
            res1 = session.collect(q1)
            res1.sum(&.row_count).should eq(1)
            res1.each(&.release)

            cidx_reads_after_q1 = tbl.cidx_reads_count
            cidx_reads_after_q1.should be <= 8_i64
            tbl.mmap_cache_size.should be >= 1

            # Verify open_read_io on cold_read_store returns MmapSliceIO (IO::Memory)
            matched_file = tbl.latest_manifest.not_nil!.files[5].path
            io = tbl.cold_read_store.open_read_io(matched_file)
            begin
              io.should be_a(Querious::Tiered::MmapSliceIO)
              io.should be_a(IO::Memory)
            ensure
              io.close
            end

            # Query 2: same trace_id -> 0 additional .cidx reads AND mmap cache hit!
            q2 = session.sql("SELECT trace_id, latency_ms FROM local_traces WHERE trace_id = '#{target_trace}'")
            res2 = session.collect(q2)
            res2.sum(&.row_count).should eq(1)
            res2.each(&.release)

            tbl.cidx_reads_count.should eq(cidx_reads_after_q1)
            tbl.mmap_cache_hits.should be > 0_i64

            # Verify in-flight MmapSliceIO stays valid even if evicted from cache
            in_flight = tbl.cold_read_store.open_read_io(matched_file)
            begin
              tbl.cold_read_store.as(Querious::Tiered::MmapLocalReadStore).evict(matched_file)
              in_flight.seek(0, IO::Seek::Set)
              head_bytes = Bytes.new(4)
              in_flight.read_fully(head_bytes)
              head_bytes.size.should eq(4)
            ensure
              in_flight.close
            end
          ensure
            tbl.release
            tbl.mmap_cache_size.should eq(0)
            store.close
          end
        end
      ensure
        FileUtils.rm_rf(tmp_dir)
      end
    end
  end
end
