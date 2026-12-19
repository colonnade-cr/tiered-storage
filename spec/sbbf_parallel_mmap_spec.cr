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

          # Default header version must be FORMAT_VERSION_V4 (4); explicit v3 also round-trips cleanly
          raw = cidx.to_bytes
          raw[0, 4].should eq(Querious::Tiered::CompanionIndex::MAGIC)
          IO::ByteFormat::LittleEndian.decode(UInt16, raw[4, 2]).should eq(Querious::Tiered::CompanionIndex::FORMAT_VERSION_V4)

          raw_v3 = cidx.to_bytes(version: Querious::Tiered::CompanionIndex::FORMAT_VERSION_V3)
          IO::ByteFormat::LittleEndian.decode(UInt16, raw_v3[4, 2]).should eq(Querious::Tiered::CompanionIndex::FORMAT_VERSION_V3)

          # Round-trip via both from_bytes and read_from (v4 and legacy v3)
          restored = Querious::Tiered::CompanionIndex.from_bytes(raw)
          restored_io = Querious::Tiered::CompanionIndex.read_from(IO::Memory.new(raw, writable: false))
          restored_v3 = Querious::Tiered::CompanionIndex.from_bytes(raw_v3)
          restored_v3.has_chunk_sbbfs?.should be_false

          [restored, restored_io, restored_v3].each do |idx|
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

  describe "Dictionary Preservation (TieredScanExec#with_preserve_dictionary)" do
    it "emits DictionaryArray from cold Vortex files when enabled while defaulting to Utf8ViewArray" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
          Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("severity", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
        ])
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "dict_cold_logs",
          cold_root: "cold",
          time_column: "ts",
          cold_format: Querious::Tiered::ColdFormat::Vortex,
          scan_prefetch: 2,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)

        begin
          # Flush 2 cold Vortex files (1024 rows each, low-cardinality UTF-8 columns so Vortex uses DictLayout)
          2.times do |fi|
            n = 1024
            ts = Array(Int64).new(n) { |i| 1_700_000_000_000_000_000_i64 + (fi * n + i).to_i64 * 1_000_i64 }
            svcs = Array(String).new(n) { |i| "svc-#{i % 4}" }
            sevs = Array(String).new(n) { |i| (i % 3 == 0) ? "ERROR" : "INFO" }
            lats = Array(Int64).new(n) { |i| ((i % 50) + 1).to_i64 }
            b = Querious::Columnar::RecordBatch.new(schema, [
              Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: schema[0].data_type),
              Querious::Columnar::Utf8ViewArray.from_values(svcs, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(sevs, pool: pool),
              Querious::Columnar::Int64Array.from_values(lats, pool: pool),
            ] of Querious::Columnar::ColumnArray)
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool).should eq(n.to_i64)
          end

          ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))

          # 1. Default scan (preserve_dictionary: false) emits Utf8ViewArray
          base_plan = tbl.scan([1, 2, 3], [] of Querious::LogicalExpr, nil).as(Querious::Tiered::TieredScanExec)
          base_plan.preserve_dictionary?.should be_false
          base_batches = base_plan.execute(0, ctx).collect_batches
          begin
            base_batches.sum(&.row_count).should eq(2048)
            base_batches.each do |b|
              b["service"].should be_a(Querious::Columnar::Utf8ViewArray)
              b["severity"].should be_a(Querious::Columnar::Utf8ViewArray)
            end
          ensure
            base_batches.each(&.release)
          end

          # 2. with_preserve_dictionary(true) emits DictionaryArray (including through prefetcher!)
          dict_plan = base_plan.with_preserve_dictionary(true).as(Querious::Tiered::TieredScanExec)
          dict_plan.preserve_dictionary?.should be_true
          dict_plan.schema.should eq(base_plan.schema)
          # Preserved across with_target_partitions and with_soft_limit_hint
          sharded_dict = dict_plan.with_target_partitions(2).as(Querious::Tiered::TieredScanExec)
          sharded_dict.preserve_dictionary?.should be_true
          sharded_dict.with_soft_limit_hint(128_i64).as(Querious::Tiered::TieredScanExec).preserve_dictionary?.should be_true
          dict_plan.with_preserve_dictionary(false).as(Querious::Tiered::TieredScanExec).preserve_dictionary?.should be_false

          dict_batches = dict_plan.execute(0, ctx).collect_batches
          begin
            dict_batches.sum(&.row_count).should eq(2048)
            dict_batches.any? { |b| b["service"].is_a?(Querious::Columnar::DictionaryArray) }.should be_true
            dict_batches.any? { |b| b["severity"].is_a?(Querious::Columnar::DictionaryArray) }.should be_true
          ensure
            dict_batches.each(&.release)
          end

          # Multi-partition scan with preserve_dictionary: true
          total_sharded_rows = 0
          saw_dict_sharded = false
          sharded_dict.output_partitioning.partition_count.times do |pi|
            pbatches = sharded_dict.execute(pi, ctx).collect_batches
            begin
              total_sharded_rows += pbatches.sum(&.row_count)
              saw_dict_sharded = true if pbatches.any? { |b| b["service"].is_a?(Querious::Columnar::DictionaryArray) }
            ensure
              pbatches.each(&.release)
            end
          end
          total_sharded_rows.should eq(2048)
          saw_dict_sharded.should be_true

          # Single-file scan with deletion vector + preserve_dictionary: true
          tbl.delete_where_predicate(pool, Querious.col("ts").eq(1_700_000_000_000_000_000_i64)).should eq(1_i64)
          del_plan = tbl.scan([1, 3], [] of Querious::LogicalExpr, nil).with_preserve_dictionary(true)
          del_batches = del_plan.execute(0, ctx).collect_batches
          begin
            del_batches.sum(&.row_count).should eq(2047)
            del_batches.any? { |b| b["service"].is_a?(Querious::Columnar::DictionaryArray) }.should be_true
          ensure
            del_batches.each(&.release)
          end
        ensure
          tbl.release
        end
      end
    end

    it "produces identical single-key and 2-key GROUP BY results across mixed hot + cold batches with zero MemoryPool leaks" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
          Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("severity", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
        ])
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "mixed_group_logs",
          cold_root: "cold",
          time_column: "ts",
          cold_format: Querious::Tiered::ColdFormat::Vortex,
          scan_prefetch: 2,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)

        begin
          # Cold tier: 2 Vortex files (600 rows each = 1200 cold rows)
          2.times do |fi|
            n = 600
            ts = Array(Int64).new(n) { |i| 1_700_000_000_000_000_000_i64 + (fi * n + i).to_i64 * 1_000_i64 }
            svcs = Array(String).new(n) { |i| "svc-#{i % 5}" }
            sevs = Array(String).new(n) { |i| (i % 3 == 0) ? "ERROR" : ((i % 3 == 1) ? "WARN" : "INFO") }
            lats = Array(Int64).new(n) { |i| ((i % 20) + 1).to_i64 }
            b = Querious::Columnar::RecordBatch.new(schema, [
              Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: schema[0].data_type),
              Querious::Columnar::Utf8ViewArray.from_values(svcs, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(sevs, pool: pool),
              Querious::Columnar::Int64Array.from_values(lats, pool: pool),
            ] of Querious::Columnar::ColumnArray)
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool).should eq(n.to_i64)
          end

          # Hot tier: 300 unflushed rows (Utf8ViewArray) including both overlapping and new keys
          n_hot = 300
          hot_ts = Array(Int64).new(n_hot) { |i| 1_700_000_000_002_000_000_i64 + i.to_i64 * 1_000_i64 }
          hot_svcs = Array(String).new(n_hot) { |i| (i % 6 == 5) ? "svc-hot-only" : "svc-#{i % 5}" }
          hot_sevs = Array(String).new(n_hot) { |i| (i % 2 == 0) ? "ERROR" : "INFO" }
          hot_lats = Array(Int64).new(n_hot) { |i| ((i % 10) + 5).to_i64 }
          bh = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_values(hot_ts, pool: pool, data_type: schema[0].data_type),
            Querious::Columnar::Utf8ViewArray.from_values(hot_svcs, pool: pool),
            Querious::Columnar::Utf8ViewArray.from_values(hot_sevs, pool: pool),
            Querious::Columnar::Int64Array.from_values(hot_lats, pool: pool),
          ] of Querious::Columnar::ColumnArray)
          tbl.append(bh)
          bh.release

          ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))

          # Verify raw mixed stream yields BOTH Utf8ViewArray (hot) and DictionaryArray (cold)
          raw_mixed = tbl.scan([1, 2, 3], [] of Querious::LogicalExpr, nil).with_preserve_dictionary(true)
          raw_batches = raw_mixed.execute(0, ctx).collect_batches
          begin
            raw_batches.sum(&.row_count).should eq(1500)
            raw_batches.any? { |b| b["service"].is_a?(Querious::Columnar::Utf8ViewArray) }.should be_true
            raw_batches.any? { |b| b["service"].is_a?(Querious::Columnar::DictionaryArray) }.should be_true
          ensure
            raw_batches.each(&.release)
          end

          # Helper to read string from either Utf8ViewArray or DictionaryArray
          read_str = ->(col : Querious::Columnar::ColumnArray, row : Int32) : String {
            case col
            when Querious::Columnar::Utf8ViewArray
              String.new(col.raw_bytes(row))
            when Querious::Columnar::DictionaryArray
              code = col.keys.raw_value(row)
              String.new(col.values.as(Querious::Columnar::Utf8ViewArray).raw_bytes(code))
            else
              raise "Unexpected string column type: #{col.class}"
            end
          }

          # 1-key GROUP BY service: COUNT(*), SUM(latency_ms)
          run_1key = ->(preserve : Bool) : Hash(String, {Int64, Int64}) {
            scan = tbl.scan([1, 3], [] of Querious::LogicalExpr, nil).with_preserve_dictionary(preserve)
            agg_schema = Querious::Columnar::Schema.new([
              Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
              Querious::Columnar::Field.new("cnt", Querious::Columnar::DataType.int64, nullable: false),
              Querious::Columnar::Field.new("sum_lat", Querious::Columnar::DataType.int64, nullable: true),
            ])
            group_exprs = [
              Querious::PhysicalColumn.new("service", 0, Querious::Columnar::DataType.utf8_view, false).as(Querious::PhysicalExpr),
            ]
            aggr_specs = [
              Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::Count, nil, "cnt"),
              Querious::Physical::PhysicalAggregateSpec.new(
                Querious::AggregateFunc::Sum,
                Querious::PhysicalColumn.new("latency_ms", 1, Querious::Columnar::DataType.int64, false),
                "sum_lat",
              ),
            ]
            agg = Querious::Physical::HashAggregateExec.new(scan, group_exprs, aggr_specs, agg_schema)
            batches = agg.execute(0, ctx).collect_batches
            res = {} of String => {Int64, Int64}
            begin
              batches.each do |b|
                svc_col = b[0]
                cnt_col = b[1].as(Querious::Columnar::Int64Array)
                sum_col = b[2].as(Querious::Columnar::Int64Array)
                b.row_count.times do |r|
                  res[read_str.call(svc_col, r)] = {cnt_col.raw_value(r), sum_col.raw_value(r)}
                end
              end
            ensure
              batches.each(&.release)
            end
            res
          }

          res_1key_false = run_1key.call(false)
          res_1key_true = run_1key.call(true)
          res_1key_true.should eq(res_1key_false)
          res_1key_true.size.should eq(6)
          res_1key_true.values.sum(&.[0]).should eq(1500_i64)

          # 2-key GROUP BY service, severity: COUNT(*), SUM(latency_ms)
          run_2key = ->(preserve : Bool) : Hash({String, String}, {Int64, Int64}) {
            scan = tbl.scan([1, 2, 3], [] of Querious::LogicalExpr, nil).with_preserve_dictionary(preserve)
            agg_schema = Querious::Columnar::Schema.new([
              Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
              Querious::Columnar::Field.new("severity", Querious::Columnar::DataType.utf8_view, nullable: false),
              Querious::Columnar::Field.new("cnt", Querious::Columnar::DataType.int64, nullable: false),
              Querious::Columnar::Field.new("sum_lat", Querious::Columnar::DataType.int64, nullable: true),
            ])
            group_exprs = [
              Querious::PhysicalColumn.new("service", 0, Querious::Columnar::DataType.utf8_view, false).as(Querious::PhysicalExpr),
              Querious::PhysicalColumn.new("severity", 1, Querious::Columnar::DataType.utf8_view, false).as(Querious::PhysicalExpr),
            ]
            aggr_specs = [
              Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::Count, nil, "cnt"),
              Querious::Physical::PhysicalAggregateSpec.new(
                Querious::AggregateFunc::Sum,
                Querious::PhysicalColumn.new("latency_ms", 2, Querious::Columnar::DataType.int64, false),
                "sum_lat",
              ),
            ]
            agg = Querious::Physical::HashAggregateExec.new(scan, group_exprs, aggr_specs, agg_schema)
            batches = agg.execute(0, ctx).collect_batches
            res = {} of {String, String} => {Int64, Int64}
            begin
              batches.each do |b|
                svc_col = b[0]
                sev_col = b[1]
                cnt_col = b[2].as(Querious::Columnar::Int64Array)
                sum_col = b[3].as(Querious::Columnar::Int64Array)
                b.row_count.times do |r|
                  res[{read_str.call(svc_col, r), read_str.call(sev_col, r)}] = {cnt_col.raw_value(r), sum_col.raw_value(r)}
                end
              end
            ensure
              batches.each(&.release)
            end
            res
          }

          res_2key_false = run_2key.call(false)
          res_2key_true = run_2key.call(true)
          res_2key_true.should eq(res_2key_false)
          res_2key_true.values.sum(&.[0]).should eq(1500_i64)

          # End-to-end SQL Session GROUP BY (optimizer propagates with_preserve_dictionary down to TieredScanExec)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session.register_table("mixed_group_logs", tbl)

          sql_1key_batches = session.collect(session.sql("SELECT service, COUNT(*), SUM(latency_ms) FROM mixed_group_logs GROUP BY service"))
          sql_1key = {} of String => {Int64, Int64}
          begin
            sql_1key_batches.each do |b|
              svc_col = b[0]
              cnt_col = b[1].as(Querious::Columnar::Int64Array)
              sum_col = b[2].as(Querious::Columnar::Int64Array)
              b.row_count.times do |r|
                sql_1key[read_str.call(svc_col, r)] = {cnt_col.raw_value(r), sum_col.raw_value(r)}
              end
            end
          ensure
            sql_1key_batches.each(&.release)
          end
          sql_1key.should eq(res_1key_false)

          sql_2key_batches = session.collect(session.sql("SELECT service, severity, COUNT(*), SUM(latency_ms) FROM mixed_group_logs GROUP BY service, severity"))
          sql_2key = {} of {String, String} => {Int64, Int64}
          begin
            sql_2key_batches.each do |b|
              svc_col = b[0]
              sev_col = b[1]
              cnt_col = b[2].as(Querious::Columnar::Int64Array)
              sum_col = b[3].as(Querious::Columnar::Int64Array)
              b.row_count.times do |r|
                sql_2key[{read_str.call(svc_col, r), read_str.call(sev_col, r)}] = {cnt_col.raw_value(r), sum_col.raw_value(r)}
              end
            end
          ensure
            sql_2key_batches.each(&.release)
          end
          sql_2key.should eq(res_2key_false)
        ensure
          tbl.release
        end
      end
    end

    it "preserves DictionaryArray columns untouched during schema evolution with missing columns added as nulls" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        v1_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
          Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("status", Querious::Columnar::DataType.int32, nullable: false),
        ])
        v2_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
          Querious::Columnar::Field.new("status", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: true),
          Querious::Columnar::Field.new("retries", Querious::Columnar::DataType.int64, nullable: true),
        ])
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "evolved_dict_logs",
          cold_root: "evo",
          time_column: "ts",
          cold_format: Querious::Tiered::ColdFormat::Vortex,
        )

        # Write V1 cold Vortex file (512 rows, low-cardinality service -> DictLayout)
        tbl_v1 = Querious::Tiered::TieredTable.new(v1_schema, store, cfg)
        begin
          n = 512
          b1 = Querious::Columnar::RecordBatch.new(v1_schema, [
            Querious::Columnar::Int64Array.from_values(Array(Int64).new(n) { |i| 1_000_i64 + i.to_i64 }, pool: pool, data_type: v1_schema[0].data_type),
            Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(n) { |i| "svc-#{i % 4}" }, pool: pool),
            Querious::Columnar::Int32Array.from_values(Array(Int32).new(n) { |i| (i % 2 == 0) ? 200 : 500 }, pool: pool),
          ] of Querious::Columnar::ColumnArray)
          tbl_v1.append(b1)
          b1.release
          tbl_v1.flush_to_cold(pool).should eq(n.to_i64)
        ensure
          tbl_v1.release
        end

        # Reopen with V2 schema (reordered + widened status + added nullable region & retries)
        tbl_v2 = Querious::Tiered::TieredTable.new(v2_schema, store, cfg)
        begin
          ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
          evo_plan = tbl_v2.scan([1, 2, 3, 4], [] of Querious::LogicalExpr, nil).with_preserve_dictionary(true)
          batches = evo_plan.execute(0, ctx).collect_batches
          begin
            batches.sum(&.row_count).should eq(512)
            saw_dict = false
            svc_counts = Hash(String, Int32).new(0)
            batches.each do |b|
              b["status"].should be_a(Querious::Columnar::Int64Array)
              svc_col = b["service"]
              if svc_col.is_a?(Querious::Columnar::DictionaryArray)
                saw_dict = true
                vals = svc_col.values.as(Querious::Columnar::Utf8ViewArray)
                b.row_count.times do |r|
                  svc_counts[String.new(vals.raw_bytes(svc_col.keys.raw_value(r)))] += 1
                end
              else
                uv = svc_col.as(Querious::Columnar::Utf8ViewArray)
                b.row_count.times do |r|
                  svc_counts[String.new(uv.raw_bytes(r))] += 1
                end
              end
              # Missing columns filled with all-null arrays
              reg_col = b["region"].as(Querious::Columnar::Utf8ViewArray)
              ret_col = b["retries"].as(Querious::Columnar::Int64Array)
              reg_col.null_count.should eq(b.row_count)
              ret_col.null_count.should eq(b.row_count)
            end
            saw_dict.should be_true
            svc_counts.should eq({"svc-0" => 128, "svc-1" => 128, "svc-2" => 128, "svc-3" => 128})
          ensure
            batches.each(&.release)
          end
        ensure
          tbl_v2.release
        end
      end
    end
  end

  describe "Hot ChainNode Zone-Map + SBBF Pruning and Dictionary Shadow Columns" do
    it "prunes hot ChainNodes via SBBF Bloom filters and zone maps with exact correctness across nulls, IN, ranges, BETWEEN, SelectionVector, and OR" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
          Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("span_num", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("note", Querious::Columnar::DataType.utf8_view, nullable: true),
        ])
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "hot_pruned_spans",
          cold_root: "cold",
          time_column: "ts",
          bloom_columns: ["trace_id", "span_num"],
          hot_compact_target_rows: 0,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg, auto_flush_pool: pool)

        begin
          # Append 10 distinct hot ChainNodes (250 rows each):
          # - Batch 0..8: disjoint ts ranges, disjoint span_num ranges, unique trace_ids,
          #   note is all-null in batch 0, mixed in batch 1, non-null in batches 2..8.
          # - Batch 9: has a SelectionVector masking out row 0 ("trace-masked-out").
          9.times do |bi|
            n = 250
            base_ts = 1_700_000_000_000_000_000_i64 + bi.to_i64 * 1_000_000_000_i64
            ts = Array(Int64).new(n) { |i| base_ts + i.to_i64 * 1_000_i64 }
            tids = Array(String).new(n) { |i| "trace-b#{bi}-#{i}-#{(bi * 997 + i * 31) % 10000}" }
            snums = Array(Int64).new(n) { |i| (bi * 1000 + i).to_i64 }
            svcs = Array(String).new(n) { |i| "svc-#{(bi + i) % 4}" }

            note_builder = Querious::Columnar::Utf8ViewArrayBuilder.new(n, pool: pool)
            n.times do |i|
              if bi == 0
                note_builder.append_null
              elsif bi == 1 && i % 2 == 0
                note_builder.append_null
              else
                note_builder.append("note-b#{bi}-#{i}")
              end
            end

            batch = Querious::Columnar::RecordBatch.new(schema, [
              Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: schema[0].data_type),
              Querious::Columnar::Utf8ViewArray.from_values(tids, pool: pool),
              Querious::Columnar::Int64Array.from_values(snums, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(svcs, pool: pool),
              note_builder.finish,
            ] of Querious::Columnar::ColumnArray)
            tbl.append(batch)
            batch.release
          end

          # Batch 9 with SelectionVector excluding physical row 0 ("trace-masked-out")
          n9 = 100
          base_ts9 = 1_700_000_009_000_000_000_i64
          ts9 = Array(Int64).new(n9) { |i| base_ts9 + i.to_i64 * 1_000_i64 }
          tids9 = Array(String).new(n9) { |i| i == 0 ? "trace-masked-out" : "trace-b9-#{i}" }
          snums9 = Array(Int64).new(n9) { |i| i == 0 ? 999_999_i64 : (9_000 + i).to_i64 }
          svcs9 = Array(String).new(n9) { "svc-9" }
          notes9 = Array(String).new(n9) { |i| "note-b9-#{i}" }
          sel_buf = Querious::Columnar::AlignedBuffer.allocate((n9 - 1).to_i64 * sizeof(UInt32), pool: pool, zero: false)
          sel_ptr = sel_buf.as_ptr(UInt32)
          (1...n9).each_with_index { |phys, idx| sel_ptr[idx] = phys.to_u32 }
          sel = Querious::Columnar::SelectionVector.new(sel_buf, n9 - 1)
          b9 = Querious::Columnar::RecordBatch.new(
            schema,
            [
              Querious::Columnar::Int64Array.from_values(ts9, pool: pool, data_type: schema[0].data_type),
              Querious::Columnar::Utf8ViewArray.from_values(tids9, pool: pool),
              Querious::Columnar::Int64Array.from_values(snums9, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(svcs9, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(notes9, pool: pool),
            ] of Querious::Columnar::ColumnArray,
            n9,
            sel,
          )
          tbl.append(b9)
          b9.release

          ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))

          # Helper that runs a filtered scan (with hot pruning) AND compares exact
          # matching span_nums against an unpruned full-table FilterExec scan.
          check_filter = ->(pred : Querious::LogicalExpr) : {Array(Int64), Int64} {
            tbl.reset_hot_nodes_pruned_total
            pruned_scan = tbl.scan_with_scope(Querious::Tiered::QueryScope::HotOnly, nil, [pred], nil)
            phys_pred = Querious::PhysicalExprCompiler.compile(pred, schema)
            pruned_exec = Querious::Physical::FilterExec.new(pruned_scan, phys_pred)
            pruned_batches = pruned_exec.execute(0, ctx).collect_batches
            pruned_ids = [] of Int64
            begin
              pruned_batches.each do |b|
                col = b["span_num"].as(Querious::Columnar::Int64Array)
                bsel = b.selection
                b.row_count.times { |i| pruned_ids << col.raw_value(bsel ? bsel[i].to_i32 : i) }
              end
            ensure
              pruned_batches.each(&.release)
            end
            nodes_pruned = tbl.hot_nodes_pruned_total

            # Unpruned ground truth (empty scan filters -> all 10 hot ChainNodes scanned)
            full_scan = tbl.scan_with_scope(Querious::Tiered::QueryScope::HotOnly, nil, [] of Querious::LogicalExpr, nil)
            full_exec = Querious::Physical::FilterExec.new(full_scan, phys_pred)
            full_batches = full_exec.execute(0, ctx).collect_batches
            expected_ids = [] of Int64
            begin
              full_batches.each do |b|
                col = b["span_num"].as(Querious::Columnar::Int64Array)
                bsel = b.selection
                b.row_count.times { |i| expected_ids << col.raw_value(bsel ? bsel[i].to_i32 : i) }
              end
            ensure
              full_batches.each(&.release)
            end

            pruned_ids.sort!
            expected_ids.sort!
            pruned_ids.should eq(expected_ids)
            {pruned_ids, nodes_pruned}
          }

          # 1. Point lookup via SBBF on trace_id (present in batch 7)
          target_tid = "trace-b7-42-#{(7 * 997 + 42 * 31) % 10000}"
          ids, pruned = check_filter.call(Querious.col("trace_id").eq(Querious.lit(target_tid)))
          ids.should eq([7042_i64])
          pruned.should be >= 8_i64

          # 2. Point lookup for nonexistent trace_id prunes all/nearly-all batches
          ids, pruned = check_filter.call(Querious.col("trace_id").eq(Querious.lit("trace-does-not-exist-xyz")))
          ids.should be_empty
          pruned.should be >= 9_i64

          # 3. IN (...) on string bloom column (trace_id)
          tid2 = "trace-b2-10-#{(2 * 997 + 10 * 31) % 10000}"
          tid6 = "trace-b6-15-#{(6 * 997 + 15 * 31) % 10000}"
          in_expr = Querious::InListExpr.new(
            Querious.col("trace_id"),
            [Querious.lit(tid2), Querious.lit(tid6)] of Querious::LogicalExpr,
            negated: false,
          )
          ids, pruned = check_filter.call(in_expr)
          ids.should eq([2010_i64, 6015_i64])
          pruned.should be >= 7_i64

          # 4. IN (...) on integer bloom column (span_num)
          in_num = Querious::InListExpr.new(
            Querious.col("span_num"),
            [Querious.lit(3005_i64), Querious.lit(8099_i64)] of Querious::LogicalExpr,
            negated: false,
          )
          ids, pruned = check_filter.call(in_num)
          ids.should eq([3005_i64, 8099_i64])
          pruned.should eq(8_i64)

          # 5. Range / BETWEEN (`ts >= ... AND ts <= ...`) via zone maps
          t_lo = 1_700_000_004_000_000_000_i64
          t_hi = 1_700_000_005_000_010_000_i64
          between_expr = Querious.col("ts").gte(Querious.lit(t_lo)).and(
            Querious.col("ts").lte(Querious.lit(t_hi))
          )
          ids, pruned = check_filter.call(between_expr)
          ids.size.should eq(250 + 11)
          pruned.should eq(8_i64)

          # 6. Strict `<` and `>` zone-map pruning
          ids, pruned = check_filter.call(Querious.col("span_num").lt(Querious.lit(10_i64)))
          ids.should eq((0_i64...10_i64).to_a)
          pruned.should eq(9_i64)

          ids, pruned = check_filter.call(Querious.col("span_num").gt(Querious.lit(9_090_i64)))
          ids.size.should eq(9)
          pruned.should eq(9_i64)

          # 7. Null predicates: IS NULL prunes batches 2..9 (8 batches); IS NOT NULL prunes batch 0 (1 batch)
          ids, pruned = check_filter.call(Querious::IsNullExpr.new(Querious.col("note"), negated: false))
          ids.size.should eq(250 + 125)
          pruned.should eq(8_i64)

          ids, pruned = check_filter.call(Querious::IsNullExpr.new(Querious.col("note"), negated: true))
          ids.size.should eq(125 + 7 * 250 + 99)
          pruned.should eq(1_i64)

          # 8. SelectionVector correctness: masked-out row is pruned, selected row matches
          ids, pruned = check_filter.call(Querious.col("trace_id").eq(Querious.lit("trace-masked-out")))
          ids.should be_empty
          pruned.should be >= 9_i64

          ids, pruned = check_filter.call(Querious.col("trace_id").eq(Querious.lit("trace-b9-50")))
          ids.should eq([9050_i64])
          pruned.should be >= 8_i64

          # 9. OR predicate NEVER false-negative prunes
          or_expr = Querious.col("trace_id").eq(Querious.lit(tid2)).or(
            Querious.col("trace_id").eq(Querious.lit(tid6))
          )
          ids, pruned = check_filter.call(or_expr)
          ids.should eq([2010_i64, 6015_i64])
          pruned.should eq(0_i64)
        ensure
          tbl.release
        end
      end
    end

    it "caches low-cardinality DictionaryArray shadow columns on compacted and large hot ChainNodes with zero MemoryPool leaks" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
          Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: true),
          Querious::Columnar::Field.new("severity", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
        ])
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "hot_dict_spans",
          cold_root: "cold",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          cold_format: Querious::Tiered::ColdFormat::Vortex,
          hot_compact_target_rows: 0,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg, auto_flush_pool: pool)

        begin
          # 1. Cold tier: 2,000 rows in Vortex (for mixed hot+cold GROUP BY verification)
          n_cold = 2_000
          cold_ts = Array(Int64).new(n_cold) { |i| 1_700_000_000_000_000_000_i64 + i.to_i64 * 1_000_i64 }
          cold_tids = Array(String).new(n_cold) { |i| "cold-trace-#{i}" }
          cold_svc_b = Querious::Columnar::Utf8ViewArrayBuilder.new(n_cold, pool: pool)
          n_cold.times do |i|
            if i % 10 == 0
              cold_svc_b.append_null
            else
              cold_svc_b.append("svc-#{i % 6}")
            end
          end
          cold_sevs = Array(String).new(n_cold) { |i| (i % 3 == 0) ? "ERROR" : ((i % 3 == 1) ? "WARN" : "INFO") }
          cold_lats = Array(Int64).new(n_cold) { |i| ((i % 25) + 1).to_i64 }
          cold_batch = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_values(cold_ts, pool: pool, data_type: schema[0].data_type),
            Querious::Columnar::Utf8ViewArray.from_values(cold_tids, pool: pool),
            cold_svc_b.finish,
            Querious::Columnar::Utf8ViewArray.from_values(cold_sevs, pool: pool),
            Querious::Columnar::Int64Array.from_values(cold_lats, pool: pool),
          ] of Querious::Columnar::ColumnArray)
          tbl.append(cold_batch)
          cold_batch.release
          tbl.flush_to_cold(pool).should eq(n_cold.to_i64)

          # 2. Hot tier: 16 small batches of 500 rows (8,000 rows) -> compacted via compact_small_batches
          16.times do |bi|
            n = 500
            ts = Array(Int64).new(n) { |i| 1_700_000_010_000_000_000_i64 + (bi * n + i).to_i64 * 1_000_i64 }
            tids = Array(String).new(n) { |i| "hot-comp-trace-#{bi}-#{i}" }
            svc_b = Querious::Columnar::Utf8ViewArrayBuilder.new(n, pool: pool)
            n.times do |i|
              if (bi * n + i) % 17 == 0
                svc_b.append_null
              else
                svc_b.append("svc-#{(bi + i) % 6}")
              end
            end
            sevs = Array(String).new(n) { |i| (i % 3 == 0) ? "ERROR" : ((i % 3 == 1) ? "WARN" : "INFO") }
            lats = Array(Int64).new(n) { |i| ((i % 15) + 2).to_i64 }
            hb = Querious::Columnar::RecordBatch.new(schema, [
              Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: schema[0].data_type),
              Querious::Columnar::Utf8ViewArray.from_values(tids, pool: pool),
              svc_b.finish,
              Querious::Columnar::Utf8ViewArray.from_values(sevs, pool: pool),
              Querious::Columnar::Int64Array.from_values(lats, pool: pool),
            ] of Querious::Columnar::ColumnArray)
            tbl.append(hb)
            hb.release
          end

          tbl.hot.compact_small_batches(pool, target_rows: 32_768).should eq(16)
          tbl.hot.batch_count.should eq(1)

          # 3. Also append a single large uncompacted hot batch (5,000 rows >= MIN_DICT_ROWS)
          #    to test lazy dictionary caching on first `preserve_dictionary: true` scan!
          n_lazy = 5_000
          lazy_ts = Array(Int64).new(n_lazy) { |i| 1_700_000_020_000_000_000_i64 + i.to_i64 * 1_000_i64 }
          lazy_tids = Array(String).new(n_lazy) { |i| "hot-lazy-trace-#{i}" }
          lazy_svcs = Array(String).new(n_lazy) { |i| "svc-lazy-#{i % 4}" }
          lazy_sevs = Array(String).new(n_lazy) { |i| (i % 2 == 0) ? "ERROR" : "INFO" }
          lazy_lats = Array(Int64).new(n_lazy) { |i| ((i % 10) + 1).to_i64 }
          lazy_batch = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_values(lazy_ts, pool: pool, data_type: schema[0].data_type),
            Querious::Columnar::Utf8ViewArray.from_values(lazy_tids, pool: pool),
            Querious::Columnar::Utf8ViewArray.from_values(lazy_svcs, pool: pool),
            Querious::Columnar::Utf8ViewArray.from_values(lazy_sevs, pool: pool),
            Querious::Columnar::Int64Array.from_values(lazy_lats, pool: pool),
          ] of Querious::Columnar::ColumnArray)
          tbl.append(lazy_batch)
          lazy_batch.release

          ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))

          # Verify preserve_dictionary: false returns raw Utf8ViewArray for all string columns
          raw_hot = tbl.scan_with_scope(Querious::Tiered::QueryScope::HotOnly, [1, 2, 3], [] of Querious::LogicalExpr, nil)
            .with_preserve_dictionary(false)
          raw_batches = raw_hot.execute(0, ctx).collect_batches
          raw_rows = [] of {String, String?, String}
          begin
            raw_batches.size.should eq(2)
            raw_batches.each do |b|
              b["trace_id"].should be_a(Querious::Columnar::Utf8ViewArray)
              b["service"].should be_a(Querious::Columnar::Utf8ViewArray)
              b["severity"].should be_a(Querious::Columnar::Utf8ViewArray)
              c_tid = b["trace_id"].as(Querious::Columnar::Utf8ViewArray)
              c_svc = b["service"].as(Querious::Columnar::Utf8ViewArray)
              c_sev = b["severity"].as(Querious::Columnar::Utf8ViewArray)
              b.row_count.times do |r|
                raw_rows << {
                  String.new(c_tid.raw_bytes(r)),
                  c_svc.null?(r) ? nil : String.new(c_svc.raw_bytes(r)),
                  String.new(c_sev.raw_bytes(r)),
                }
              end
            end
          ensure
            raw_batches.each(&.release)
          end

          # Verify preserve_dictionary: true returns DictionaryArray for low-cardinality
          # `service` and `severity`, leaves high-cardinality `trace_id` as Utf8ViewArray,
          # and decodes row-for-row identically (including nulls)! Run twice to exercise cache hit.
          2.times do
            dict_hot = tbl.scan_with_scope(Querious::Tiered::QueryScope::HotOnly, [1, 2, 3], [] of Querious::LogicalExpr, nil)
              .with_preserve_dictionary(true)
            dict_batches = dict_hot.execute(0, ctx).collect_batches
            dict_rows = [] of {String, String?, String}
            begin
              dict_batches.size.should eq(2)
              dict_batches.each do |b|
                b["trace_id"].should be_a(Querious::Columnar::Utf8ViewArray)
                b["service"].should be_a(Querious::Columnar::DictionaryArray)
                b["severity"].should be_a(Querious::Columnar::DictionaryArray)
                b.schema[1].data_type.dictionary?.should be_true
                b.schema[2].data_type.dictionary?.should be_true
                b.schema[0].data_type.kind.utf8_view?.should be_true

                c_tid = b["trace_id"].as(Querious::Columnar::Utf8ViewArray)
                c_svc = b["service"].as(Querious::Columnar::DictionaryArray)
                c_sev = b["severity"].as(Querious::Columnar::DictionaryArray)
                b.row_count.times do |r|
                  dict_rows << {
                    String.new(c_tid.raw_bytes(r)),
                    c_svc.value_string_at?(r),
                    c_sev.value_string_at(r),
                  }
                end
              end
            ensure
              dict_batches.each(&.release)
            end
            dict_rows.should eq(raw_rows)
          end

          # Verify mixed hot (DictionaryArray) + cold Vortex (DictionaryArray) 2-key GROUP BY
          # produces 100% identical results with preserve_dictionary true vs false!
          read_str_opt = ->(col : Querious::Columnar::ColumnArray, row : Int32) : String? {
            return nil if col.null?(row)
            case col
            when Querious::Columnar::Utf8ViewArray
              String.new(col.raw_bytes(row))
            when Querious::Columnar::DictionaryArray
              col.value_string_at(row)
            else
              raise "Unexpected column type: #{col.class}"
            end
          }

          run_2key = ->(preserve : Bool) : Hash({String?, String?}, {Int64, Int64}) {
            scan = tbl.scan([2, 3, 4], [] of Querious::LogicalExpr, nil).with_preserve_dictionary(preserve)
            agg_schema = Querious::Columnar::Schema.new([
              Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: true),
              Querious::Columnar::Field.new("severity", Querious::Columnar::DataType.utf8_view, nullable: false),
              Querious::Columnar::Field.new("cnt", Querious::Columnar::DataType.int64, nullable: false),
              Querious::Columnar::Field.new("sum_lat", Querious::Columnar::DataType.int64, nullable: true),
            ])
            group_exprs = [
              Querious::PhysicalColumn.new("service", 0, Querious::Columnar::DataType.utf8_view, true).as(Querious::PhysicalExpr),
              Querious::PhysicalColumn.new("severity", 1, Querious::Columnar::DataType.utf8_view, false).as(Querious::PhysicalExpr),
            ]
            aggr_specs = [
              Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::Count, nil, "cnt"),
              Querious::Physical::PhysicalAggregateSpec.new(
                Querious::AggregateFunc::Sum,
                Querious::PhysicalColumn.new("latency_ms", 2, Querious::Columnar::DataType.int64, false),
                "sum_lat",
              ),
            ]
            agg = Querious::Physical::HashAggregateExec.new(scan, group_exprs, aggr_specs, agg_schema)
            batches = agg.execute(0, ctx).collect_batches
            res = {} of {String?, String?} => {Int64, Int64}
            begin
              batches.each do |b|
                c0 = b[0]
                c1 = b[1]
                cnt_c = b[2].as(Querious::Columnar::Int64Array)
                sum_c = b[3].as(Querious::Columnar::Int64Array)
                b.row_count.times do |r|
                  res[{read_str_opt.call(c0, r), read_str_opt.call(c1, r)}] = {cnt_c.raw_value(r), sum_c.raw_value(r)}
                end
              end
            ensure
              batches.each(&.release)
            end
            res
          }

          res_false = run_2key.call(false)
          res_true = run_2key.call(true)
          res_true.should eq(res_false)
          res_true.values.sum(&.[0]).should eq((n_cold + 8_000 + n_lazy).to_i64)
        ensure
          tbl.release
        end
      end
    end

    it "handles concurrent hot filtered + dictionary-preserving scans alongside hot compaction without races or MemoryPool leaks" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
        ])
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "conc_hot_opt",
          cold_root: "cold",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          hot_compact_target_rows: 0,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg, auto_flush_pool: pool)

        begin
          # Append 32 batches of 500 rows (16,000 rows)
          32.times do |bi|
            n = 500
            ts = Array(Int64).new(n) { |i| (bi * 1000 + i).to_i64 }
            tids = Array(String).new(n) { |i| "conc-trace-#{bi}-#{i}" }
            svcs = Array(String).new(n) { |i| "svc-#{(bi + i) % 8}" }
            lats = Array(Int64).new(n) { |i| (i % 50).to_i64 }
            b = Querious::Columnar::RecordBatch.new(schema, [
              Querious::Columnar::Int64Array.from_values(ts, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(tids, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_values(svcs, pool: pool),
              Querious::Columnar::Int64Array.from_values(lats, pool: pool),
            ] of Querious::Columnar::ColumnArray)
            tbl.append(b)
            b.release
          end

          done = Channel(Exception?).new(9)

          # Compactor fiber running concurrently with 8 reader fibers
          spawn do
            begin
              loop do
                replaced = tbl.hot.compact_small_batches(pool, target_rows: 8_192, max_small_rows: 1_000, min_small_batches: 8)
                break if replaced == 0
                Fiber.yield
              end
              done.send(nil)
            rescue ex
              done.send(ex)
            end
          end

          8.times do |wi|
            spawn do
              begin
                ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
                5.times do |iter|
                  if (wi + iter).even?
                    # Filtered point lookup
                    pred = Querious.col("trace_id").eq(Querious.lit("conc-trace-#{(wi * 3 + iter) % 32}-42"))
                    scan = tbl.scan_with_scope(Querious::Tiered::QueryScope::HotOnly, [1, 2], [pred] of Querious::LogicalExpr, nil)
                    phys = Querious::PhysicalExprCompiler.compile(pred, scan.schema)
                    batches = Querious::Physical::FilterExec.new(scan, phys).execute(0, ctx).collect_batches
                    begin
                      batches.sum(&.row_count).should eq(1)
                    ensure
                      batches.each(&.release)
                    end
                  else
                    # Dictionary-preserving full hot scan
                    scan = tbl.scan_with_scope(Querious::Tiered::QueryScope::HotOnly, [2, 3], [] of Querious::LogicalExpr, nil)
                      .with_preserve_dictionary(true)
                    batches = scan.execute(0, ctx).collect_batches
                    begin
                      batches.sum(&.row_count).should eq(16_000)
                    ensure
                      batches.each(&.release)
                    end
                  end
                end
                done.send(nil)
              rescue ex
                done.send(ex)
              end
            end
          end

          9.times do
            err = done.receive
            raise err if err
          end
        ensure
          tbl.release
        end
      end
    end
  end

  describe "CompanionIndex v4 Per-Chunk SBBF Pruning (.cidx v4)" do
    it "round-trips v4 multi-chunk and single-chunk indexes and remains backwards-compatible with v1/v2/v3" do
      with_checked_pool do |pool|
        schema = make_v3_schema

        # 1. Single-chunk v4 file (256 rows < 65_536 chunk_size): no redundant chunk_sbbfs written
        small_batch = make_v3_batch(schema, pool, 0, 256)
        begin
          small_cidx = Querious::Tiered::CompanionIndex.build(
            small_batch,
            bloom_cols: ["trace_id", "status_code"],
            trigram_cols: ["body"],
            time_col: "ts",
            file_size_bytes: 4096_i64,
            chunk_size: 65_536,
          )
          small_cidx.chunk_size.should eq(65_536)
          small_cidx.num_chunks.should eq(1)
          small_cidx.has_chunk_sbbfs?.should be_false
          small_cidx.chunk_sbbfs.should be_empty

          small_raw = small_cidx.to_bytes
          IO::ByteFormat::LittleEndian.decode(UInt16, small_raw[4, 2]).should eq(Querious::Tiered::CompanionIndex::FORMAT_VERSION_V4)
          small_rt = Querious::Tiered::CompanionIndex.from_bytes(small_raw)
          small_rt.chunk_size.should eq(65_536)
          small_rt.num_chunks.should eq(1)
          small_rt.has_chunk_sbbfs?.should be_false
          f_eq = Querious::Tiered::CompanionIndexFilter.compile([Querious.col("trace_id").eq("trace-00000010")])
          small_rt.matching_chunks(f_eq).should be_nil
        ensure
          small_batch.release
        end

        # 2. Multi-chunk v4 file (10,000 rows with chunk_size = 2,500 -> 4 chunks)
        multi_batch = make_v3_batch(schema, pool, 0, 10_000)
        begin
          multi_cidx = Querious::Tiered::CompanionIndex.build(
            multi_batch,
            bloom_cols: ["trace_id", "latency_ms", "status_code"],
            trigram_cols: ["body"],
            time_col: "ts",
            file_size_bytes: 65_536_i64,
            chunk_size: 2_500,
          )
          multi_cidx.chunk_size.should eq(2_500)
          multi_cidx.num_chunks.should eq(4)
          multi_cidx.has_chunk_sbbfs?.should be_true
          multi_cidx.chunk_sbbfs["trace_id"].size.should eq(4)
          multi_cidx.chunk_sbbfs["latency_ms"].size.should eq(4)
          multi_cidx.chunk_sbbfs["status_code"].size.should eq(4)

          raw_v4 = multi_cidx.to_bytes
          IO::ByteFormat::LittleEndian.decode(UInt16, raw_v4[4, 2]).should eq(Querious::Tiered::CompanionIndex::FORMAT_VERSION_V4)

          rt_mem = Querious::Tiered::CompanionIndex.from_bytes(raw_v4)
          rt_io = Querious::Tiered::CompanionIndex.read_from(IO::Memory.new(raw_v4, writable: false))
          [rt_mem, rt_io].each do |idx|
            idx.chunk_size.should eq(2_500)
            idx.num_chunks.should eq(4)
            idx.has_chunk_sbbfs?.should be_true
            idx.chunk_sbbfs["trace_id"].size.should eq(4)

            # Row 5_123 lives strictly in chunk 2 (5000...7500)
            f_pt = Querious::Tiered::CompanionIndexFilter.compile([Querious.col("trace_id").eq(sprintf("trace-%08x", 5_123))])
            hits = idx.matching_chunks(f_pt)
            hits.should_not be_nil
            hits.not_nil!.should contain(2)
            hits.not_nil!.size.should be <= 2

            # Absent trace_id -> empty chunk list
            f_miss = Querious::Tiered::CompanionIndexFilter.compile([Querious.col("trace_id").eq("trace-nonexistent-xyz")])
            idx.matching_chunks(f_miss).should eq([] of Int32)

            # No Bloom predicates -> returns nil
            f_time = Querious::Tiered::CompanionIndexFilter.compile([Querious.col("ts") > 0_i64], time_column: "ts")
            idx.matching_chunks(f_time).should be_nil

            # Unindexed column equality -> returns nil
            f_unidx = Querious::Tiered::CompanionIndexFilter.compile([Querious.col("service").eq("svc-1")])
            idx.matching_chunks(f_unidx).should be_nil
          end

          # 3. Backwards-compatible v1/v2/v3 reading: matching_chunks returns nil, file-level works
          raw_v3 = multi_cidx.to_bytes(version: Querious::Tiered::CompanionIndex::FORMAT_VERSION_V3)
          IO::ByteFormat::LittleEndian.decode(UInt16, raw_v3[4, 2]).should eq(Querious::Tiered::CompanionIndex::FORMAT_VERSION_V3)
          rt_v3 = Querious::Tiered::CompanionIndex.from_bytes(raw_v3)
          rt_v3.has_chunk_sbbfs?.should be_false
          rt_v3.chunk_size.should eq(0)
          rt_v3.num_chunks.should eq(0)
          f_pt = Querious::Tiered::CompanionIndexFilter.compile([Querious.col("trace_id").eq(sprintf("trace-%08x", 5_123))])
          rt_v3.matching_chunks(f_pt).should be_nil
          rt_v3.matches_filter?(f_pt).should be_true

          bf = Querious::Tiered::CompanionIndex::BloomFilter.for_items(64)
          bf.add("legacy-trace")
          legacy_idx = Querious::Tiered::CompanionIndex.new(
            time_column: "ts",
            row_count: 100_i64,
            bloom_filters: {"trace_id" => bf},
          )
          [Querious::Tiered::CompanionIndex::FORMAT_VERSION_V1, Querious::Tiered::CompanionIndex::FORMAT_VERSION_V2].each do |ver|
            rt_legacy = Querious::Tiered::CompanionIndex.from_bytes(legacy_idx.to_bytes(version: ver))
            rt_legacy.has_chunk_sbbfs?.should be_false
            rt_legacy.matching_chunks(f_pt).should be_nil
            rt_legacy.bloom_might_contain?("trace_id", "legacy-trace").should be_true
          end
        ensure
          multi_batch.release
        end
      end
    end

    it "prunes 3 of 4 chunks on a 200,000-row cold Vortex file for = and IN, finds every chunk boundary row, and handles OR soundly with zero leaks" do
      tmp_dir = File.tempname("querious_cidx_v4_200k")
      Dir.mkdir_p(tmp_dir)
      begin
        with_checked_pool do |pool|
          store = Querious::IOStore::LocalObjectStore.new(tmp_dir, durable: false)
          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
            Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
            Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
            Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
            Querious::Columnar::Field.new("chunk_tag", Querious::Columnar::DataType.int32, nullable: false),
          ])
          cfg = Querious::Tiered::TieredConfig.new(
            table_name: "cold_v4_spans",
            node_id: "v4-node-1",
            time_column: "ts",
            bloom_columns: ["trace_id", "chunk_tag"],
            sort_columns: ["ts"],
            cold_format: Querious::Tiered::ColdFormat::Vortex,
            use_manifest: true,
            write_companion_index: true,
            write_fts_index: false,
            enable_mmap: true,
          )
          tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session.register_table("cold_v4_spans", tbl)

          begin
            # Build 200,000 rows in 2 intentionally out-of-order batches to verify sort + Vortex 65_536 chunk alignment!
            n_total = 200_000
            build_range = ->(start_idx : Int32, count : Int32) : Querious::Columnar::RecordBatch {
              ts = Array(Int64).new(count) { |i| 1_700_000_000_000_000_000_i64 + (start_idx + i).to_i64 * 1_000_000_i64 }
              tids = Array(String).new(count) { |i| sprintf("tr-%08d-%08x", start_idx + i, (start_idx + i).to_u32 &* 0x9e3779b1_u32) }
              svcs = Array(String).new(count) { |i| "svc-#{(start_idx + i) % 8}" }
              lats = Array(Int64).new(count) { |i| ((start_idx + i) % 1000).to_i64 }
              # chunk_tag matches the exact post-sort 65,536-row chunk index (0, 1, 2, 3)
              tags = Array(Int32).new(count) { |i| (start_idx + i) // 65_536 }
              Querious::Columnar::RecordBatch.new(schema, [
                Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: schema[0].data_type),
                Querious::Columnar::Utf8ViewArray.from_values(tids, pool: pool),
                Querious::Columnar::Utf8ViewArray.from_values(svcs, pool: pool),
                Querious::Columnar::Int64Array.from_values(lats, pool: pool),
                Querious::Columnar::Int32Array.from_values(tags, pool: pool),
              ] of Querious::Columnar::ColumnArray)
            }

            # Append second half first so sort_batch_for_cold must reorder rows before Vortex + .cidx v4 build
            b_hi = build_range.call(100_000, 100_000)
            tbl.append(b_hi, wal_seq: 1_u64)
            b_hi.release
            b_lo = build_range.call(0, 100_000)
            tbl.append(b_lo, wal_seq: 2_u64)
            b_lo.release

            tbl.flush_to_cold(pool).should eq(n_total.to_i64)

            entry = tbl.latest_manifest.not_nil!.files[0]
            cidx = tbl.load_companion_index(entry.path, cidx_path: entry.cidx_path).not_nil!
            meta = Querious::Vortex::Reader.read_metadata(tbl.cold_read_store, entry.path)

            # Verify exact 4-chunk layout alignment (65536 + 65536 + 65536 + 3392 = 200000)
            meta.num_chunks.should eq(4)
            cidx.chunk_size.should eq(65_536)
            cidx.num_chunks.should eq(4)
            cidx.has_chunk_sbbfs?.should be_true
            cidx.matches_chunk_layout?(meta.chunk_ranges).should be_true

            trace_at = ->(idx : Int32) : String {
              sprintf("tr-%08d-%08x", idx, idx.to_u32 &* 0x9e3779b1_u32)
            }

            # 1. Point lookup prunes 3 of 4 chunks and returns exact row
            target_idx = 140_000 # strictly in chunk 2
            target_tid = trace_at.call(target_idx)
            eq_expr = Querious.col("trace_id").eq(Querious.lit(target_tid)).as(Querious::LogicalExpr)
            cidx_filter = Querious::Tiered::CompanionIndexFilter.compile([eq_expr], time_column: "ts")
            cidx.matching_chunks(cidx_filter).should eq([2])
            tbl.cold_vortex_active_chunks(entry, [eq_expr]).should eq([2])

            res_pt = session.collect(session.sql("SELECT trace_id, chunk_tag FROM cold_v4_spans WHERE trace_id = '#{target_tid}'"))
            begin
              res_pt.sum(&.row_count).should eq(1)
              res_pt[0]["chunk_tag"].as(Querious::Columnar::Int32Array).raw_value(0).should eq(2)
            ensure
              res_pt.each(&.release)
            end

            # 2. IN (...) lookup targeting chunks 0 and 3 prunes 2 of 4 chunks and returns both rows
            tid_c0 = trace_at.call(12_345)
            tid_c3 = trace_at.call(198_500)
            in_expr = Querious::InListExpr.new(
              Querious.col("trace_id"),
              [Querious.lit(tid_c0).as(Querious::LogicalExpr), Querious.lit(tid_c3).as(Querious::LogicalExpr)],
              negated: false,
            ).as(Querious::LogicalExpr)
            in_filter = Querious::Tiered::CompanionIndexFilter.compile([in_expr], time_column: "ts")
            cidx.matching_chunks(in_filter).should eq([0, 3])
            tbl.cold_vortex_active_chunks(entry, [in_expr]).should eq([0, 3])

            res_in = session.collect(session.sql("SELECT trace_id, chunk_tag FROM cold_v4_spans WHERE trace_id IN ('#{tid_c0}', '#{tid_c3}')"))
            begin
              res_in.sum(&.row_count).should eq(2)
            ensure
              res_in.each(&.release)
            end

            # 3. Intersection of per-chunk SBBF + Vortex zone maps: IN (chunk 0, chunk 3) AND ts >= chunk 3 start -> ONLY chunk 3!
            ts_c3_start = 1_700_000_000_000_000_000_i64 + 196_608_i64 * 1_000_000_i64
            ts_expr = (Querious.col("ts") >= Querious.lit(ts_c3_start)).as(Querious::LogicalExpr)
            tbl.cold_vortex_active_chunks(entry, [in_expr, ts_expr]).should eq([3])

            # 4. Cross-chunk conjunctive miss: trace_id in chunk 0 AND chunk_tag = 3 (only in chunk 3)
            #    File-level SBBF matches BOTH columns, but per-chunk SBBF returns [] -> prunes whole file!
            cross_filters = [
              Querious.col("trace_id").eq(Querious.lit(tid_c0)).as(Querious::LogicalExpr),
              Querious.col("chunk_tag").eq(Querious.lit(3)).as(Querious::LogicalExpr),
            ]
            cross_cidx_f = Querious::Tiered::CompanionIndexFilter.compile(cross_filters, time_column: "ts")
            cidx.matches_filter?(cross_cidx_f).should be_true
            cidx.matching_chunks(cross_cidx_f).should eq([] of Int32)
            phys_cross = session.create_physical_plan(
              session.sql("SELECT trace_id FROM cold_v4_spans WHERE trace_id = '#{tid_c0}' AND chunk_tag = 3")
            )
            phys_cross.explain.should contain("cold_files=0/1 pruned=1")

            # 5. False-negative soundness across EVERY chunk boundary row:
            #    0, 65_535, 65_536, 131_071, 131_072, 196_607, 196_608, 199_999
            boundary_rows = [0, 65_535, 65_536, 131_071, 131_072, 196_607, 196_608, n_total - 1]
            boundary_rows.each do |row_idx|
              expected_chunk = row_idx // 65_536
              btid = trace_at.call(row_idx)
              b_expr = Querious.col("trace_id").eq(Querious.lit(btid)).as(Querious::LogicalExpr)
              b_filter = Querious::Tiered::CompanionIndexFilter.compile([b_expr], time_column: "ts")
              matched_chunks = cidx.matching_chunks(b_filter)
              matched_chunks.should_not be_nil
              matched_chunks.not_nil!.should contain(expected_chunk)

              res_b = session.collect(session.sql("SELECT trace_id, chunk_tag FROM cold_v4_spans WHERE trace_id = '#{btid}'"))
              begin
                res_b.sum(&.row_count).should eq(1)
                res_b[0]["chunk_tag"].as(Querious::Columnar::Int32Array).raw_value(0).should eq(expected_chunk)
              ensure
                res_b.each(&.release)
              end
            end

            # 6. OR predicate soundness:
            # 6a. OR with non-Bloom branch (`latency_ms > 999_999`) -> matching_chunks returns nil (never falsely prunes!)
            or_non_bloom = Querious.col("trace_id").eq(Querious.lit(tid_c0)).or(
              Querious.col("latency_ms") > Querious.lit(999_999_i64)
            ).as(Querious::LogicalExpr)
            cidx.matching_chunks(Querious::Tiered::CompanionIndexFilter.compile([or_non_bloom])).should be_nil
            res_or1 = session.collect(session.sql("SELECT trace_id FROM cold_v4_spans WHERE trace_id = '#{tid_c0}' OR latency_ms > 999999"))
            begin
              res_or1.sum(&.row_count).should eq(1)
            ensure
              res_or1.each(&.release)
            end

            # 6b. OR with unindexed column branch (`service = 'svc-0'`) -> matching_chunks returns nil (never falsely prunes!)
            or_unindexed = Querious.col("trace_id").eq(Querious.lit(tid_c0)).or(
              Querious.col("service").eq(Querious.lit("svc-nonexistent"))
            ).as(Querious::LogicalExpr)
            cidx.matching_chunks(Querious::Tiered::CompanionIndexFilter.compile([or_unindexed])).should be_nil
            res_or2 = session.collect(session.sql("SELECT trace_id FROM cold_v4_spans WHERE trace_id = '#{tid_c0}' OR service = 'svc-nonexistent'"))
            begin
              res_or2.sum(&.row_count).should eq(1)
            ensure
              res_or2.each(&.release)
            end

            # 6c. OR where EVERY branch IS Bloom-indexed -> prunes to exact matching chunks [0, 3]!
            or_indexed = Querious.col("trace_id").eq(Querious.lit(tid_c0)).or(
              Querious.col("trace_id").eq(Querious.lit(tid_c3))
            ).as(Querious::LogicalExpr)
            cidx.matching_chunks(Querious::Tiered::CompanionIndexFilter.compile([or_indexed])).should eq([0, 3])
            res_or3 = session.collect(session.sql("SELECT trace_id FROM cold_v4_spans WHERE trace_id = '#{tid_c0}' OR trace_id = '#{tid_c3}'"))
            begin
              res_or3.sum(&.row_count).should eq(2)
            ensure
              res_or3.each(&.release)
            end

            # 6d. NOT IN is never falsely pruned
            not_in = Querious::InListExpr.new(
              Querious.col("trace_id"),
              [Querious.lit(tid_c0).as(Querious::LogicalExpr)],
              negated: true,
            ).as(Querious::LogicalExpr)
            cidx.matching_chunks(Querious::Tiered::CompanionIndexFilter.compile([not_in])).should be_nil

            # 7. Verify cached .cidx LRU is reused (0 extra disk reads after initial load)
            tbl.reset_cidx_reads_count
            res_cached = session.collect(session.sql("SELECT trace_id FROM cold_v4_spans WHERE trace_id = '#{target_tid}'"))
            begin
              res_cached.sum(&.row_count).should eq(1)
            ensure
              res_cached.each(&.release)
            end
            tbl.cidx_reads_count.should eq(0_i64)
          ensure
            tbl.release
          end
        end
      ensure
        FileUtils.rm_rf(tmp_dir)
      end
    end

    it "maintains 1-to-1 chunk alignment through compact_cold and multi-partition parallel scans with zero leaks" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_v3_schema
        # Small custom chunk_rows = 2_048 to test multi-chunk compaction & multi-partition scans rapidly
        vtx_opts = Querious::Vortex::WriterOptions.new(chunk_rows: 2_048)
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "compact_v4_spans",
          node_id: "compact-v4-1",
          time_column: "ts",
          bloom_columns: ["trace_id", "status_code"],
          sort_columns: ["ts"],
          cold_format: Querious::Tiered::ColdFormat::Vortex,
          vortex_options: vtx_opts,
          use_manifest: true,
          write_companion_index: true,
          write_fts_index: false,
        )

        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))

        begin
          # Flush 4 separate cold files of 2,000 rows each (8,000 rows total)
          4.times do |fi|
            b = make_v3_batch(schema, pool, fi * 2_000, 2_000)
            tbl.append(b, wal_seq: (fi + 1).to_u64)
            b.release
            tbl.flush_to_cold(pool).should eq(2_000_i64)
          end

          # Compact all 4 files into 1 multi-chunk cold Vortex file (8,000 rows / 2,048 = 4 chunks!)
          tbl.compact_cold(pool, min_files: 2, target_file_bytes: 64_i64 * 1024_i64 * 1024_i64).should be >= 1

          manifest = tbl.latest_manifest.not_nil!
          manifest.files.size.should eq(1)
          entry = manifest.files[0]

          cidx = tbl.load_companion_index(entry.path, cidx_path: entry.cidx_path).not_nil!
          meta = Querious::Vortex::Reader.read_metadata(tbl.cold_read_store, entry.path)
          meta.num_chunks.should eq(4)
          cidx.chunk_size.should eq(2_048)
          cidx.num_chunks.should eq(4)
          cidx.matches_chunk_layout?(meta.chunk_ranges).should be_true

          # Verify boundary rows in compacted file across all 4 chunks
          [0, 2_047, 2_048, 4_095, 4_096, 6_143, 6_144, 7_999].each do |row_idx|
            tid = sprintf("trace-%08x", row_idx)
            pred = Querious.col("trace_id").eq(Querious.lit(tid)).as(Querious::LogicalExpr)
            active = tbl.cold_vortex_active_chunks(entry, [pred]).not_nil!
            active.should contain(row_idx // 2_048)
            active.size.should be <= 2

            scan = tbl.scan([0, 1], [pred], nil).with_target_partitions(4)
            total_found = 0
            scan.partitions.times do |pi|
              batches = scan.execute(pi, ctx).collect_batches
              total_found += batches.sum(&.row_count)
              batches.each(&.release)
            end
            total_found.should eq(1)
          end

          # Also flush 2 more multi-chunk files (5,000 rows each = 3 chunks each) to test
          # multi-partition `cold_entries.size >= partitions` path in build_cold_shards / open_cold_entry_stream
          2.times do |fi|
            b = make_v3_batch(schema, pool, 10_000 + fi * 5_000, 5_000)
            tbl.append(b, wal_seq: (10 + fi).to_u64)
            b.release
            tbl.flush_to_cold(pool).should eq(5_000_i64)
          end

          # IN lookup hitting 1 row in each of the 3 cold files with target_partitions = 2 (files=3 >= partitions=2)
          # Raw scan prunes 7 of 10 chunks (decodes only 1856 + 2048 + 2048 = 5952 rows out of 18,000 total!);
          # FilterExec on top yields the exact 3 matching rows.
          tids = [sprintf("trace-%08x", 6_500), sprintf("trace-%08x", 12_500), sprintf("trace-%08x", 17_500)]
          in_pred = Querious::InListExpr.new(
            Querious.col("trace_id"),
            tids.map { |t| Querious.lit(t).as(Querious::LogicalExpr) },
            negated: false,
          ).as(Querious::LogicalExpr)
          scan_mp = tbl.scan([1], [in_pred], nil).with_target_partitions(2)
          scan_mp.partitions.should eq(2)
          scanned_mp = 0
          scan_mp.partitions.times do |pi|
            batches = scan_mp.execute(pi, ctx).collect_batches
            scanned_mp += batches.sum(&.row_count)
            batches.each(&.release)
          end
          scanned_mp.should eq(1_856 + 2_048 + 2_048)

          phys_in = Querious::PhysicalExprCompiler.compile(in_pred, scan_mp.schema)
          filter_mp = Querious::Physical::FilterExec.new(scan_mp, phys_in)
          found_mp = 0
          scan_mp.partitions.times do |pi|
            batches = filter_mp.execute(pi, ctx).collect_batches
            found_mp += batches.sum(&.row_count)
            batches.each(&.release)
          end
          found_mp.should eq(3)
        ensure
          tbl.release
        end
      end
    end
  end
end
