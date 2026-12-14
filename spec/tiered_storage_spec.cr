require "./spec_helper"
require "file_utils"

private def make_events_schema : Querious::Columnar::Schema
  Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
    Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("body", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
  ])
end

private def make_events_batch(
  schema : Querious::Columnar::Schema,
  pool : Querious::Columnar::MemoryPool,
  timestamps : Array(Int64),
  trace_ids : Array(String),
  services : Array(String),
  bodies : Array(String?),
  latencies : Array(Int64),
) : Querious::Columnar::RecordBatch
  Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(timestamps, pool: pool, data_type: schema[0].data_type),
    Querious::Columnar::Utf8ViewArray.from_values(trace_ids, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(services, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_nullable(bodies, pool: pool),
    Querious::Columnar::Int64Array.from_values(latencies, pool: pool),
  ] of Querious::Columnar::ColumnArray)
end

private def collect_string_col(batches : Array(Querious::Columnar::RecordBatch), col : String) : Array(String)
  out = [] of String
  batches.each do |b|
    arr = b[col].as(Querious::Columnar::Utf8ViewArray)
    b.row_count.times do |i|
      phys = b.selection ? b.selection.not_nil![i].to_i32 : i
      next if arr.null?(phys)
      out << String.new(arr.raw_bytes(phys))
    end
  end
  out
end

private def collect_int64_col(batches : Array(Querious::Columnar::RecordBatch), col : String) : Array(Int64)
  out = [] of Int64
  batches.each do |b|
    arr = b[col].as(Querious::Columnar::Int64Array)
    b.row_count.times do |i|
      phys = b.selection ? b.selection.not_nil![i].to_i32 : i
      next if arr.null?(phys)
      out << arr.raw_value(phys)
    end
  end
  out
end

describe Querious::Tiered do
  describe Querious::Tiered::CompanionIndex do
    it "prunes by Bloom equality, Trigram substring, and time range, and round-trips to binary" do
      with_checked_pool do |pool|
        schema = make_events_schema
        batch = make_events_batch(
          schema,
          pool,
          [1_000_i64, 2_000_i64, 3_000_i64],
          ["trace-aaa-111", "trace-bbb-222", "trace-ccc-333"],
          ["auth", "billing", "checkout"],
          ["Connection timeout on upstream gateway", nil, "Payment succeeded for invoice 42"],
          [120_i64, 45_i64, 18_i64],
        )

        begin
          cidx = Querious::Tiered::CompanionIndex.build(
            batch,
            bloom_cols: ["trace_id", "latency_ms"],
            trigram_cols: ["body"],
            time_col: "ts",
            file_size_bytes: 4096_i64,
          )

          # Direct Bloom checks
          cidx.bloom_might_contain?("trace_id", "trace-aaa-111").should be_true
          cidx.bloom_might_contain?("trace_id", "trace-ccc-333").should be_true
          cidx.bloom_might_contain?("trace_id", "trace-zzz-999").should be_false
          cidx.bloom_might_contain?("latency_ms", 120_i64).should be_true
          cidx.bloom_might_contain?("latency_ms", 999999_i64).should be_false
          # Unindexed column is conservatively true
          cidx.bloom_might_contain?("service", "nonexistent").should be_true

          # Direct Trigram checks (case-insensitive)
          cidx.trigram_might_contain?("body", "timeout").should be_true
          cidx.trigram_might_contain?("body", "GATEWAY").should be_true
          cidx.trigram_might_contain?("body", "invoice 42").should be_true
          cidx.trigram_might_contain?("body", "deadlock").should be_false
          cidx.trigram_might_contain?("body", "kubernetes").should be_false
          # Short (<3 chars) substring cannot form a trigram -> conservative true
          cidx.trigram_might_contain?("body", "zz").should be_true

          # Time bounds
          cidx.min_time_ns.should eq(1_000_i64)
          cidx.max_time_ns.should eq(3_000_i64)
          cidx.row_count.should eq(3_i64)
          cidx.file_size_bytes.should eq(4096_i64)

          # Binary serialization round-trip
          raw = cidx.to_bytes
          restored = Querious::Tiered::CompanionIndex.from_bytes(raw)
          restored.time_column.should eq("ts")
          restored.min_time_ns.should eq(1_000_i64)
          restored.max_time_ns.should eq(3_000_i64)
          restored.row_count.should eq(3_i64)
          restored.file_size_bytes.should eq(4096_i64)
          restored.bloom_might_contain?("trace_id", "trace-bbb-222").should be_true
          restored.bloom_might_contain?("trace_id", "trace-missing").should be_false
          restored.trigram_might_contain?("body", "upstream").should be_true
          restored.trigram_might_contain?("body", "segfault").should be_false

          # LogicalExpr filter pruning
          restored.matches_filters?([Querious.col("ts") >= 2_500_i64]).should be_true
          restored.matches_filters?([Querious.col("ts") > 3_000_i64]).should be_false
          restored.matches_filters?([Querious.col("ts") >= 3_001_i64]).should be_false
          restored.matches_filters?([Querious.col("ts") < 1_000_i64]).should be_false
          restored.matches_filters?([Querious.col("ts") <= 999_i64]).should be_false
          restored.matches_filters?([Querious.col("ts").eq(2_000_i64)]).should be_true
          restored.matches_filters?([Querious.col("ts").eq(5_000_i64)]).should be_false
          restored.matches_filters?([Querious.col("trace_id").eq("trace-aaa-111")]).should be_true
          restored.matches_filters?([Querious.col("trace_id").eq("trace-nope")]).should be_false
          # Flipped literal op column
          restored.matches_filters?([Querious.lit(5_000_i64) < Querious.col("ts")]).should be_false
        ensure
          batch.release
        end
      end
    end
  end

  describe Querious::Tiered::ObjectWal do
    it "appends, rotates segments, replays with CRC32 verification, handles torn tails, and truncates by watermark" do
      store = Querious::IOStore::MemoryObjectStore.new
      wal = Querious::Tiered::ObjectWal.new(store, node_id: "node-1", root: "cluster", max_segment_bytes: 90_i64)

      seqs = [] of UInt64
      5.times do |i|
        seqs << wal.append("events", "payload-#{i}".to_slice, timestamp_ns: (i + 1).to_i64 * 1000_i64)
      end

      seqs.should eq([1_u64, 2_u64, 3_u64, 4_u64, 5_u64])
      wal.segment_count.should be >= 2

      # Replay all entries
      replayed = [] of Querious::Tiered::WalEntry
      wal.replay { |e| replayed << e }
      replayed.map(&.seq).should eq([1_u64, 2_u64, 3_u64, 4_u64, 5_u64])
      replayed.map(&.tag).should eq(["events", "events", "events", "events", "events"])
      replayed.map { |e| String.new(e.payload) }.should eq(["payload-0", "payload-1", "payload-2", "payload-3", "payload-4"])

      # Replay after_seq
      tail = [] of UInt64
      wal.replay(after_seq: 3_u64) { |e| tail << e.seq }
      tail.should eq([4_u64, 5_u64])

      # Simulate torn tail appended to the final segment
      last_seg = wal.segment_paths.last
      orig_bytes = store.get(last_seg)
      corrupted = Bytes.new(orig_bytes.size + 12)
      orig_bytes.copy_to(corrupted)
      "TORN_TAIL!!!".to_slice.copy_to(corrupted[orig_bytes.size, 12])
      store.put(last_seg, corrupted)

      # Replay still recovers all 5 valid entries and stops cleanly at the torn tail
      recovered = [] of UInt64
      wal.replay { |e| recovered << e.seq }
      recovered.should eq([1_u64, 2_u64, 3_u64, 4_u64, 5_u64])

      # Reopen WAL on the same store: sequence continues monotonically at 6
      wal2 = Querious::Tiered::ObjectWal.new(store, node_id: "node-1", root: "cluster", max_segment_bytes: 90_i64)
      wal2.append("events", "payload-5".to_slice).should eq(6_u64)

      # Persist & load watermark
      wal2.load_watermark.should eq(0_u64)
      wal2.persist_watermark(3_u64)
      wal2.load_watermark.should eq(3_u64)

      # Truncate segments whose max_seq <= 3
      before_count = wal2.segment_count
      deleted = wal2.truncate_before(3_u64)
      deleted.should be >= 1
      wal2.segment_count.should eq(before_count - deleted)

      # Entries after watermark 3 are still intact
      remaining = [] of UInt64
      wal2.replay(after_seq: 3_u64) { |e| remaining << e.seq }
      remaining.should eq([4_u64, 5_u64, 6_u64])
    end

    it "stops cleanly on a corrupted CRC32 checksum inside a segment" do
      store = Querious::IOStore::MemoryObjectStore.new
      wal = Querious::Tiered::ObjectWal.new(store, node_id: "node-crc", max_segment_bytes: 10_000_i64)

      wal.append("logs", "entry-1".to_slice)
      wal.append("logs", "entry-2".to_slice)
      wal.append("logs", "entry-3".to_slice)

      # Flip a byte inside the final entry's payload to break its CRC32
      seg = wal.segment_paths.first
      raw = store.get(seg)
      tampered = Bytes.new(raw.size)
      raw.copy_to(tampered)
      tampered[tampered.size - 6] ^= 0xFF_u8
      store.put(seg, tampered)

      replayed = [] of UInt64
      wal.replay { |e| replayed << e.seq }
      replayed.should eq([1_u64, 2_u64])
    end
  end

  describe Querious::Tiered::BatchChain do
    it "guards against double-counting on mark_flushed, protects in-flight scans, and leaks zero memory" do
      with_checked_pool do |pool|
        schema = make_events_schema
        chain = Querious::Tiered::BatchChain.new(schema)

        b1 = make_events_batch(schema, pool, [10_i64, 20_i64], ["t1", "t2"], ["s1", "s1"], ["m1", "m2"], [1_i64, 2_i64])
        b2 = make_events_batch(schema, pool, [30_i64], ["t3"], ["s2"], ["m3"], [3_i64])

        chain.append(b1, wal_seq: 10_u64)
        chain.append(b2, wal_seq: 20_u64)
        # Caller releases its handles immediately; BatchChain retains its own copies
        b1.release
        b2.release

        chain.batch_count.should eq(2)
        chain.row_count.should eq(3_i64)
        chain.max_ingested_seq.should eq(20_u64)
        chain.durable_watermark.should eq(0_u64)

        # Open an in-flight scan stream BEFORE mark_flushed + evict_flushed
        ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
        exec = chain.scan(nil, [] of Querious::LogicalExpr, nil)
        in_flight = exec.execute(0, ctx)

        # Mark first node flushed BEFORE eviction -> new scans immediately skip it!
        first_node = [chain.unflushed_nodes[0]]
        chain.mark_flushed(first_node)
        chain.durable_watermark.should eq(10_u64)
        chain.batch_count.should eq(1)
        chain.row_count.should eq(1_i64)

        # Concurrent scan sees only unflushed b2 (zero double-count with cold!)
        after_mark = chain.scan(nil, [] of Querious::LogicalExpr, nil).execute(0, ctx).collect_batches
        collect_string_col(after_mark, "trace_id").should eq(["t3"])
        after_mark.each(&.release)

        # Evict flushed node while in_flight stream is still open
        chain.evict_flushed.should eq(1)

        # In-flight stream still safely yields all 3 rows from its retained snapshot!
        in_flight_batches = in_flight.collect_batches
        collect_string_col(in_flight_batches, "trace_id").should eq(["t1", "t2", "t3"])
        in_flight_batches.each(&.release)

        # Early LIMIT close also leaks zero memory
        limited = chain.scan([1], [] of Querious::LogicalExpr, 1_i64).execute(0, ctx).collect_batches
        collect_string_col(limited, "trace_id").should eq(["t3"])
        limited.each(&.release)

        chain.release_all
      end
    end
  end

  describe Querious::Tiered::TieredTable do
    it "queries HotOnly, ColdOnly, and All via SQL across write-then-evict flushes with zero leaks" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        wal = Querious::Tiered::ObjectWal.new(store, node_id: "node-a")
        schema = make_events_schema
        config = Querious::Tiered::TieredConfig.new(
          table_name: "events",
          node_id: "node-a",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
        )

        tbl = Querious::Tiered::TieredTable.new(schema, store, config, wal: wal)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        Querious::Search.register_all(session)
        session.register_table("events", tbl)
        session.register_table("events_hot", tbl.scoped(Querious::Tiered::QueryScope::HotOnly))
        session.register_table("events_cold", tbl.scoped(Querious::Tiered::QueryScope::ColdOnly))

        begin
          # Ingest batch 1 into hot tier
          b1 = make_events_batch(
            schema,
            pool,
            [1_000_i64, 2_000_i64],
            ["trace-hot-1", "trace-hot-2"],
            ["auth", "auth"],
            ["login succeeded", "connection timeout on redis"],
            [10_i64, 250_i64],
          )
          seq1 = wal.append("events", "b1".to_slice)
          tbl.append(b1, wal_seq: seq1)
          b1.release

          # Before flush: All == HotOnly == 2 rows, ColdOnly == 0 rows
          out_all = session.collect(session.sql("SELECT ts, trace_id FROM events ORDER BY ts"))
          collect_string_col(out_all, "trace_id").should eq(["trace-hot-1", "trace-hot-2"])
          out_all.each(&.release)

          out_cold = session.collect(session.sql("SELECT trace_id FROM events_cold"))
          collect_string_col(out_cold, "trace_id").should be_empty
          out_cold.each(&.release)

          # Flush batch 1 to cold (write-then-evict)
          tbl.flush_to_cold(pool).should eq(2_i64)
          tbl.stats.hot_rows.should eq(0_i64)
          tbl.stats.hot_batches.should eq(0)
          tbl.stats.cold_files.should eq(1)
          tbl.stats.cold_bytes.should be > 0_i64
          tbl.stats.wal_segments.should eq(1)
          tbl.stats.durable_watermark.should eq(seq1)

          # Ingest batch 2 into hot tier (now we have BOTH cold AND hot data!)
          b2 = make_events_batch(
            schema,
            pool,
            [5_000_i64, 6_000_i64],
            ["trace-live-3", "trace-live-4"],
            ["billing", "checkout"],
            ["invoice finalized", "card declined due to timeout"],
            [30_i64, 90_i64],
          )
          seq2 = wal.append("events", "b2".to_slice)
          tbl.append(b2, wal_seq: seq2)
          b2.release

          # HotOnly -> only batch 2
          r_hot = session.collect(session.sql("SELECT ts, trace_id FROM events_hot ORDER BY ts"))
          collect_string_col(r_hot, "trace_id").should eq(["trace-live-3", "trace-live-4"])
          r_hot.each(&.release)

          # ColdOnly -> only batch 1
          r_cold = session.collect(session.sql("SELECT ts, trace_id FROM events_cold ORDER BY ts"))
          collect_string_col(r_cold, "trace_id").should eq(["trace-hot-1", "trace-hot-2"])
          r_cold.each(&.release)

          # All -> union of Hot + Cold with ZERO double-counting (4 rows total)
          r_all = session.collect(session.sql("SELECT ts, trace_id, latency_ms FROM events ORDER BY ts"))
          collect_string_col(r_all, "trace_id").should eq(["trace-hot-1", "trace-hot-2", "trace-live-3", "trace-live-4"])
          collect_int64_col(r_all, "latency_ms").should eq([10_i64, 250_i64, 30_i64, 90_i64])
          r_all.each(&.release)

          # Flush batch 2 so we have 2 cold files and test CompanionIndex pruning via SQL!
          tbl.flush_to_cold(pool).should eq(2_i64)
          tbl.stats.cold_files.should eq(2)

          # Bloom filter equality pushdown prunes 1 of 2 cold files
          q_bloom = session.sql("SELECT trace_id FROM events WHERE trace_id = 'trace-live-4'")
          phys_bloom = session.create_physical_plan(q_bloom)
          phys_bloom.explain.should contain("cold_files=1/2 pruned=1")
          r_bloom = session.collect(q_bloom)
          collect_string_col(r_bloom, "trace_id").should eq(["trace-live-4"])
          r_bloom.each(&.release)

          # Time range pushdown prunes 1 of 2 cold files
          q_time = session.sql("SELECT trace_id FROM events WHERE ts >= 5000")
          phys_time = session.create_physical_plan(q_time)
          phys_time.explain.should contain("cold_files=1/2 pruned=1")
          r_time = session.collect(q_time)
          collect_string_col(r_time, "trace_id").should eq(["trace-live-3", "trace-live-4"])
          r_time.each(&.release)

          # Trigram index pushdown via fts_match prunes 1 of 2 cold files
          q_fts = session.sql("SELECT trace_id FROM events WHERE fts_match(body, 'redis')")
          phys_fts = session.create_physical_plan(q_fts)
          phys_fts.explain.should contain("cold_files=1/2 pruned=1")
          r_fts = session.collect(q_fts)
          collect_string_col(r_fts, "trace_id").should eq(["trace-hot-2"])
          r_fts.each(&.release)
        ensure
          tbl.release
        end
      end
    end

    it "supports multi-node shared cold union reads across per-node prefixes with QueryScope routing" do
      with_checked_pool do |pool|
        shared_store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema

        cfg_a = Querious::Tiered::TieredConfig.new(
          table_name: "spans",
          node_id: "node-a",
          cold_root: "prod",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
        )
        cfg_b = Querious::Tiered::TieredConfig.new(
          table_name: "spans",
          node_id: "node-b",
          cold_root: "prod",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
        )

        node_a = Querious::Tiered::TieredTable.new(schema, shared_store, cfg_a)
        node_b = Querious::Tiered::TieredTable.new(schema, shared_store, cfg_b)

        begin
          # Node A ingests and flushes under prod/node-a/cold/spans/...
          ba = make_events_batch(
            schema,
            pool,
            [100_i64, 200_i64],
            ["trace-a1", "trace-a2"],
            ["api", "api"],
            ["handled by node-a", "completed on node-a"],
            [12_i64, 15_i64],
          )
          node_a.append(ba)
          ba.release
          node_a.flush_to_cold(pool).should eq(2_i64)

          node_a_files = node_a.discover_cold_files
          node_a_files.size.should eq(1)
          node_a_files[0].should start_with("prod/node-a/cold/spans/part-")

          # Node B ingests local hot data (NOT flushed yet)
          bb = make_events_batch(
            schema,
            pool,
            [300_i64, 400_i64],
            ["trace-b1", "trace-b2"],
            ["worker", "worker"],
            ["running on node-b", "queued on node-b"],
            [22_i64, 25_i64],
          )
          node_b.append(bb)
          bb.release

          # Node B registers All, ColdOnly, HotOnly on its Session
          session_b = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session_b.register_table("spans_all", node_b.scoped(Querious::Tiered::QueryScope::All))
          session_b.register_table("spans_cold", node_b.scoped(Querious::Tiered::QueryScope::ColdOnly))
          session_b.register_table("spans_hot", node_b.scoped(Querious::Tiered::QueryScope::HotOnly))

          # All on Node B reads BOTH Node A's flushed cold AND Node B's local hot!
          r_all = session_b.collect(session_b.sql("SELECT ts, trace_id FROM spans_all ORDER BY ts"))
          collect_string_col(r_all, "trace_id").should eq(["trace-a1", "trace-a2", "trace-b1", "trace-b2"])
          r_all.each(&.release)

          # ColdOnly on Node B reads ONLY Node A's flushed cold!
          r_cold = session_b.collect(session_b.sql("SELECT ts, trace_id FROM spans_cold ORDER BY ts"))
          collect_string_col(r_cold, "trace_id").should eq(["trace-a1", "trace-a2"])
          r_cold.each(&.release)

          # HotOnly on Node B reads ONLY Node B's local hot!
          r_hot = session_b.collect(session_b.sql("SELECT ts, trace_id FROM spans_hot ORDER BY ts"))
          collect_string_col(r_hot, "trace_id").should eq(["trace-b1", "trace-b2"])
          r_hot.each(&.release)
        ensure
          node_a.release
          node_b.release
        end
      end
    end

    it "compacts 3 small cold Parquet files into 1 file with identical SQL results and cleans up old sidecars" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema
        config = Querious::Tiered::TieredConfig.new(
          table_name: "logs",
          node_id: "node-1",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, config)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("logs", tbl)

        begin
          3.times do |i|
            base_ts = (i + 1).to_i64 * 1_000_i64
            b = make_events_batch(
              schema,
              pool,
              [base_ts, base_ts + 100_i64],
              ["tr-#{i}-0", "tr-#{i}-1"],
              ["svc-#{i}", "svc-#{i}"],
              ["msg alpha #{i}", "msg beta #{i}"],
              [(i + 1).to_i64 * 10_i64, (i + 1).to_i64 * 20_i64],
            )
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool).should eq(2_i64)
          end

          tbl.discover_cold_files.size.should eq(3)
          store.list("").size.should eq(6) # 3 .parquet + 3 .cidx

          before_res = session.collect(session.sql("SELECT ts, trace_id, latency_ms FROM logs ORDER BY ts"))
          before_ids = collect_string_col(before_res, "trace_id")
          before_lat = collect_int64_col(before_res, "latency_ms")
          before_res.each(&.release)

          compacted = tbl.compact_cold(pool, min_files: 2)
          compacted.should eq(3)
          tbl.discover_cold_files.size.should eq(1)
          store.list("").size.should eq(2) # 1 compacted .parquet + 1 rebuilt .cidx

          # Verify rebuilt CompanionIndex spans all 6 rows
          cidx = tbl.load_companion_index(tbl.discover_cold_files[0]).not_nil!
          cidx.row_count.should eq(6_i64)
          cidx.min_time_ns.should eq(1_000_i64)
          cidx.max_time_ns.should eq(3_100_i64)
          cidx.bloom_might_contain?("trace_id", "tr-0-0").should be_true
          cidx.bloom_might_contain?("trace_id", "tr-2-1").should be_true
          cidx.trigram_might_contain?("body", "beta 2").should be_true

          after_res = session.collect(session.sql("SELECT ts, trace_id, latency_ms FROM logs ORDER BY ts"))
          collect_string_col(after_res, "trace_id").should eq(before_ids)
          collect_int64_col(after_res, "latency_ms").should eq(before_lat)
          after_res.each(&.release)
        ensure
          tbl.release
        end
      end
    end

    it "deletes expired cold files and their .cidx sidecars during run_retention while preserving fresh files" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema
        config = Querious::Tiered::TieredConfig.new(
          table_name: "metrics",
          node_id: "node-1",
          time_column: "ts",
          bloom_columns: ["trace_id"],
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, config)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("metrics", tbl)

        begin
          # Old file: timestamps [100, 200]
          b_old = make_events_batch(schema, pool, [100_i64, 200_i64], ["old-1", "old-2"], ["s", "s"], ["old", "old"], [1_i64, 2_i64])
          tbl.append(b_old)
          b_old.release
          tbl.flush_to_cold(pool)

          # Medium file: timestamps [500, 600]
          b_mid = make_events_batch(schema, pool, [500_i64, 600_i64], ["mid-1", "mid-2"], ["s", "s"], ["mid", "mid"], [3_i64, 4_i64])
          tbl.append(b_mid)
          b_mid.release
          tbl.flush_to_cold(pool)

          # Fresh file: timestamps [2000, 2500]
          b_new = make_events_batch(schema, pool, [2_000_i64, 2_500_i64], ["new-1", "new-2"], ["s", "s"], ["new", "new"], [5_i64, 6_i64])
          tbl.append(b_new)
          b_new.release
          tbl.flush_to_cold(pool)

          tbl.discover_cold_files.size.should eq(3)
          store.list("").size.should eq(6)

          # Expire everything with max_time_ns < 1000 (removes old and mid, keeps new)
          deleted = tbl.run_retention(cutoff_ns: 1_000_i64)
          deleted.should eq(2)
          tbl.discover_cold_files.size.should eq(1)
          # Both .parquet and .cidx of expired files were deleted!
          store.list("").size.should eq(2)

          res = session.collect(session.sql("SELECT ts, trace_id FROM metrics ORDER BY ts"))
          collect_string_col(res, "trace_id").should eq(["new-1", "new-2"])
          res.each(&.release)
        ensure
          tbl.release
        end
      end
    end

    it "works identically on LocalObjectStore for both ObjectWal and TieredTable" do
      tmp_dir = File.join(Dir.tempdir, "querious_tiered_test_#{Process.pid}_#{Random.rand(1_000_000)}")
      Dir.mkdir_p(tmp_dir)
      begin
        with_checked_pool do |pool|
          store = Querious::IOStore::LocalObjectStore.new(tmp_dir)
          wal = Querious::Tiered::ObjectWal.new(store, node_id: "disk-node", max_segment_bytes: 128_i64)
          schema = make_events_schema
          config = Querious::Tiered::TieredConfig.new(
            table_name: "disk_events",
            node_id: "disk-node",
            time_column: "ts",
            bloom_columns: ["trace_id"],
            trigram_columns: ["body"],
          )
          tbl = Querious::Tiered::TieredTable.new(schema, store, config, wal: wal)
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session.register_table("disk_events", tbl)

          begin
            seq = wal.append("disk_events", "hello-disk".to_slice)
            b = make_events_batch(schema, pool, [10_000_i64], ["disk-trace-1"], ["edge"], ["persisted to local filesystem"], [7_i64])
            tbl.append(b, wal_seq: seq)
            b.release

            tbl.flush_to_cold(pool).should eq(1_i64)
            tbl.discover_cold_files.size.should eq(1)

            replayed = [] of String
            wal.replay { |e| replayed << String.new(e.payload) }
            replayed.should eq(["hello-disk"])

            res = session.collect(session.sql("SELECT trace_id FROM disk_events WHERE trace_id = 'disk-trace-1'"))
            collect_string_col(res, "trace_id").should eq(["disk-trace-1"])
            res.each(&.release)
          ensure
            tbl.release
          end
        end
      ensure
        FileUtils.rm_rf(tmp_dir) if Dir.exists?(tmp_dir)
      end
    end

    it "skips >90% of irrelevant cold files with Trigram CompanionIndex and handles SQL LIMIT with zero leaks" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema
        config = Querious::Tiered::TieredConfig.new(
          table_name: "app_logs",
          node_id: "node-1",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, config)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        Querious::Search.register_all(session)
        session.register_table("app_logs", tbl)

        begin
          # Flush 20 cold files; only file #13 contains the needle "deadlock"
          20.times do |i|
            msg = i == 13 ? "fatal database deadlock detected on shard 7" : "routine healthcheck ok worker #{i}"
            b = make_events_batch(
              schema,
              pool,
              [(i + 1).to_i64 * 100_i64],
              ["tr-#{i}"],
              ["svc"],
              [msg],
              [5_i64],
            )
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool)
          end

          q = session.sql("SELECT trace_id FROM app_logs WHERE fts_match(body, 'deadlock')")
          phys = session.create_physical_plan(q)
          phys.explain.should contain("cold_files=1/20 pruned=19")

          res = session.collect(q)
          collect_string_col(res, "trace_id").should eq(["tr-13"])
          res.each(&.release)

          # Also add a hot batch and test early SQL LIMIT across hot + cold with zero leaks
          b_hot = make_events_batch(
            schema,
            pool,
            [9_999_i64, 10_000_i64],
            ["tr-hot-a", "tr-hot-b"],
            ["svc", "svc"],
            ["live a", "live b"],
            [1_i64, 2_i64],
          )
          tbl.append(b_hot)
          b_hot.release

          lim = session.collect(session.sql("SELECT trace_id FROM app_logs LIMIT 3"))
          collect_string_col(lim, "trace_id").size.should eq(3)
          lim.each(&.release)
        ensure
          tbl.release
        end
      end
    end

    it "executes run_maintenance (auto-flush, compaction, and retention) returning MaintenanceStats" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema
        config = Querious::Tiered::TieredConfig.new(
          table_name: "audit",
          node_id: "node-m",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          hot_max_rows: 2_i64,
          retention_ns: 1_000_i64,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, config)

        begin
          # Two expired cold files
          [100_i64, 200_i64].each_with_index do |t, idx|
            b = make_events_batch(schema, pool, [t], ["exp-#{idx}"], ["s"], ["old"], [1_i64])
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool)
          end

          # Fresh hot batch exceeding hot_max_rows (2)
          b_fresh = make_events_batch(
            schema,
            pool,
            [5_000_i64, 5_100_i64],
            ["fresh-1", "fresh-2"],
            ["s", "s"],
            ["fresh", "fresh"],
            [2_i64, 3_i64],
          )
          tbl.append(b_fresh)
          b_fresh.release

          mstats = tbl.run_maintenance(pool, now_ns: 5_500_i64, min_compact_files: 10)
          mstats.flushed_batches.should eq(1)
          mstats.flushed_rows.should eq(2_i64)
          mstats.compacted_files.should eq(0)
          mstats.deleted_expired_files.should eq(2)
          tbl.discover_cold_files.size.should eq(1)
        ensure
          tbl.release
        end
      end
    end
  end
end
