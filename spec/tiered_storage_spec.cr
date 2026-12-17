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
          data_and_sidecars = store.list("").reject(&.includes?("/_manifest/"))
          data_and_sidecars.size.should eq(9) # 3 .parquet + 3 .cidx + 3 .fts

          before_res = session.collect(session.sql("SELECT ts, trace_id, latency_ms FROM logs ORDER BY ts"))
          before_ids = collect_string_col(before_res, "trace_id")
          before_lat = collect_int64_col(before_res, "latency_ms")
          before_res.each(&.release)

          compacted = tbl.compact_cold(pool, min_files: 2, grace_period: 0.seconds)
          compacted.should eq(3)
          tbl.discover_cold_files.size.should eq(1)
          after_sidecars = store.list("").reject(&.includes?("/_manifest/"))
          after_sidecars.size.should eq(3) # 1 compacted .parquet + 1 rebuilt .cidx + 1 rebuilt .fts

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
          store.list("").reject(&.includes?("/_manifest/")).size.should eq(6)

          # Expire everything with max_time_ns < 1000 (removes old and mid, keeps new)
          deleted = tbl.run_retention(cutoff_ns: 1_000_i64)
          deleted.should eq(2)
          tbl.discover_cold_files.size.should eq(1)
          # Both .parquet and .cidx of expired files were deleted!
          store.list("").reject(&.includes?("/_manifest/")).size.should eq(2)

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

  describe "Production DBaaS Upgrades (Manifest CAS, Group-Commit WAL, Compaction, Multi-Tenancy, GDPR, LRU)" do
    it "commits TableManifest via atomic CAS with retry, eliminates ListObjectsV2 on scans, and exposes CBO TableStatistics" do
      with_checked_pool do |pool|
        base_store = Querious::IOStore::MemoryObjectStore.new
        counting_store = ListCountingObjectStore.new(base_store)
        schema = make_events_schema

        cfg_a = Querious::Tiered::TieredConfig.new(
          table_name: "otel_spans",
          node_id: "node-a",
          cold_root: "cluster",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
        )
        cfg_b = Querious::Tiered::TieredConfig.new(
          table_name: "otel_spans",
          node_id: "node-b",
          cold_root: "cluster",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
        )

        tbl_a = Querious::Tiered::TieredTable.new(schema, counting_store, cfg_a)
        tbl_b = Querious::Tiered::TieredTable.new(schema, counting_store, cfg_b)

        begin
          # Concurrent flushes from two nodes exercising atomic put_if_absent CAS
          ba = make_events_batch(schema, pool, [1_000_i64, 2_000_i64], ["t-a1", "t-a2"], ["api", "api"], ["hello alpha", "hello beta"], [10_i64, 20_i64])
          bb = make_events_batch(schema, pool, [3_000_i64, 4_000_i64], ["t-b1", "t-b2"], ["web", "web"], ["hello gamma", "hello delta"], [30_i64, 40_i64])
          tbl_a.append(ba, wal_seq: 10_u64)
          tbl_b.append(bb, wal_seq: 20_u64)
          ba.release
          bb.release

          tbl_a.flush_to_cold(pool).should eq(2_i64)
          tbl_b.flush_to_cold(pool).should eq(2_i64)

          snap = tbl_a.latest_manifest.not_nil!
          snap.snapshot_id.should eq(2_u64)
          snap.files.size.should eq(2)
          snap.wal_watermarks["node-a"].should eq(10_u64)
          snap.wal_watermarks["node-b"].should eq(20_u64)
          base_store.exists?(tbl_a.manifest_store.version_path(1_u64)).should be_true
          base_store.exists?(tbl_a.manifest_store.version_path(2_u64)).should be_true
          base_store.exists?(tbl_a.manifest_store.latest_path).should be_true

          # Simulate crash where latest.json is stale (still at v1) while v2 was committed via put_if_absent
          v1_bytes = base_store.get(tbl_a.manifest_store.version_path(1_u64))
          base_store.put(tbl_a.manifest_store.latest_path, v1_bytes)
          recovered = tbl_a.latest_manifest.not_nil!
          recovered.snapshot_id.should eq(2_u64)
          recovered.files.size.should eq(2)

          # Verify ZERO ObjectStore#list calls during SQL scan!
          counting_store.reset_list_count
          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          session.register_table("otel_spans", tbl_a)
          out = session.collect(session.sql("SELECT COUNT(*) AS cnt, MAX(latency_ms) AS mx FROM otel_spans"))
          begin
            out[0]["cnt"].as(Querious::Columnar::Int64Array).raw_value(0).should eq(4_i64)
            out[0]["mx"].as(Querious::Columnar::Int64Array).raw_value(0).should eq(40_i64)
          ensure
            out.each(&.release)
          end
          counting_store.list_calls.should eq(0)

          # Verify TableProvider#statistics directly from manifest aggregates (for CBO!)
          tstats = tbl_a.statistics.not_nil!
          tstats.row_count.should eq(4_i64)
          tstats.total_byte_size.not_nil!.should be > 0_i64
          lat_stats = tstats.column("latency_ms").not_nil!
          lat_stats.min_value.not_nil!.value.should eq(10_i64)
          lat_stats.max_value.not_nil!.value.should eq(40_i64)
          lat_stats.null_count.should eq(0_i64)
        ensure
          tbl_a.release
          tbl_b.release
        end
      end
    end

    it "uses O(N) group-commit micro-segments in ObjectWal with CRC32 on SequinsBincode, legacy v1 compat, and corrupt counters" do
      store = Querious::IOStore::MemoryObjectStore.new
      wal = Querious::Tiered::ObjectWal.new(
        store,
        node_id: "node-gc",
        format: Querious::Tiered::WalFormat::SequinsBincode,
        group_commit_bytes: 512_i64,
        bincode_checksum: true,
      )

      # Append 50 entries of 64 bytes each (~4.6 KiB raw); group-commit must write O(N) bytes, NOT O(N^2)!
      payload = Bytes.new(64, 0x42_u8)
      50.times { |i| wal.append("logs", payload, timestamp_ns: (i + 1).to_i64 * 100_i64) }
      wal.sync

      # With O(N^2) rewrites, 50 appends of ~100B would write ~125 KiB; micro-segments write ~5 KiB!
      wal.bytes_written_total.should be < 10_000_i64
      wal.segment_writes_count.should be <= 12_i64

      replayed = [] of Querious::Tiered::WalEntry
      wal.replay { |e| replayed << e }
      replayed.size.should eq(50)
      wal.corrupt_entries_count.should eq(0_i64)

      # Corrupt a byte inside the last SequinsBincode segment -> CRC32 catches it and increments corrupt_entries_count!
      last_seg = wal.segment_paths.last
      raw = store.get(last_seg)
      tampered = Bytes.new(raw.size)
      raw.copy_to(tampered)
      tampered[tampered.size - 10] ^= 0xFF_u8
      store.put(last_seg, tampered)

      after_tamper = [] of Querious::Tiered::WalEntry
      wal.replay { |e| after_tamper << e }
      after_tamper.size.should be < 50
      wal.corrupt_entries_count.should be >= 1_i64

      # Verify backward compatibility reading legacy v1 unchecksummed SequinsBincode entries
      v1_store = Querious::IOStore::MemoryObjectStore.new
      v1_wal = Querious::Tiered::ObjectWal.new(
        v1_store,
        node_id: "legacy",
        format: Querious::Tiered::WalFormat::SequinsBincode,
        bincode_checksum: false,
      )
      v1_wal.append("traces", "legacy-v1-payload".to_slice, timestamp_ns: 999_i64)
      v1_wal.sync

      v2_reader = Querious::Tiered::ObjectWal.new(
        v1_store,
        node_id: "legacy",
        format: Querious::Tiered::WalFormat::SequinsBincode,
        bincode_checksum: true,
      )
      v1_replayed = [] of Querious::Tiered::WalEntry
      v2_reader.replay { |e| v1_replayed << e }
      v1_replayed.size.should eq(1)
      String.new(v1_replayed[0].payload).should eq("legacy-v1-payload")
      v2_reader.corrupt_entries_count.should eq(0_i64)
    end

    it "emits .cidx and persisted InvertedIndexSegment (.fts) by default for Hive Vortex layout and scales Trigram adaptively" do
      Querious::Tiered::TrigramIndex.for_rows(500).bits.size.should eq(8_192)
      Querious::Tiered::TrigramIndex.for_rows(5_000).bits.size.should eq(32_768)
      Querious::Tiered::TrigramIndex.for_rows(30_000).bits.size.should eq(65_536)
      Querious::Tiered::TrigramIndex.for_rows(100_000).bits.size.should eq(131_072)

      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "hive_logs",
          node_id: "node-h",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
          cold_format: Querious::Tiered::ColdFormat::Vortex,
          cold_layout: Querious::Tiered::ColdLayout::HivePartitioned,
          hive_prefix: "logs",
        )
        cfg.write_companion_index?.should be_true
        cfg.write_fts_index?.should be_true

        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        begin
          ts = Time.utc(2026, 12, 15, 14, 0, 0).to_unix_ns.to_i64
          b = make_events_batch(schema, pool, [ts], ["tr-hive-1"], ["edge"], ["fatal deadlock in transaction manager"], [99_i64])
          tbl.append(b)
          b.release
          tbl.flush_to_cold(pool).should eq(1_i64)

          cold_path = tbl.discover_cold_files.first
          cold_path.should start_with("logs/year=2026/month=12/day=15/")
          cold_path.should end_with(".vortex")
          store.exists?(Querious::Tiered::TieredTable.cidx_path_for(cold_path)).should be_true
          store.exists?(Querious::Tiered::TieredTable.fts_path_for(cold_path)).should be_true

          fts_seg = tbl.load_fts_segment(cold_path).not_nil!
          fts_seg.might_match_query?("deadlock transaction", match_all: true).should be_true
          fts_seg.might_match_query?("deadlock kubernetes", match_all: true).should be_false
        ensure
          tbl.release
        end
      end
    end

    it "compacts per time bucket, validates fencing tokens, and retains superseded files during grace period" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema
        hour_ns = 3_600_000_000_000_i64

        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "bucketed",
          node_id: "node-1",
          time_column: "ts",
          compaction_bucket_ns: hour_ns,
          compaction_grace_period: 30.seconds,
          fencing_token: 5_u64,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)

        begin
          # Bucket 0 (hour 1): 2 small files
          2.times do |i|
            b = make_events_batch(schema, pool, [hour_ns + i.to_i64 * 1000_i64], ["h1-#{i}"], ["s"], ["m"], [1_i64])
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool)
          end
          # Bucket 1 (hour 2): 2 small files
          2.times do |i|
            b = make_events_batch(schema, pool, [2_i64 * hour_ns + i.to_i64 * 1000_i64], ["h2-#{i}"], ["s"], ["m"], [2_i64])
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool)
          end

          tbl.discover_cold_files.size.should eq(4)
          old_files = tbl.discover_cold_files.dup

          # Stale fencing token (4 < 5) MUST fail cleanly without mutating manifest!
          expect_raises(Querious::IOStore::PreconditionFailedError) do
            tbl.compact_cold(pool, min_files: 2, fencing_token: 4_u64)
          end
          tbl.discover_cold_files.size.should eq(4)

          # Valid fencing token compacts each hourly bucket independently -> 2 compacted files!
          t0 = 10_000_000_000_000_i64
          compacted = tbl.compact_cold(pool, min_files: 2, fencing_token: 5_u64, now_ns: t0)
          compacted.should eq(4)
          tbl.discover_cold_files.size.should eq(2)

          # Grace period: old files STILL exist in ObjectStore so concurrent readers don't fail!
          old_files.each { |f| store.exists?(f).should be_true }
          tbl.gc_pending_deletes(now_ns: t0 + 10_000_000_000_i64).should eq(0)
          old_files.each { |f| store.exists?(f).should be_true }

          # After grace period expires (30s): gc_pending_deletes physically removes superseded objects!
          deleted_objs = tbl.gc_pending_deletes(now_ns: t0 + 31_000_000_000_i64)
          deleted_objs.should be >= 4
          old_files.each { |f| store.exists?(f).should be_false }
        ensure
          tbl.release
        end
      end
    end

    it "supports multi-tenancy isolation, per-tenant retention, GDPR row/predicate deletes, tenant deletion, and bounded LRU caches" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_events_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "mt_events",
          node_id: "node-1",
          cold_root: "cloud",
          time_column: "ts",
          bloom_columns: ["trace_id"],
          trigram_columns: ["body"],
          multi_tenant: true,
          tenant_id: "tenant-a",
          max_cache_entries: 2,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("events_a", tbl.for_tenant("tenant-a"))
        session.register_table("events_b", tbl.for_tenant("tenant-b"))

        begin
          # Flush 2 files for tenant-a (old & fresh) and 2 files for tenant-b (old & fresh)
          [
            {"tenant-a", 100_i64, ["a-old-1", "a-old-2"], ["drop-me", "keep-me"]},
            {"tenant-a", 5000_i64, ["a-new-1", "a-new-2"], ["pii-user-42", "ok-row"]},
            {"tenant-b", 100_i64, ["b-old-1", "b-old-2"], ["b-msg-1", "b-msg-2"]},
            {"tenant-b", 5000_i64, ["b-new-1", "b-new-2"], ["b-msg-3", "b-msg-4"]},
          ].each do |tid, ts, traces, bodies|
            b = make_events_batch(schema, pool, [ts, ts + 10_i64], traces, ["svc", "svc"], bodies.map(&.as(String?)), [1_i64, 2_i64])
            tbl.append(b)
            b.release
            tbl.flush_to_cold(pool, tenant_id: tid).should eq(2_i64)
          end

          # Verify physical tenant prefixes
          a_files = tbl.discover_cold_files(tenant_id: "tenant-a")
          b_files = tbl.discover_cold_files(tenant_id: "tenant-b")
          a_files.size.should eq(2)
          b_files.size.should eq(2)
          a_files.all?(&.starts_with?("cloud/tenants/tenant-a/")).should be_true
          b_files.all?(&.starts_with?("cloud/tenants/tenant-b/")).should be_true

          # Verify bounded LRU cache never exceeds max_cache_entries (2) even after loading 4 files
          (a_files + b_files).each { |f| tbl.load_companion_index(f) }
          tbl.cidx_cache_size.should be <= 2

          # GDPR row-level delete via delete_rows (deletes row 0 "a-old-1" from first file)
          tbl.delete_rows(a_files[0], [0_i64]).should eq(1)

          # Also add a hot batch containing a PII row and verify delete_where_predicate deletes across BOTH hot + cold!
          b_hot = make_events_batch(schema, pool, [9000_i64, 9010_i64], ["a-hot-pii", "a-hot-ok"], ["svc", "svc"], ["pii-user-42", "hot-keep"], [1_i64, 2_i64])
          tbl.append(b_hot)
          b_hot.release

          # GDPR predicate delete via delete_where_predicate (deletes "a-hot-pii" from hot AND "a-new-1" from cold!)
          tbl.delete_where_predicate(pool, Querious.col("body").eq("pii-user-42"), tenant_id: "tenant-a").should eq(2_i64)

          # SQL query for tenant-a sees ONLY surviving 3 rows ("a-hot-ok", "a-new-2", "a-old-2")!
          res_a = session.collect(session.sql("SELECT trace_id FROM events_a ORDER BY trace_id"))
          collect_string_col(res_a, "trace_id").should eq(["a-hot-ok", "a-new-2", "a-old-2"])
          res_a.each(&.release)

          # Flush hot batch so tenant-a cold files don't interfere with retention count below
          tbl.hot.release_all

          # Tenant-b is completely unaffected (still has all 4 rows)!
          res_b = session.collect(session.sql("SELECT trace_id FROM events_b ORDER BY trace_id"))
          collect_string_col(res_b, "trace_id").should eq(["b-new-1", "b-new-2", "b-old-1", "b-old-2"])
          res_b.each(&.release)

          # Per-tenant retention: expire ts < 1000 ONLY for tenant-a (keeps tenant-b's old file!)
          tbl.run_retention(1_000_i64, tenant_id: "tenant-a").should eq(1)
          tbl.discover_cold_files(tenant_id: "tenant-a").size.should eq(1)
          tbl.discover_cold_files(tenant_id: "tenant-b").size.should eq(2)

          # GDPR delete_tenant("tenant-b"): removes all tenant-b files atomically via delete_many
          tbl.delete_tenant("tenant-b").should eq(2)
          tbl.discover_cold_files(tenant_id: "tenant-b").should be_empty
          b_files.each { |f| store.exists?(f).should be_false }
          tbl.discover_cold_files(tenant_id: "tenant-a").size.should eq(1)
        ensure
          tbl.release
        end
      end
    end
  end
end

private class ListCountingObjectStore
  include Querious::IOStore::ObjectStore

  getter list_calls = 0

  def initialize(@inner : Querious::IOStore::MemoryObjectStore)
  end

  def reset_list_count : Nil
    @list_calls = 0
  end

  def get(path : String) : Bytes
    @inner.get(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @inner.get_range(path, offset, length)
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    @inner.put_if_absent(path, data)
  end

  def list(prefix : String = "") : Array(String)
    @list_calls += 1
    @inner.list(prefix)
  end

  def exists?(path : String) : Bool
    @inner.exists?(path)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end

  def delete_many(paths : Array(String)) : Int32
    @inner.delete_many(paths)
  end
end
