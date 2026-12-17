require "./spec_helper"

# Wrapper ObjectStore that can fail `put` transiently, inject a hook on specific
# `put` paths (for deterministic race testing), or inject a CAS conflict on the
# first `put_if_absent` call.
private class FaultInjectingObjectStore
  include Querious::IOStore::ObjectStore

  property fail_puts_remaining : Int32 = 0
  property fail_put_if_absent_once : Bool = false
  property on_put : Proc(String, Bytes, Nil)? = nil
  property on_put_if_absent : Proc(String, Bytes, Nil)? = nil

  @mutex = Mutex.new

  def initialize(@inner : Querious::IOStore::MemoryObjectStore)
  end

  def get(path : String) : Bytes
    @inner.get(path)
  end

  def get_if_exists(path : String) : Bytes?
    @inner.get_if_exists(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @inner.get_range(path, offset, length)
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def put(path : String, data : Bytes) : Nil
    should_fail = @mutex.synchronize do
      if @fail_puts_remaining > 0
        @fail_puts_remaining -= 1
        true
      else
        false
      end
    end
    raise Querious::Error.new("Simulated transient S3 PUT failure for #{path}") if should_fail
    @inner.put(path, data)
    @on_put.try(&.call(path, data))
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    @on_put_if_absent.try(&.call(path, data))
    conflict = @mutex.synchronize do
      if @fail_put_if_absent_once
        @fail_put_if_absent_once = false
        true
      else
        false
      end
    end
    return false if conflict
    @inner.put_if_absent(path, data)
  end

  def list(prefix : String = "") : Array(String)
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

private def make_rg2_schema : Querious::Columnar::Schema
  Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("body", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("latency_ms", Querious::Columnar::DataType.int64, nullable: false),
  ])
end

private def make_rg2_batch(
  schema : Querious::Columnar::Schema,
  pool : Querious::Columnar::MemoryPool,
  ts : Array(Int64),
  traces : Array(String),
  services : Array(String),
  bodies : Array(String?),
  latencies : Array(Int64),
) : Querious::Columnar::RecordBatch
  Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(ts, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(traces, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(services, pool: pool),
    Querious::Columnar::Utf8ViewArray.from_nullable(bodies, pool: pool),
    Querious::Columnar::Int64Array.from_values(latencies, pool: pool),
  ] of Querious::Columnar::ColumnArray)
end

private def rg2_collect_str(batches : Array(Querious::Columnar::RecordBatch), col : String) : Array(String)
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

describe "Release-Gate RG2 Tiered Storage Regression Specs" do
  describe "CRITICAL FIX #1: Shared-WAL auto_advance_wal_watermark" do
    it "does not prematurely advance a shared ObjectWal watermark when auto_advance_wal_watermark is false" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        wal = Querious::Tiered::ObjectWal.new(store, node_id: "node-1", root: "shared")
        schema = make_rg2_schema

        cfg_shared = Querious::Tiered::TieredConfig.new(
          table_name: "spans",
          node_id: "node-1",
          cold_root: "shared",
          time_column: "ts",
          auto_advance_wal_watermark: false,
        )
        cfg_standalone = Querious::Tiered::TieredConfig.new(
          table_name: "logs",
          node_id: "node-1",
          cold_root: "shared",
          time_column: "ts",
        )
        cfg_shared.auto_advance_wal_watermark?.should be_false
        cfg_standalone.auto_advance_wal_watermark?.should be_true

        t_shared = Querious::Tiered::TieredTable.new(schema, store, cfg_shared, wal: wal)
        t_standalone = Querious::Tiered::TieredTable.new(schema, store, cfg_standalone, wal: wal)
        begin
          seq1 = wal.append("spans", "s1".to_slice)
          seq2 = wal.append("logs", "l1".to_slice)
          wal.sync

          b1 = make_rg2_batch(schema, pool, [100_i64], ["t1"], ["svc"], ["m1"], [10_i64])
          t_shared.append(b1, wal_seq: seq1)
          b1.release

          # Flushing t_shared MUST NOT advance shared WAL watermark!
          t_shared.flush_to_cold(pool).should eq(1_i64)
          wal.load_watermark.should eq(0_u64)

          # Standalone table with default auto_advance_wal_watermark: true DOES advance watermark
          b2 = make_rg2_batch(schema, pool, [200_i64], ["t2"], ["svc"], ["m2"], [20_i64])
          t_standalone.append(b2, wal_seq: seq2)
          b2.release
          t_standalone.flush_to_cold(pool).should eq(1_i64)
          wal.load_watermark.should eq(seq2)
        ensure
          t_shared.release
          t_standalone.release
        end
      end
    end
  end

  describe "CRITICAL FIX #2: ObjectWal flush retry, background fiber survival, bincode bounds & tail recovery" do
    it "re-queues pending WAL bytes on transient put failure without dropping entries or killing the background flusher" do
      inner = Querious::IOStore::MemoryObjectStore.new
      store = FaultInjectingObjectStore.new(inner)

      # 1. Synchronous flush failure preserves pending bytes & increments flush_errors_count
      wal = Querious::Tiered::ObjectWal.new(
        store,
        node_id: "n-retry",
        root: "wal_test",
        group_commit_bytes: 1_000_000_i64,
      )
      s1 = wal.append("traces", "alpha".to_slice, timestamp_ns: 100_i64)
      s2 = wal.append("traces", "beta".to_slice, timestamp_ns: 200_i64)
      wal.pending_entries_count.should eq(2)

      store.fail_puts_remaining = 1
      expect_raises(Querious::Error, /Simulated transient S3 PUT failure/) do
        wal.sync
      end
      wal.flush_errors_count.should eq(1_i64)
      wal.pending_entries_count.should eq(2)

      # Append a 3rd entry while failed bytes are re-queued, then sync cleanly
      s3 = wal.append("traces", "gamma".to_slice, timestamp_ns: 300_i64)
      wal.sync.should eq(3)
      wal.pending_entries_count.should eq(0)

      replayed = [] of {UInt64, String}
      wal.replay { |e| replayed << {e.seq, String.new(e.payload)} }
      replayed.should eq([{s1, "alpha"}, {s2, "beta"}, {s3, "gamma"}])

      # 2. Background flusher survives transient put failures and retries automatically
      store.fail_puts_remaining = 2
      bg_wal = Querious::Tiered::ObjectWal.new(
        store,
        node_id: "n-bg-retry",
        root: "wal_test",
        group_commit_bytes: 1_000_000_i64,
        group_commit_interval: 15.milliseconds,
      )
      begin
        bg_wal.append("logs", "first".to_slice, timestamp_ns: 1_i64)
        bg_wal.append("logs", "second".to_slice, timestamp_ns: 2_i64)

        # Wait for the background flusher to hit 2 transient errors and then succeed on tick 3+
        deadline = Time.instant + 2.seconds
        while Time.instant < deadline
          break if bg_wal.segment_writes_count >= 1_i64 && bg_wal.pending_entries_count == 0
          sleep(10.milliseconds)
        end

        bg_wal.flush_errors_count.should be >= 2_i64
        bg_wal.segment_writes_count.should be >= 1_i64
        bg_wal.pending_entries_count.should eq(0)

        # Verify background flusher fiber is STILL alive by appending another entry
        bg_wal.append("logs", "third-after-outage".to_slice, timestamp_ns: 3_i64)
        deadline2 = Time.instant + 2.seconds
        while Time.instant < deadline2
          break if bg_wal.pending_entries_count == 0
          sleep(10.milliseconds)
        end
        bg_wal.pending_entries_count.should eq(0)

        bg_entries = [] of {UInt64, String}
        bg_wal.replay { |e| bg_entries << {e.seq, String.new(e.payload)} }
        bg_entries.should eq([{1_u64, "first"}, {2_u64, "second"}, {3_u64, "third-after-outage"}])
      ensure
        bg_wal.close
      end
    end

    it "bounds-checks corrupt SequinsBincode proto_len/entry_len without OverflowError and scans backwards on corrupt tail in recover_next_seq" do
      store = Querious::IOStore::MemoryObjectStore.new
      wal = Querious::Tiered::ObjectWal.new(
        store,
        node_id: "n-bincode",
        root: "bc",
        format: Querious::Tiered::WalFormat::SequinsBincode,
        group_commit_bytes: 0_i64,
      )
      wal.append("traces", "ok-1".to_slice, timestamp_ns: 10_i64).should eq(1_u64)
      wal.append("traces", "ok-2".to_slice, timestamp_ns: 20_i64).should eq(2_u64)
      wal.sync

      # Craft corrupt bincode segment #3 with proto_len = UInt64::MAX (would overflow body_len_u64 without bounds check!)
      corrupt_proto = IO::Memory.new
      corrupt_proto.write_bytes(29_u64, IO::ByteFormat::LittleEndian)        # entry_len = 29 (25 header + 4 crc)
      corrupt_proto.write_bytes(99_u64, IO::ByteFormat::LittleEndian)        # seq
      corrupt_proto.write_bytes(30_u64, IO::ByteFormat::LittleEndian)        # ts
      corrupt_proto.write_byte(0_u8)                                         # tag
      corrupt_proto.write_bytes(UInt64::MAX, IO::ByteFormat::LittleEndian)   # corrupt proto_len!
      corrupt_proto.write_bytes(0_u32, IO::ByteFormat::LittleEndian)         # dummy crc
      store.put(wal.segment_path(3_u64), corrupt_proto.to_slice)

      # Craft corrupt bincode segment #4 with entry_len = UInt64::MAX (would overflow pos + 8 + entry_len)
      corrupt_len = IO::Memory.new
      corrupt_len.write_bytes(UInt64::MAX, IO::ByteFormat::LittleEndian)
      corrupt_len.write(Bytes[1, 2, 3, 4])
      store.put(wal.segment_path(4_u64), corrupt_len.to_slice)

      # Craft empty tail segment #5
      store.put(wal.segment_path(5_u64), Bytes.empty)

      # Reopening WAL must NOT crash and MUST scan backwards past segments 5, 4, 3 to find seq=2 -> next_seq=3!
      wal2 = Querious::Tiered::ObjectWal.new(
        store,
        node_id: "n-bincode",
        root: "bc",
        format: Querious::Tiered::WalFormat::SequinsBincode,
        group_commit_bytes: 0_i64,
      )
      wal2.corrupt_entries_count.should be >= 2_i64
      wal2.append("traces", "after-corrupt".to_slice, timestamp_ns: 40_i64).should eq(3_u64)

      replayed = [] of {UInt64, String}
      wal2.replay { |e| replayed << {e.seq, String.new(e.payload)} }
      replayed.should eq([{1_u64, "ok-1"}, {2_u64, "ok-2"}, {3_u64, "after-corrupt"}])
    end
  end

  describe "CRITICAL FIX #3: GDPR resurrection race, pending_deletes purge, manifest version GC & isolation" do
    it "aborts compact_cold commit and cleans up newly uploaded file when delete_tenant races concurrently (zero GDPR resurrection)" do
      with_checked_pool do |pool|
        inner = Querious::IOStore::MemoryObjectStore.new
        store = FaultInjectingObjectStore.new(inner)
        schema = make_rg2_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "gdpr_race",
          node_id: "n1",
          cold_root: "cloud",
          time_column: "ts",
          multi_tenant: true,
          tenant_id: "default",
          compaction_grace_period: 60.seconds,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        begin
          2.times do |i|
            b = make_rg2_batch(schema, pool, [1000_i64 + i.to_i64], ["v-#{i}"], ["svc"], ["secret-#{i}"], [1_i64])
            tbl.append(b, tenant_id: "victim")
            b.release
            tbl.flush_to_cold(pool, tenant_id: "victim")
          end
          tbl.discover_cold_files(tenant_id: "victim").size.should eq(2)

          # Inject concurrent delete_tenant("victim") right after compaction uploads its
          # new compacted parquet file and BEFORE compaction commits the manifest!
          uploaded_compacted = [] of String
          triggered = false
          store.on_put = ->(path : String, _data : Bytes) do
            if !triggered && path.includes?("/tenants/victim/") && path.ends_with?(".parquet")
              triggered = true
              uploaded_compacted << path
              tbl.delete_tenant("victim")
            end
          end

          compacted = tbl.compact_cold(pool, min_files: 2, tenant_id: "victim")
          triggered.should be_true
          compacted.should eq(0)

          # Zero GDPR resurrection: victim has 0 cold files, 0 manifest files, and the
          # newly uploaded compacted file was deleted!
          tbl.discover_cold_files(tenant_id: "victim").should be_empty
          tbl.latest_manifest("victim", bypass_cache: true).should be_nil
          uploaded_compacted.each { |p| inner.exists?(p).should be_false }
          inner.list("cloud/tenants/victim/").should be_empty
          inner.list("cloud/gdpr_race/_manifest/tenants/victim/").should be_empty
        ensure
          tbl.release
        end
      end
    end

    it "purges pending_deletes (even when cur.files is empty) and removes all manifest versions on delete_tenant" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_rg2_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "purge_tbl",
          node_id: "n1",
          cold_root: "cloud",
          time_column: "ts",
          multi_tenant: true,
          compaction_grace_period: 3600.seconds,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        begin
          2.times do |i|
            b = make_rg2_batch(schema, pool, [100_i64 + i.to_i64], ["t-#{i}"], ["svc"], ["body-#{i}"], [5_i64])
            tbl.append(b, tenant_id: "acme")
            b.release
            tbl.flush_to_cold(pool, tenant_id: "acme")
          end

          # Compact with long grace period so superseded files sit in cur.pending_deletes
          tbl.compact_cold(pool, min_files: 2, tenant_id: "acme", grace_period: 3600.seconds).should eq(2)
          snap = tbl.latest_manifest("acme", bypass_cache: true).not_nil!
          snap.pending_deletes.should_not be_empty
          pending_paths = snap.pending_deletes.flat_map(&.paths)
          pending_paths.all? { |p| store.exists?(p) }.should be_true

          # Expire active file via retention so cur.files is NOW EMPTY while pending_deletes is NON-EMPTY!
          tbl.run_retention(1_000_000_i64, tenant_id: "acme").should eq(1)
          snap_after_ret = tbl.latest_manifest("acme", bypass_cache: true).not_nil!
          snap_after_ret.files.should be_empty
          snap_after_ret.pending_deletes.should_not be_empty

          # delete_tenant MUST still purge pending_deletes AND delete all v*.json + latest.json!
          tbl.delete_tenant("acme").should eq(0)
          pending_paths.each { |p| store.exists?(p).should be_false }
          store.list("cloud/purge_tbl/_manifest/tenants/acme/").should be_empty
          tbl.latest_manifest("acme", bypass_cache: true).should be_nil
        ensure
          tbl.release
        end
      end
    end

    it "garbage collects old manifest version files via ManifestStore#gc_old_versions and maintenance" do
      store = Querious::IOStore::MemoryObjectStore.new
      mstore = Querious::Tiered::ManifestStore.new(store, "tbl/_manifest")
      25.times do |i|
        mstore.commit do |m|
          m.files << Querious::Tiered::ManifestFileEntry.new(path: "part-#{i}.parquet")
          m
        end
      end

      store.exists?("tbl/_manifest/v1.json").should be_true
      store.exists?("tbl/_manifest/v9.json").should be_true
      store.exists?("tbl/_manifest/v25.json").should be_true

      deleted = mstore.gc_old_versions(keep_last: 16)
      deleted.should eq(9)
      (1_u64..9_u64).each { |v| store.exists?("tbl/_manifest/v#{v}.json").should be_false }
      (10_u64..25_u64).each { |v| store.exists?("tbl/_manifest/v#{v}.json").should be_true }
      store.exists?("tbl/_manifest/latest.json").should be_true
      mstore.load_latest(bypass_cache: true).not_nil!.snapshot_id.should eq(25_u64)
    end

    it "returns 0 in compact_cold when use_manifest is true and tenant manifest is nil without falling back to legacy cross-tenant listing" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_rg2_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "empty_compact",
          node_id: "n1",
          cold_root: "cloud",
          time_column: "ts",
          multi_tenant: true,
          use_manifest: true,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        begin
          2.times do |i|
            b = make_rg2_batch(schema, pool, [100_i64 + i.to_i64], ["a-#{i}"], ["svc"], ["m"], [1_i64])
            tbl.append(b, tenant_id: "tenant-a")
            b.release
            tbl.flush_to_cold(pool, tenant_id: "tenant-a")
          end

          # tenant-b has NO manifest yet -> compact_cold must return 0 and NEVER touch tenant-a!
          tbl.compact_cold(pool, min_files: 2, all_nodes: true, tenant_id: "tenant-b").should eq(0)
          tbl.discover_cold_files(tenant_id: "tenant-a").size.should eq(2)
          tbl.discover_cold_files(tenant_id: "tenant-b").should be_empty
        ensure
          tbl.release
        end
      end
    end

    it "enforces cold tenant isolation when use_manifest is false and prevents legacy untagged hot-node hijack" do
      with_checked_pool do |pool|
        store = Querious::IOStore::MemoryObjectStore.new
        schema = make_rg2_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "legacy_mt",
          node_id: "n1",
          cold_root: "cloud",
          time_column: "ts",
          multi_tenant: true,
          use_manifest: false,
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("ta", tbl.for_tenant("tenant-a"))
        session.register_table("tb", tbl.for_tenant("tenant-b"))
        begin
          # 1. Untagged append goes to default @hot; flushing tenant-b MUST NOT hijack it!
          b_def = make_rg2_batch(schema, pool, [50_i64], ["def-1"], ["svc"], ["default-secret"], [1_i64])
          tbl.append(b_def)
          b_def.release
          tbl.flush_to_cold(pool, tenant_id: "tenant-b").should eq(0_i64)
          tbl.hot_row_count("default").should eq(1_i64)
          tbl.discover_cold_files(tenant_id: "tenant-b").should be_empty

          # 2. Flush tenant-a and tenant-b with use_manifest: false -> strictly isolated!
          ba = make_rg2_batch(schema, pool, [100_i64], ["a-1"], ["svc"], ["a-msg"], [10_i64])
          bb = make_rg2_batch(schema, pool, [200_i64], ["b-1"], ["svc"], ["b-msg"], [20_i64])
          tbl.append(ba, tenant_id: "tenant-a")
          tbl.append(bb, tenant_id: "tenant-b")
          ba.release
          bb.release
          tbl.flush_to_cold(pool, tenant_id: "tenant-a").should eq(1_i64)
          tbl.flush_to_cold(pool, tenant_id: "tenant-b").should eq(1_i64)

          tbl.discover_cold_files(tenant_id: "tenant-a").size.should eq(1)
          tbl.discover_cold_files(tenant_id: "tenant-b").size.should eq(1)

          ra = session.collect(session.sql("SELECT trace_id FROM ta"))
          rb = session.collect(session.sql("SELECT trace_id FROM tb"))
          rg2_collect_str(ra, "trace_id").should eq(["a-1"])
          rg2_collect_str(rb, "trace_id").should eq(["b-1"])
          ra.each(&.release)
          rb.each(&.release)
        ensure
          tbl.release
        end
      end
    end

    it "resets deleted count on CAS retry in delete_where_predicate, avoids cross-partition snapshot skew in TieredScanExec, and sorts cold batches with hoisted comparators" do
      with_checked_pool do |pool|
        inner = Querious::IOStore::MemoryObjectStore.new
        store = FaultInjectingObjectStore.new(inner)
        schema = make_rg2_schema
        cfg = Querious::Tiered::TieredConfig.new(
          table_name: "cas_scan_sort",
          node_id: "n1",
          cold_root: "cloud",
          time_column: "ts",
          sort_columns: ["service", "ts"],
        )
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        begin
          # 1. Multi-column hoisted sort verification (out-of-order rows + NULLS)
          b_unsorted = make_rg2_batch(
            schema,
            pool,
            [300_i64, 100_i64, 200_i64, 150_i64],
            ["t-z3", "t-a1", "t-a2", "t-z1"],
            ["zeta", "alpha", "alpha", "zeta"],
            ["pii", nil, "ok", "pii"],
            [3_i64, 1_i64, 2_i64, 4_i64],
          )
          tbl.append(b_unsorted)
          b_unsorted.release
          tbl.flush_to_cold(pool).should eq(4_i64)

          # Verify cold file is sorted by (service, ts)
          ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
          sorted_batches = tbl.scan(nil, [] of Querious::LogicalExpr, nil).execute(0, ctx).collect_batches
          rg2_collect_str(sorted_batches, "trace_id").should eq(["t-a1", "t-a2", "t-z1", "t-z3"])
          sorted_batches.each(&.release)

          # 2. CAS retry during delete_where_predicate must NOT double-count deleted rows!
          store.fail_put_if_absent_once = true
          deleted = tbl.delete_where_predicate(pool, Querious.col("body").eq("pii"))
          deleted.should eq(2_i64)

          # 3. Cross-partition snapshot consistency in TieredScanExec#execute
          3.times do |i|
            bx = make_rg2_batch(schema, pool, [1000_i64 + i.to_i64], ["p-#{i}"], ["svc"], ["msg"], [1_i64])
            tbl.append(bx)
            bx.release
            tbl.flush_to_cold(pool)
          end
          # Add 1 hot row as well
          bh = make_rg2_batch(schema, pool, [9000_i64], ["hot-1"], ["svc"], ["msg"], [1_i64])
          tbl.append(bh)
          bh.release

          plan = tbl.scan(nil, [] of Querious::LogicalExpr, nil).with_target_partitions(4)
          plan.output_partitioning.partition_count.should eq(4)

          # Execute partition 0 FIRST, then mutate table (flush hot -> cold + compact) BEFORE partitions 1..3 execute!
          s0 = plan.execute(0, ctx)
          tbl.flush_to_cold(pool).should eq(1_i64)

          s1 = plan.execute(1, ctx)
          s2 = plan.execute(2, ctx)
          s3 = plan.execute(3, ctx)

          # All 4 partitions MUST see the exact same consistent snapshot (2 surviving + 3 cold + 1 hot = 6 unique rows)!
          seen_ids = [] of String
          [s0, s1, s2, s3].each do |st|
            bs = st.collect_batches
            seen_ids.concat(rg2_collect_str(bs, "trace_id"))
            bs.each(&.release)
            # Idempotent atomic close
            st.close
            st.close
          end
          seen_ids.sort.should eq(["hot-1", "p-0", "p-1", "p-2", "t-a1", "t-a2"])
        ensure
          tbl.release
        end
      end
    end
  end
end
