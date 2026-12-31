require "./spec_helper"

private def make_pitr_schema : Arrow::Schema
  Arrow::Schema.new([
    Arrow::Field.new("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), nullable: false),
    Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
    Arrow::Field.new("body", Arrow::DataType.utf8_view, nullable: true),
    Arrow::Field.new("status", Arrow::DataType.int64, nullable: false),
  ])
end

private def make_pitr_batch(
  schema : Arrow::Schema,
  pool : Arrow::MemoryPool,
  ts : Array(Int64),
  services : Array(String),
  bodies : Array(String?),
  statuses : Array(Int64),
) : Arrow::RecordBatch
  Arrow::RecordBatch.new(schema, [
    Arrow::Int64Array.from_values(ts, pool: pool, data_type: schema[0].data_type),
    Arrow::Utf8ViewArray.from_values(services, pool: pool),
    Arrow::Utf8ViewArray.from_nullable(bodies, pool: pool),
    Arrow::Int64Array.from_values(statuses, pool: pool),
  ] of Arrow::ColumnArray)
end

private def make_v1_evo_schema : Arrow::Schema
  Arrow::Schema.new([
    Arrow::Field.new("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), nullable: false),
    Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
    Arrow::Field.new("status", Arrow::DataType.int32, nullable: false),
    Arrow::Field.new("legacy_col", Arrow::DataType.utf8_view, nullable: true),
    Arrow::Field.new("score", Arrow::DataType.float32, nullable: false),
  ])
end

private def make_v2_evo_schema : Arrow::Schema
  Arrow::Schema.new([
    Arrow::Field.new("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), nullable: false),
    Arrow::Field.new("status", Arrow::DataType.int64, nullable: false),
    Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
    Arrow::Field.new("new_str_col", Arrow::DataType.utf8_view, nullable: true),
    Arrow::Field.new("new_int_col", Arrow::DataType.int64, nullable: true),
    Arrow::Field.new("score", Arrow::DataType.float64, nullable: false),
  ])
end

private def collect_nullable_strings(batches : Array(Arrow::RecordBatch), col : String) : Array(String?)
  out = [] of String?
  batches.each do |b|
    arr = b[col].as(Arrow::Utf8ViewArray)
    sel = b.selection
    b.row_count.times do |i|
      phys = sel ? sel[i].to_i32 : i
      out << (arr.null?(phys) ? nil : String.new(arr.raw_bytes(phys)))
    end
  end
  out
end

private def collect_nullable_int64s(batches : Array(Arrow::RecordBatch), col : String) : Array(Int64?)
  out = [] of Int64?
  batches.each do |b|
    arr = b[col].as(Arrow::Int64Array)
    sel = b.selection
    b.row_count.times do |i|
      phys = sel ? sel[i].to_i32 : i
      out << (arr.null?(phys) ? nil : arr.raw_value(phys))
    end
  end
  out
end

private def collect_float64s(batches : Array(Arrow::RecordBatch), col : String) : Array(Float64)
  out = [] of Float64
  batches.each do |b|
    arr = b[col].as(Arrow::Float64Array)
    sel = b.selection
    b.row_count.times do |i|
      phys = sel ? sel[i].to_i32 : i
      out << arr.raw_value(phys)
    end
  end
  out
end

private def exec_plan_collect(plan : QueryFlow::ExecutionPlan, pool : Arrow::MemoryPool) : Array(Arrow::RecordBatch)
  ctx = QueryFlow::TaskContext.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
  plan.execute(0, ctx).collect_batches
end

describe "Group 3: PITR, Portable Backup/Restore, and Cold Schema Evolution" do
  describe "Point-in-Time Recovery (PITR) & Manifest Snapshots" do
    it "tracks v1/v2/v3 snapshots, supports scan_at_version, scan_at_time, monotonic restore_to_version, and pitr_retention GC protection" do
      with_checked_pool do |pool|
        store = QueryFlow::IOStore::MemoryObjectStore.new
        schema = make_pitr_schema
        cfg = QueryFlow::Tiered::TieredConfig.new(
          table_name: "pitr_events",
          cold_root: "data",
          time_column: "ts",
          bloom_columns: ["service"],
          trigram_columns: ["body"],
          cold_format: QueryFlow::Tiered::ColdFormat::Parquet,
          pitr_retention: 1.hour,
        )
        tbl = QueryFlow::Tiered::TieredTable.new(schema, store, cfg)
        session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
        session.register_table("pitr_events", tbl)

        begin
          t_before_v1 = Time.utc - 1.second

          # Flush v1 (2 rows)
          b1 = make_pitr_batch(schema, pool, [100_i64, 200_i64], ["auth", "billing"], ["login ok", "charged"], [200_i64, 201_i64])
          tbl.append(b1)
          b1.release
          tbl.flush_to_cold(pool).should eq(2_i64)
          sleep 5.milliseconds
          t_after_v1 = Time.utc
          sleep 5.milliseconds

          # Flush v2 (2 more rows -> 4 total)
          b2 = make_pitr_batch(schema, pool, [300_i64, 400_i64], ["checkout", "auth"], ["order placed", "refresh"], [200_i64, 500_i64])
          tbl.append(b2)
          b2.release
          tbl.flush_to_cold(pool).should eq(2_i64)
          sleep 5.milliseconds
          t_after_v2 = Time.utc
          sleep 5.milliseconds

          # Flush v3 (1 more row -> 5 total)
          b3 = make_pitr_batch(schema, pool, [500_i64], ["search"], ["query slow"], [503_i64])
          tbl.append(b3)
          b3.release
          tbl.flush_to_cold(pool).should eq(1_i64)
          t_after_v3 = Time.utc + 1.second

          # Add an unflushed hot batch to prove PITR scans NEVER include hot memory
          b_hot = make_pitr_batch(schema, pool, [600_i64], ["hot_only"], ["unflushed"], [202_i64])
          tbl.append(b_hot)
          b_hot.release

          # 1. list_snapshots returns accurate versions, row counts, file counts, bytes, and timestamps
          snaps = tbl.list_snapshots
          snaps.map(&.version).should eq([1_i64, 2_i64, 3_i64])
          snaps.map(&.file_count).should eq([1, 2, 3])
          snaps.map(&.total_rows).should eq([2_i64, 4_i64, 5_i64])
          snaps[0].total_bytes.should be > 0_i64
          snaps[1].total_bytes.should be > snaps[0].total_bytes
          snaps[2].total_bytes.should be > snaps[1].total_bytes
          (snaps[0].created_at_ns <= snaps[1].created_at_ns).should be_true
          (snaps[1].created_at_ns <= snaps[2].created_at_ns).should be_true

          # JSON round-trip check for ManifestSnapshotInfo
          roundtripped_info = QueryFlow::Tiered::ManifestSnapshotInfo.from_json(snaps[0].to_json)
          roundtripped_info.version.should eq(1_i64)
          roundtripped_info.total_rows.should eq(2_i64)

          # 2. scan_at_version(1) returns ONLY v1 rows (no v2/v3/hot)
          v1_batches = exec_plan_collect(tbl.scan_at_version(1_i64, pool: pool), pool)
          collect_nullable_int64s(v1_batches, "ts").compact.sort.should eq([100_i64, 200_i64])
          v1_batches.each(&.release)

          # scan_at_version(2) returns v1 + v2 rows
          v2_batches = exec_plan_collect(tbl.scan_at_version(2_i64, pool: pool), pool)
          collect_nullable_int64s(v2_batches, "ts").compact.sort.should eq([100_i64, 200_i64, 300_i64, 400_i64])
          v2_batches.each(&.release)

          # scan_at_version with projection + filter works cleanly
          v2_filt = exec_plan_collect(
            tbl.scan_at_version(2_i64, projection: [0, 3], filters: [QueryFlow.col("service").eq("auth")] of QueryFlow::LogicalExpr, pool: pool),
            pool,
          )
          collect_nullable_int64s(v2_filt, "ts").compact.sort.should eq([100_i64, 400_i64])
          collect_nullable_int64s(v2_filt, "status").compact.sort.should eq([200_i64, 500_i64])
          v2_filt.each(&.release)

          # Missing version raises ArgumentError
          expect_raises(ArgumentError) { tbl.scan_at_version(99_i64, pool: pool) }

          # 3. scan_at_time selects the exact historical snapshot
          t0_batches = exec_plan_collect(tbl.scan_at_time(t_before_v1, pool: pool), pool)
          t0_batches.sum(&.row_count).should eq(0)
          t0_batches.each(&.release)

          t1_batches = exec_plan_collect(tbl.scan_at_time(t_after_v1, pool: pool), pool)
          collect_nullable_int64s(t1_batches, "ts").compact.sort.should eq([100_i64, 200_i64])
          t1_batches.each(&.release)

          t2_batches = exec_plan_collect(tbl.scan_at_time(t_after_v2, pool: pool), pool)
          collect_nullable_int64s(t2_batches, "ts").compact.sort.should eq([100_i64, 200_i64, 300_i64, 400_i64])
          t2_batches.each(&.release)

          t3_batches = exec_plan_collect(tbl.scan_at_time(t_after_v3, pool: pool), pool)
          collect_nullable_int64s(t3_batches, "ts").compact.sort.should eq([100_i64, 200_i64, 300_i64, 400_i64, 500_i64])
          t3_batches.each(&.release)

          # 4. pitr_retention prevents gc_manifest_versions(keep_last: 1) from deleting in-window snapshots
          tbl.gc_manifest_versions(keep_last: 1).should eq(0)
          tbl.list_snapshots.map(&.version).should eq([1_i64, 2_i64, 3_i64])

          # 5. restore_to_version(1) commits monotonic v4 with v1's exact files while keeping v1..v3 intact
          # Clear hot batch first to check cold restore cleanly via SQL
          tbl.hot.clear_all
          v1_file_path = tbl.manifest_store.load_version(1_i64).not_nil!.files[0].path
          # Inject a pending_delete targeting v1's file to verify restore protects it!
          tbl.manifest_store.commit do |cur|
            cur.pending_deletes << QueryFlow::Tiered::PendingDeleteEntry.new(
              paths: [v1_file_path, "dummy/orphan.parquet"],
              delete_after_ns: 0_i64,
            )
            cur
          end
          # Now latest is v4; restoring to v1 commits monotonic v5!
          restored = tbl.restore_to_version(1_i64)
          restored.snapshot_id.should eq(5_u64)
          restored.files.size.should eq(1)
          restored.files[0].path.should eq(v1_file_path)
          # v1_file_path was stripped from pending_deletes, while dummy/orphan.parquet remains
          restored.pending_deletes.flat_map(&.paths).includes?(v1_file_path).should be_false
          restored.pending_deletes.flat_map(&.paths).includes?("dummy/orphan.parquet").should be_true

          # Historical snapshots v1..v4 remain intact alongside v5
          tbl.list_snapshots.map(&.version).should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64])

          # Subsequent SQL query returns ONLY v1 rows!
          sql_res = session.collect(session.sql("SELECT ts, service FROM pitr_events ORDER BY ts"))
          collect_nullable_int64s(sql_res, "ts").compact.should eq([100_i64, 200_i64])
          collect_nullable_strings(sql_res, "service").compact.should eq(["auth", "billing"])
          sql_res.each(&.release)

          # Without min_retention (nil), gc_manifest_versions(keep_last: 1, min_retention: nil) cleans old snapshots
          deleted_vers = tbl.gc_manifest_versions(keep_last: 1, min_retention: nil)
          deleted_vers.should eq(4)
          tbl.list_snapshots.map(&.version).should eq([5_i64])
        ensure
          tbl.release
        end
      end
    end
  end

  describe "Portable Cross-Store Backup & Restore" do
    it "exports live files + sidecars to a second ObjectStore and restores 100% identical SQL results" do
      with_checked_pool do |pool|
        src_store = QueryFlow::IOStore::MemoryObjectStore.new
        backup_store = QueryFlow::IOStore::MemoryObjectStore.new
        dst_store = QueryFlow::IOStore::MemoryObjectStore.new

        schema = make_pitr_schema
        cfg = QueryFlow::Tiered::TieredConfig.new(
          table_name: "prod_logs",
          cold_root: "warehouse",
          time_column: "ts",
          bloom_columns: ["service"],
          trigram_columns: ["body"],
          fts_columns: ["body"],
          cold_format: QueryFlow::Tiered::ColdFormat::Vortex,
        )

        src_tbl = QueryFlow::Tiered::TieredTable.new(schema, src_store, cfg)
        dst_tbl = QueryFlow::Tiered::TieredTable.new(schema, dst_store, cfg)

        begin
          b1 = make_pitr_batch(schema, pool, [10_i64, 20_i64, 30_i64], ["api", "db", "api"], ["request ok", "timeout error", "cache hit"], [200_i64, 504_i64, 200_i64])
          src_tbl.append(b1)
          b1.release
          src_tbl.flush_to_cold(pool).should eq(3_i64)

          b2 = make_pitr_batch(schema, pool, [40_i64, 50_i64], ["worker", "api"], ["job done", "retry timeout"], [200_i64, 500_i64])
          src_tbl.append(b2)
          b2.release
          src_tbl.flush_to_cold(pool).should eq(2_i64)

          # Delete one row via GDPR predicate so deletion vector is preserved in backup
          src_tbl.delete_where_predicate(pool, QueryFlow.col("ts").eq(20_i64)).should eq(1_i64)

          # Export backup to backup_store
          bundle = src_tbl.export_backup(backup_store, "backups/2026-12-17")
          bundle.format_version.should eq(1)
          bundle.table_name.should eq("prod_logs")
          bundle.manifest.files.size.should eq(2)
          bundle.copied_files.size.should be >= 6 # 2 vortex + 2 cidx + 2 fts
          backup_store.exists?("backups/2026-12-17/backup.json").should be_true
          bundle.copied_files.each do |p|
            backup_store.exists?(p).should be_true
          end

          # Restore backup into fresh TieredTable on dst_store
          restored_manifest = dst_tbl.restore_backup(backup_store, "backups/2026-12-17")
          restored_manifest.snapshot_id.should eq(1_u64)
          restored_manifest.files.size.should eq(2)

          # Compare full SQL query across original and restored tables
          src_session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
          src_session.register_table("prod_logs", src_tbl)
          dst_session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
          dst_session.register_table("prod_logs", dst_tbl)

          orig_res = src_session.collect(src_session.sql("SELECT ts, service, body, status FROM prod_logs ORDER BY ts"))
          rest_res = dst_session.collect(dst_session.sql("SELECT ts, service, body, status FROM prod_logs ORDER BY ts"))

          collect_nullable_int64s(rest_res, "ts").should eq(collect_nullable_int64s(orig_res, "ts"))
          collect_nullable_int64s(rest_res, "ts").compact.should eq([10_i64, 30_i64, 40_i64, 50_i64])
          collect_nullable_strings(rest_res, "service").should eq(collect_nullable_strings(orig_res, "service"))
          collect_nullable_strings(rest_res, "body").should eq(collect_nullable_strings(orig_res, "body"))
          collect_nullable_int64s(rest_res, "status").should eq(collect_nullable_int64s(orig_res, "status"))

          orig_res.each(&.release)
          rest_res.each(&.release)

          # Verify subsequent flush on restored table does not overwrite restored files!
          b3 = make_pitr_batch(schema, pool, [60_i64], ["edge"], ["post-restore"], [201_i64])
          dst_tbl.append(b3)
          b3.release
          dst_tbl.flush_to_cold(pool).should eq(1_i64)

          after_flush = dst_session.collect(dst_session.sql("SELECT ts FROM prod_logs ORDER BY ts"))
          collect_nullable_int64s(after_flush, "ts").compact.should eq([10_i64, 30_i64, 40_i64, 50_i64, 60_i64])
          after_flush.each(&.release)
        ensure
          src_tbl.release
          dst_tbl.release
        end
      end
    end
  end

  describe "Transparent Cold Schema Evolution (Parquet & Vortex)" do
    [
      {"Parquet", QueryFlow::Tiered::ColdFormat::Parquet},
      {"Vortex", QueryFlow::Tiered::ColdFormat::Vortex},
    ].each do |fmt_name, cold_fmt|
      it "reads evolved V2 schema over V1+V2 #{fmt_name} cold files (added, reordered, dropped, widened columns + filters + compaction) with zero leaks" do
        with_checked_pool do |pool|
          store = QueryFlow::IOStore::MemoryObjectStore.new
          v1_schema = make_v1_evo_schema
          v2_schema = make_v2_evo_schema

          cfg = QueryFlow::Tiered::TieredConfig.new(
            table_name: "otel_spans",
            cold_root: "telemetry",
            time_column: "ts",
            bloom_columns: ["service"],
            cold_format: cold_fmt,
          )

          # 1. Write & flush V1 cold file with schema (ts, service, status: Int32, legacy_col, score: Float32)
          tbl_v1 = QueryFlow::Tiered::TieredTable.new(v1_schema, store, cfg)
          begin
            v1_batch = Arrow::RecordBatch.new(v1_schema, [
              Arrow::Int64Array.from_values([1_000_i64, 2_000_i64], pool: pool, data_type: v1_schema[0].data_type),
              Arrow::Utf8ViewArray.from_values(["auth", "billing"], pool: pool),
              Arrow::Int32Array.from_values([200, 500], pool: pool),
              Arrow::Utf8ViewArray.from_nullable(["old-a", "old-b"], pool: pool),
              Arrow::Float32Array.from_values([1.5_f32, 2.25_f32], pool: pool),
            ] of Arrow::ColumnArray)
            tbl_v1.append(v1_batch)
            v1_batch.release
            tbl_v1.flush_to_cold(pool).should eq(2_i64)
          ensure
            tbl_v1.release
          end

          # 2. Reopen TieredTable with evolved V2 schema:
          #    (ts, status: Int64 [reordered+widened], service [reordered], new_str_col [added], new_int_col [added], score: Float64 [widened])
          #    with legacy_col dropped!
          tbl_v2 = QueryFlow::Tiered::TieredTable.new(v2_schema, store, cfg)
          session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
          session.register_table("otel_spans", tbl_v2)

          begin
            v2_batch = Arrow::RecordBatch.new(v2_schema, [
              Arrow::Int64Array.from_values([3_000_i64, 4_000_i64], pool: pool, data_type: v2_schema[0].data_type),
              Arrow::Int64Array.from_values([201_i64, 404_i64], pool: pool),
              Arrow::Utf8ViewArray.from_values(["checkout", "auth"], pool: pool),
              Arrow::Utf8ViewArray.from_nullable(["beta", nil], pool: pool),
              Arrow::Int64Array.from_nullable([42_i64, 99_i64], pool: pool),
              Arrow::Float64Array.from_values([3.5_f64, 4.75_f64], pool: pool),
            ] of Arrow::ColumnArray)
            tbl_v2.append(v2_batch)
            v2_batch.release
            tbl_v2.flush_to_cold(pool).should eq(2_i64)

            # 3. Full scan (no projection, no filter): V1 rows have nil for new cols & widened status/score, V2 rows have real values
            all_res = session.collect(session.sql("SELECT ts, status, service, new_str_col, new_int_col, score FROM otel_spans ORDER BY ts"))
            collect_nullable_int64s(all_res, "ts").should eq([1_000_i64, 2_000_i64, 3_000_i64, 4_000_i64] of Int64?)
            collect_nullable_int64s(all_res, "status").should eq([200_i64, 500_i64, 201_i64, 404_i64] of Int64?)
            collect_nullable_strings(all_res, "service").should eq(["auth", "billing", "checkout", "auth"] of String?)
            collect_nullable_strings(all_res, "new_str_col").should eq([nil, nil, "beta", nil] of String?)
            collect_nullable_int64s(all_res, "new_int_col").should eq([nil, nil, 42_i64, 99_i64] of Int64?)
            collect_float64s(all_res, "score").should eq([1.5_f64, 2.25_f64, 3.5_f64, 4.75_f64])
            all_res.each(&.release)

            # 4. Projection selecting ONLY newly added columns (empty file_projection on V1!)
            new_only = session.collect(session.sql("SELECT new_str_col, new_int_col FROM otel_spans"))
            new_only.sum(&.row_count).should eq(4)
            collect_nullable_strings(new_only, "new_str_col").count(&.nil?).should eq(3)
            collect_nullable_strings(new_only, "new_str_col").compact.should eq(["beta"])
            collect_nullable_int64s(new_only, "new_int_col").compact.sort.should eq([42_i64, 99_i64])
            new_only.each(&.release)

            # 5. Filter on existing column (`service = 'auth'`) spans both V1 & V2
            by_svc = session.collect(session.sql("SELECT ts, status, new_str_col, new_int_col FROM otel_spans WHERE service = 'auth' ORDER BY ts"))
            collect_nullable_int64s(by_svc, "ts").should eq([1_000_i64, 4_000_i64] of Int64?)
            collect_nullable_int64s(by_svc, "status").should eq([200_i64, 404_i64] of Int64?)
            collect_nullable_strings(by_svc, "new_str_col").should eq([nil, nil] of String?)
            collect_nullable_int64s(by_svc, "new_int_col").should eq([nil, 99_i64] of Int64?)
            by_svc.each(&.release)

            # 6. Filter on newly added column (`new_str_col = 'beta'`) skips/excludes V1 cleanly without crashing
            by_new_str = session.collect(session.sql("SELECT ts, service, new_str_col FROM otel_spans WHERE new_str_col = 'beta'"))
            collect_nullable_int64s(by_new_str, "ts").should eq([3_000_i64] of Int64?)
            collect_nullable_strings(by_new_str, "service").should eq(["checkout"] of String?)
            collect_nullable_strings(by_new_str, "new_str_col").should eq(["beta"] of String?)
            by_new_str.each(&.release)

            # 7. Filter `IS NULL` on newly added column returns V1 rows + null V2 row
            by_is_null = session.collect(session.sql("SELECT ts FROM otel_spans WHERE new_str_col IS NULL ORDER BY ts"))
            collect_nullable_int64s(by_is_null, "ts").should eq([1_000_i64, 2_000_i64, 4_000_i64] of Int64?)
            by_is_null.each(&.release)

            # 8. Filter `new_int_col > 50` returns only matching V2 row
            by_new_int = session.collect(session.sql("SELECT ts, new_int_col FROM otel_spans WHERE new_int_col > 50"))
            collect_nullable_int64s(by_new_int, "ts").should eq([4_000_i64] of Int64?)
            collect_nullable_int64s(by_new_int, "new_int_col").should eq([99_i64] of Int64?)
            by_new_int.each(&.release)

            # 9. OR filter combining new column and existing column preserves V1 matches
            by_or = session.collect(session.sql("SELECT ts FROM otel_spans WHERE new_str_col = 'beta' OR service = 'billing' ORDER BY ts"))
            collect_nullable_int64s(by_or, "ts").should eq([2_000_i64, 3_000_i64] of Int64?)
            by_or.each(&.release)

            # 10. Direct TableProvider scan with projection + filter on missing column (no crash!)
            direct_plan = tbl_v2.scan([0, 3], [QueryFlow.col("new_str_col").eq("beta")] of QueryFlow::LogicalExpr, nil)
            direct_batches = exec_plan_collect(direct_plan, pool)
            # V1 file is skipped with zero I/O; V2 file returns rows matching/unpruned cleanly
            direct_batches.sum(&.row_count).should be >= 1
            direct_batches.each(&.release)

            # 11. Compaction transparently rewrites V1 + V2 files into unified V2 cold file
            tbl_v2.compact_cold(pool, min_files: 2, grace_period: Time::Span.zero).should eq(2)
            post_compact = session.collect(session.sql("SELECT ts, status, service, new_str_col, new_int_col, score FROM otel_spans ORDER BY ts"))
            collect_nullable_int64s(post_compact, "ts").should eq([1_000_i64, 2_000_i64, 3_000_i64, 4_000_i64] of Int64?)
            collect_nullable_int64s(post_compact, "status").should eq([200_i64, 500_i64, 201_i64, 404_i64] of Int64?)
            collect_nullable_strings(post_compact, "new_str_col").should eq([nil, nil, "beta", nil] of String?)
            collect_nullable_int64s(post_compact, "new_int_col").should eq([nil, nil, 42_i64, 99_i64] of Int64?)
            collect_float64s(post_compact, "score").should eq([1.5_f64, 2.25_f64, 3.5_f64, 4.75_f64])
            post_compact.each(&.release)
          ensure
            tbl_v2.release
          end
        end
      end
    end

    it "supports live in-place TieredTable#evolve_schema! across hot batches and cold Vortex files" do
      with_checked_pool do |pool|
        dir = File.tempname("tiered-live-evolve")
        Dir.mkdir_p(dir)
        begin
          store = QueryFlow::IOStore::LocalObjectStore.new(dir)
          cfg = QueryFlow::Tiered::TieredConfig.new(
            table_name: "live_spans",
            cold_root: "cold",
            time_column: "ts",
            cold_format: QueryFlow::Tiered::ColdFormat::Vortex,
            use_manifest: true,
          )
          ts_dt = Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")
          schema_v1 = Arrow::Schema.new([
            Arrow::Field.new("ts", ts_dt, nullable: false),
            Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: true),
          ])
          schema_v2 = Arrow::Schema.new([
            Arrow::Field.new("ts", ts_dt, nullable: false),
            Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("tenant.id", Arrow::DataType.utf8_view, nullable: true),
          ])

          tbl = QueryFlow::Tiered::TieredTable.new(schema_v1, store, cfg, auto_flush_pool: pool)
          begin
            # Batch 1 flushed to cold under V1
            b1 = Arrow::RecordBatch.new(schema_v1, [
              Arrow::Int64Array.from_values([100_i64], pool: pool, data_type: ts_dt).as(Arrow::ColumnArray),
              Arrow::Utf8ViewArray.from_nullable(["auth-svc"], pool: pool).as(Arrow::ColumnArray),
            ])
            tbl.append(b1, wal_seq: 1_u64)
            b1.release
            tbl.flush_to_cold(pool)

            # Batch 2 remains in hot memory under V1
            b2 = Arrow::RecordBatch.new(schema_v1, [
              Arrow::Int64Array.from_values([200_i64], pool: pool, data_type: ts_dt).as(Arrow::ColumnArray),
              Arrow::Utf8ViewArray.from_nullable(["auth-svc"], pool: pool).as(Arrow::ColumnArray),
            ])
            tbl.append(b2, wal_seq: 2_u64)
            b2.release

            # Evolve live in-place to V2 and append Batch 3 with new "tenant.id" column
            tbl.evolve_schema!(schema_v2, pool)
            b3 = Arrow::RecordBatch.new(schema_v2, [
              Arrow::Int64Array.from_values([300_i64], pool: pool, data_type: ts_dt).as(Arrow::ColumnArray),
              Arrow::Utf8ViewArray.from_nullable(["auth-svc"], pool: pool).as(Arrow::ColumnArray),
              Arrow::Utf8ViewArray.from_nullable(["acme-corp"], pool: pool).as(Arrow::ColumnArray),
            ])
            tbl.append(b3, wal_seq: 3_u64)
            b3.release

            session = QueryFlow::Session.new(runtime_env: QueryFlow::RuntimeEnv.new(memory_pool: pool))
            session.register_table("live_spans", tbl)

            all_res = session.collect(session.sql(%(SELECT ts, "tenant.id" AS tid FROM live_spans ORDER BY ts)))
            collect_nullable_int64s(all_res, "ts").should eq([100_i64, 200_i64, 300_i64] of Int64?)
            collect_nullable_strings(all_res, "tid").should eq([nil, nil, "acme-corp"] of String?)
            all_res.each(&.release)

            flt_res = session.collect(session.sql(%(SELECT ts FROM live_spans WHERE "tenant.id" = 'acme-corp')))
            collect_nullable_int64s(flt_res, "ts").should eq([300_i64] of Int64?)
            flt_res.each(&.release)
          ensure
            tbl.release
          end
        ensure
          FileUtils.rm_rf(dir)
        end
      end
    end
  end
end
