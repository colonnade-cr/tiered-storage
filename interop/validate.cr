require "file_utils"
require "json"
require "../src/querious-tiered-storage"

module TieredStorageInteropValidator
  extend self

  private def fail!(msg : String) : NoReturn
    STDERR.puts "FAIL: #{msg}"
    exit 1
  end

  private def assert!(cond : Bool, msg : String) : Nil
    fail!(msg) unless cond
  end

  struct RefRow
    include Comparable(RefRow)

    getter ts : Int64
    getter id : Int64
    getter trace_id : String
    getter service : String
    getter body : String?
    getter score : Float64?
    getter status : Int32

    def initialize(
      @ts : Int64,
      @id : Int64,
      @trace_id : String,
      @service : String,
      @body : String?,
      @score : Float64?,
      @status : Int32,
    )
    end

    def <=>(other : RefRow) : Int32
      cmp = @id <=> other.id
      return cmp unless cmp == 0
      @ts <=> other.ts
    end

    def ==(other : RefRow) : Bool
      @ts == other.ts &&
        @id == other.id &&
        @trace_id == other.trace_id &&
        @service == other.service &&
        @body == other.body &&
        @score == other.score &&
        @status == other.status
    end
  end

  class ColdFileModel
    getter path : String
    getter physical_rows : Array(RefRow)
    getter deleted_offsets : Set(Int64)
    getter? order_known : Bool

    def initialize(@path : String, @physical_rows : Array(RefRow), @order_known : Bool = true)
      @deleted_offsets = Set(Int64).new
    end

    def dup_snapshot : ColdFileModel
      copy = ColdFileModel.new(@path, @physical_rows.dup, @order_known)
      @deleted_offsets.each { |off| copy.deleted_offsets << off }
      copy
    end

    def min_ts : Int64
      @physical_rows.min_of(&.ts)
    end

    def max_ts : Int64
      @physical_rows.max_of(&.ts)
    end

    def live_rows : Array(RefRow)
      out = [] of RefRow
      @physical_rows.each_with_index do |r, idx|
        out << r unless @deleted_offsets.includes?(idx.to_i64)
      end
      out
    end

    def mark_deleted_where(&pred : RefRow -> Bool) : Nil
      @physical_rows.each_with_index do |r, idx|
        @deleted_offsets << idx.to_i64 if pred.call(r)
      end
    end
  end

  BASE_TS_NS   = 1_700_000_000_000_000_000_i64
  HOUR_NS      =         3_600_000_000_000_i64
  SERVICES     = ["auth", "billing", "checkout", "gateway", "search"]
  STATUSES     = [200, 201, 400, 404, 500, 503]
  BODY_TOKENS  = ["upstream_timeout", "payment_settled", "cache_miss_redis", "circuit_breaker", "token_refreshed", "quota_exceeded"]
  ABSENT_TRACE = "trace-NEVER-EXISTED-99999999"
  ABSENT_SVC   = "service-NEVER-EXISTED"
  ABSENT_BODY  = "zzzyyyxxx_never_present_sentinel"

  private def make_schema : Querious::Columnar::Schema
    Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("body", Querious::Columnar::DataType.utf8_view, nullable: true),
      Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float64, nullable: true),
      Querious::Columnar::Field.new("status", Querious::Columnar::DataType.int32, nullable: false),
    ])
  end

  private def rows_to_batch(
    schema : Querious::Columnar::Schema,
    pool : Querious::Columnar::MemoryPool,
    rows : Array(RefRow),
  ) : Querious::Columnar::RecordBatch
    ts_vals = rows.map(&.ts)
    id_vals = rows.map(&.id)
    trace_vals = rows.map(&.trace_id)
    svc_vals = rows.map(&.service)
    body_vals = rows.map(&.body)
    score_vals = rows.map(&.score)
    status_vals = rows.map(&.status)

    Querious::Columnar::RecordBatch.new(schema, [
      Querious::Columnar::Int64Array.from_values(ts_vals, pool: pool, data_type: schema[0].data_type),
      Querious::Columnar::Int64Array.from_values(id_vals, pool: pool),
      Querious::Columnar::Utf8ViewArray.from_values(trace_vals, pool: pool),
      Querious::Columnar::Utf8ViewArray.from_values(svc_vals, pool: pool),
      Querious::Columnar::Utf8ViewArray.from_nullable(body_vals, pool: pool),
      Querious::Columnar::Float64Array.from_nullable(score_vals, pool: pool),
      Querious::Columnar::Int32Array.from_values(status_vals, pool: pool),
    ] of Querious::Columnar::ColumnArray)
  end

  private def extract_rows(batches : Array(Querious::Columnar::RecordBatch)) : Array(RefRow)
    out = [] of RefRow
    batches.each do |b|
      ts_arr = b["ts"].as(Querious::Columnar::Int64Array)
      id_arr = b["id"].as(Querious::Columnar::Int64Array)
      tr_arr = b["trace_id"].as(Querious::Columnar::Utf8ViewArray)
      sv_arr = b["service"].as(Querious::Columnar::Utf8ViewArray)
      bd_arr = b["body"].as(Querious::Columnar::Utf8ViewArray)
      sc_arr = b["score"].as(Querious::Columnar::Float64Array)
      st_arr = b["status"].as(Querious::Columnar::Int32Array)
      sel = b.selection

      b.row_count.times do |i|
        p = sel ? sel[i].to_i32 : i
        body = bd_arr.null?(p) ? nil : String.new(bd_arr.raw_bytes(p))
        score = sc_arr.null?(p) ? nil : sc_arr.raw_value(p)
        out << RefRow.new(
          ts: ts_arr.raw_value(p),
          id: id_arr.raw_value(p),
          trace_id: String.new(tr_arr.raw_bytes(p)),
          service: String.new(sv_arr.raw_bytes(p)),
          body: body,
          score: score,
          status: st_arr.raw_value(p),
        )
      end
    end
    out.sort!
    out
  end

  private def query_all_rows(tbl : Querious::Tiered::TieredTable, pool : Querious::Columnar::MemoryPool) : Array(RefRow)
    ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
    plan = tbl.scan(nil, [] of Querious::LogicalExpr, nil)
    batches = plan.execute(0, ctx).collect_batches
    begin
      extract_rows(batches)
    ensure
      batches.each(&.release)
    end
  end

  private def query_version_rows(
    tbl : Querious::Tiered::TieredTable,
    version : Int64,
    pool : Querious::Columnar::MemoryPool,
  ) : Array(RefRow)
    ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
    plan = tbl.scan_at_version(version, pool: pool)
    batches = plan.execute(0, ctx).collect_batches
    begin
      extract_rows(batches)
    ensure
      batches.each(&.release)
    end
  end

  private def assert_rows_equal!(actual : Array(RefRow), expected : Array(RefRow), context : String) : Nil
    exp_sorted = expected.sort
    if actual.size != exp_sorted.size
      fail!("#{context}: row count mismatch (actual=#{actual.size}, expected=#{exp_sorted.size})")
    end
    actual.size.times do |i|
      if actual[i] != exp_sorted[i]
        fail!("#{context}: row mismatch at index #{i}:\n  actual:   #{actual[i].inspect}\n  expected: #{exp_sorted[i].inspect}")
      end
    end
  end

  private def run_duckdb_json(sql : String) : JSON::Any
    out_io = IO::Memory.new
    err_io = IO::Memory.new
    status = Process.run("duckdb", ["-json", "-c", sql], output: out_io, error: err_io)
    unless status.success?
      fail!("DuckDB command failed (exit #{status.exit_code}): #{err_io}\nSQL: #{sql}")
    end
    text = out_io.to_s.strip
    text.empty? ? JSON.parse("[]") : JSON.parse(text)
  end

  # Verify a single cold Parquet file on disk with DuckDB against its exact expected physical rows.
  private def verify_parquet_with_duckdb!(
    abs_parquet_path : String,
    expected_rows : Array(RefRow),
    context : String,
  ) : Nil
    escaped = abs_parquet_path.gsub("'", "''")
    agg_sql = <<-SQL
      SELECT
        CAST(COUNT(*) AS BIGINT) AS cnt,
        CAST(COALESCE(SUM(id), 0) AS BIGINT) AS sum_id,
        CAST(COALESCE(SUM(status), 0) AS BIGINT) AS sum_status,
        CAST(COALESCE(SUM(score), 0.0) AS DOUBLE) AS sum_score,
        CAST(COUNT(body) AS BIGINT) AS non_null_body,
        CAST(COUNT(score) AS BIGINT) AS non_null_score,
        CAST(MIN(epoch_ns(ts)) AS BIGINT) AS min_ts,
        CAST(MAX(epoch_ns(ts)) AS BIGINT) AS max_ts
      FROM read_parquet('#{escaped}')
    SQL
    agg = run_duckdb_json(agg_sql).as_a
    assert!(agg.size == 1, "#{context}: DuckDB aggregate returned #{agg.size} rows")
    rec = agg[0]

    exp_cnt = expected_rows.size.to_i64
    exp_sum_id = expected_rows.sum(0_i64, &.id)
    exp_sum_status = expected_rows.sum(0_i64) { |r| r.status.to_i64 }
    exp_sum_score = expected_rows.sum(0.0_f64) { |r| r.score || 0.0_f64 }
    exp_nn_body = expected_rows.count { |r| !r.body.nil? }.to_i64
    exp_nn_score = expected_rows.count { |r| !r.score.nil? }.to_i64

    assert!(rec["cnt"].as_i64 == exp_cnt, "#{context}: DuckDB cnt=#{rec["cnt"]} != #{exp_cnt}")
    assert!(rec["sum_id"].as_i64 == exp_sum_id, "#{context}: DuckDB sum_id=#{rec["sum_id"]} != #{exp_sum_id}")
    assert!(rec["sum_status"].as_i64 == exp_sum_status, "#{context}: DuckDB sum_status=#{rec["sum_status"]} != #{exp_sum_status}")
    got_score = rec["sum_score"].as_f
    assert!((got_score - exp_sum_score).abs < 1e-6, "#{context}: DuckDB sum_score=#{got_score} != #{exp_sum_score}")
    assert!(rec["non_null_body"].as_i64 == exp_nn_body, "#{context}: DuckDB non_null_body=#{rec["non_null_body"]} != #{exp_nn_body}")
    assert!(rec["non_null_score"].as_i64 == exp_nn_score, "#{context}: DuckDB non_null_score=#{rec["non_null_score"]} != #{exp_nn_score}")

    if !expected_rows.empty?
      exp_min_ts = expected_rows.min_of(&.ts)
      exp_max_ts = expected_rows.max_of(&.ts)
      assert!(rec["min_ts"].as_i64 == exp_min_ts, "#{context}: DuckDB min_ts=#{rec["min_ts"]} != #{exp_min_ts}")
      assert!(rec["max_ts"].as_i64 == exp_max_ts, "#{context}: DuckDB max_ts=#{rec["max_ts"]} != #{exp_max_ts}")
    end

    # Also verify exact row-for-row strings/ints/floats/nulls from DuckDB!
    rows_sql = <<-SQL
      SELECT epoch_ns(ts) AS ts_ns, id, trace_id, service, body, CAST(score AS DOUBLE) AS score, status
      FROM read_parquet('#{escaped}')
      ORDER BY id ASC
    SQL
    duck_rows = run_duckdb_json(rows_sql).as_a
    exp_sorted = expected_rows.sort
    assert!(duck_rows.size == exp_sorted.size, "#{context}: DuckDB full row count mismatch")
    duck_rows.each_with_index do |dr, idx|
      er = exp_sorted[idx]
      assert!(dr["ts_ns"].as_i64 == er.ts, "#{context}: DuckDB row[#{idx}].ts mismatch")
      assert!(dr["id"].as_i64 == er.id, "#{context}: DuckDB row[#{idx}].id mismatch")
      assert!(dr["trace_id"].as_s == er.trace_id, "#{context}: DuckDB row[#{idx}].trace_id mismatch")
      assert!(dr["service"].as_s == er.service, "#{context}: DuckDB row[#{idx}].service mismatch")
      assert!(dr["body"].as_s? == er.body, "#{context}: DuckDB row[#{idx}].body mismatch")
      got_sc = dr["score"].as_f?
      if exp_sc = er.score
        assert!(!got_sc.nil? && (got_sc - exp_sc).abs < 1e-9, "#{context}: DuckDB row[#{idx}].score mismatch")
      else
        assert!(got_sc.nil?, "#{context}: DuckDB row[#{idx}].score expected nil, got #{got_sc}")
      end
      assert!(dr["status"].as_i == er.status, "#{context}: DuckDB row[#{idx}].status mismatch")
    end
  end

  # Verify .cidx companion index zero-false-negatives and absent-sentinel pruning for a cold file.
  private def verify_cidx_file!(
    tbl : Querious::Tiered::TieredTable,
    store : Querious::IOStore::LocalObjectStore,
    cold_path : String,
    expected_rows : Array(RefRow),
    context : String,
  ) : Nil
    cidx_path = Querious::Tiered::TieredTable.cidx_path_for(cold_path)
    raw = store.get(cidx_path)
    assert!(raw.size >= 6, "#{context}: .cidx too small")
    assert!(raw[0, 4] == Querious::Tiered::CompanionIndex::MAGIC, "#{context}: .cidx bad magic")
    ver = IO::ByteFormat::LittleEndian.decode(UInt16, raw[4, 2])
    assert!(ver == Querious::Tiered::CompanionIndex::FORMAT_VERSION_V4, "#{context}: expected .cidx v4, got v#{ver}")

    cidx = tbl.load_companion_index(cold_path) || fail!("#{context}: failed to load companion index for #{cold_path}")
    assert!(cidx.row_count == expected_rows.size.to_i64, "#{context}: cidx.row_count=#{cidx.row_count} != #{expected_rows.size}")

    if !expected_rows.empty?
      exp_min = expected_rows.min_of(&.ts)
      exp_max = expected_rows.max_of(&.ts)
      assert!(cidx.min_time_ns == exp_min, "#{context}: cidx.min_time_ns=#{cidx.min_time_ns} != #{exp_min}")
      assert!(cidx.max_time_ns == exp_max, "#{context}: cidx.max_time_ns=#{cidx.max_time_ns} != #{exp_max}")

      # Time range pruning checks
      assert!(!cidx.prune?([Querious.col("ts").eq(exp_min)] of Querious::LogicalExpr), "#{context}: false negative on min_ts")
      assert!(!cidx.prune?([Querious.col("ts").eq(exp_max)] of Querious::LogicalExpr), "#{context}: false negative on max_ts")
      assert!(cidx.prune?([Querious.col("ts") > exp_max] of Querious::LogicalExpr), "#{context}: failed to prune ts > max_ts")
      assert!(cidx.prune?([Querious.col("ts") < exp_min] of Querious::LogicalExpr), "#{context}: failed to prune ts < min_ts")
    end

    # ZERO FALSE NEGATIVES across EVERY present row!
    expected_rows.each do |r|
      assert!(cidx.might_contain?("trace_id", r.trace_id), "#{context}: FALSE NEGATIVE in SBBF for trace_id=#{r.trace_id}")
      assert!(cidx.might_contain?("service", r.service), "#{context}: FALSE NEGATIVE in SBBF for service=#{r.service}")
      assert!(cidx.might_contain?("status", r.status), "#{context}: FALSE NEGATIVE in SBBF for status=#{r.status}")
      assert!(!cidx.prune?([Querious.col("trace_id").eq(r.trace_id)] of Querious::LogicalExpr), "#{context}: prune? false negative for trace_id=#{r.trace_id}")
      if body = r.body
        # Pick a substring token from body (>= 3 chars)
        tok = body.split(' ').first
        if tok.size >= 3
          assert!(cidx.trigram_might_contain?("body", tok), "#{context}: FALSE NEGATIVE in trigram for #{tok.inspect}")
        end
      end
    end

    # Absent sentinels MUST be pruned (test 10 distinct sentinels; SBBF/trigram FPP is tiny)
    pruned_traces = 0
    10.times do |i|
      sentinel = "#{ABSENT_TRACE}_#{i}"
      pruned_traces += 1 unless cidx.might_contain?("trace_id", sentinel)
    end
    assert!(pruned_traces >= 9, "#{context}: expected >= 9/10 absent trace_ids pruned, got #{pruned_traces}")
    assert!(!cidx.might_contain?("service", ABSENT_SVC), "#{context}: absent service sentinel was not pruned")
    assert!(!cidx.might_contain?("status", 999_999), "#{context}: absent status sentinel was not pruned")
    assert!(!cidx.trigram_might_contain?("body", ABSENT_BODY), "#{context}: absent body trigram sentinel was not pruned")
  end

  # Phase 1: Randomized state-machine model checker (70 ops) + DuckDB external Parquet verification + .cidx check.
  def run_state_machine_and_duckdb(tmp_dir : String) : Nil
    pool = Querious::Columnar::MemoryPool.new
    cold_dir = File.join(tmp_dir, "parquet_state_machine")
    Dir.mkdir_p(cold_dir)

    begin
      schema = make_schema
      cfg = Querious::Tiered::TieredConfig.new(
        table_name: "model_events",
        node_id: "node-a",
        cold_root: "warehouse",
        time_column: "ts",
        bloom_columns: ["trace_id", "service", "status"],
        trigram_columns: ["body"],
        fts_columns: [] of String,
        write_companion_index: true,
        write_fts_index: false,
        cold_format: Querious::Tiered::ColdFormat::Parquet,
        use_manifest: true,
        compaction_bucket_ns: HOUR_NS,
        compaction_grace_period: 1.hour,
        pitr_retention: 1.hour,
        target_cold_file_bytes: 64_i64 * 1024 * 1024,
      )

      store = Querious::IOStore::LocalObjectStore.new(cold_dir, durable: false)
      tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)

      rng = Random::PCG32.new(2026_7777_u64)
      next_id = 1_i64
      hot_rows = [] of RefRow
      cold_files = {} of String => ColdFileModel
      pitr_snapshots = {} of Int64 => Hash(String, ColdFileModel)
      duckdb_verified_paths = Set(String).new

      op_counts = {
        "append"          => 0,
        "hot_compact"     => 0,
        "flush"           => 0,
        "delete_pred"     => 0,
        "delete_rows"     => 0,
        "compact_cold"    => 0,
        "pitr_check"      => 0,
        "reopen"          => 0,
        "pitr_restore"    => 0,
        "retention_prune" => 0,
      }

      snapshot_current_cold = -> do
        if snap = tbl.latest_manifest(bypass_cache: true)
          ver = snap.snapshot_id.to_i64
          copied = {} of String => ColdFileModel
          cold_files.each { |k, v| copied[k] = v.dup_snapshot }
          pitr_snapshots[ver] = copied
        end
      end

      all_live_rows = -> do
        res = hot_rows.dup
        cold_files.each_value { |cf| res.concat(cf.live_rows) }
        res
      end

      all_cold_live_rows = ->(files_map : Hash(String, ColdFileModel)) do
        res = [] of RefRow
        files_map.each_value { |cf| res.concat(cf.live_rows) }
        res
      end

      do_append = ->(bucket_idx : Int32, count : Int32) do
        batch_rows = Array(RefRow).new(count) do |j|
          id = next_id
          next_id += 1_i64
          ts = BASE_TS_NS + bucket_idx.to_i64 * HOUR_NS + rng.rand(1_000_000_000).to_i64 + j.to_i64 * 1000_i64
          trace = sprintf("trace-%06d-%04x", id, rng.rand(65536))
          svc = SERVICES[rng.rand(SERVICES.size)]
          body = (rng.rand(5) == 0) ? nil : "#{BODY_TOKENS[rng.rand(BODY_TOKENS.size)]} req_#{id}"
          score = (rng.rand(4) == 0) ? nil : ((rng.rand(400) - 100).to_f64 * 0.25)
          status = STATUSES[rng.rand(STATUSES.size)]
          RefRow.new(ts, id, trace, svc, body, score, status)
        end
        batch = rows_to_batch(schema, pool, batch_rows)
        begin
          tbl.append(batch)
        ensure
          batch.release
        end
        hot_rows.concat(batch_rows)
        op_counts["append"] += 1
      end

      do_flush = ->(step_label : String) do
        return if hot_rows.empty?
        flushed = tbl.flush_to_cold(pool)
        assert!(flushed == hot_rows.size.to_i64, "#{step_label}: flush_to_cold returned #{flushed} != #{hot_rows.size}")
        manifest = tbl.latest_manifest(bypass_cache: true) || fail!("#{step_label}: missing manifest after flush")
        new_entries = manifest.files.reject { |e| cold_files.has_key?(e.path) }
        assert!(new_entries.size == 1, "#{step_label}: expected 1 newly flushed file, found #{new_entries.size}")
        new_path = new_entries[0].path
        cf = ColdFileModel.new(new_path, hot_rows.dup, order_known: true)
        cold_files[new_path] = cf
        hot_rows.clear
        op_counts["flush"] += 1
        snapshot_current_cold.call

        # Validate .cidx zero-FN + DuckDB external Parquet read on EVERY newly flushed file!
        verify_cidx_file!(tbl, store, new_path, cf.physical_rows, "#{step_label} cidx(#{File.basename(new_path)})")
        abs_path = File.join(cold_dir, new_path)
        verify_parquet_with_duckdb!(abs_path, cf.physical_rows, "#{step_label} duckdb(#{File.basename(new_path)})")
        duckdb_verified_paths << new_path
      end

      begin
        # Seed initial data across 3 hour buckets (0, 1, 2) so all ops have rich state early.
        3.times do |bkt|
          do_append.call(bkt, 12)
          do_flush.call("seed_bkt_#{bkt}")
        end

        # Run 70 randomized state-machine steps!
        70.times do |step|
          roll = rng.rand(100)

          if roll < 32
            # Append a small batch into bucket 0, 1, or 2
            bkt = rng.rand(3)
            cnt = 3 + rng.rand(12)
            do_append.call(bkt, cnt)
          elsif roll < 42
            # Hot-tier small-batch compaction
            tbl.hot.compact_small_batches(pool, target_rows: 1024, max_small_rows: 64, min_small_batches: 2)
            op_counts["hot_compact"] += 1
          elsif roll < 58
            # Flush hot tier to cold Parquet + .cidx
            do_flush.call("step_#{step}")
          elsif roll < 68
            # Predicate delete across both hot & cold
            svc = SERVICES[rng.rand(SERVICES.size)]
            st = STATUSES[rng.rand(STATUSES.size)]
            pred = Querious.col("service").eq(svc).and(Querious.col("status").eq(st))
            tbl.delete_where_predicate(pool, pred)
            hot_rows.reject! { |r| r.service == svc && r.status == st }
            cold_files.each_value do |cf|
              cf.mark_deleted_where { |r| r.service == svc && r.status == st }
            end
            op_counts["delete_pred"] += 1
            snapshot_current_cold.call
          elsif roll < 76
            # Direct row-offset deletion vector (delete_rows) on an uncompacted cold file
            candidates = cold_files.values.select { |cf| cf.order_known? && !cf.live_rows.empty? }
            unless candidates.empty?
              target = candidates[rng.rand(candidates.size)]
              live_offs = [] of Int64
              target.physical_rows.size.times do |idx|
                live_offs << idx.to_i64 unless target.deleted_offsets.includes?(idx.to_i64)
              end
              unless live_offs.empty?
                pick_n = Math.min(2, live_offs.size)
                chosen = [] of Int64
                pick_n.times { chosen << live_offs[rng.rand(live_offs.size)] }
                chosen.uniq!
                tbl.delete_rows(target.path, chosen)
                chosen.each { |off| target.deleted_offsets << off }
                op_counts["delete_rows"] += 1
                snapshot_current_cold.call
              end
            end
          elsif roll < 86
            # Cold compaction (merges files in same time bucket & physically purges deletion vectors!)
            before_files = cold_files.dup
            compacted = tbl.compact_cold(pool, min_files: 2)
            if compacted > 0
              manifest = tbl.latest_manifest(bypass_cache: true) || fail!("step_#{step}: missing manifest after compact_cold")
              current_paths = manifest.files.map(&.path).to_set
              removed_by_bkt = Hash(Int64, Array(ColdFileModel)).new { |h, k| h[k] = [] of ColdFileModel }
              before_files.each do |p, cf|
                unless current_paths.includes?(p)
                  bkt = cf.min_ts // HOUR_NS
                  removed_by_bkt[bkt] << cf
                  cold_files.delete(p)
                end
              end
              manifest.files.each do |entry|
                next if cold_files.has_key?(entry.path)
                min_t = entry.min_time_ns || fail!("step_#{step}: compacted entry missing min_time_ns")
                bkt = min_t // HOUR_NS
                merged_live = [] of RefRow
                removed_by_bkt[bkt].each { |old_cf| merged_live.concat(old_cf.live_rows) }
                new_cf = ColdFileModel.new(entry.path, merged_live, order_known: false)
                cold_files[entry.path] = new_cf

                # Verify compacted Parquet file via .cidx AND DuckDB!
                verify_cidx_file!(tbl, store, entry.path, merged_live, "step_#{step} compacted_cidx(#{File.basename(entry.path)})")
                verify_parquet_with_duckdb!(File.join(cold_dir, entry.path), merged_live, "step_#{step} compacted_duckdb(#{File.basename(entry.path)})")
                duckdb_verified_paths << entry.path
              end
              op_counts["compact_cold"] += 1
              snapshot_current_cold.call
            end
          elsif roll < 93
            # PITR historical snapshot verification (scan_at_version)
            unless pitr_snapshots.empty?
              vers = pitr_snapshots.keys
              chosen_ver = vers[rng.rand(vers.size)]
              actual_ver_rows = query_version_rows(tbl, chosen_ver, pool)
              expected_ver_rows = all_cold_live_rows.call(pitr_snapshots[chosen_ver])
              assert_rows_equal!(actual_ver_rows, expected_ver_rows, "step_#{step} PITR scan_at_version(#{chosen_ver})")
              op_counts["pitr_check"] += 1
            end
          else
            # Close & reopen from disk (flush hot first so all state is durable on disk)
            do_flush.call("step_#{step}_pre_reopen")
            tbl.release
            store.close
            store = Querious::IOStore::LocalObjectStore.new(cold_dir, durable: false)
            tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
            op_counts["reopen"] += 1
          end

          # Verify full sorted multiset row-for-row exact equality at EVERY step!
          actual_now = query_all_rows(tbl, pool)
          assert_rows_equal!(actual_now, all_live_rows.call, "step_#{step} full state check")
        end

        # Dedicated PITR restore_to_version check (pick an earlier snapshot, restore, verify 100% match!)
        do_flush.call("pre_pitr_restore")
        snaps = tbl.list_snapshots
        assert!(snaps.size >= 3, "Expected >= 3 PITR snapshots, got #{snaps.size}")
        target_snap_ver = snaps[snaps.size // 2].version
        expected_restored_cold = pitr_snapshots[target_snap_ver]
        tbl.restore_to_version(target_snap_ver)
        cold_files = {} of String => ColdFileModel
        expected_restored_cold.each { |k, v| cold_files[k] = v.dup_snapshot }
        op_counts["pitr_restore"] += 1
        assert_rows_equal!(query_all_rows(tbl, pool), all_live_rows.call, "after restore_to_version(#{target_snap_ver})")

        # Append one more batch in bucket 0 and bucket 2, flush, then test retention/TTL pruning!
        do_append.call(0, 6)
        do_flush.call("pre_retention_bkt0")
        do_append.call(2, 6)
        do_flush.call("pre_retention_bkt2")

        # Retention cutoff between bucket 0 and bucket 1: expires all files with max_time_ns < BASE_TS_NS + HOUR_NS
        cutoff_ns = BASE_TS_NS + HOUR_NS
        expected_expired = cold_files.values.select { |cf| cf.max_ts < cutoff_ns }.map(&.path)
        assert!(!expected_expired.empty?, "Expected at least 1 expired cold file for retention check")
        expired_count = tbl.run_retention(cutoff_ns)
        assert!(expired_count == expected_expired.size, "run_retention returned #{expired_count}, expected #{expected_expired.size}")
        expected_expired.each { |p| cold_files.delete(p) }
        op_counts["retention_prune"] += 1
        assert_rows_equal!(query_all_rows(tbl, pool), all_live_rows.call, "after run_retention")

        # Final close + reopen + verify every surviving cold Parquet file with DuckDB!
        tbl.release
        store.close
        store = Querious::IOStore::LocalObjectStore.new(cold_dir, durable: false)
        tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
        assert_rows_equal!(query_all_rows(tbl, pool), all_live_rows.call, "final reopened verification")

        final_manifest = tbl.latest_manifest(bypass_cache: true) || fail!("Missing final manifest")
        assert!(final_manifest.files.size == cold_files.size, "Final manifest file count mismatch")
        final_manifest.files.each do |entry|
          cf = cold_files[entry.path]
          verify_parquet_with_duckdb!(File.join(cold_dir, entry.path), cf.physical_rows, "final duckdb(#{File.basename(entry.path)})")
        end

        puts "  [PASS] Phase 1: 70-step randomized state-machine model check (ops=#{op_counts}, final_rows=#{all_live_rows.call.size})"
        puts "  [PASS] Phase 1: DuckDB external Parquet verifier (#{duckdb_verified_paths.size} flushed/compacted Parquet files 100% matched)"
      ensure
        tbl.release
        store.close
      end

      assert!(pool.used_bytes == 0_i64, "Phase 1 MemoryPool leak: used_bytes=#{pool.used_bytes}")
      assert!(pool.live_allocations == 0_i64, "Phase 1 MemoryPool leak: live_allocations=#{pool.live_allocations}")
      puts "  [PASS] Phase 1: MemoryPool zero leaks (used_bytes=0, live_allocations=0)"
    ensure
      pool.trim_cache
    end
  end

  # Phase 2: Dedicated v4 .cidx per-chunk SBBF validation (zero false negatives & chunk pruning).
  def run_cidx_v4_chunk_sbbf_validation(tmp_dir : String) : Nil
    pool = Querious::Columnar::MemoryPool.new
    vortex_dir = File.join(tmp_dir, "vortex_cidx_v4")
    Dir.mkdir_p(vortex_dir)

    begin
      schema = make_schema
      chunk_rows = 128
      total_rows = 640 # 5 chunks of 128 rows each
      cfg = Querious::Tiered::TieredConfig.new(
        table_name: "chunk_sbbf_events",
        node_id: "node-v4",
        cold_root: "vortex_cold",
        time_column: "ts",
        bloom_columns: ["trace_id", "service", "status"],
        trigram_columns: ["body"],
        fts_columns: [] of String,
        write_companion_index: true,
        write_fts_index: false,
        cold_format: Querious::Tiered::ColdFormat::Vortex,
        vortex_options: Querious::Vortex::WriterOptions.new(chunk_rows: chunk_rows),
        use_manifest: true,
      )

      store = Querious::IOStore::LocalObjectStore.new(vortex_dir, durable: false)
      tbl = Querious::Tiered::TieredTable.new(schema, store, cfg)
      begin
        rows = Array(RefRow).new(total_rows) do |i|
          chunk_idx = i // chunk_rows
          RefRow.new(
            ts: BASE_TS_NS + i.to_i64 * 1_000_000_i64,
            id: (i + 1).to_i64,
            trace_id: sprintf("v4trace-c%d-r%04d", chunk_idx, i),
            service: "svc_chunk_#{chunk_idx}",
            body: "chunk_#{chunk_idx}_token_#{i % 16} payload_event",
            score: (i % 7 == 0) ? nil : (i.to_f64 * 0.5),
            status: 1000 + chunk_idx,
          )
        end

        batch = rows_to_batch(schema, pool, rows)
        begin
          tbl.append(batch)
        ensure
          batch.release
        end
        flushed = tbl.flush_to_cold(pool)
        assert!(flushed == total_rows.to_i64, "v4 Vortex flush returned #{flushed} != #{total_rows}")

        manifest = tbl.latest_manifest(bypass_cache: true) || fail!("v4 Vortex missing manifest")
        assert!(manifest.files.size == 1, "Expected 1 flushed Vortex file")
        cold_path = manifest.files[0].path

        # Inspect raw .cidx header -> MUST be v4 with per-chunk SBBFs!
        cidx_raw = store.get(Querious::Tiered::TieredTable.cidx_path_for(cold_path))
        assert!(cidx_raw[0, 4] == Querious::Tiered::CompanionIndex::MAGIC, "v4 .cidx bad magic")
        ver = IO::ByteFormat::LittleEndian.decode(UInt16, cidx_raw[4, 2])
        assert!(ver == Querious::Tiered::CompanionIndex::FORMAT_VERSION_V4, "Expected .cidx v4, got v#{ver}")

        cidx = tbl.load_companion_index(cold_path) || fail!("Failed to load v4 .cidx")
        assert!(cidx.has_chunk_sbbfs?, "Expected .cidx v4 has_chunk_sbbfs? == true")
        assert!(cidx.chunk_size == chunk_rows, "Expected chunk_size=#{chunk_rows}, got #{cidx.chunk_size}")
        assert!(cidx.num_chunks == 5, "Expected num_chunks=5, got #{cidx.num_chunks}")

        # Verify ZERO FALSE NEGATIVES at BOTH file-level AND chunk-level across ALL 640 rows!
        total_matching_chunks = 0
        rows.each_with_index do |r, idx|
          expected_chunk = idx // chunk_rows
          assert!(cidx.might_contain?("trace_id", r.trace_id), "v4 file SBBF false negative on #{r.trace_id}")
          assert!(cidx.might_contain?("service", r.service), "v4 file SBBF false negative on #{r.service}")
          assert!(cidx.might_contain?("status", r.status), "v4 file SBBF false negative on #{r.status}")

          filter = Querious::Tiered::CompanionIndexFilter.compile(
            [Querious.col("trace_id").eq(r.trace_id)] of Querious::LogicalExpr,
            time_column: "ts",
          )
          matched = cidx.matching_chunks(filter) || fail!("v4 matching_chunks returned nil for trace_id=#{r.trace_id}")
          assert!(
            matched.includes?(expected_chunk),
            "v4 chunk SBBF FALSE NEGATIVE: trace_id=#{r.trace_id} belongs to chunk #{expected_chunk}, got #{matched}"
          )
          total_matching_chunks += matched.size
        end

        avg_chunks = total_matching_chunks.to_f64 / total_rows.to_f64
        assert!(avg_chunks < 1.25, "v4 chunk SBBF pruning too weak: avg_chunks=#{avg_chunks} (expected ~1.0)")

        # Verify absent sentinels are pruned at BOTH file level and chunk level!
        absent_pruned_file = 0
        absent_pruned_chunk = 0
        50.times do |i|
          sentinel = sprintf("v4trace-ABSENT-%06d", i)
          absent_pruned_file += 1 unless cidx.might_contain?("trace_id", sentinel)
          flt = Querious::Tiered::CompanionIndexFilter.compile(
            [Querious.col("trace_id").eq(sentinel)] of Querious::LogicalExpr,
            time_column: "ts",
          )
          m = cidx.matching_chunks(flt)
          absent_pruned_chunk += 1 if m && m.empty?
        end
        assert!(absent_pruned_file >= 45, "Expected >= 45/50 absent sentinels pruned at file level, got #{absent_pruned_file}")
        assert!(absent_pruned_chunk >= 45, "Expected >= 45/50 absent sentinels pruned at chunk level, got #{absent_pruned_chunk}")

        # Verify point-lookup SQL query against the multi-chunk Vortex table returns exact rows
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        session.register_table("chunk_sbbf_events", tbl)
        [0, 127, 128, 300, 639].each do |target_i|
          expected = rows[target_i]
          res_batches = session.collect(session.sql("SELECT * FROM chunk_sbbf_events WHERE trace_id = '#{expected.trace_id}'"))
          begin
            got = extract_rows(res_batches)
            assert_rows_equal!(got, [expected], "v4 Vortex point query idx=#{target_i}")
          ensure
            res_batches.each(&.release)
          end
        end

        puts "  [PASS] Phase 2: .cidx v4 per-chunk SBBF zero-FN validation (640 rows / 5 chunks, avg_matched_chunks=#{sprintf("%.3f", avg_chunks)}, absent_pruned=#{absent_pruned_chunk}/50)"
      ensure
        tbl.release
        store.close
      end

      assert!(pool.used_bytes == 0_i64, "Phase 2 MemoryPool leak: used_bytes=#{pool.used_bytes}")
      assert!(pool.live_allocations == 0_i64, "Phase 2 MemoryPool leak: live_allocations=#{pool.live_allocations}")
      puts "  [PASS] Phase 2: MemoryPool zero leaks (used_bytes=0, live_allocations=0)"
    ensure
      pool.trim_cache
    end
  end

  def run_all : Nil
    mode = {% if flag?(:execution_context) %} "execution_context" {% else %} "standard" {% end %}
    puts "=== Querious::Tiered State-Machine, .cidx v4 & DuckDB Validation (#{mode}) ==="

    tmp_dir = File.tempname("querious_tiered_interop")
    Dir.mkdir_p(tmp_dir)
    begin
      run_state_machine_and_duckdb(tmp_dir)
      run_cidx_v4_chunk_sbbf_validation(tmp_dir)
      puts "=== ALL Querious::Tiered interop checks PASSED ==="
    ensure
      FileUtils.rm_rf(tmp_dir)
    end
  end
end

TieredStorageInteropValidator.run_all
