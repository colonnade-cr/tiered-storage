require "querious-parquet"
require "querious-vortex"
require "./query_scope"
require "./manifest"

module Querious
  module Tiered
    # Definition of a single downsampling/rollup resolution tier (e.g. 1m, 5m, 1h).
    struct RollupTier
      getter name : String
      getter interval_ns : Int64
      getter min_range_ns : Int64
      getter retention_ns : Int64?

      def initialize(
        @name : String,
        @interval_ns : Int64,
        @min_range_ns : Int64,
        @retention_ns : Int64? = nil,
      )
        raise ArgumentError.new("RollupTier name cannot be empty") if @name.empty?
        raise ArgumentError.new("RollupTier interval_ns must be > 0") if @interval_ns <= 0_i64
        raise ArgumentError.new("RollupTier min_range_ns must be >= 0") if @min_range_ns < 0_i64
      end
    end

    # Configuration for automatic metric downsampling / pre-aggregated rollups.
    struct RollupConfig
      ONE_MINUTE_NS =     60_000_000_000_i64
      FIVE_MIN_NS   =    300_000_000_000_i64
      ONE_HOUR_NS   =  3_600_000_000_000_i64
      ONE_DAY_NS    = 86_400_000_000_000_i64

      getter table_name : String
      getter cold_root : String
      getter time_column : String
      getter series_column : String
      getter value_column : String
      getter tenant_column : String?
      getter tiers : Array(RollupTier)
      getter use_vortex : Bool
      getter parquet_options : IOFormat::Parquet::WriterOptions
      getter vortex_options : Vortex::WriterOptions

      def initialize(
        @table_name : String = "metrics",
        @cold_root : String = "",
        @time_column : String = "ts",
        @series_column : String = "series_id",
        @value_column : String = "value",
        @tenant_column : String? = "tenant_id",
        tiers : Array(RollupTier)? = nil,
        @use_vortex : Bool = false,
        @parquet_options : IOFormat::Parquet::WriterOptions = IOFormat::Parquet::WriterOptions.new,
        @vortex_options : Vortex::WriterOptions = Vortex::WriterOptions.new,
      )
        @tiers = (tiers || RollupConfig.default_tiers).sort_by(&.interval_ns)
        raise ArgumentError.new("RollupConfig requires at least one tier") if @tiers.empty?
      end

      def self.default_tiers : Array(RollupTier)
        [
          RollupTier.new("1m", ONE_MINUTE_NS, min_range_ns: 6_i64 * ONE_HOUR_NS),
          RollupTier.new("5m", FIVE_MIN_NS, min_range_ns: 3_i64 * ONE_DAY_NS),
          RollupTier.new("1h", ONE_HOUR_NS, min_range_ns: 14_i64 * ONE_DAY_NS),
        ]
      end
    end

    # Automatic downsampling & rollup manager that computes pre-aggregated rollup
    # batches `(tenant_id, series_id, bucket_start_ns, min_val, max_val, sum_val,
    # count_val, last_val)` from raw metric batches, persists them as immutable
    # cold files under `_rollups/{interval}/`, and answers 30d/90d/1y range queries
    # directly from the appropriate rollup tier.
    class RollupManager
      private record BucketKey, tenant_id : String, series_id : String, bucket_start_ns : Int64

      private class BucketAcc
        property min_val : Float64
        property max_val : Float64
        property sum_val : Float64
        property count_val : Int64
        property last_val : Float64
        property last_ts : Int64
        property last_seq : Int64

        def initialize(val : Float64, ts : Int64, seq : Int64)
          @min_val = val
          @max_val = val
          @sum_val = val
          @count_val = 1_i64
          @last_val = val
          @last_ts = ts
          @last_seq = seq
        end

        def add(val : Float64, ts : Int64, seq : Int64) : Nil
          @min_val = val if val < @min_val
          @max_val = val if val > @max_val
          @sum_val += val
          @count_val += 1_i64
          if ts > @last_ts || (ts == @last_ts && seq >= @last_seq)
            @last_ts = ts
            @last_seq = seq
            @last_val = val
          end
        end

        def merge(min_v : Float64, max_v : Float64, sum_v : Float64, count_v : Int64, last_v : Float64, order_seq : Int64) : Nil
          @min_val = min_v if min_v < @min_val
          @max_val = max_v if max_v > @max_val
          @sum_val += sum_v
          @count_val += count_v
          if order_seq >= @last_seq
            @last_seq = order_seq
            @last_val = last_v
          end
        end
      end

      private class RollupSingleBatchStream < RecordBatchStream
        getter schema : Columnar::Schema
        @batch : Columnar::RecordBatch?
        @watermark_sent = false
        @closed = false

        def initialize(@schema : Columnar::Schema, batch : Columnar::RecordBatch)
          @batch = batch
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed
          if b = @batch
            @batch = nil
            return b
          end
          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end
          @closed = true
          EndOfStream.new
        end

        def close : Nil
          return if @closed
          @closed = true
          if b = @batch
            @batch = nil
            b.release
          end
        end
      end

      getter store : IOStore::ObjectStore
      getter config : RollupConfig
      getter node_id : String
      getter rollup_schema : Columnar::Schema

      @seq = Atomic(UInt64).new(0_u64)
      @manifest_mutex = Mutex.new
      @manifests = {} of String => ManifestStore

      def initialize(
        @store : IOStore::ObjectStore,
        @config : RollupConfig,
        @node_id : String = "local",
      )
        @rollup_schema = RollupManager.build_rollup_schema
      end

      def self.build_rollup_schema : Columnar::Schema
        Columnar::Schema.new([
          Columnar::Field.new("tenant_id", Columnar::DataType.utf8_view, nullable: false),
          Columnar::Field.new("series_id", Columnar::DataType.utf8_view, nullable: false),
          Columnar::Field.new("bucket_start_ns", Columnar::DataType.int64, nullable: false),
          Columnar::Field.new("min_val", Columnar::DataType.float64, nullable: false),
          Columnar::Field.new("max_val", Columnar::DataType.float64, nullable: false),
          Columnar::Field.new("sum_val", Columnar::DataType.float64, nullable: false),
          Columnar::Field.new("count_val", Columnar::DataType.int64, nullable: false),
          Columnar::Field.new("last_val", Columnar::DataType.float64, nullable: false),
        ])
      end

      def rollup_dir(tier_name : String) : String
        StorePaths.join(@config.cold_root, @config.table_name, "_rollups", tier_name)
      end

      def manifest_store_for(tier_name : String) : ManifestStore
        @manifest_mutex.synchronize do
          @manifests[tier_name] ||= ManifestStore.new(
            @store,
            StorePaths.join(rollup_dir(tier_name), "_manifest"),
          )
        end
      end

      # Selects the coarsest rollup tier whose `min_range_ns <= time_range_ns`,
      # or `nil` if raw high-resolution data should be queried directly.
      def select_rollup_tier(time_range_ns : Int64) : RollupTier?
        selected : RollupTier? = nil
        @config.tiers.each do |tier|
          if time_range_ns >= tier.min_range_ns
            selected = tier
          end
        end
        selected
      end

      # Computes a pre-aggregated rollup `RecordBatch` for a single `interval_ns`
      # from a raw metric batch. Caller owns and must `#release` the returned batch.
      def compute_rollup_batch(
        raw_batch : Columnar::RecordBatch,
        interval_ns : Int64,
        pool : Columnar::MemoryPool,
        default_tenant_id : String = "default",
      ) : Columnar::RecordBatch
        raise ArgumentError.new("interval_ns must be > 0") if interval_ns <= 0_i64

        schema = raw_batch.schema
        ts_idx = schema.index_of?(@config.time_column) ||
                 raise Error.new("Rollup time column #{@config.time_column.inspect} not found in batch schema")
        series_idx = schema.index_of?(@config.series_column) ||
                     raise Error.new("Rollup series column #{@config.series_column.inspect} not found in batch schema")
        val_idx = schema.index_of?(@config.value_column) ||
                  raise Error.new("Rollup value column #{@config.value_column.inspect} not found in batch schema")
        tenant_idx = @config.tenant_column.try { |tc| schema.index_of?(tc) }

        ts_col = raw_batch[ts_idx]
        series_col = raw_batch[series_idx]
        val_col = raw_batch[val_idx]
        tenant_col = tenant_idx ? raw_batch[tenant_idx] : nil

        sel = raw_batch.selection
        rc = raw_batch.row_count
        accs = Hash(BucketKey, BucketAcc).new

        rc.times do |i|
          phys = sel ? sel[i].to_i32 : i
          next if ts_col.null?(phys) || series_col.null?(phys) || val_col.null?(phys)

          ts = extract_int64(ts_col, phys)
          val = extract_float64(val_col, phys)
          next if ts.nil? || val.nil? || val.nan?

          sid = extract_string(series_col, phys)
          tid = if tc = tenant_col
                  tc.null?(phys) ? default_tenant_id : extract_string(tc, phys)
                else
                  default_tenant_id
                end

          bucket_start = (ts // interval_ns) * interval_ns
          key = BucketKey.new(tid, sid, bucket_start)
          if acc = accs[key]?
            acc.add(val, ts, i.to_i64)
          else
            accs[key] = BucketAcc.new(val, ts, i.to_i64)
          end
        end

        build_batch_from_accs(accs, pool)
      end

      # Computes and persists rollup cold files for every configured tier under
      # `_rollups/{tier.name}/`. Returns a map of `tier_name => persisted_path`.
      def ingest_batch(
        raw_batch : Columnar::RecordBatch,
        pool : Columnar::MemoryPool,
        tenant_id : String = "default",
      ) : Hash(String, String)
        written = {} of String => String
        return written if raw_batch.row_count == 0

        @config.tiers.each do |tier|
          rollup = compute_rollup_batch(raw_batch, tier.interval_ns, pool, default_tenant_id: tenant_id)
          begin
            next if rollup.row_count == 0
            path = persist_rollup_batch(tier, rollup, tenant_id, pool)
            written[tier.name] = path
          ensure
            rollup.release
          end
        end

        written
      end

      # Lists persisted rollup cold files for `tier_name` (optionally filtered by `tenant_id`).
      def list_rollup_files(tier_name : String, tenant_id : String? = nil) : Array(String)
        snap = manifest_store_for(tier_name).load_latest
        return [] of String unless snap
        paths = [] of String
        snap.files.each do |entry|
          next if tenant_id && entry.tenant_id != tenant_id
          paths << entry.path
        end
        paths.sort!
        paths
      end

      # Queries pre-aggregated rollup data across `[start_ns, end_ns]` (inclusive),
      # automatically selecting the appropriate tier for `end_ns - start_ns` unless
      # `tier` is explicitly provided, and merging overlapping buckets across files.
      # Caller owns and must `#release` the returned `RecordBatch`.
      def query_rollup(
        start_ns : Int64,
        end_ns : Int64,
        pool : Columnar::MemoryPool,
        tenant_id : String? = nil,
        series_id : String? = nil,
        tier : RollupTier? = nil,
      ) : Columnar::RecordBatch
        selected = tier || select_rollup_tier(end_ns - start_ns) || @config.tiers.first
        snap = manifest_store_for(selected.name).load_latest
        return build_batch_from_accs({} of BucketKey => BucketAcc, pool) unless snap

        candidates = snap.files.select do |entry|
          next false if tenant_id && entry.tenant_id != tenant_id
          if (fmin = entry.min_time_ns) && (fmax = entry.max_time_ns)
            next false if fmax < start_ns || fmin > end_ns
          end
          true
        end
        candidates.sort_by!(&.path)

        accs = Hash(BucketKey, BucketAcc).new
        ctx = TaskContext.new(RuntimeEnv.new(memory_pool: pool))
        order_seq = 0_i64

        candidates.each do |entry|
          stream = begin
            open_rollup_stream(entry.path, ctx)
          rescue IOStore::NotFoundError | File::NotFoundError
            next
          end

          stream.each_batch do |batch|
            begin
              tid_col = batch["tenant_id"].as(Columnar::Utf8ViewArray)
              sid_col = batch["series_id"].as(Columnar::Utf8ViewArray)
              bkt_col = batch["bucket_start_ns"].as(Columnar::Int64Array)
              min_col = batch["min_val"].as(Columnar::Float64Array)
              max_col = batch["max_val"].as(Columnar::Float64Array)
              sum_col = batch["sum_val"].as(Columnar::Float64Array)
              cnt_col = batch["count_val"].as(Columnar::Int64Array)
              lst_col = batch["last_val"].as(Columnar::Float64Array)

              sel = batch.selection
              batch.row_count.times do |i|
                phys = sel ? sel[i].to_i32 : i
                bkt = bkt_col.raw_value(phys)
                next if bkt < start_ns || bkt > end_ns

                tid = String.new(tid_col.raw_bytes(phys))
                next if tenant_id && tid != tenant_id

                sid = String.new(sid_col.raw_bytes(phys))
                next if series_id && sid != series_id

                min_v = min_col.raw_value(phys)
                max_v = max_col.raw_value(phys)
                sum_v = sum_col.raw_value(phys)
                cnt_v = cnt_col.raw_value(phys)
                lst_v = lst_col.raw_value(phys)
                order_seq += 1_i64

                key = BucketKey.new(tid, sid, bkt)
                if acc = accs[key]?
                  acc.merge(min_v, max_v, sum_v, cnt_v, lst_v, order_seq)
                else
                  acc = BucketAcc.new(min_v, bkt, order_seq)
                  acc.max_val = max_v
                  acc.sum_val = sum_v
                  acc.count_val = cnt_v
                  acc.last_val = lst_v
                  accs[key] = acc
                end
              end
            ensure
              batch.release
            end
          end
        end

        build_batch_from_accs(accs, pool)
      end

      # Deletes all rollup files belonging to `tenant_id` across all rollup tiers.
      def delete_tenant(tenant_id : String) : Int32
        deleted_total = 0
        @config.tiers.each do |tier|
          ms = manifest_store_for(tier.name)
          paths = [] of String
          ms.commit do |cur|
            removed = cur.files.select { |f| f.tenant_id == tenant_id }
            next nil if removed.empty?
            removed.each { |e| paths.concat(e.all_object_paths) }
            cur.files.reject! { |f| f.tenant_id == tenant_id }
            cur
          end
          unless paths.empty?
            @store.delete_many(paths)
            deleted_total += paths.size
          end
        end
        deleted_total
      end

      private def persist_rollup_batch(
        tier : RollupTier,
        batch : Columnar::RecordBatch,
        tenant_id : String,
        pool : Columnar::MemoryPool,
      ) : String
        io = IO::Memory.new
        stream = RollupSingleBatchStream.new(@rollup_schema, batch.retain)
        if @config.use_vortex
          Vortex::Writer.write_stream(stream, io, pool, @config.vortex_options)
        else
          IOFormat::Parquet::Writer.write_stream(stream, io, pool, @config.parquet_options)
        end
        cold_bytes = io.to_slice

        bkt_col = batch["bucket_start_ns"].as(Columnar::Int64Array)
        min_t : Int64? = nil
        max_t : Int64? = nil
        batch.row_count.times do |i|
          v = bkt_col.raw_value(i)
          min_t = v if min_t.nil? || v < min_t
          max_t = v if max_t.nil? || v > max_t
        end

        seq = @seq.add(1_u64) + 1_u64
        ext = @config.use_vortex ? ".vortex" : ".parquet"
        path = StorePaths.join(
          rollup_dir(tier.name),
          tenant_id,
          "part-#{@node_id}-#{seq.to_s.rjust(16, '0')}#{ext}",
        )
        @store.put(path, cold_bytes)

        entry = ManifestFileEntry.new(
          path: path,
          tenant_id: tenant_id,
          node_id: @node_id,
          format: @config.use_vortex ? "vortex" : "parquet",
          min_time_ns: min_t,
          max_time_ns: max_t,
          row_count: batch.row_count.to_i64,
          size_bytes: cold_bytes.size.to_i64,
        )
        manifest_store_for(tier.name).commit do |snap|
          snap.files << entry
          snap
        end

        path
      end

      private def open_rollup_stream(path : String, ctx : TaskContext) : RecordBatchStream
        if path.ends_with?(".vortex")
          meta = Vortex::Reader.read_metadata(@store, path)
          Vortex::VortexScanExec.new(@store, path, meta, meta.schema, pool: ctx.memory_pool).execute(0, ctx)
        else
          meta = IOFormat::Parquet::Reader.read_metadata(@store, path)
          IOFormat::Parquet::ParquetScanExec.new(@store, path, meta, @rollup_schema).execute(0, ctx)
        end
      end

      private def build_batch_from_accs(
        accs : Hash(BucketKey, BucketAcc),
        pool : Columnar::MemoryPool,
      ) : Columnar::RecordBatch
        keys = accs.keys
        keys.sort! do |a, b|
          c = a.tenant_id <=> b.tenant_id
          next c if c != 0
          c = a.series_id <=> b.series_id
          next c if c != 0
          a.bucket_start_ns <=> b.bucket_start_ns
        end

        n = keys.size
        tenants = Array(String).new(n)
        series = Array(String).new(n)
        buckets = Array(Int64).new(n)
        mins = Array(Float64).new(n)
        maxs = Array(Float64).new(n)
        sums = Array(Float64).new(n)
        counts = Array(Int64).new(n)
        lasts = Array(Float64).new(n)

        keys.each do |k|
          acc = accs[k]
          tenants << k.tenant_id
          series << k.series_id
          buckets << k.bucket_start_ns
          mins << acc.min_val
          maxs << acc.max_val
          sums << acc.sum_val
          counts << acc.count_val
          lasts << acc.last_val
        end

        cols = [
          Columnar::Utf8ViewArray.from_values(tenants, pool: pool),
          Columnar::Utf8ViewArray.from_values(series, pool: pool),
          Columnar::Int64Array.from_values(buckets, pool: pool),
          Columnar::Float64Array.from_values(mins, pool: pool),
          Columnar::Float64Array.from_values(maxs, pool: pool),
          Columnar::Float64Array.from_values(sums, pool: pool),
          Columnar::Int64Array.from_values(counts, pool: pool),
          Columnar::Float64Array.from_values(lasts, pool: pool),
        ] of Columnar::ColumnArray

        Columnar::RecordBatch.new(@rollup_schema, cols, n, nil)
      end

      private def extract_int64(col : Columnar::ColumnArray, row : Int32) : Int64?
        case col
        when Columnar::Int64Array  then col.raw_value(row)
        when Columnar::Int32Array  then col.raw_value(row).to_i64
        when Columnar::UInt64Array then col.raw_value(row).to_i64!
        when Columnar::UInt32Array then col.raw_value(row).to_i64
        else                            nil
        end
      end

      private def extract_float64(col : Columnar::ColumnArray, row : Int32) : Float64?
        case col
        when Columnar::Float64Array then col.raw_value(row)
        when Columnar::Float32Array then col.raw_value(row).to_f64
        when Columnar::Int64Array   then col.raw_value(row).to_f64
        when Columnar::Int32Array   then col.raw_value(row).to_f64
        when Columnar::UInt64Array  then col.raw_value(row).to_f64
        when Columnar::UInt32Array  then col.raw_value(row).to_f64
        else                             nil
        end
      end

      private def extract_string(col : Columnar::ColumnArray, row : Int32) : String
        case col
        when Columnar::Utf8ViewArray then String.new(col.raw_bytes(row))
        when Columnar::Int64Array    then col.raw_value(row).to_s
        when Columnar::UInt64Array   then col.raw_value(row).to_s
        when Columnar::Int32Array    then col.raw_value(row).to_s
        else                              ""
        end
      end
    end
  end
end
