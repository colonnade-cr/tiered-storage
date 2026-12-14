require "querious-parquet"
require "querious-vortex"
require "./query_scope"
require "./companion_index"
require "./object_wal"
require "./batch_chain"

module Querious
  module Tiered
    # On-disk columnar file format for cold-tier files.
    enum ColdFormat : UInt8
      Parquet
      Vortex
    end

    # On-disk directory layout for cold-tier files.
    enum ColdLayout : UInt8
      # `{cold_root}/{node_id}/cold/{table_name}/part-{20-digit-seq}.{parquet|vortex}`
      NodePrefixed
      # Swift/Rust Sequins Hive-partitioned layout:
      # `{cold_root}/{hive_prefix}/year=YYYY/month=MM/day=DD/{ts_nanos}-{node_id}-{seq}.{vortex|parquet}`
      HivePartitioned
    end

    # Configuration for a `TieredTable` (hot `BatchChain` + cold Parquet/Vortex +
    # optional co-located Bloom/Trigram `CompanionIndex` skip indexes).
    struct TieredConfig
      getter table_name : String
      getter node_id : String
      getter cold_root : String
      getter time_column : String?
      getter bloom_columns : Array(String)
      getter trigram_columns : Array(String)
      getter hot_max_rows : Int64
      getter retention_ns : Int64?
      getter parquet_options : IOFormat::Parquet::WriterOptions
      getter vortex_options : Vortex::WriterOptions
      getter cold_format : ColdFormat
      getter cold_layout : ColdLayout
      getter hive_prefix : String?
      getter? write_companion_index : Bool

      def initialize(
        @table_name : String,
        @node_id : String = "local",
        @cold_root : String = "",
        @time_column : String? = nil,
        @bloom_columns : Array(String) = [] of String,
        @trigram_columns : Array(String) = [] of String,
        @hot_max_rows : Int64 = 50_000_i64,
        @retention_ns : Int64? = nil,
        @parquet_options : IOFormat::Parquet::WriterOptions = IOFormat::Parquet::WriterOptions.new,
        @vortex_options : Vortex::WriterOptions = Vortex::WriterOptions.new,
        @cold_format : ColdFormat = ColdFormat::Parquet,
        @cold_layout : ColdLayout = ColdLayout::NodePrefixed,
        @hive_prefix : String? = nil,
        write_companion_index : Bool? = nil,
      )
        @write_companion_index = write_companion_index.nil? ? @cold_layout.node_prefixed? : write_companion_index
      end

      def effective_hive_prefix : String
        (@hive_prefix || @table_name).strip('/')
      end
    end

    # Internal single-batch stream feeding `Parquet::Writer` / `Vortex::Writer` with
    # deterministic cleanup on early exit or error.
    private class SingleBatchStream < RecordBatchStream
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

    # Schema-adapting wrapper stream that maps a cold file's physical columns by name
    # into the caller's expected projected schema (filling missing columns with nulls).
    private class SchemaAdaptStream < RecordBatchStream
      getter schema : Columnar::Schema
      @inner : RecordBatchStream
      @col_map : Array(Int32?)
      @pool : Columnar::MemoryPool
      @closed = false

      def initialize(
        @schema : Columnar::Schema,
        @inner : RecordBatchStream,
        @col_map : Array(Int32?),
        @pool : Columnar::MemoryPool,
      )
      end

      def next_message : StreamMessage
        return EndOfStream.new if @closed
        msg = @inner.next_message
        case msg
        when Columnar::RecordBatch
          begin
            rc = msg.row_count
            cols = Array(Columnar::ColumnArray).new(@schema.size)
            begin
              @schema.fields.each_with_index do |field, i|
                if src_idx = @col_map[i]
                  cols << msg[src_idx].retain
                else
                  cols << build_null_column(field.data_type, rc, @pool)
                end
              end
              Columnar::RecordBatch.new(@schema, cols, rc, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            end
          ensure
            msg.release
          end
        when EndOfStream
          @closed = true
          msg
        else
          msg
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        @inner.close
      end

      private def build_null_column(dt : Columnar::DataType, len : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
        vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)
        len.times { vb.append(false) }
        val = vb.finish

        case dt.kind
        when .utf8_view?, .binary_view?
          val.try(&.release)
          b = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
          begin
            len.times { b.append_null }
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .boolean?
          words = Columnar::ValidityBitmap.words_for_bits(len)
          vbuf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(vbuf, 0, len), val, len)
        when .int8?  then Columnar::Int8Array.new(Columnar::AlignedBuffer.allocate(len, pool: pool, zero: true), len, val, dt)
        when .int16? then Columnar::Int16Array.new(Columnar::AlignedBuffer.allocate(len * 2, pool: pool, zero: true), len, val, dt)
        when .int32?, .date32?
          Columnar::Int32Array.new(Columnar::AlignedBuffer.allocate(len * 4, pool: pool, zero: true), len, val, dt)
        when .int64?, .timestamp?, .duration?
          Columnar::Int64Array.new(Columnar::AlignedBuffer.allocate(len * 8, pool: pool, zero: true), len, val, dt)
        when .uint8?   then Columnar::UInt8Array.new(Columnar::AlignedBuffer.allocate(len, pool: pool, zero: true), len, val, dt)
        when .uint16?  then Columnar::UInt16Array.new(Columnar::AlignedBuffer.allocate(len * 2, pool: pool, zero: true), len, val, dt)
        when .uint32?  then Columnar::UInt32Array.new(Columnar::AlignedBuffer.allocate(len * 4, pool: pool, zero: true), len, val, dt)
        when .uint64?  then Columnar::UInt64Array.new(Columnar::AlignedBuffer.allocate(len * 8, pool: pool, zero: true), len, val, dt)
        when .float32? then Columnar::Float32Array.new(Columnar::AlignedBuffer.allocate(len * 4, pool: pool, zero: true), len, val, dt)
        when .float64? then Columnar::Float64Array.new(Columnar::AlignedBuffer.allocate(len * 8, pool: pool, zero: true), len, val, dt)
        when .list?
          obuf = Columnar::AlignedBuffer.allocate((len + 1) * 4, pool: pool, zero: true)
          elem_dt = dt.child_types.try(&.first?) || Columnar::DataType.int64
          vals = Vortex::Codec.build_empty_array(Vortex::DType.from_data_type(elem_dt, true), pool)
          Columnar::ListArray.new(obuf, vals, len, val, 0, dt)
        else
          val.try(&.release)
          Vortex::Codec.build_empty_array(Vortex::DType.from_data_type(dt, true), pool)
        end
      end
    end

    # Generalized Hot/Cold Tiered Storage `TableProvider`.
    #
    # - **Hot tier**: thread-safe `BatchChain` of immutable off-GC `RecordBatch`es.
    # - **Cold tier**: immutable Apache Parquet or Vortex 0.76 (`.vortex`) files in
    #   any `IOStore::ObjectStore`, supporting both per-node prefixed layout
    #   (`{cold_root}/{node_id}/cold/{table_name}/part-<seq>.{parquet|vortex}`) and
    #   Swift/Rust Sequins Hive-partitioned layout
    #   (`{cold_root}/{hive_prefix}/year=YYYY/month=MM/day=DD/{ts}-{node_id}-{seq}.vortex`),
    #   plus optional co-located `.cidx` `CompanionIndex` skip indexes.
    # - **Write-then-evict flush**: writes cold files before flipping `flushed = true`
    #   and evicting/releasing hot batches, guaranteeing zero double-counting and zero data loss.
    class TieredTable
      include TableProvider

      PART_PREFIX = "part-"
      PQ_SUFFIX   = ".parquet"
      VTX_SUFFIX  = ".vortex"
      CIDX_SUFFIX = ".cidx"

      getter schema : Columnar::Schema
      getter store : IOStore::ObjectStore
      getter config : TieredConfig
      getter hot : BatchChain
      getter wal : ObjectWal?

      @flush_mutex = Mutex.new
      @transition_mutex = Mutex.new
      @cache_mutex = Mutex.new
      @part_seq : Atomic(UInt64)
      @cold_files_cache : Array(String)? = nil
      @cold_files_cached_at : Time::Instant? = nil
      @cold_files_cache_ttl : Time::Span = 2.seconds
      @vortex_meta_cache = {} of String => Vortex::FileMetadata
      @vortex_time_range_cache = {} of String => {Int64, Int64}?
      @cidx_cache = {} of String => CompanionIndex?

      def initialize(
        @schema : Columnar::Schema,
        @store : IOStore::ObjectStore,
        @config : TieredConfig,
        @wal : ObjectWal? = nil,
      )
        @hot = BatchChain.new(@schema)
        @part_seq = Atomic(UInt64).new(discover_max_part_seq)
      end

      def invalidate_cold_cache : Nil
        @cache_mutex.synchronize do
          @cold_files_cache = nil
          @cold_files_cached_at = nil
        end
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def node_cold_dir : String
        StorePaths.join(@config.cold_root, @config.node_id, "cold", @config.table_name)
      end

      def hive_cold_dir : String
        StorePaths.join(@config.cold_root, @config.effective_hive_prefix)
      end

      def self.cold_data_file?(path : String) : Bool
        path.ends_with?(PQ_SUFFIX) || path.ends_with?(VTX_SUFFIX)
      end

      def self.cidx_path_for(cold_path : String) : String
        if cold_path.ends_with?(PQ_SUFFIX)
          cold_path[0...(cold_path.size - PQ_SUFFIX.size)] + CIDX_SUFFIX
        elsif cold_path.ends_with?(VTX_SUFFIX)
          cold_path[0...(cold_path.size - VTX_SUFFIX.size)] + CIDX_SUFFIX
        else
          "#{cold_path}#{CIDX_SUFFIX}"
        end
      end

      # Appends a batch to the hot `BatchChain` (retaining an owned copy).
      def append(batch : Columnar::RecordBatch, wal_seq : UInt64 = 0_u64) : ChainNode
        @hot.append(batch, wal_seq)
      end

      def needs_flush? : Bool
        @hot.row_count >= @config.hot_max_rows
      end

      # Write-then-evict flush of all currently unflushed hot batches into an
      # immutable cold Parquet/Vortex file + optional co-located `.cidx`.
      def flush_to_cold(pool : Columnar::MemoryPool) : Int64
        @flush_mutex.synchronize do
          nodes = @hot.unflushed_nodes
          return 0_i64 if nodes.empty?

          batches = nodes.map(&.batch.retain)
          begin
            non_empty = batches.reject(&.empty?)
            if non_empty.empty?
              @transition_mutex.synchronize { @hot.mark_flushed(nodes) }
              @hot.evict_flushed
              return 0_i64
            end

            dense = Columnar::Kernels.concat_batches(non_empty, @schema, pool)
            begin
              flushed_rows = dense.row_count.to_i64
              cold_bytes, cidx_bytes = encode_cold_pair(dense, pool)
              ts_ns = extract_batch_timestamp_ns(dense)
              cold_path, cidx_path = next_part_paths(ts_ns)

              @transition_mutex.synchronize do
                @store.put(cidx_path, cidx_bytes) if cidx_bytes
                @store.put(cold_path, cold_bytes)
                @hot.mark_flushed(nodes)
              end
              invalidate_cold_cache

              @hot.evict_flushed
              flushed_rows
            ensure
              dense.release
            end
          ensure
            batches.each(&.release)
          end
        end
      end

      # Discovers ALL cold `.vortex` and `.parquet` files for this table across
      # Hive partitions (if `HivePartitioned`) and/or all `{node_id}` prefixes.
      # For `LocalObjectStore`, caches the listing briefly (invalidated on local
      # flush/compaction/retention) to avoid repeated recursive `readdir`/`stat` walks.
      def discover_cold_files : Array(String)
        use_cache = @store.is_a?(IOStore::LocalObjectStore)
        if use_cache
          @cache_mutex.synchronize do
            if (cached = @cold_files_cache) && (at = @cold_files_cached_at)
              if (Time.instant - at) < @cold_files_cache_ttl
                return cached
              end
            end
          end
        end

        matched = Set(String).new

        if @config.cold_layout.hive_partitioned?
          hdir = hive_cold_dir
          hprefix = hdir.empty? ? "" : "#{hdir}/"
          StorePaths.list_recursive(@store, hprefix).each do |path|
            next unless TieredTable.cold_data_file?(path)
            rel = hprefix.empty? ? path.lstrip('/') : (path.starts_with?(hprefix) ? path[hprefix.size..] : path)
            first_seg = rel.split('/', 2).first
            # Belongs directly to this signal prefix (file at root, `year=YYYY/...`, or `YYYY-MM-DD/...`),
            # NOT a sibling sub-signal directory such as `profiles/frames/` or `spans/links/`.
            next if rel.includes?('/') && !first_seg.starts_with?("year=") && !(first_seg.size >= 4 && first_seg[0].ascii_number?)
            matched << path
          end
        end

        # Also check node-prefixed layout (`{cold_root}/{node_id}/cold/{table_name}/*.{parquet,vortex}`)
        root = @config.cold_root.strip('/')
        prefix = root.empty? ? "" : "#{root}/"
        if @config.cold_layout.node_prefixed? || @store.exists?(node_cold_dir)
          StorePaths.list_recursive(@store, prefix).each do |path|
            next unless TieredTable.cold_data_file?(path)
            rel = if !root.empty? && path.starts_with?(prefix)
                    path[prefix.size..]
                  else
                    path.lstrip('/')
                  end
            parts = rel.split('/')
            if parts.size == 4 && parts[1] == "cold" && parts[2] == @config.table_name
              matched << path
            end
          end
        end

        res = matched.to_a
        res.sort!
        if use_cache
          @cache_mutex.synchronize do
            @cold_files_cache = res
            @cold_files_cached_at = Time.instant
          end
        end
        res
      end

      # Discovers cold files owned by THIS node (`config.node_id`).
      def discover_node_cold_files : Array(String)
        matched = [] of String
        if @config.cold_layout.hive_partitioned?
          node_tag = "-#{@config.node_id}-"
          discover_cold_files.each do |path|
            base = File.basename(path)
            if base.includes?(node_tag) || base.starts_with?("compacted-")
              matched << path
            end
          end
        else
          dir = node_cold_dir
          prefix = "#{dir}/"
          StorePaths.list_recursive(@store, prefix).each do |path|
            if TieredTable.cold_data_file?(path) && File.dirname(path) == dir
              matched << path
            end
          end
        end
        matched.sort!
        matched
      end

      # Loads the co-located `.cidx` `CompanionIndex` for `cold_path`, or `nil` if absent.
      # Cached per immutable cold path (including negative absence) to avoid repeated `stat()` calls.
      def load_companion_index(cold_path : String) : CompanionIndex?
        @cache_mutex.synchronize do
          return @cidx_cache[cold_path] if @cidx_cache.has_key?(cold_path)
        end
        cidx_path = TieredTable.cidx_path_for(cold_path)
        cidx = @store.exists?(cidx_path) ? CompanionIndex.from_bytes(@store.get(cidx_path)) : nil
        @cache_mutex.synchronize do
          @cidx_cache[cold_path] = cidx
        end
        cidx
      end

      protected def cached_vortex_metadata(store : IOStore::ObjectStore, cold_path : String) : Vortex::FileMetadata
        @cache_mutex.synchronize do
          if cached = @vortex_meta_cache[cold_path]?
            return cached
          end
        end
        meta = store.open_read(cold_path) { |io| Vortex::Reader.read_metadata(io) }
        @cache_mutex.synchronize do
          @vortex_meta_cache[cold_path] = meta
        end
        meta
      end

      # Merges multiple small cold files into a single compacted file + optional rebuilt
      # `.cidx` sidecar, then deletes the old files. Returns the number of old files compacted.
      def compact_cold(
        pool : Columnar::MemoryPool,
        min_files : Int32 = 2,
        all_nodes : Bool = false,
      ) : Int32
        @flush_mutex.synchronize do
          files = all_nodes ? discover_cold_files : discover_node_cold_files
          return 0 if files.size < min_files

          batches = [] of Columnar::RecordBatch
          begin
            ctx = TaskContext.new(RuntimeEnv.new(memory_pool: pool))
            files.each do |cold_path|
              next unless @store.exists?(cold_path)
              stream = open_cold_file_stream(@store, cold_path, @schema, @schema, nil, [] of LogicalExpr, nil, ctx)
              stream.each_batch do |b|
                if b.empty?
                  b.release
                else
                  batches << b
                end
              end
            end

            if batches.empty?
              @transition_mutex.synchronize do
                files.each { |f| delete_cold_pair(f) }
              end
              return files.size
            end

            dense = Columnar::Kernels.concat_batches(batches, @schema, pool)
            begin
              cold_bytes, cidx_bytes = encode_cold_pair(dense, pool)
              ts_ns = extract_batch_timestamp_ns(dense)
              new_cold_path, new_cidx_path = next_part_paths(ts_ns)

              @transition_mutex.synchronize do
                @store.put(new_cidx_path, cidx_bytes) if cidx_bytes
                @store.put(new_cold_path, cold_bytes)
                files.each { |f| delete_cold_pair(f) }
              end
              invalidate_cold_cache
            ensure
              dense.release
            end

            files.size
          ensure
            batches.each(&.release)
          end
        end
      end

      # Deletes expired cold files whose `max_time_ns < cutoff_ns` (using `.cidx`
      # sidecar when present, or Hive partition date / timestamp filename prefix).
      def run_retention(cutoff_ns : Int64) : Int32
        @flush_mutex.synchronize do
          deleted = 0
          discover_cold_files.each do |cold_path|
            max_t = if cidx = load_companion_index(cold_path)
                      cidx.max_time_ns
                    else
                      infer_max_time_ns_from_path(cold_path)
                    end
            next unless max_t
            if max_t < cutoff_ns
              @transition_mutex.synchronize { delete_cold_pair(cold_path) }
              deleted += 1
            end
          end
          deleted
        end
      end

      # Executes flush (if above `hot_max_rows`), compaction (if enough cold
      # files exist), and retention (if `retention_ns` is configured).
      def run_maintenance(
        pool : Columnar::MemoryPool,
        now_ns : Int64 = Time.utc.to_unix_ns.to_i64,
        min_compact_files : Int32 = 4,
      ) : MaintenanceStats
        flushed_batches = 0
        flushed_rows = 0_i64
        if needs_flush?
          flushed_batches = @hot.batch_count
          flushed_rows = flush_to_cold(pool)
        end

        compacted = compact_cold(pool, min_files: min_compact_files)
        deleted = if ret = @config.retention_ns
                    run_retention(now_ns - ret)
                  else
                    0
                  end

        MaintenanceStats.new(
          flushed_batches: flushed_batches,
          flushed_rows: flushed_rows,
          compacted_files: compacted,
          deleted_expired_files: deleted,
        )
      end

      def scoped(scope : QueryScope) : TableProvider
        ScopedTieredTable.new(self, scope)
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if pushable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        scan_with_scope(QueryScope::All, projection, filters, fetch)
      end

      def scan_with_scope(
        scope : QueryScope,
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        TieredScanExec.new(self, scope, projection, filters, fetch)
      end

      protected def snapshot_for_scan(
        scope : QueryScope,
        filters : Array(LogicalExpr),
      ) : {Array(Columnar::RecordBatch), Array(String), Int32}
        hot_batches = [] of Columnar::RecordBatch
        cold_candidates = [] of String

        @transition_mutex.synchronize do
          if scope.all? || scope.hot_only?
            hot_batches = @hot.snapshot_unflushed_batches
          end
          if scope.all? || scope.cold_only?
            cold_candidates = discover_cold_files
          end
        end

        matched_cold, pruned = filter_cold_files(cold_candidates, filters)
        {hot_batches, matched_cold, pruned}
      end

      protected def filter_cold_files(
        candidates : Array(String),
        filters : Array(LogicalExpr),
      ) : {Array(String), Int32}
        return {candidates, 0} if candidates.empty? || filters.empty?

        # Extract [min_ns, max_ns] time bounds on `@config.time_column` for exact
        # zone-map time-range pruning (safe even when Hive dirs reflect flush time).
        min_ns : Int64? = nil
        max_ns : Int64? = nil
        tc = @config.time_column
        if tc
          min_ns, max_ns = extract_time_bounds(filters, tc)
        end

        matched = [] of String
        pruned = 0
        candidates.each do |cold_path|
          cidx = load_companion_index(cold_path)
          if cidx
            if !cidx.matches_filters?(filters)
              pruned += 1
              next
            end
          elsif tc && (min_ns || max_ns) && cold_path.ends_with?(VTX_SUFFIX)
            if range = cached_vortex_time_range(cold_path, tc)
              file_min, file_max = range
              if (min_ns && file_max < min_ns) || (max_ns && file_min > max_ns)
                pruned += 1
                next
              end
            end
          end

          matched << cold_path
        end
        {matched, pruned}
      end

      # Extracts and caches the exact `[min_time_ns, max_time_ns]` from a cold
      # `.vortex` file's `vortex.stats` zone maps so subsequent queries prune
      # non-overlapping files in O(1) without reopening them.
      private def cached_vortex_time_range(cold_path : String, time_col : String) : {Int64, Int64}?
        @cache_mutex.synchronize do
          return @vortex_time_range_cache[cold_path] if @vortex_time_range_cache.has_key?(cold_path)
        end

        range = begin
          meta = cached_vortex_metadata(@store, cold_path)
          if tc_idx = meta.schema.index_of?(time_col)
            zm_pool = Columnar::MemoryPool.new
            zone_maps = @store.open_read(cold_path) do |io|
              Vortex::Reader.load_zone_maps(io, meta, [tc_idx], zm_pool)
            end
            begin
              if zm = zone_maps[tc_idx]?
                file_min : Int64? = nil
                file_max : Int64? = nil
                if min_c = zm.min_col.as?(Columnar::Int64Array)
                  min_c.length.times do |i|
                    next if min_c.null?(i)
                    v = min_c.values_ptr[i]
                    file_min = file_min ? Math.min(file_min, v) : v
                  end
                end
                if max_c = zm.max_col.as?(Columnar::Int64Array)
                  max_c.length.times do |i|
                    next if max_c.null?(i)
                    v = max_c.values_ptr[i]
                    file_max = file_max ? Math.max(file_max, v) : v
                  end
                end
                (file_min && file_max) ? {file_min, file_max} : nil
              else
                nil
              end
            ensure
              zone_maps.each_value(&.release)
            end
          else
            nil
          end
        rescue
          nil
        end

        @cache_mutex.synchronize do
          @vortex_time_range_cache[cold_path] = range
        end
        range
      end

      private def extract_time_bounds(filters : Array(LogicalExpr), time_col : String) : {Int64?, Int64?}
        min_ns : Int64? = nil
        max_ns : Int64? = nil
        filters.each do |f|
          min_ns, max_ns = update_time_bounds(f, time_col, min_ns, max_ns)
        end
        {min_ns, max_ns}
      end

      private def update_time_bounds(
        expr : LogicalExpr,
        time_col : String,
        min_ns : Int64?,
        max_ns : Int64?,
      ) : {Int64?, Int64?}
        return {min_ns, max_ns} unless expr.is_a?(BinaryExpr)
        if expr.op.and?
          min_ns, max_ns = update_time_bounds(expr.left, time_col, min_ns, max_ns)
          return update_time_bounds(expr.right, time_col, min_ns, max_ns)
        end
        return {min_ns, max_ns} unless expr.op.comparison?

        col_name : String? = nil
        op = expr.op
        lit : ScalarValue? = nil

        if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
          col_name = expr.left.as(ColumnExpr).name
          lit = expr.right.as(LiteralExpr).value
        elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
          col_name = expr.right.as(ColumnExpr).name
          lit = expr.left.as(LiteralExpr).value
          op = case op
               when .lt?  then BinaryOp::Gt
               when .lte? then BinaryOp::Gte
               when .gt?  then BinaryOp::Lt
               when .gte? then BinaryOp::Lte
               else            op
               end
        end

        return {min_ns, max_ns} unless col_name == time_col && lit && !lit.null?
        val : Int64? = case raw = lit.value
                       when Int64  then raw
                       when Int32  then raw.to_i64
                       when UInt64 then raw <= Int64::MAX.to_u64 ? raw.to_i64 : nil
                       when UInt32 then raw.to_i64
                       else             nil
                       end
        return {min_ns, max_ns} unless val

        case op
        when .gt?, .gte?
          lo = op.gt? ? (val &+ 1_i64) : val
          min_ns = min_ns ? Math.max(min_ns, lo) : lo
        when .lt?, .lte?
          hi = op.lt? ? (val &- 1_i64) : val
          max_ns = max_ns ? Math.min(max_ns, hi) : hi
        when .eq?
          min_ns = min_ns ? Math.max(min_ns, val) : val
          max_ns = max_ns ? Math.min(max_ns, val) : val
        end
        {min_ns, max_ns}
      end

      def stats : StorageStats
        cold_files = discover_cold_files
        cold_bytes = 0_i64
        cold_files.each do |path|
          cold_bytes += @store.head_size(path) if @store.exists?(path)
        end

        wal_segs = @wal.try(&.segment_count) || 0
        wal_wm = @wal.try(&.load_watermark) || 0_u64
        durable_wm = Math.max(@hot.durable_watermark, wal_wm)

        StorageStats.new(
          hot_batches: @hot.batch_count,
          hot_rows: @hot.row_count,
          cold_files: cold_files.size,
          cold_bytes: cold_bytes,
          wal_segments: wal_segs,
          durable_watermark: durable_wm,
        )
      end

      def release : Nil
        @hot.release_all
      end

      # Opens a cold `.vortex` or `.parquet` file as a `RecordBatchStream`, adapting
      # column positions by name if an external file's schema differs from `full_schema`.
      protected def open_cold_file_stream(
        store : IOStore::ObjectStore,
        cold_path : String,
        full_schema : Columnar::Schema,
        out_schema : Columnar::Schema,
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        rem_fetch : Int64?,
        context : TaskContext,
      ) : RecordBatchStream
        sub_ctx = TaskContext.new(context.runtime_env, CancellationToken.new)
        if cold_path.ends_with?(VTX_SUFFIX)
          meta = cached_vortex_metadata(store, cold_path)
          file_schema = meta.schema
          if file_schema.column_names == full_schema.column_names
            vtx_exec = Vortex::VortexScanExec.new(
              store,
              cold_path,
              meta,
              file_schema,
              projection,
              filters,
              rem_fetch,
            )
            inner = vtx_exec.execute(0, sub_ctx)
            # Re-map field nullability / metadata to match `out_schema` cleanly if needed
            if inner.schema == out_schema
              inner
            else
              col_map = Array(Int32?).new(out_schema.size) { |i| i }
              SchemaAdaptStream.new(out_schema, inner, col_map, context.memory_pool)
            end
          else
            # Map requested `out_schema` fields to matching column indices in `file_schema`
            file_proj = [] of Int32
            col_map = Array(Int32?).new(out_schema.size) do |i|
              fname = out_schema[i].name
              if fidx = file_schema.index_of?(fname)
                pos = file_proj.size
                file_proj << fidx
                pos
              else
                nil
              end
            end
            vtx_exec = Vortex::VortexScanExec.new(
              store,
              cold_path,
              meta,
              file_schema,
              file_proj,
              filters,
              rem_fetch,
            )
            SchemaAdaptStream.new(out_schema, vtx_exec.execute(0, sub_ctx), col_map, context.memory_pool)
          end
        else
          meta = store.open_read(cold_path) { |io| IOFormat::Parquet::Reader.read_metadata(io) }
          pq_exec = IOFormat::Parquet::ParquetScanExec.new(
            store,
            cold_path,
            meta,
            full_schema,
            projection,
            filters,
            rem_fetch,
          )
          pq_exec.execute(0, sub_ctx)
        end
      end

      private def pushable_filter?(expr : LogicalExpr) : Bool
        case expr
        when BinaryExpr
          return false unless expr.op.comparison?
          (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
            (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
        when ScalarUdfExpr
          return false unless expr.args.size == 2
          col_expr = expr.args[0].as?(ColumnExpr)
          lit_expr = expr.args[1].as?(LiteralExpr)
          return false unless col_expr && lit_expr
          @config.trigram_columns.includes?(col_expr.name)
        else
          false
        end
      end

      private def encode_cold_pair(
        dense : Columnar::RecordBatch,
        pool : Columnar::MemoryPool,
      ) : {Bytes, Bytes?}
        io = IO::Memory.new
        stream = SingleBatchStream.new(@schema, dense.retain)
        case @config.cold_format
        when .vortex?
          Vortex::Writer.write_stream(stream, io, pool, @config.vortex_options)
        else
          IOFormat::Parquet::Writer.write_stream(stream, io, pool, @config.parquet_options)
        end
        cold_bytes = io.to_slice

        cidx_bytes = if @config.write_companion_index?
                       cidx = CompanionIndex.build(
                         dense,
                         @config.bloom_columns,
                         @config.trigram_columns,
                         @config.time_column,
                         file_size_bytes: cold_bytes.size.to_i64,
                       )
                       cidx.to_bytes
                     else
                       nil
                     end
        {cold_bytes, cidx_bytes}
      end

      private def next_part_paths(ts_ns : Int64) : {String, String}
        seq = @part_seq.add(1_u64) + 1_u64
        suffix = @config.cold_format.vortex? ? VTX_SUFFIX : PQ_SUFFIX

        cold_path = case @config.cold_layout
                    when .hive_partitioned?
                      t = Time.unix_ns(ts_ns).to_utc
                      y = t.year.to_s.rjust(4, '0')
                      m = t.month.to_s.rjust(2, '0')
                      d = t.day.to_s.rjust(2, '0')
                      StorePaths.join(
                        hive_cold_dir,
                        "year=#{y}",
                        "month=#{m}",
                        "day=#{d}",
                        "#{ts_ns}-#{@config.node_id}-#{seq}#{suffix}",
                      )
                    else
                      StorePaths.join(node_cold_dir, "#{PART_PREFIX}#{seq.to_s.rjust(20, '0')}#{suffix}")
                    end
        cidx_path = TieredTable.cidx_path_for(cold_path)
        {cold_path, cidx_path}
      end

      private def extract_batch_timestamp_ns(batch : Columnar::RecordBatch) : Int64
        if tc = @config.time_column
          if idx = @schema.index_of?(tc)
            col = batch[idx]
            if col.is_a?(Columnar::Int64Array) && col.length > 0
              col.length.times do |i|
                next if col.null?(i)
                v = col.values_ptr[i]
                return v if v > 0_i64
              end
            end
          end
        end
        Time.utc.to_unix_ns.to_i64
      end

      private def infer_max_time_ns_from_path(path : String) : Int64?
        # Check Hive partition `year=YYYY/month=MM/day=DD` -> end of that UTC day
        if m = path.match(/year=(\d{4})\/month=(\d{2})\/day=(\d{2})/)
          y = m[1].to_i
          mo = m[2].to_i
          d = m[3].to_i
          return (Time.utc(y, mo, d) + 1.day).to_unix_ns.to_i64
        end
        # Check `{ts_nanos}-{node}-{seq}.vortex` filename prefix
        base = File.basename(path)
        if dash = base.index('-')
          if ts = base[0...dash].to_i64?
            return ts if ts > 1_000_000_000_000_000_000_i64
          end
        end
        nil
      rescue ArgumentError
        nil
      end

      private def delete_cold_pair(cold_path : String) : Nil
        @store.delete(cold_path) if @store.exists?(cold_path)
        cidx_path = TieredTable.cidx_path_for(cold_path)
        @store.delete(cidx_path) if @store.exists?(cidx_path)
        @cache_mutex.synchronize do
          @cold_files_cache = nil
          @cold_files_cached_at = nil
          @vortex_meta_cache.delete(cold_path)
          @vortex_time_range_cache.delete(cold_path)
          @cidx_cache.delete(cold_path)
        end
      end

      private def discover_max_part_seq : UInt64
        max_seq = 0_u64
        node_tag = "-#{@config.node_id}-"
        discover_node_cold_files.each do |path|
          base = File.basename(path)
          stem = if base.ends_with?(VTX_SUFFIX)
                   base[0...(base.size - VTX_SUFFIX.size)]
                 elsif base.ends_with?(PQ_SUFFIX)
                   base[0...(base.size - PQ_SUFFIX.size)]
                 else
                   base
                 end
          if stem.starts_with?(PART_PREFIX)
            if seq = stem[PART_PREFIX.size..].to_u64?
              max_seq = seq if seq > max_seq
            end
          elsif idx = stem.rindex(node_tag)
            tail = stem[(idx + node_tag.size)..]
            if seq = tail.to_u64?
              max_seq = seq if seq > max_seq
            end
          end
        end
        max_seq
      end
    end

    # Lightweight `TableProvider` facade over a `TieredTable` pinned to a
    # specific `QueryScope` (`All`, `HotOnly`, or `ColdOnly`).
    class ScopedTieredTable
      include TableProvider

      getter table : TieredTable
      getter scope : QueryScope

      def initialize(@table : TieredTable, @scope : QueryScope)
      end

      def schema : Columnar::Schema
        @table.schema
      end

      def boundedness : Boundedness
        @table.boundedness
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        @table.supports_filter_pushdown(filters)
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        @table.scan_with_scope(@scope, projection, filters, fetch)
      end
    end

    # Physical execution operator uniting hot `BatchChain` batches and cold
    # Parquet/Vortex streams according to `QueryScope`.
    class TieredScanExec < ExecutionPlan
      getter table : TieredTable
      getter scope : QueryScope
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?
      getter total_cold_files : Int32
      getter matched_cold_files : Int32
      getter pruned_cold_files : Int32

      def initialize(
        @table : TieredTable,
        @scope : QueryScope = QueryScope::All,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
        @full_schema = @table.schema
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end

        if @scope.all? || @scope.cold_only?
          all_cold = @table.discover_cold_files
          matched, pruned = @table.filter_cold_files(all_cold, @filters)
          @total_cold_files = all_cold.size
          @matched_cold_files = matched.size
          @pruned_cold_files = pruned
        else
          @total_cold_files = 0
          @matched_cold_files = 0
          @pruned_cold_files = 0
        end
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def estimated_row_count : Int64?
        est = 0_i64
        if @scope.all? || @scope.hot_only?
          est += @table.hot.row_count
        end
        if @scope.all? || @scope.cold_only?
          est += @matched_cold_files.to_i64 * 10_000_i64
        end
        if f = @fetch
          Math.min(est, f)
        else
          est
        end
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        unless partition == 0
          raise ArgumentError.new("TieredScanExec only has 1 partition, got #{partition}")
        end

        hot_batches, cold_files, _ = @table.snapshot_for_scan(@scope, @filters)
        TieredScanStream.new(
          @table,
          @schema,
          @full_schema,
          @table.store,
          hot_batches,
          cold_files,
          @projection,
          @filters,
          @fetch,
          context,
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["TieredScanExec: table=#{@table.config.table_name.inspect} scope=#{@scope}"]
        if @scope.all? || @scope.hot_only?
          parts << "hot_batches=#{@table.hot.batch_count}"
        end
        if @scope.all? || @scope.cold_only?
          parts << "cold_files=#{@matched_cold_files}/#{@total_cold_files}"
          parts << "pruned=#{@pruned_cold_files}" if @pruned_cold_files > 0
        end
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private class TieredScanStream < RecordBatchStream
        getter schema : Columnar::Schema
        @table : TieredTable
        @full_schema : Columnar::Schema
        @store : IOStore::ObjectStore
        @hot_batches : Array(Columnar::RecordBatch)
        @cold_files : Array(String)
        @projection : Array(Int32)?
        @filters : Array(LogicalExpr)
        @fetch : Int64?
        @context : TaskContext

        @hot_idx = 0
        @cold_idx = 0
        @active_cold_stream : RecordBatchStream? = nil
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        def initialize(
          @table,
          @schema,
          @full_schema,
          @store,
          @hot_batches,
          @cold_files,
          @projection,
          @filters,
          @fetch,
          @context,
        )
        end

        def next_message : StreamMessage
          if @closed || @context.cancelled?
            close
            return EndOfStream.new
          end

          # Phase 1: Drain snapshotted hot batches
          while @hot_idx < @hot_batches.size
            if (f = @fetch) && @emitted >= f
              close_remaining_hot
              break
            end

            raw = @hot_batches[@hot_idx]
            @hot_idx += 1
            if raw.empty?
              raw.release
              next
            end

            batch = if proj = @projection
                      projected = raw.project(proj)
                      raw.release
                      projected
                    else
                      raw
                    end

            batch = apply_fetch_limit(batch)
            @emitted += batch.row_count
            return batch
          end

          # Phase 2: Stream cold Parquet/Vortex files
          loop do
            if (f = @fetch) && @emitted >= f
              break
            end

            if stream = @active_cold_stream
              msg = stream.next_message
              case msg
              when Columnar::RecordBatch
                if msg.empty?
                  msg.release
                  next
                end
                batch = apply_fetch_limit(msg)
                @emitted += batch.row_count
                return batch
              when EndOfStream
                stream.close
                @active_cold_stream = nil
              when StreamError
                stream.close
                @active_cold_stream = nil
                raise msg.exception
              else
                next
              end
            end

            break if @cold_idx >= @cold_files.size
            cold_path = @cold_files[@cold_idx]
            @cold_idx += 1
            next unless @store.exists?(cold_path)

            rem_fetch = @fetch ? Math.max(0_i64, @fetch.not_nil! - @emitted) : nil
            break if rem_fetch && rem_fetch <= 0_i64

            @active_cold_stream = @table.open_cold_file_stream(
              @store,
              cold_path,
              @full_schema,
              @schema,
              @projection,
              @filters,
              rem_fetch,
              @context,
            )
          end

          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end

          close
          EndOfStream.new
        end

        def close : Nil
          return if @closed
          @closed = true
          close_remaining_hot
          if stream = @active_cold_stream
            @active_cold_stream = nil
            stream.close
          end
        end

        private def close_remaining_hot : Nil
          while @hot_idx < @hot_batches.size
            @hot_batches[@hot_idx].release
            @hot_idx += 1
          end
        end

        private def apply_fetch_limit(batch : Columnar::RecordBatch) : Columnar::RecordBatch
          if f = @fetch
            rem = (f - @emitted).to_i32
            if batch.row_count > rem
              sliced = batch.slice(0, rem)
              batch.release
              return sliced
            end
          end
          batch
        end
      end
    end
  end
end
