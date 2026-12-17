require "json"
require "querious-engine"
require "./query_scope"

module Querious
  module Tiered
    # Compact JSON-serializable per-column min/max/null summary stored in `ManifestFileEntry`
    # for zero-IO manifest-level file pruning and cost-based optimization (`TableStatistics`).
    struct ColumnStatSummary
      include JSON::Serializable

      property min_i64 : Int64? = nil
      property max_i64 : Int64? = nil
      property min_f64 : Float64? = nil
      property max_f64 : Float64? = nil
      property min_str : String? = nil
      property max_str : String? = nil
      property null_count : Int64 = 0_i64

      def initialize(
        @min_i64 : Int64? = nil,
        @max_i64 : Int64? = nil,
        @min_f64 : Float64? = nil,
        @max_f64 : Float64? = nil,
        @min_str : String? = nil,
        @max_str : String? = nil,
        @null_count : Int64 = 0_i64,
      )
      end

      def self.compute_for_batch(batch : Columnar::RecordBatch) : Hash(String, ColumnStatSummary)
        schema = batch.schema
        sel = batch.selection
        rc = batch.row_count
        out = {} of String => ColumnStatSummary

        schema.fields.each_with_index do |field, ci|
          col = batch[ci]
          nulls = 0_i64
          case col
          when Columnar::Int64Array
            mn_i64 : Int64? = nil
            mx_i64 : Int64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if col.null?(phys)
                nulls += 1_i64
              else
                v = col.raw_value(phys)
                mn_i64 = v if mn_i64.nil? || v < mn_i64
                mx_i64 = v if mx_i64.nil? || v > mx_i64
              end
            end
            out[field.name] = new(min_i64: mn_i64, max_i64: mx_i64, null_count: nulls)
          when Columnar::Int32Array
            mn_i32 : Int64? = nil
            mx_i32 : Int64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if col.null?(phys)
                nulls += 1_i64
              else
                v = col.raw_value(phys).to_i64
                mn_i32 = v if mn_i32.nil? || v < mn_i32
                mx_i32 = v if mx_i32.nil? || v > mx_i32
              end
            end
            out[field.name] = new(min_i64: mn_i32, max_i64: mx_i32, null_count: nulls)
          when Columnar::Float64Array
            mn_f64 : Float64? = nil
            mx_f64 : Float64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if col.null?(phys)
                nulls += 1_i64
              else
                v = col.raw_value(phys)
                next if v.nan?
                mn_f64 = v if mn_f64.nil? || v < mn_f64
                mx_f64 = v if mx_f64.nil? || v > mx_f64
              end
            end
            out[field.name] = new(min_f64: mn_f64, max_f64: mx_f64, null_count: nulls)
          when Columnar::Float32Array
            mn_f32 : Float64? = nil
            mx_f32 : Float64? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if col.null?(phys)
                nulls += 1_i64
              else
                v = col.raw_value(phys).to_f64
                next if v.nan?
                mn_f32 = v if mn_f32.nil? || v < mn_f32
                mx_f32 = v if mx_f32.nil? || v > mx_f32
              end
            end
            out[field.name] = new(min_f64: mn_f32, max_f64: mx_f32, null_count: nulls)
          when Columnar::Utf8ViewArray
            mn_str : String? = nil
            mx_str : String? = nil
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              if col.null?(phys)
                nulls += 1_i64
              else
                v = String.new(col.raw_bytes(phys))
                mn_str = v if mn_str.nil? || v < mn_str
                mx_str = v if mx_str.nil? || v > mx_str
              end
            end
            out[field.name] = new(min_str: mn_str, max_str: mx_str, null_count: nulls)
          else
            rc.times do |i|
              phys = sel ? sel[i].to_i32 : i
              nulls += 1_i64 if col.null?(phys)
            end
            out[field.name] = new(null_count: nulls)
          end
        end

        out
      end
    end

    # Metadata entry for a single immutable cold data file tracked by `TableManifest`.
    class ManifestFileEntry
      include JSON::Serializable

      property path : String
      property tenant_id : String = "default"
      property node_id : String = "local"
      property format : String = "parquet"
      property min_time_ns : Int64? = nil
      property max_time_ns : Int64? = nil
      property row_count : Int64 = 0_i64
      property size_bytes : Int64 = 0_i64
      property cidx_path : String? = nil
      property fts_index_path : String? = nil
      property column_stats : Hash(String, ColumnStatSummary) = {} of String => ColumnStatSummary
      property deleted_row_ids : Array(Int64) = [] of Int64
      property tombstone_path : String? = nil

      def initialize(
        @path : String,
        @tenant_id : String = "default",
        @node_id : String = "local",
        @format : String = "parquet",
        @min_time_ns : Int64? = nil,
        @max_time_ns : Int64? = nil,
        @row_count : Int64 = 0_i64,
        @size_bytes : Int64 = 0_i64,
        @cidx_path : String? = nil,
        @fts_index_path : String? = nil,
        @column_stats : Hash(String, ColumnStatSummary) = {} of String => ColumnStatSummary,
        @deleted_row_ids : Array(Int64) = [] of Int64,
        @tombstone_path : String? = nil,
      )
      end

      def effective_row_count : Int64
        Math.max(0_i64, @row_count - @deleted_row_ids.size.to_i64)
      end

      def has_deletions? : Bool
        !@deleted_row_ids.empty? || !@tombstone_path.nil?
      end

      def all_object_paths : Array(String)
        paths = [@path]
        paths << @cidx_path.not_nil! if @cidx_path
        paths << @fts_index_path.not_nil! if @fts_index_path
        paths << @tombstone_path.not_nil! if @tombstone_path
        paths
      end

      def clone : ManifestFileEntry
        ManifestFileEntry.new(
          path: @path,
          tenant_id: @tenant_id,
          node_id: @node_id,
          format: @format,
          min_time_ns: @min_time_ns,
          max_time_ns: @max_time_ns,
          row_count: @row_count,
          size_bytes: @size_bytes,
          cidx_path: @cidx_path,
          fts_index_path: @fts_index_path,
          column_stats: @column_stats.dup,
          deleted_row_ids: @deleted_row_ids.dup,
          tombstone_path: @tombstone_path,
        )
      end
    end

    # Superseded files scheduled for deferred physical deletion after a grace period
    # so concurrent in-flight readers never observe missing files during compaction.
    struct PendingDeleteEntry
      include JSON::Serializable

      property paths : Array(String)
      property delete_after_ns : Int64

      def initialize(@paths : Array(String), @delete_after_ns : Int64)
      end
    end

    # Immutable point-in-time snapshot of a `TieredTable`'s cold files, WAL watermarks,
    # fencing token, and deferred deletions.
    class TableManifest
      include JSON::Serializable

      property snapshot_id : UInt64 = 0_u64
      property fencing_token : UInt64 = 0_u64
      property updated_at_ns : Int64 = 0_i64
      property wal_watermarks : Hash(String, UInt64) = {} of String => UInt64
      property files : Array(ManifestFileEntry) = [] of ManifestFileEntry
      property pending_deletes : Array(PendingDeleteEntry) = [] of PendingDeleteEntry

      def initialize(
        @snapshot_id : UInt64 = 0_u64,
        @fencing_token : UInt64 = 0_u64,
        @updated_at_ns : Int64 = 0_i64,
        @wal_watermarks : Hash(String, UInt64) = {} of String => UInt64,
        @files : Array(ManifestFileEntry) = [] of ManifestFileEntry,
        @pending_deletes : Array(PendingDeleteEntry) = [] of PendingDeleteEntry,
      )
      end

      def clone : TableManifest
        TableManifest.new(
          snapshot_id: @snapshot_id,
          fencing_token: @fencing_token,
          updated_at_ns: @updated_at_ns,
          wal_watermarks: @wal_watermarks.dup,
          files: @files.map(&.clone),
          pending_deletes: @pending_deletes.map { |pd| PendingDeleteEntry.new(pd.paths.dup, pd.delete_after_ns) },
        )
      end

      def max_wal_watermark(node_id : String) : UInt64
        @wal_watermarks[node_id]? || 0_u64
      end

      # Computes CBO `TableStatistics` directly from manifest aggregates in O(files)
      # without opening any Parquet or Vortex files.
      def to_table_statistics(
        schema : Columnar::Schema,
        hot_rows : Int64 = 0_i64,
        tenant_id : String? = nil,
      ) : TableStatistics
        total_rows = hot_rows
        total_bytes = 0_i64
        col_mins_i64 = {} of String => Int64
        col_maxs_i64 = {} of String => Int64
        col_mins_f64 = {} of String => Float64
        col_maxs_f64 = {} of String => Float64
        col_mins_str = {} of String => String
        col_maxs_str = {} of String => String
        col_nulls = {} of String => Int64

        @files.each do |entry|
          next if tenant_id && entry.tenant_id != tenant_id
          total_rows += entry.effective_row_count
          total_bytes += entry.size_bytes

          entry.column_stats.each do |cname, cs|
            col_nulls[cname] = (col_nulls[cname]? || 0_i64) + cs.null_count
            if v = cs.min_i64
              cur = col_mins_i64[cname]?
              col_mins_i64[cname] = (cur.nil? || v < cur) ? v : cur
            end
            if v = cs.max_i64
              cur = col_maxs_i64[cname]?
              col_maxs_i64[cname] = (cur.nil? || v > cur) ? v : cur
            end
            if v = cs.min_f64
              cur = col_mins_f64[cname]?
              col_mins_f64[cname] = (cur.nil? || v < cur) ? v : cur
            end
            if v = cs.max_f64
              cur = col_maxs_f64[cname]?
              col_maxs_f64[cname] = (cur.nil? || v > cur) ? v : cur
            end
            if v = cs.min_str
              cur = col_mins_str[cname]?
              col_mins_str[cname] = (cur.nil? || v < cur) ? v : cur
            end
            if v = cs.max_str
              cur = col_maxs_str[cname]?
              col_maxs_str[cname] = (cur.nil? || v > cur) ? v : cur
            end
          end
        end

        col_stats = {} of String => ColumnStatistics
        schema.fields.each do |field|
          cname = field.name
          next unless col_nulls.has_key?(cname)
          min_sv : ScalarValue? = nil
          max_sv : ScalarValue? = nil

          case field.data_type.kind
          when .int64?, .timestamp?, .duration?
            if v = col_mins_i64[cname]?
              min_sv = ScalarValue.new(field.data_type, v)
            end
            if v = col_maxs_i64[cname]?
              max_sv = ScalarValue.new(field.data_type, v)
            end
          when .int32?, .date32?
            if v = col_mins_i64[cname]?
              min_sv = ScalarValue.new(field.data_type, v.to_i32)
            end
            if v = col_maxs_i64[cname]?
              max_sv = ScalarValue.new(field.data_type, v.to_i32)
            end
          when .float64?
            if v = col_mins_f64[cname]?
              min_sv = ScalarValue.new(field.data_type, v)
            end
            if v = col_maxs_f64[cname]?
              max_sv = ScalarValue.new(field.data_type, v)
            end
          when .float32?
            if v = col_mins_f64[cname]?
              min_sv = ScalarValue.new(field.data_type, v.to_f32)
            end
            if v = col_maxs_f64[cname]?
              max_sv = ScalarValue.new(field.data_type, v.to_f32)
            end
          when .utf8_view?
            if v = col_mins_str[cname]?
              min_sv = ScalarValue.new(field.data_type, v)
            end
            if v = col_maxs_str[cname]?
              max_sv = ScalarValue.new(field.data_type, v)
            end
          end

          col_stats[cname] = ColumnStatistics.new(
            min_value: min_sv,
            max_value: max_sv,
            null_count: col_nulls[cname]?,
          )
        end

        TableStatistics.new(
          row_count: total_rows,
          total_byte_size: total_bytes,
          column_statistics: col_stats,
        )
      end
    end

    # Transactional CAS store for `TableManifest` persisted in any `ObjectStore`
    # under `{manifest_dir}/latest.json` and immutable `{manifest_dir}/v<N>.json`
    # snapshots committed atomically via `ObjectStore#put_if_absent`.
    class ManifestStore
      LATEST_FILE = "latest.json"

      getter store : IOStore::ObjectStore
      getter manifest_dir : String
      getter cas_retries_total : Int64 = 0_i64

      def initialize(@store : IOStore::ObjectStore, @manifest_dir : String)
      end

      def latest_path : String
        StorePaths.join(@manifest_dir, LATEST_FILE)
      end

      def version_path(snapshot_id : UInt64) : String
        StorePaths.join(@manifest_dir, "v#{snapshot_id}.json")
      end

      # Reads the latest committed `TableManifest` snapshot in O(1) object-store GETs,
      # advancing forward if a newer `v<N+1>.json` was committed via `put_if_absent`
      # before `latest.json` was updated. Returns `nil` if no manifest exists yet.
      def load_latest : TableManifest?
        snap : TableManifest? = nil
        lp = latest_path
        if @store.exists?(lp)
          snap = TableManifest.from_json(String.new(@store.get(lp)))
        elsif @store.exists?(version_path(1_u64))
          snap = TableManifest.from_json(String.new(@store.get(version_path(1_u64))))
        else
          return nil
        end

        # Walk forward past any committed v<N+1>.json (linearizable crash recovery)
        cur = snap.not_nil!
        loop do
          next_vp = version_path(cur.snapshot_id + 1_u64)
          break unless @store.exists?(next_vp)
          cur = TableManifest.from_json(String.new(@store.get(next_vp)))
        end
        cur
      end

      # Atomically transforms and commits a new immutable `v<N>.json` snapshot using
      # `ObjectStore#put_if_absent` CAS, retrying cleanly on concurrent conflicts.
      # Validates `fencing_token` if provided (raising `IOStore::PreconditionFailedError`
      # if the caller holds a stale token `< current.fencing_token`).
      def commit(
        fencing_token : UInt64? = nil,
        max_retries : Int32 = 32,
        &transform : TableManifest -> TableManifest?
      ) : TableManifest
        attempt = 0
        while attempt < max_retries
          cur = load_latest || TableManifest.new
          if ft = fencing_token
            if ft < cur.fencing_token
              raise IOStore::PreconditionFailedError.new(
                "Stale fencing token #{ft} < current manifest fencing_token #{cur.fencing_token}"
              )
            end
          end

          candidate = yield cur.clone
          return cur if candidate.nil?

          next_id = cur.snapshot_id + 1_u64
          candidate.snapshot_id = next_id
          candidate.updated_at_ns = Time.utc.to_unix_ns.to_i64
          if ft = fencing_token
            candidate.fencing_token = Math.max(cur.fencing_token, ft)
          else
            candidate.fencing_token = Math.max(cur.fencing_token, candidate.fencing_token)
          end

          json_bytes = candidate.to_json.to_slice
          if @store.put_if_absent(version_path(next_id), json_bytes)
            @store.put(latest_path, json_bytes)
            return candidate
          end

          @cas_retries_total += 1_i64
          attempt += 1
        end

        raise IOStore::PreconditionFailedError.new("TableManifest CAS commit failed after #{max_retries} retries")
      end

      # Helper to serialize/deserialize external binary tombstone deletion vectors
      # (`[u32 magic "QTMB"][u32 count][Int64 LE row_ids...]`).
      TOMBSTONE_MAGIC = Bytes[81, 84, 77, 66] # "QTMB"

      def self.encode_tombstone(row_ids : Array(Int64)) : Bytes
        io = IO::Memory.new(8 + row_ids.size * 8)
        io.write(TOMBSTONE_MAGIC)
        io.write_bytes(row_ids.size.to_u32, IO::ByteFormat::LittleEndian)
        row_ids.each { |id| io.write_bytes(id, IO::ByteFormat::LittleEndian) }
        io.to_slice
      end

      def self.decode_tombstone(bytes : Bytes) : Array(Int64)
        raise Error.new("Tombstone payload too short") if bytes.size < 8
        raise Error.new("Invalid tombstone magic") unless bytes[0, 4] == TOMBSTONE_MAGIC
        count = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[4, 4]).to_i32
        out = Array(Int64).new(count)
        count.times do |i|
          out << IO::ByteFormat::LittleEndian.decode(Int64, bytes[8 + i * 8, 8])
        end
        out
      end
    end
  end
end
