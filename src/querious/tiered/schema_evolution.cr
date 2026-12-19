require "querious-engine"
require "querious-vortex"

module Querious
  module Tiered
    # Self-contained schema evolution helper for aligning cold Parquet & Vortex
    # files written under older schemas to a table's current (evolved) schema.
    #
    # Handles:
    # - Newly added nullable columns (materialized as pool-backed all-null arrays)
    # - Reordered columns (resolved by column name, not positional index)
    # - Dropped/removed columns (skipped at projection pushdown, zero wasted I/O)
    # - Safe numeric widening (`Int8->Int16/Int32/Int64/Float32/Float64`,
    #   `Int16->Int32/Int64/Float32/Float64`, `Int32->Int64/Float64`,
    #   `UInt8/UInt16/UInt32->wider UInt/Int/Float`, `Float32->Float64`, and
    #   same-width logical re-wrapping e.g. Timestamp timezone metadata)
    # - Safe filter pushdown sanitization when predicates reference columns
    #   absent from an older cold file
    module TieredSchemaEvolution
      extend self

      # Returns `true` iff `file_schema` and `target_schema` have identical
      # column names, ordering, and data types.
      def exact_match?(file_schema : Columnar::Schema, target_schema : Columnar::Schema) : Bool
        return false unless file_schema.size == target_schema.size
        file_schema.size.times do |i|
          ff = file_schema[i]
          tf = target_schema[i]
          return false unless ff.name == tf.name && ff.data_type == tf.data_type
        end
        true
      end

      # Maps `out_schema` (the projected output columns requested by the caller)
      # to column indices in `file_schema`.
      #
      # Returns `{file_projection, col_map}` where:
      # - `file_projection` is the deduplicated list of column indices to read
      #   from `file_schema` (may be empty if only newly added columns are projected).
      # - `col_map[i]` is the column index in the inner batch returned by reading
      #   `file_projection`, or `nil` if `out_schema[i]` does not exist in `file_schema`.
      def plan_projection(
        file_schema : Columnar::Schema,
        out_schema : Columnar::Schema,
      ) : {Array(Int32), Array(Int32?)}
        file_proj = [] of Int32
        seen = {} of Int32 => Int32
        col_map = Array(Int32?).new(out_schema.size) do |i|
          fname = out_schema[i].name
          if fidx = file_schema.index_of?(fname)
            if existing_pos = seen[fidx]?
              existing_pos
            else
              pos = file_proj.size
              file_proj << fidx
              seen[fidx] = pos
              pos
            end
          else
            nil
          end
        end
        {file_proj, col_map}
      end

      # Returns `true` if `filters` contains a top-level AND conjunct that is a
      # strict NULL-propagating comparison (`=`, `!=`, `<`, `<=`, `>`, `>=`)
      # against a column absent from `file_schema`. Since missing columns are
      # identically NULL for every row in the old file, such a conjunct evaluates
      # to NULL (falsy in WHERE) for every row, allowing the file to be skipped
      # safely with zero I/O.
      #
      # Conservatively returns `false` for `IS NULL`, `IS NOT NULL`, `OR`, `NOT`,
      # UDFs, and arbitrary expressions so full 3-valued SQL semantics are preserved.
      def provably_false_on_missing_columns?(
        filters : Array(LogicalExpr),
        file_schema : Columnar::Schema,
      ) : Bool
        filters.each do |filter|
          filter.split_conjuncts.each do |conj|
            next unless conj.is_a?(BinaryExpr)
            next unless strict_null_propagating_comparison?(conj.op)

            col_name : String? = if conj.left.is_a?(ColumnExpr) && conj.right.is_a?(LiteralExpr)
              conj.left.as(ColumnExpr).name
            elsif conj.left.is_a?(LiteralExpr) && conj.right.is_a?(ColumnExpr)
              conj.right.as(ColumnExpr).name
            else
              nil
            end

            if cname = col_name
              return true if file_schema.index_of?(cname).nil?
            end
          end
        end
        false
      end

      # Filters `filters` down to only those top-level conjuncts whose referenced
      # columns all exist in `file_schema`, preventing Parquet/Vortex low-level
      # pruners from failing on columns added in newer schema versions.
      def filters_for_file_schema(
        filters : Array(LogicalExpr),
        file_schema : Columnar::Schema,
      ) : Array(LogicalExpr)
        return filters if filters.empty?
        out = [] of LogicalExpr
        filters.each do |filter|
          filter.split_conjuncts.each do |conj|
            cols = conj.referenced_columns
            if cols.all? { |c| !file_schema.index_of?(c).nil? }
              out << conj
            end
          end
        end
        out
      end

      # Aligns `batch` to `out_schema` by name, filling missing columns with
      # pool-backed all-null arrays, reordering columns, and widening compatible
      # numeric types safely. When `preserve_dictionary` is true, existing
      # `DictionaryArray` columns compatible with `out_schema` are retained
      # untouched without decoding and the returned batch's schema reflects
      # their dictionary data types. Caller retains ownership of `batch` and is
      # responsible for releasing both `batch` and the returned aligned batch.
      def align_batch(
        batch : Columnar::RecordBatch,
        out_schema : Columnar::Schema,
        pool : Columnar::MemoryPool,
        col_map : Array(Int32?)? = nil,
        preserve_dictionary : Bool = false,
      ) : Columnar::RecordBatch
        phys_rc = batch.physical_row_count
        cols = Array(Columnar::ColumnArray).new(out_schema.size)
        sel = batch.selection.try(&.retain)
        has_dict_mismatch = false
        begin
          out_schema.fields.each_with_index do |field, i|
            src_idx = col_map ? col_map[i] : batch.schema.index_of?(field.name)
            if src_idx
              adapted = adapt_column(batch[src_idx], field.data_type, pool, preserve_dictionary: preserve_dictionary)
              has_dict_mismatch = true if adapted.data_type != field.data_type
              cols << adapted
            else
              cols << build_null_column(field.data_type, phys_rc, pool)
            end
          end
          actual_schema = if has_dict_mismatch
                            fields = Array(Columnar::Field).new(out_schema.size) do |i|
                              f = out_schema[i]
                              col_dt = cols[i].data_type
                              if col_dt == f.data_type
                                f
                              else
                                Columnar::Field.new(f.name, col_dt, nullable: f.nullable?, qualifier: f.qualifier, metadata: f.metadata)
                              end
                            end
                            Columnar::Schema.new(fields, out_schema.metadata)
                          else
                            out_schema
                          end
          Columnar::RecordBatch.new(actual_schema, cols, phys_rc, sel)
        rescue ex
          sel.try(&.release)
          cols.each(&.release)
          raise ex
        end
      end

      # Adapts a single column array to `target_dt`, zero-copy retaining when the
      # type already matches or shares physical layout, and widening numeric types
      # via `Columnar::Kernels.cast_numeric` when needed.
      def adapt_column(
        col : Columnar::ColumnArray,
        target_dt : Columnar::DataType,
        pool : Columnar::MemoryPool,
        preserve_dictionary : Bool = false,
      ) : Columnar::ColumnArray
        return col.retain if col.data_type == target_dt

        case col
        when Columnar::Int8Array
          case target_dt.kind
          when .int8?                           then Columnar::Int8Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .int16?                          then Columnar::Kernels.cast_numeric(col, Int16, pool)
          when .int32?, .date32?                then retag_int32(Columnar::Kernels.cast_numeric(col, Int32, pool), target_dt)
          when .int64?, .timestamp?, .duration? then retag_int64(Columnar::Kernels.cast_numeric(col, Int64, pool), target_dt)
          when .float32?                        then Columnar::Kernels.cast_numeric(col, Float32, pool)
          when .float64?                        then Columnar::Kernels.cast_numeric(col, Float64, pool)
          else                                       raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::Int16Array
          case target_dt.kind
          when .int16?                          then Columnar::Int16Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .int32?, .date32?                then retag_int32(Columnar::Kernels.cast_numeric(col, Int32, pool), target_dt)
          when .int64?, .timestamp?, .duration? then retag_int64(Columnar::Kernels.cast_numeric(col, Int64, pool), target_dt)
          when .float32?                        then Columnar::Kernels.cast_numeric(col, Float32, pool)
          when .float64?                        then Columnar::Kernels.cast_numeric(col, Float64, pool)
          else                                       raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::Int32Array
          case target_dt.kind
          when .int32?, .date32?
            Columnar::Int32Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .int64?, .timestamp?, .duration?
            retag_int64(Columnar::Kernels.cast_numeric(col, Int64, pool), target_dt)
          when .float64?
            Columnar::Kernels.cast_numeric(col, Float64, pool)
          else
            raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::Int64Array
          case target_dt.kind
          when .int64?, .timestamp?, .duration?
            Columnar::Int64Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .float64?
            Columnar::Kernels.cast_numeric(col, Float64, pool)
          else
            raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::UInt8Array
          case target_dt.kind
          when .uint8?   then Columnar::UInt8Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .uint16?  then Columnar::Kernels.cast_numeric(col, UInt16, pool)
          when .uint32?  then Columnar::Kernels.cast_numeric(col, UInt32, pool)
          when .uint64?  then Columnar::Kernels.cast_numeric(col, UInt64, pool)
          when .int16?   then Columnar::Kernels.cast_numeric(col, Int16, pool)
          when .int32?   then Columnar::Kernels.cast_numeric(col, Int32, pool)
          when .int64?   then Columnar::Kernels.cast_numeric(col, Int64, pool)
          when .float32? then Columnar::Kernels.cast_numeric(col, Float32, pool)
          when .float64? then Columnar::Kernels.cast_numeric(col, Float64, pool)
          else                raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::UInt16Array
          case target_dt.kind
          when .uint16?  then Columnar::UInt16Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .uint32?  then Columnar::Kernels.cast_numeric(col, UInt32, pool)
          when .uint64?  then Columnar::Kernels.cast_numeric(col, UInt64, pool)
          when .int32?   then Columnar::Kernels.cast_numeric(col, Int32, pool)
          when .int64?   then Columnar::Kernels.cast_numeric(col, Int64, pool)
          when .float32? then Columnar::Kernels.cast_numeric(col, Float32, pool)
          when .float64? then Columnar::Kernels.cast_numeric(col, Float64, pool)
          else                raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::UInt32Array
          case target_dt.kind
          when .uint32?  then Columnar::UInt32Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .uint64?  then Columnar::Kernels.cast_numeric(col, UInt64, pool)
          when .int64?   then Columnar::Kernels.cast_numeric(col, Int64, pool)
          when .float64? then Columnar::Kernels.cast_numeric(col, Float64, pool)
          else                raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::UInt64Array
          case target_dt.kind
          when .uint64?  then Columnar::UInt64Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .float64? then Columnar::Kernels.cast_numeric(col, Float64, pool)
          else                raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::Float32Array
          case target_dt.kind
          when .float32? then Columnar::Float32Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          when .float64? then Columnar::Kernels.cast_numeric(col, Float64, pool)
          else                raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::Float64Array
          case target_dt.kind
          when .float64? then Columnar::Float64Array.new(col.values.retain, col.length, col.validity.try(&.retain), target_dt)
          else                raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::Utf8ViewArray
          if target_dt.kind.utf8_view? || target_dt.kind.binary_view?
            col.retain
          else
            raise unsupported_cast(col.data_type, target_dt)
          end
        when Columnar::DictionaryArray
          val_dt = col.values.data_type
          if preserve_dictionary && (val_dt == target_dt ||
             ((val_dt.kind.utf8_view? || val_dt.kind.binary_view?) &&
             (target_dt.kind.utf8_view? || target_dt.kind.binary_view?)))
            col.retain
          else
            raise unsupported_cast(col.data_type, target_dt)
          end
        else
          col.retain
        end
      end

      # Builds an all-null `ColumnArray` of length `len` for `dt`, allocating all
      # buffers from `pool`.
      def build_null_column(
        dt : Columnar::DataType,
        len : Int32,
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        case dt.kind
        when .utf8_view?, .binary_view?
          b = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
          begin
            len.times { b.append_null }
            b.finish
          rescue ex
            b.release
            raise ex
          end
        else
          vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)
          len.times { vb.append(false) }
          val = vb.finish

          begin
            case dt.kind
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
          rescue ex
            val.try(&.release)
            raise ex
          end
        end
      end

      private def strict_null_propagating_comparison?(op : BinaryOp) : Bool
        op.eq? || op.neq? || op.lt? || op.lte? || op.gt? || op.gte?
      end

      private def retag_int32(arr : Columnar::Int32Array, dt : Columnar::DataType) : Columnar::Int32Array
        return arr if arr.data_type == dt
        res = Columnar::Int32Array.new(arr.values.retain, arr.length, arr.validity.try(&.retain), dt)
        arr.release
        res
      end

      private def retag_int64(arr : Columnar::Int64Array, dt : Columnar::DataType) : Columnar::Int64Array
        return arr if arr.data_type == dt
        res = Columnar::Int64Array.new(arr.values.retain, arr.length, arr.validity.try(&.retain), dt)
        arr.release
        res
      end

      private def unsupported_cast(src : Columnar::DataType, dst : Columnar::DataType) : CastError
        CastError.new("Cannot evolve cold column type from #{src} to #{dst}")
      end
    end
  end
end
