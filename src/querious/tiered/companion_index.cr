require "querious-parquet"
require "querious-search"

module Querious
  module Tiered
    # Pure-Crystal FNV-1a 64-bit + SplitMix64 hashing primitives used by
    # `BloomFilter` and `TrigramIndex`.
    module IndexHash
      extend self

      FNV_OFFSET_BASIS = 0xcbf29ce484222325_u64
      FNV_PRIME        = 0x00000100000001b3_u64

      @[AlwaysInline]
      def fnv1a_64(bytes : Bytes) : UInt64
        h = FNV_OFFSET_BASIS
        bytes.each do |b|
          h ^= b.to_u64
          h &*= FNV_PRIME
        end
        h
      end

      @[AlwaysInline]
      def fnv1a_trigram(b0 : UInt8, b1 : UInt8, b2 : UInt8) : UInt64
        h = FNV_OFFSET_BASIS
        h ^= b0.to_u64
        h &*= FNV_PRIME
        h ^= b1.to_u64
        h &*= FNV_PRIME
        h ^= b2.to_u64
        h &*= FNV_PRIME
        h
      end

      @[AlwaysInline]
      def splitmix64(x : UInt64) : UInt64
        z = x &+ 0x9e3779b97f4a7c15_u64
        z = (z ^ (z >> 30)) &* 0xbf58476d1ce4e5b9_u64
        z = (z ^ (z >> 27)) &* 0x94d049bb133111eb_u64
        z ^ (z >> 31)
      end
    end

    # Pure-Crystal FNV-1a + SplitMix64 double-hashing Bloom filter for fast
    # equality pruning on high-cardinality columns (e.g. `trace_id`, `span_id`, `user_id`).
    class BloomFilter
      DEFAULT_BITS_PER_ITEM =   10
      DEFAULT_NUM_HASHES    = 7_u8
      MIN_BITS              =   64

      getter bit_count : Int32
      getter num_hashes : UInt8
      getter bits : Bytes

      def self.for_items(
        expected_items : Int32,
        bits_per_item : Int32 = DEFAULT_BITS_PER_ITEM,
        num_hashes : UInt8 = DEFAULT_NUM_HASHES,
      ) : BloomFilter
        raw_bits = Math.max(MIN_BITS, expected_items * bits_per_item)
        byte_len = (raw_bits + 7) // 8
        bit_count = byte_len * 8
        new(bit_count, num_hashes, Bytes.new(byte_len, 0_u8))
      end

      def initialize(@bit_count : Int32, @num_hashes : UInt8, @bits : Bytes)
        raise ArgumentError.new("bit_count must be > 0") if @bit_count <= 0
        raise ArgumentError.new("num_hashes must be > 0") if @num_hashes == 0_u8
        expected_bytes = (@bit_count + 7) // 8
        if @bits.size != expected_bytes
          raise ArgumentError.new("BloomFilter bits size mismatch: expected #{expected_bytes}, got #{@bits.size}")
        end
      end

      def add(value : Bytes) : Nil
        h1 = IndexHash.fnv1a_64(value)
        h2 = IndexHash.splitmix64(h1) | 1_u64
        m = @bit_count.to_u64
        @num_hashes.times do |i|
          pos = ((h1 &+ (i.to_u64 &* h2)) % m).to_i32
          @bits[pos >> 3] |= (1_u8 << (pos & 7))
        end
      end

      def add(value : String) : Nil
        add(value.to_slice)
      end

      def might_contain?(value : Bytes) : Bool
        h1 = IndexHash.fnv1a_64(value)
        h2 = IndexHash.splitmix64(h1) | 1_u64
        m = @bit_count.to_u64
        @num_hashes.times do |i|
          pos = ((h1 &+ (i.to_u64 &* h2)) % m).to_i32
          return false if (@bits[pos >> 3] & (1_u8 << (pos & 7))) == 0_u8
        end
        true
      end

      def might_contain?(value : String) : Bool
        might_contain?(value.to_slice)
      end

      def write_to(io : IO) : Nil
        io.write_bytes(@bit_count.to_u32, IO::ByteFormat::LittleEndian)
        io.write_byte(@num_hashes)
        io.write_bytes(@bits.size.to_u32, IO::ByteFormat::LittleEndian)
        io.write(@bits)
      end

      def self.read_from(io : IO) : BloomFilter
        bit_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        num_hashes = io.read_byte || raise Error.new("Unexpected EOF reading BloomFilter num_hashes")
        byte_len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        bits = Bytes.new(byte_len)
        io.read_fully(bits) if byte_len > 0
        new(bit_count, num_hashes, bits)
      end
    end

    # Adaptive power-of-2 bitset (8 KiB .. 128 KiB) indexing lowercase 3-byte
    # trigrams for skipping cold Parquet/Vortex files on substring, LIKE, and FTS predicates.
    class TrigramIndex
      BIT_COUNT      =  65_536 # default 8 KiB
      BYTE_COUNT     = BIT_COUNT // 8
      MIN_BYTE_COUNT =      64
      MAX_BYTE_COUNT = 131_072 # 128 KiB (1 Mbit)
      BIT_MASK       = 0xFFFF_u64

      getter bits : Bytes
      getter bit_count : Int32
      @bit_mask : UInt64

      def self.for_rows(row_count : Int32) : TrigramIndex
        byte_len = if row_count <= 2_000
                     BYTE_COUNT # 8 KiB (64 Kbit)
                   elsif row_count <= 16_000
                     32_768 # 32 KiB (256 Kbit)
                   elsif row_count <= 65_536
                     65_536 # 64 KiB (512 Kbit)
                   else
                     MAX_BYTE_COUNT # 128 KiB (1 Mbit)
                   end
        new(Bytes.new(byte_len, 0_u8))
      end

      def initialize(@bits : Bytes = Bytes.new(BYTE_COUNT, 0_u8))
        sz = @bits.size
        if sz < MIN_BYTE_COUNT || (sz & (sz - 1)) != 0
          raise ArgumentError.new("TrigramIndex requires a power-of-2 byte size >= #{MIN_BYTE_COUNT}, got #{sz}")
        end
        @bit_count = sz * 8
        @bit_mask = (@bit_count - 1).to_u64
      end

      def add_text(text : String) : Nil
        add_bytes(text.downcase.to_slice)
      end

      def add_bytes(bytes : Bytes) : Nil
        return if bytes.size < 3
        limit = bytes.size - 2
        i = 0
        while i < limit
          b0 = ascii_lower(bytes[i])
          b1 = ascii_lower(bytes[i + 1])
          b2 = ascii_lower(bytes[i + 2])
          h1 = IndexHash.fnv1a_trigram(b0, b1, b2)
          h2 = IndexHash.splitmix64(h1)
          set_bit((h1 & @bit_mask).to_i32)
          set_bit((h2 & @bit_mask).to_i32)
          i += 1
        end
      end

      def might_contain?(substring : String) : Bool
        bytes = substring.downcase.to_slice
        return true if bytes.size < 3
        limit = bytes.size - 2
        i = 0
        while i < limit
          b0 = ascii_lower(bytes[i])
          b1 = ascii_lower(bytes[i + 1])
          b2 = ascii_lower(bytes[i + 2])
          h1 = IndexHash.fnv1a_trigram(b0, b1, b2)
          h2 = IndexHash.splitmix64(h1)
          return false unless bit_set?((h1 & @bit_mask).to_i32)
          return false unless bit_set?((h2 & @bit_mask).to_i32)
          i += 1
        end
        true
      end

      def write_to(io : IO) : Nil
        io.write_bytes(@bits.size.to_u32, IO::ByteFormat::LittleEndian)
        io.write(@bits)
      end

      def self.read_from(io : IO) : TrigramIndex
        byte_len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        bits = Bytes.new(byte_len)
        io.read_fully(bits) if byte_len > 0
        new(bits)
      end

      @[AlwaysInline]
      private def ascii_lower(b : UInt8) : UInt8
        (b >= 65_u8 && b <= 90_u8) ? (b + 32_u8) : b
      end

      @[AlwaysInline]
      private def set_bit(pos : Int32) : Nil
        @bits[pos >> 3] |= (1_u8 << (pos & 7))
      end

      @[AlwaysInline]
      private def bit_set?(pos : Int32) : Bool
        (@bits[pos >> 3] & (1_u8 << (pos & 7))) != 0_u8
      end
    end

    # Co-located per-cold-file skip index serialized alongside each `.parquet`
    # file as a `.cidx` sidecar and deleted atomically with its Parquet file.
    class CompanionIndex
      MAGIC   = Bytes[67, 73, 68, 88] # "CIDX"
      VERSION = 1_u16

      getter time_column : String?
      getter min_time_ns : Int64?
      getter max_time_ns : Int64?
      getter row_count : Int64
      property file_size_bytes : Int64
      getter bloom_filters : Hash(String, BloomFilter)
      getter trigram_indexes : Hash(String, TrigramIndex)

      def initialize(
        @time_column : String? = nil,
        @min_time_ns : Int64? = nil,
        @max_time_ns : Int64? = nil,
        @row_count : Int64 = 0_i64,
        @file_size_bytes : Int64 = 0_i64,
        @bloom_filters : Hash(String, BloomFilter) = {} of String => BloomFilter,
        @trigram_indexes : Hash(String, TrigramIndex) = {} of String => TrigramIndex,
      )
      end

      # Builds a `CompanionIndex` over `batch` for the configured Bloom columns,
      # trigram text columns, and optional timestamp column.
      def self.build(
        batch : Columnar::RecordBatch,
        bloom_cols : Array(String),
        trigram_cols : Array(String),
        time_col : String?,
        file_size_bytes : Int64 = 0_i64,
      ) : CompanionIndex
        schema = batch.schema
        sel = batch.selection
        row_count = batch.row_count

        min_time : Int64? = nil
        max_time : Int64? = nil

        if tc = time_col
          if tc_idx = schema.index_of?(tc)
            col = batch[tc_idx]
            row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              next if col.null?(phys)
              v = extract_int64_time(col, phys)
              next unless v
              min_time = v if min_time.nil? || v < min_time
              max_time = v if max_time.nil? || v > max_time
            end
          end
        end

        blooms = {} of String => BloomFilter
        bloom_cols.each do |col_name|
          col_idx = schema.index_of?(col_name)
          next unless col_idx
          col = batch[col_idx]
          bf = BloomFilter.for_items(Math.max(row_count, 64))
          row_count.times do |i|
            phys = sel ? sel[i].to_i32 : i
            next if col.null?(phys)
            if bytes = extract_bloom_bytes(col, phys)
              bf.add(bytes)
            end
          end
          blooms[col_name] = bf
        end

        trigrams = {} of String => TrigramIndex
        trigram_cols.each do |col_name|
          col_idx = schema.index_of?(col_name)
          next unless col_idx
          col = batch[col_idx]
          next unless col.is_a?(Columnar::Utf8ViewArray)
          ti = TrigramIndex.for_rows(row_count)
          row_count.times do |i|
            phys = sel ? sel[i].to_i32 : i
            next if col.null?(phys)
            ti.add_text(String.new(col.raw_bytes(phys)))
          end
          trigrams[col_name] = ti
        end

        new(
          time_column: time_col,
          min_time_ns: min_time,
          max_time_ns: max_time,
          row_count: row_count.to_i64,
          file_size_bytes: file_size_bytes,
          bloom_filters: blooms,
          trigram_indexes: trigrams,
        )
      end

      # Returns `false` if the Bloom filter for `col` proves `value` is absent;
      # returns `true` if `value` might be present or no Bloom filter exists for `col`.
      def bloom_might_contain?(col : String, value : String) : Bool
        bf = @bloom_filters[col]?
        return true unless bf
        bf.might_contain?(value)
      end

      def bloom_might_contain?(col : String, value : Int64 | Int32 | UInt64 | Float64 | Bool) : Bool
        bloom_might_contain?(col, value.to_s)
      end

      # Returns `false` if the Trigram bitset for `col` proves `substring` is absent;
      # returns `true` if `substring` might be present or no Trigram index exists for `col`.
      def trigram_might_contain?(col : String, substring : String) : Bool
        ti = @trigram_indexes[col]?
        return true unless ti
        ti.might_contain?(substring)
      end

      # Evaluates pushed-down predicates against time bounds, Bloom filters, and
      # Trigram skip indexes. Returns `false` ONLY when the file is provably
      # guaranteed to contain zero matching rows.
      def matches_filters?(filters : Array(LogicalExpr)) : Bool
        filters.each do |filter|
          filter.split_conjuncts.each do |conj|
            return false unless matches_conjunct?(conj)
          end
        end
        true
      end

      def to_bytes : Bytes
        io = IO::Memory.new
        io.write(MAGIC)
        io.write_bytes(VERSION, IO::ByteFormat::LittleEndian)
        io.write_bytes(@row_count, IO::ByteFormat::LittleEndian)
        io.write_bytes(@file_size_bytes, IO::ByteFormat::LittleEndian)

        if tc = @time_column
          io.write_byte(1_u8)
          write_string(io, tc)
        else
          io.write_byte(0_u8)
        end

        if min_t = @min_time_ns
          io.write_byte(1_u8)
          io.write_bytes(min_t, IO::ByteFormat::LittleEndian)
        else
          io.write_byte(0_u8)
        end

        if max_t = @max_time_ns
          io.write_byte(1_u8)
          io.write_bytes(max_t, IO::ByteFormat::LittleEndian)
        else
          io.write_byte(0_u8)
        end

        io.write_bytes(@bloom_filters.size.to_u32, IO::ByteFormat::LittleEndian)
        @bloom_filters.each do |col, bf|
          write_string(io, col)
          bf.write_to(io)
        end

        io.write_bytes(@trigram_indexes.size.to_u32, IO::ByteFormat::LittleEndian)
        @trigram_indexes.each do |col, ti|
          write_string(io, col)
          ti.write_to(io)
        end

        io.to_slice
      end

      def self.from_bytes(bytes : Bytes) : CompanionIndex
        io = IO::Memory.new(bytes, writable: false)
        magic = Bytes.new(4)
        io.read_fully(magic)
        raise Error.new("Invalid CompanionIndex magic header") unless magic == MAGIC

        version = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        raise Error.new("Unsupported CompanionIndex version #{version}") unless version == VERSION

        row_count = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
        file_size_bytes = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)

        time_col = read_flag(io) ? read_string(io) : nil
        min_time = read_flag(io) ? io.read_bytes(Int64, IO::ByteFormat::LittleEndian) : nil
        max_time = read_flag(io) ? io.read_bytes(Int64, IO::ByteFormat::LittleEndian) : nil

        bloom_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        blooms = Hash(String, BloomFilter).new(initial_capacity: bloom_count)
        bloom_count.times do
          col = read_string(io)
          blooms[col] = BloomFilter.read_from(io)
        end

        trigram_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        trigrams = Hash(String, TrigramIndex).new(initial_capacity: trigram_count)
        trigram_count.times do
          col = read_string(io)
          trigrams[col] = TrigramIndex.read_from(io)
        end

        new(
          time_column: time_col,
          min_time_ns: min_time,
          max_time_ns: max_time,
          row_count: row_count,
          file_size_bytes: file_size_bytes,
          bloom_filters: blooms,
          trigram_indexes: trigrams,
        )
      end

      private def matches_conjunct?(expr : LogicalExpr) : Bool
        case expr
        when BinaryExpr
          return true unless expr.op.comparison?
          col_name, op, lit = extract_col_op_lit(expr)
          return true unless col_name && op && lit
          return true if lit.null?

          # 1. Time range pruning
          if (tc = @time_column) && col_name == tc
            if (min_t = @min_time_ns) && (max_t = @max_time_ns)
              if val = scalar_to_int64(lit)
                return false unless range_might_match?(min_t, max_t, val, op)
              end
            end
          end

          # 2. Bloom filter equality pruning
          if op.eq? && @bloom_filters.has_key?(col_name)
            if raw = lit.value
              return false unless bloom_might_contain?(col_name, raw.to_s)
            end
          end

          # 3. Trigram equality pruning
          if op.eq? && @trigram_indexes.has_key?(col_name)
            if str = lit.value.as?(String)
              return false unless trigram_might_contain?(col_name, str)
            end
          end

          true
        when ScalarUdfExpr
          matches_udf_conjunct?(expr)
        else
          true
        end
      end

      private def matches_udf_conjunct?(expr : ScalarUdfExpr) : Bool
        return true unless expr.args.size == 2
        col_expr = expr.args[0].as?(ColumnExpr)
        lit_expr = expr.args[1].as?(LiteralExpr)
        return true unless col_expr && lit_expr

        col_name = col_expr.name
        return true unless @trigram_indexes.has_key?(col_name)
        query = lit_expr.value.value.as?(String)
        return true unless query

        case expr.udf.name.downcase
        when "fts_match"
          tokens = Search::Analyzer.new.tokenize(query)
          tokens.all? { |tok| trigram_might_contain?(col_name, tok) }
        when "fts_match_any"
          tokens = Search::Analyzer.new.tokenize(query)
          return true if tokens.empty?
          tokens.any? { |tok| trigram_might_contain?(col_name, tok) }
        when "contains", "str_contains", "strpos"
          trigram_might_contain?(col_name, query)
        when "like", "ilike"
          # Split on SQL wildcards `%` and `_`; every literal fragment >= 3 chars must match
          query.split(/[%_]+/).all? do |frag|
            frag.bytesize < 3 || trigram_might_contain?(col_name, frag)
          end
        else
          true
        end
      end

      private def extract_col_op_lit(expr : BinaryExpr) : {String?, BinaryOp?, ScalarValue?}
        if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
          {expr.left.as(ColumnExpr).name, expr.op, expr.right.as(LiteralExpr).value}
        elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
          flipped = flip_comparison(expr.op)
          {expr.right.as(ColumnExpr).name, flipped, expr.left.as(LiteralExpr).value}
        else
          {nil, nil, nil}
        end
      end

      private def flip_comparison(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      private def range_might_match?(min_v : Int64, max_v : Int64, val : Int64, op : BinaryOp) : Bool
        case op
        when .eq?  then val >= min_v && val <= max_v
        when .lt?  then min_v < val
        when .lte? then min_v <= val
        when .gt?  then max_v > val
        when .gte? then max_v >= val
        else            true
        end
      end

      private def scalar_to_int64(lit : ScalarValue) : Int64?
        lit.cast_to(Columnar::DataType.int64).value.as?(Int64)
      rescue CastError
        nil
      end

      private def self.extract_int64_time(col : Columnar::ColumnArray, row : Int32) : Int64?
        case col
        when Columnar::Int64Array
          col.raw_value(row)
        when Columnar::Int32Array
          col.raw_value(row).to_i64
        else
          nil
        end
      end

      private def self.extract_bloom_bytes(col : Columnar::ColumnArray, row : Int32) : Bytes?
        case col
        when Columnar::Utf8ViewArray
          col.raw_bytes(row)
        when Columnar::Int64Array
          col.raw_value(row).to_s.to_slice
        when Columnar::Int32Array
          col.raw_value(row).to_s.to_slice
        when Columnar::UInt64Array
          col.raw_value(row).to_s.to_slice
        when Columnar::UInt32Array
          col.raw_value(row).to_s.to_slice
        when Columnar::Float64Array
          col.raw_value(row).to_s.to_slice
        when Columnar::Float32Array
          col.raw_value(row).to_s.to_slice
        when Columnar::BooleanArray
          col.raw_value(row).to_s.to_slice
        else
          nil
        end
      end

      private def write_string(io : IO, s : String) : Nil
        bytes = s.to_slice
        io.write_bytes(bytes.size.to_u32, IO::ByteFormat::LittleEndian)
        io.write(bytes) if bytes.size > 0
      end

      private def self.read_string(io : IO) : String
        len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
        return "" if len == 0
        buf = Bytes.new(len)
        io.read_fully(buf)
        String.new(buf)
      end

      private def self.read_flag(io : IO) : Bool
        b = io.read_byte || raise Error.new("Unexpected EOF reading CompanionIndex flag")
        b != 0_u8
      end
    end
  end
end
