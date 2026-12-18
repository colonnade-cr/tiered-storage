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
      def fnv1a_64_ptr(ptr : Pointer(UInt8), len : Int32) : UInt64
        h = FNV_OFFSET_BASIS
        i = 0
        while i < len
          h ^= ptr[i].to_u64
          h &*= FNV_PRIME
          i += 1
        end
        h
      end

      @[AlwaysInline]
      def fnv1a_64(bytes : Bytes) : UInt64
        fnv1a_64_ptr(bytes.to_unsafe, bytes.size)
      end

      # Fast 64-bit word-at-a-time hash for exact-match deduplication cache probing.
      @[AlwaysInline]
      def fast_hash64(ptr : Pointer(UInt8), len : Int32) : UInt64
        h = FNV_OFFSET_BASIS ^ (len.to_u64 &* 0x9e3779b97f4a7c15_u64)
        i = 0
        limit8 = len - 8
        while i <= limit8
          word = 0_u64
          Intrinsics.memcpy(pointerof(word).as(Void*), (ptr + i).as(Void*), 8_u64, false)
          h ^= word
          h &*= 0xbf58476d1ce4e5b9_u64
          h ^= h >> 27
          i += 8
        end
        while i < len
          h ^= ptr[i].to_u64
          h &*= FNV_PRIME
          i += 1
        end
        h ^ (h >> 31)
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
      @m : UInt64
      @recip : UInt128
      @is_pow2 : Bool
      @mask : UInt64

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
        @m = @bit_count.to_u64
        @is_pow2 = (@m & (@m - 1_u64)) == 0_u64
        @mask = @m - 1_u64
        @recip = @m > 1_u64 ? ((1_u128 << 64) // @m.to_u128) : 0_u128
      end

      @[AlwaysInline]
      private def reduce_mod(h : UInt64) : Int32
        if @is_pow2
          (h & @mask).to_i32
        else
          q = ((h.to_u128 * @recip) >> 64).to_u64
          rem = h &- (q &* @m)
          rem &-= @m if rem >= @m
          rem.to_i32
        end
      end

      @[AlwaysInline]
      def add_ptr(ptr : Pointer(UInt8), len : Int32) : Nil
        h1 = IndexHash.fnv1a_64_ptr(ptr, len)
        h2 = IndexHash.splitmix64(h1) | 1_u64
        bits_ptr = @bits.to_unsafe
        h = h1
        k = @num_hashes
        i = 0_u8
        while i < k
          pos = reduce_mod(h)
          bits_ptr[pos >> 3] |= (1_u8 << (pos & 7))
          h &+= h2
          i += 1_u8
        end
      end

      def add(value : Bytes) : Nil
        add_ptr(value.to_unsafe, value.size)
      end

      def add(value : String) : Nil
        add_ptr(value.to_unsafe, value.bytesize)
      end

      def might_contain?(value : Bytes) : Bool
        h1 = IndexHash.fnv1a_64_ptr(value.to_unsafe, value.size)
        h2 = IndexHash.splitmix64(h1) | 1_u64
        bits_ptr = @bits.to_unsafe
        h = h1
        k = @num_hashes
        i = 0_u8
        while i < k
          pos = reduce_mod(h)
          return false if (bits_ptr[pos >> 3] & (1_u8 << (pos & 7))) == 0_u8
          h &+= h2
          i += 1_u8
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
      BIT_COUNT      = 65_536 # default 8 KiB
      BYTE_COUNT     = BIT_COUNT // 8
      MIN_BYTE_COUNT =         64
      MAX_BYTE_COUNT =    131_072 # 128 KiB (1 Mbit)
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
        add_utf8_ptr(text.to_unsafe, text.bytesize)
      end

      def add_bytes(bytes : Bytes) : Nil
        add_bytes_ptr(bytes.to_unsafe, bytes.size)
      end

      # Zero-allocation ASCII fast path for UTF-8 text; falls back to full Unicode
      # `.downcase` only if a non-ASCII byte (>= 0x80) is encountered.
      @[AlwaysInline]
      def add_utf8_ptr(ptr : Pointer(UInt8), size : Int32) : Nil
        return if size < 3
        has_non_ascii = false
        i = 0
        while i < size
          if ptr[i] >= 0x80_u8
            has_non_ascii = true
            break
          end
          i += 1
        end
        if has_non_ascii
          lower = String.new(Bytes.new(ptr, size)).downcase
          add_bytes_ptr(lower.to_unsafe, lower.bytesize)
        else
          add_bytes_ptr(ptr, size)
        end
      end

      def add_bytes_ptr(ptr : Pointer(UInt8), size : Int32) : Nil
        return if size < 3
        bits_ptr = @bits.to_unsafe
        mask = @bit_mask
        b0 = ascii_lower(ptr[0])
        b1 = ascii_lower(ptr[1])
        i = 2
        while i < size
          b2 = ascii_lower(ptr[i])
          h1 = IndexHash.fnv1a_trigram(b0, b1, b2)
          h2 = IndexHash.splitmix64(h1)
          p1 = (h1 & mask).to_i32
          p2 = (h2 & mask).to_i32
          bits_ptr[p1 >> 3] |= (1_u8 << (p1 & 7))
          bits_ptr[p2 >> 3] |= (1_u8 << (p2 & 7))
          b0 = b1
          b1 = b2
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

      private struct CachedTrigramSlice
        property ptr : Pointer(UInt8)
        property len : Int32
        property hash : UInt64

        def initialize(@ptr : Pointer(UInt8) = Pointer(UInt8).null, @len : Int32 = -1, @hash : UInt64 = 0_u64)
        end
      end

      # Builds a `CompanionIndex` over `batch` for the configured Bloom columns,
      # trigram text columns, and optional timestamp column.
      def self.build(
        batch : Columnar::RecordBatch,
        bloom_cols : Array(String),
        trigram_cols : Array(String),
        time_col : String?,
        file_size_bytes : Int64 = 0_i64,
        precomputed_min_time_ns : Int64? = nil,
        precomputed_max_time_ns : Int64? = nil,
        has_precomputed_time_bounds : Bool = false,
      ) : CompanionIndex
        schema = batch.schema
        sel = batch.selection
        row_count = batch.row_count

        min_time : Int64? = precomputed_min_time_ns
        max_time : Int64? = precomputed_max_time_ns

        if !has_precomputed_time_bounds && (tc = time_col)
          if tc_idx = schema.index_of?(tc)
            col = batch[tc_idx]
            has_nulls = !col.validity.nil? && col.null_count > 0
            case col
            when Columnar::Int64Array
              ptr = col.values_ptr
              if sel.nil? && !has_nulls
                if row_count > 0
                  mn = ptr[0]
                  mx = mn
                  i = 1
                  while i < row_count
                    v = ptr[i]
                    if v < mn
                      mn = v
                    elsif v > mx
                      mx = v
                    end
                    i += 1
                  end
                  min_time = mn
                  max_time = mx
                end
              else
                row_count.times do |i|
                  phys = sel ? sel[i].to_i32 : i
                  next if has_nulls && col.null?(phys)
                  v = ptr[phys]
                  min_time = v if min_time.nil? || v < min_time
                  max_time = v if max_time.nil? || v > max_time
                end
              end
            when Columnar::Int32Array
              ptr = col.values_ptr
              if sel.nil? && !has_nulls
                if row_count > 0
                  mn = ptr[0].to_i64
                  mx = mn
                  i = 1
                  while i < row_count
                    v = ptr[i].to_i64
                    if v < mn
                      mn = v
                    elsif v > mx
                      mx = v
                    end
                    i += 1
                  end
                  min_time = mn
                  max_time = mx
                end
              else
                row_count.times do |i|
                  phys = sel ? sel[i].to_i32 : i
                  next if has_nulls && col.null?(phys)
                  v = ptr[phys].to_i64
                  min_time = v if min_time.nil? || v < min_time
                  max_time = v if max_time.nil? || v > max_time
                end
              end
            end
          end
        end

        blooms = {} of String => BloomFilter
        bloom_cols.each do |col_name|
          col_idx = schema.index_of?(col_name)
          next unless col_idx
          col = batch[col_idx]
          bf = BloomFilter.for_items(Math.max(row_count, 64))
          has_nulls = !col.validity.nil? && col.null_count > 0

          case col
          when Columnar::Utf8ViewArray
            vptr = col.views_ptr
            buf_ptrs = col.data_buffers.map(&.data_ptr)
            bptrs = buf_ptrs.to_unsafe
            if sel.nil? && !has_nulls
              i = 0
              while i < row_count
                vp = vptr + i
                slen = vp.value.length
                src = if slen <= Columnar::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                bf.add_ptr(src, slen)
                i += 1
              end
            else
              row_count.times do |i|
                phys = sel ? sel[i].to_i32 : i
                next if has_nulls && col.null?(phys)
                vp = vptr + phys
                slen = vp.value.length
                src = if slen <= Columnar::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                bf.add_ptr(src, slen)
              end
            end
          when Columnar::Int64Array
            ptr = col.values_ptr
            num_buf = uninitialized StaticArray(UInt8, 24)
            row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              next if has_nulls && col.null?(phys)
              start_p, slen = format_i64_buf(ptr[phys], num_buf.to_unsafe)
              bf.add_ptr(start_p, slen)
            end
          when Columnar::Int32Array
            ptr = col.values_ptr
            num_buf = uninitialized StaticArray(UInt8, 24)
            row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              next if has_nulls && col.null?(phys)
              start_p, slen = format_i64_buf(ptr[phys].to_i64, num_buf.to_unsafe)
              bf.add_ptr(start_p, slen)
            end
          else
            row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              next if has_nulls && col.null?(phys)
              if bytes = extract_bloom_bytes(col, phys)
                bf.add(bytes)
              end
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
          has_nulls = !col.validity.nil? && col.null_count > 0
          vptr = col.views_ptr
          buf_ptrs = col.data_buffers.map(&.data_ptr)
          bptrs = buf_ptrs.to_unsafe

          # Exact-match direct-mapped cache of already-indexed slices (pinned in Utf8ViewArray
          # buffers for the duration of this loop) to avoid redundant trigram hashing on
          # repeated log templates with zero false negatives.
          seen = StaticArray(CachedTrigramSlice, 256).new { CachedTrigramSlice.new }
          seen_ptr = seen.to_unsafe

          if sel.nil? && !has_nulls
            i = 0
            while i < row_count
              vp = vptr + i
              slen = vp.value.length
              if slen >= 3
                src = if slen <= Columnar::StringView::INLINE_MAX_LEN
                        vp.as(Pointer(UInt8)) + 4
                      else
                        bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                      end
                h = IndexHash.fast_hash64(src, slen)
                slot = seen_ptr + (h & 255_u64)
                if slot.value.len == slen && slot.value.hash == h &&
                   (slot.value.ptr == src || Columnar::AlignedLibC.memcmp(slot.value.ptr.as(Void*), src.as(Void*), slen.to_u64) == 0)
                  # Exact byte match already indexed in `ti`
                else
                  slot.value = CachedTrigramSlice.new(src, slen, h)
                  ti.add_utf8_ptr(src, slen)
                end
              end
              i += 1
            end
          else
            row_count.times do |i|
              phys = sel ? sel[i].to_i32 : i
              next if has_nulls && col.null?(phys)
              vp = vptr + phys
              slen = vp.value.length
              next if slen < 3
              src = if slen <= Columnar::StringView::INLINE_MAX_LEN
                      vp.as(Pointer(UInt8)) + 4
                    else
                      bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                    end
              h = IndexHash.fast_hash64(src, slen)
              slot = seen_ptr + (h & 255_u64)
              if slot.value.len == slen && slot.value.hash == h &&
                 (slot.value.ptr == src || Columnar::AlignedLibC.memcmp(slot.value.ptr.as(Void*), src.as(Void*), slen.to_u64) == 0)
                next
              end
              slot.value = CachedTrigramSlice.new(src, slen, h)
              ti.add_utf8_ptr(src, slen)
            end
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

      @[AlwaysInline]
      private def self.format_i64_buf(val : Int64, buf : Pointer(UInt8)) : {Pointer(UInt8), Int32}
        pos = 24
        neg = val < 0_i64
        u = neg ? (0_u64 &- val.to_u64!) : val.to_u64
        if u == 0_u64
          pos -= 1
          buf[pos] = 48_u8
        else
          while u > 0_u64
            pos -= 1
            buf[pos] = (48_u64 + (u % 10_u64)).to_u8
            u //= 10_u64
          end
        end
        if neg
          pos -= 1
          buf[pos] = 45_u8
        end
        {buf + pos, 24 - pos}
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
