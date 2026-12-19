require "querious-bloom"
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

      def self.precompute_hashes(substring : String) : Array({UInt64, UInt64})
        bytes = substring.downcase.to_slice
        return [] of {UInt64, UInt64} if bytes.size < 3
        limit = bytes.size - 2
        out = Array({UInt64, UInt64}).new(limit)
        i = 0
        while i < limit
          b0 = bytes[i]
          b1 = bytes[i + 1]
          b2 = bytes[i + 2]
          b0 = (b0 >= 65_u8 && b0 <= 90_u8) ? (b0 + 32_u8) : b0
          b1 = (b1 >= 65_u8 && b1 <= 90_u8) ? (b1 + 32_u8) : b1
          b2 = (b2 >= 65_u8 && b2 <= 90_u8) ? (b2 + 32_u8) : b2
          h1 = IndexHash.fnv1a_trigram(b0, b1, b2)
          h2 = IndexHash.splitmix64(h1)
          out << {h1, h2}
          i += 1
        end
        out
      end

      @[AlwaysInline]
      def might_contain_hashes?(hashes : Array({UInt64, UInt64})) : Bool
        return true if hashes.empty?
        bits_ptr = @bits.to_unsafe
        mask = @bit_mask
        i = 0
        len = hashes.size
        while i < len
          h1, h2 = hashes[i]
          p1 = (h1 & mask).to_i32
          return false if (bits_ptr[p1 >> 3] & (1_u8 << (p1 & 7))) == 0_u8
          p2 = (h2 & mask).to_i32
          return false if (bits_ptr[p2 >> 3] & (1_u8 << (p2 & 7))) == 0_u8
          i += 1
        end
        true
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

    # Co-located per-cold-file skip index serialized alongside each `.vortex` or `.parquet`
    # file as a `.cidx` sidecar and deleted atomically with its data file.
    #
    # Format versions:
    # - v1 / v2: Legacy FNV-1a double-hashing `BloomFilter` + adaptive `TrigramIndex`.
    # - v3 (`FORMAT_VERSION_V3`): Cache-line-aligned branchless NEON `SplitBlockBloomFilter`
    #   (XXH64) + optional legacy `BloomFilter` + adaptive `TrigramIndex`.
    class CompanionIndex
      alias BloomFilter = Querious::Tiered::BloomFilter

      MAGIC             = Bytes[67, 73, 68, 88] # "CIDX"
      FORMAT_VERSION_V1 = 1_u16
      FORMAT_VERSION_V2 = 2_u16
      FORMAT_VERSION_V3 = 3_u16
      VERSION           = FORMAT_VERSION_V3
      DEFAULT_SBBF_FPP  = 0.01

      # Column value hashing kind recorded per SBBF column in `.cidx` v3 so numeric
      # query literals (e.g. Int64 literal against Int32 column) hash with exact width
      # compatibility and zero false negatives.
      enum SbbfValueKind : UInt8
        Bytes   =   0_u8
        Int64   =   1_u8
        Int32   =   2_u8
        Uint64  =   3_u8
        Uint32  =   4_u8
        Float64 =   5_u8
        Float32 =   6_u8
        Bool    =   7_u8
        Unknown = 255_u8

        def self.for_column(col : Columnar::ColumnArray) : SbbfValueKind
          case col
          when Columnar::Utf8ViewArray, Columnar::BinaryViewArray
            Bytes
          when Columnar::Int64Array
            Int64
          when Columnar::Int32Array, Columnar::Int16Array, Columnar::Int8Array
            Int32
          when Columnar::UInt64Array
            Uint64
          when Columnar::UInt32Array, Columnar::UInt16Array, Columnar::UInt8Array
            Uint32
          when Columnar::Float64Array
            Float64
          when Columnar::Float32Array
            Float32
          when Columnar::BooleanArray
            Bool
          when Columnar::ConstantArray
            for_column(col.value)
          when Columnar::DictionaryArray
            for_column(col.values)
          else
            Unknown
          end
        end
      end

      getter time_column : String?
      property min_time_ns : Int64?
      property max_time_ns : Int64?
      getter row_count : Int64
      property file_size_bytes : Int64
      getter sbbf_filters : Hash(String, Querious::Bloom::SplitBlockBloomFilter)
      getter sbbf_kinds : Hash(String, SbbfValueKind)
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
        @sbbf_filters : Hash(String, Querious::Bloom::SplitBlockBloomFilter) = {} of String => Querious::Bloom::SplitBlockBloomFilter,
        @sbbf_kinds : Hash(String, SbbfValueKind) = {} of String => SbbfValueKind,
      )
      end

      private struct CachedTrigramSlice
        property ptr : Pointer(UInt8)
        property len : Int32
        property hash : UInt64

        def initialize(@ptr : Pointer(UInt8) = Pointer(UInt8).null, @len : Int32 = -1, @hash : UInt64 = 0_u64)
        end
      end

      # Builds a v3 `CompanionIndex` over `batch` using cache-line-aligned XXH64
      # `SplitBlockBloomFilter`s for `bloom_cols`, adaptive `TrigramIndex`es for
      # `trigram_cols`, and optional timestamp min/max bounds for `time_col`.
      def self.build(
        batch : Columnar::RecordBatch,
        bloom_cols : Array(String),
        trigram_cols : Array(String),
        time_col : String?,
        file_size_bytes : Int64 = 0_i64,
        precomputed_min_time_ns : Int64? = nil,
        precomputed_max_time_ns : Int64? = nil,
        has_precomputed_time_bounds : Bool = false,
        sbbf_fpp : Float64 = DEFAULT_SBBF_FPP,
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

        sbbfs = Hash(String, Querious::Bloom::SplitBlockBloomFilter).new(initial_capacity: bloom_cols.size)
        sbbf_kinds = Hash(String, SbbfValueKind).new(initial_capacity: bloom_cols.size)
        ndv = Math.max(row_count.to_i64, 64_i64)
        bloom_cols.each do |col_name|
          col_idx = schema.index_of?(col_name)
          next unless col_idx
          col = batch[col_idx]
          kind = SbbfValueKind.for_column(col)
          next if kind.unknown?
          sbbf = Querious::Bloom::SplitBlockBloomFilter.for_expected_ndv(ndv, sbbf_fpp)
          sbbf.insert_column(col, sel)
          sbbfs[col_name] = sbbf
          sbbf_kinds[col_name] = kind
        end

        trigrams = Hash(String, TrigramIndex).new(initial_capacity: trigram_cols.size)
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
          trigram_indexes: trigrams,
          sbbf_filters: sbbfs,
          sbbf_kinds: sbbf_kinds,
        )
      end

      def has_bloom_filter?(col : String) : Bool
        @sbbf_filters.has_key?(col) || @bloom_filters.has_key?(col)
      end

      # Returns `false` if the Bloom filter (v3 SBBF or legacy v1/v2 FNV-1a) for `col`
      # proves `value` is absent; returns `true` if `value` might be present or no
      # Bloom filter exists for `col`.
      def bloom_might_contain?(col : String, value : String) : Bool
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Bytes
          return case kind
          when .bytes?, .unknown?
            sbbf.might_contain?(value)
          when .int64?
            (v = value.to_i64?) ? sbbf.might_contain?(v) : true
          when .int32?
            (v = value.to_i32?) ? sbbf.might_contain?(v) : true
          when .uint64?
            (v = value.to_u64?) ? sbbf.might_contain?(v) : true
          when .uint32?
            (v = value.to_u32?) ? sbbf.might_contain?(v) : true
          when .float64?
            (v = value.to_f64?) ? sbbf.might_contain?(v) : true
          when .float32?
            (v = value.to_f32?) ? sbbf.might_contain?(v) : true
          when .bool?
            value == "true" ? sbbf.might_contain?(true) : (value == "false" ? sbbf.might_contain?(false) : true)
          else
            true
          end
        end

        if bf = @bloom_filters[col]?
          return bf.might_contain?(value)
        end
        true
      end

      def bloom_might_contain?(col : String, value : Bytes) : Bool
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Bytes
          return (kind.bytes? || kind.unknown?) ? sbbf.might_contain?(value) : true
        end
        if bf = @bloom_filters[col]?
          return bf.might_contain?(value)
        end
        true
      end

      def bloom_might_contain?(col : String, value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | Bool) : Bool
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Unknown
          return sbbf_might_contain_typed?(sbbf, kind, value)
        end

        if bf = @bloom_filters[col]?
          return bf.might_contain?(value.to_s)
        end
        true
      end

      def bloom_might_contain_scalar?(col : String, lit : ScalarValue) : Bool
        return true if lit.null?
        if sbbf = @sbbf_filters[col]?
          kind = @sbbf_kinds[col]? || SbbfValueKind::Unknown
          raw = lit.value
          case raw
          when String
            return bloom_might_contain?(col, raw)
          when Bytes
            return bloom_might_contain?(col, raw)
          when Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8, Float64, Float32, Bool
            return sbbf_might_contain_typed?(sbbf, kind, raw)
          else
            return true
          end
        end

        if bf = @bloom_filters[col]?
          if raw = lit.value
            return bf.might_contain?(raw.is_a?(Bytes) ? raw : raw.to_s)
          end
        end
        true
      end

      def might_contain?(col : String, value : String) : Bool
        bloom_might_contain?(col, value)
      end

      def might_contain?(col : String, value : Bytes) : Bool
        bloom_might_contain?(col, value)
      end

      def might_contain?(col : String, value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | Bool) : Bool
        bloom_might_contain?(col, value)
      end

      # Returns `false` if the Trigram bitset for `col` proves `substring` is absent;
      # returns `true` if `substring` might be present or no Trigram index exists for `col`.
      def trigram_might_contain?(col : String, substring : String) : Bool
        ti = @trigram_indexes[col]?
        return true unless ti
        ti.might_contain?(substring)
      end

      # Evaluates pushed-down predicates against time bounds, SBBF/legacy Bloom filters,
      # and Trigram skip indexes. Returns `false` ONLY when the file is provably
      # guaranteed to contain zero matching rows.
      def matches_filters?(filters : Array(LogicalExpr)) : Bool
        return true if filters.empty?
        compiled = CompanionIndexFilter.compile(filters, time_column: @time_column)
        compiled.might_match?(self, check_time: true)
      end

      # Returns `true` when this `.cidx` provably prunes the file for `filters`.
      def prune?(filters : Array(LogicalExpr)) : Bool
        !matches_filters?(filters)
      end

      def matches_filter?(compiled : CompanionIndexFilter, check_time : Bool = true) : Bool
        compiled.might_match?(self, check_time: check_time)
      end

      def write_to(io : IO, version : UInt16 = FORMAT_VERSION_V3) : Nil
        unless version == FORMAT_VERSION_V1 || version == FORMAT_VERSION_V2 || version == FORMAT_VERSION_V3
          raise ArgumentError.new("Unsupported CompanionIndex write version #{version}")
        end

        io.write(MAGIC)
        io.write_bytes(version, IO::ByteFormat::LittleEndian)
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

        if version == FORMAT_VERSION_V3
          io.write_bytes(@sbbf_filters.size.to_u32, IO::ByteFormat::LittleEndian)
          @sbbf_filters.each do |col, sbbf|
            write_string(io, col)
            kind = @sbbf_kinds[col]? || SbbfValueKind::Unknown
            io.write_byte(kind.value)
            raw = sbbf.to_bytes
            io.write_bytes(raw.size.to_u32, IO::ByteFormat::LittleEndian)
            io.write(raw)
          end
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
      end

      def to_bytes(version : UInt16 = FORMAT_VERSION_V3) : Bytes
        io = IO::Memory.new
        write_to(io, version: version)
        io.to_slice
      end

      def self.read_from(io : IO) : CompanionIndex
        magic = uninitialized UInt8[4]
        io.read_fully(magic.to_slice)
        raise Error.new("Invalid CompanionIndex magic header") unless magic.to_slice == MAGIC

        version = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        unless version == FORMAT_VERSION_V1 || version == FORMAT_VERSION_V2 || version == FORMAT_VERSION_V3
          raise Error.new("Unsupported CompanionIndex version #{version}")
        end

        row_count = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
        file_size_bytes = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)

        time_col = read_flag(io) ? read_string(io) : nil
        min_time = read_flag(io) ? io.read_bytes(Int64, IO::ByteFormat::LittleEndian) : nil
        max_time = read_flag(io) ? io.read_bytes(Int64, IO::ByteFormat::LittleEndian) : nil

        sbbfs = {} of String => Querious::Bloom::SplitBlockBloomFilter
        sbbf_kinds = {} of String => SbbfValueKind

        if version == FORMAT_VERSION_V3
          sbbf_count = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
          if sbbf_count > 0
            sbbfs = Hash(String, Querious::Bloom::SplitBlockBloomFilter).new(initial_capacity: sbbf_count)
            sbbf_kinds = Hash(String, SbbfValueKind).new(initial_capacity: sbbf_count)
          end
          sbbf_count.times do
            col = read_string(io)
            kind_byte = io.read_byte || raise Error.new("Unexpected EOF reading CompanionIndex SBBF kind")
            kind = SbbfValueKind.from_value?(kind_byte) || SbbfValueKind::Unknown
            byte_len = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
            sbbf_bytes = if io.is_a?(IO::Memory)
                           pos = io.pos
                           if pos < 0 || byte_len < 0 || pos + byte_len > io.bytesize
                             raise Error.new("Unexpected EOF reading CompanionIndex SBBF payload")
                           end
                           slice = io.to_slice[pos, byte_len]
                           io.seek(byte_len, IO::Seek::Current)
                           slice
                         else
                           buf = Bytes.new(byte_len)
                           io.read_fully(buf) if byte_len > 0
                           buf
                         end
            sbbfs[col] = Querious::Bloom::SplitBlockBloomFilter.from_bytes(sbbf_bytes)
            sbbf_kinds[col] = kind
          end
        end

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
          sbbf_filters: sbbfs,
          sbbf_kinds: sbbf_kinds,
        )
      end

      def self.from_bytes(bytes : Bytes) : CompanionIndex
        read_from(IO::Memory.new(bytes, writable: false))
      end

      private def sbbf_might_contain_typed?(
        sbbf : Querious::Bloom::SplitBlockBloomFilter,
        kind : SbbfValueKind,
        value : Int64 | Int32 | Int16 | Int8 | UInt64 | UInt32 | UInt16 | UInt8 | Float64 | Float32 | Bool,
      ) : Bool
        case kind
        when .unknown?
          sbbf.might_contain?(value)
        when .int64?
          case value
          when Int64, Int32, Int16, Int8 then sbbf.might_contain?(value.to_i64)
          when UInt64                    then value <= Int64::MAX.to_u64 ? sbbf.might_contain?(value.to_i64) : false
          when UInt32, UInt16, UInt8     then sbbf.might_contain?(value.to_i64)
          else                                true
          end
        when .int32?
          case value
          when Int32, Int16, Int8 then sbbf.might_contain?(value.to_i32)
          when Int64              then (value >= Int32::MIN && value <= Int32::MAX) ? sbbf.might_contain?(value.to_i32) : false
          when UInt64             then value <= Int32::MAX.to_u64 ? sbbf.might_contain?(value.to_i32) : false
          when UInt32             then value <= Int32::MAX.to_u32 ? sbbf.might_contain?(value.to_i32) : false
          when UInt16, UInt8      then sbbf.might_contain?(value.to_i32)
          else                         true
          end
        when .uint64?
          case value
          when UInt64, UInt32, UInt16, UInt8 then sbbf.might_contain?(value.to_u64)
          when Int64, Int32, Int16, Int8     then value >= 0 ? sbbf.might_contain?(value.to_u64) : false
          else                                    true
          end
        when .uint32?
          case value
          when UInt32, UInt16, UInt8     then sbbf.might_contain?(value.to_u32)
          when UInt64                    then value <= UInt32::MAX.to_u64 ? sbbf.might_contain?(value.to_u32) : false
          when Int64, Int32, Int16, Int8 then (value >= 0 && value.to_i64 <= UInt32::MAX.to_i64) ? sbbf.might_contain?(value.to_u32) : false
          else                                true
          end
        when .float64?
          case value
          when Float64, Float32, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            sbbf.might_contain?(value.to_f64)
          else
            true
          end
        when .float32?
          case value
          when Float64, Float32, Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
            sbbf.might_contain?(value.to_f32)
          else
            true
          end
        when .bool?
          value.is_a?(Bool) ? sbbf.might_contain?(value) : true
        else
          true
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
        if io.is_a?(IO::Memory)
          pos = io.pos
          if pos < 0 || len < 0 || pos + len > io.bytesize
            raise Error.new("Unexpected EOF reading CompanionIndex string")
          end
          s = String.new(io.to_slice[pos, len])
          io.seek(len, IO::Seek::Current)
          return s
        end
        buf = Bytes.new(len)
        io.read_fully(buf)
        String.new(buf)
      end

      private def self.read_flag(io : IO) : Bool
        b = io.read_byte || raise Error.new("Unexpected EOF reading CompanionIndex flag")
        b != 0_u8
      end
    end

    # Pre-compiled predicate evaluator for `CompanionIndex` pruning across many cold files.
    #
    # Compiled ONCE per query so XXH64 SBBF hashes, FTS tokenizers, LIKE wildcard splitting,
    # and trigram hash tables are computed once instead of per-file — reducing per-file
    # `.cidx` probing on point lookups (`WHERE trace_id = '...'`) to a single branchless
    # cache-line SBBF check with zero allocations.
    class CompanionIndexFilter
      private struct TimePred
        getter col : String
        getter op : BinaryOp
        getter val : Int64

        def initialize(@col : String, @op : BinaryOp, @val : Int64)
        end
      end

      private struct EqPred
        getter col : String
        getter lit : ScalarValue
        getter str_val : String?
        getter str_hash : UInt64
        getter has_str_hash : Bool
        getter i64_hash : UInt64
        getter has_i64_hash : Bool
        getter i32_hash : UInt64
        getter has_i32_hash : Bool
        getter i32_out_of_range : Bool
        getter u64_hash : UInt64
        getter has_u64_hash : Bool
        getter u64_out_of_range : Bool
        getter u32_hash : UInt64
        getter has_u32_hash : Bool
        getter u32_out_of_range : Bool
        getter f64_hash : UInt64
        getter has_f64_hash : Bool
        getter f32_hash : UInt64
        getter has_f32_hash : Bool
        getter bool_hash : UInt64
        getter has_bool_hash : Bool
        getter legacy_str : String?
        getter trigram_hashes : Array({UInt64, UInt64})?

        def initialize(
          @col : String,
          @lit : ScalarValue,
          @str_val : String? = nil,
          @str_hash : UInt64 = 0_u64,
          @has_str_hash : Bool = false,
          @i64_hash : UInt64 = 0_u64,
          @has_i64_hash : Bool = false,
          @i32_hash : UInt64 = 0_u64,
          @has_i32_hash : Bool = false,
          @i32_out_of_range : Bool = false,
          @u64_hash : UInt64 = 0_u64,
          @has_u64_hash : Bool = false,
          @u64_out_of_range : Bool = false,
          @u32_hash : UInt64 = 0_u64,
          @has_u32_hash : Bool = false,
          @u32_out_of_range : Bool = false,
          @f64_hash : UInt64 = 0_u64,
          @has_f64_hash : Bool = false,
          @f32_hash : UInt64 = 0_u64,
          @has_f32_hash : Bool = false,
          @bool_hash : UInt64 = 0_u64,
          @has_bool_hash : Bool = false,
          @legacy_str : String? = nil,
          @trigram_hashes : Array({UInt64, UInt64})? = nil,
        )
        end
      end

      private struct TrigramPred
        getter col : String
        getter match_all : Bool
        getter groups : Array(Array({UInt64, UInt64}))

        def initialize(@col : String, @match_all : Bool, @groups : Array(Array({UInt64, UInt64})))
        end
      end

      @time_preds : Array(TimePred)
      @eq_preds : Array(EqPred)
      @trigram_preds : Array(TrigramPred)

      def initialize(
        @time_preds : Array(TimePred),
        @eq_preds : Array(EqPred),
        @trigram_preds : Array(TrigramPred),
      )
      end

      def empty? : Bool
        @time_preds.empty? && @eq_preds.empty? && @trigram_preds.empty?
      end

      def has_bloom_or_trigram_predicates? : Bool
        !@eq_preds.empty? || !@trigram_preds.empty?
      end

      def has_time_predicates? : Bool
        !@time_preds.empty?
      end

      def needs_cidx_for?(entry_has_time_bounds : Bool) : Bool
        return true if has_bloom_or_trigram_predicates?
        return true if !entry_has_time_bounds && has_time_predicates?
        false
      end

      def self.compile(filters : Array(LogicalExpr), time_column : String? = nil) : CompanionIndexFilter
        time_preds = [] of TimePred
        eq_preds = [] of EqPred
        trigram_preds = [] of TrigramPred

        filters.each do |filter|
          each_conjunct(filter) do |conj|
            case conj
            when BinaryExpr
              next unless conj.op.comparison?
              col_name, op, lit = extract_col_op_lit(conj)
              next unless col_name && op && lit
              next if lit.null?

              if time_column.nil? || col_name == time_column
                if val = scalar_to_int64(lit)
                  time_preds << TimePred.new(col_name, op, val)
                end
              end

              if op.eq?
                eq_preds << compile_eq_pred(col_name, lit)
              end
            when LikeExpr
              next if conj.negated?
              col_expr = conj.expr.as?(ColumnExpr)
              lit_expr = conj.pattern.as?(LiteralExpr)
              next unless col_expr && lit_expr
              pat = lit_expr.value.value.as?(String)
              next unless pat
              esc = conj.escape
              next if esc && pat.includes?(esc)
              groups = extract_like_trigram_groups(pat)
              trigram_preds << TrigramPred.new(col_expr.name, true, groups) unless groups.empty?
            when ScalarUdfExpr
              next unless conj.args.size == 2
              col_expr = conj.args[0].as?(ColumnExpr)
              lit_expr = conj.args[1].as?(LiteralExpr)
              next unless col_expr && lit_expr
              query = lit_expr.value.value.as?(String)
              next unless query

              col_name = col_expr.name
              case conj.udf.name.downcase
              when "fts_match"
                tokens = Search::Analyzer.new.tokenize(query)
                groups = [] of Array({UInt64, UInt64})
                tokens.each do |tok|
                  h = TrigramIndex.precompute_hashes(tok)
                  groups << h unless h.empty?
                end
                trigram_preds << TrigramPred.new(col_name, true, groups) unless groups.empty?
              when "fts_match_any"
                tokens = Search::Analyzer.new.tokenize(query)
                unless tokens.empty?
                  # If any token is < 3 bytes it can always match -> conservative skip
                  if tokens.all? { |tok| tok.bytesize >= 3 }
                    groups = tokens.map { |tok| TrigramIndex.precompute_hashes(tok) }
                    trigram_preds << TrigramPred.new(col_name, false, groups) unless groups.empty?
                  end
                end
              when "contains", "str_contains", "strpos"
                h = TrigramIndex.precompute_hashes(query)
                trigram_preds << TrigramPred.new(col_name, true, [h]) unless h.empty?
              when "like", "ilike"
                groups = extract_like_trigram_groups(query)
                trigram_preds << TrigramPred.new(col_name, true, groups) unless groups.empty?
              end
            end
          end
        end

        new(time_preds, eq_preds, trigram_preds)
      end

      def might_match?(cidx : CompanionIndex, check_time : Bool = true) : Bool
        # 1. Time range pruning
        if check_time && !@time_preds.empty?
          if (tc = cidx.time_column) && (min_t = cidx.min_time_ns) && (max_t = cidx.max_time_ns)
            @time_preds.each do |tp|
              next unless tp.col == tc
              return false unless range_might_match?(min_t, max_t, tp.val, tp.op)
            end
          end
        end

        # 2. Equality pruning: SBBF (branchless NEON, pre-computed XXH64) -> legacy BloomFilter -> Trigram
        unless @eq_preds.empty?
          sbbfs = cidx.sbbf_filters
          sbbf_kinds = cidx.sbbf_kinds
          legacy_blooms = cidx.bloom_filters
          trigrams = cidx.trigram_indexes

          @eq_preds.each do |ep|
            if sbbf = sbbfs[ep.col]?
              kind = sbbf_kinds[ep.col]? || CompanionIndex::SbbfValueKind::Unknown
              return false unless sbbf_matches_eq?(sbbf, kind, ep)
            elsif bf = legacy_blooms[ep.col]?
              if ls = ep.legacy_str
                return false unless bf.might_contain?(ls)
              elsif raw_b = ep.lit.value.as?(Bytes)
                return false unless bf.might_contain?(raw_b)
              end
            end

            if hashes = ep.trigram_hashes
              if ti = trigrams[ep.col]?
                return false unless ti.might_contain_hashes?(hashes)
              end
            end
          end
        end

        # 3. Trigram substring / LIKE / FTS pruning
        unless @trigram_preds.empty?
          trigrams = cidx.trigram_indexes
          @trigram_preds.each do |tp|
            ti = trigrams[tp.col]?
            next unless ti
            if tp.match_all
              tp.groups.each do |hashes|
                return false unless ti.might_contain_hashes?(hashes)
              end
            else
              any_match = false
              tp.groups.each do |hashes|
                if ti.might_contain_hashes?(hashes)
                  any_match = true
                  break
                end
              end
              return false unless any_match
            end
          end
        end

        true
      end

      @[AlwaysInline]
      private def sbbf_matches_eq?(
        sbbf : Querious::Bloom::SplitBlockBloomFilter,
        kind : CompanionIndex::SbbfValueKind,
        ep : EqPred,
      ) : Bool
        case kind
        when .bytes?
          ep.has_str_hash ? sbbf.might_contain_hash?(ep.str_hash) : true
        when .int64?
          ep.has_i64_hash ? sbbf.might_contain_hash?(ep.i64_hash) : true
        when .int32?
          return false if ep.i32_out_of_range
          ep.has_i32_hash ? sbbf.might_contain_hash?(ep.i32_hash) : true
        when .uint64?
          return false if ep.u64_out_of_range
          ep.has_u64_hash ? sbbf.might_contain_hash?(ep.u64_hash) : true
        when .uint32?
          return false if ep.u32_out_of_range
          ep.has_u32_hash ? sbbf.might_contain_hash?(ep.u32_hash) : true
        when .float64?
          ep.has_f64_hash ? sbbf.might_contain_hash?(ep.f64_hash) : true
        when .float32?
          ep.has_f32_hash ? sbbf.might_contain_hash?(ep.f32_hash) : true
        when .bool?
          ep.has_bool_hash ? sbbf.might_contain_hash?(ep.bool_hash) : true
        else
          if h = Querious::Bloom::Hasher.hash_scalar(ep.lit)
            sbbf.might_contain_hash?(h)
          else
            true
          end
        end
      end

      private def self.compile_eq_pred(col_name : String, lit : ScalarValue) : EqPred
        raw = lit.value
        case raw
        when String
          sh = Querious::Bloom::Hasher.hash_string(raw)
          th = raw.bytesize >= 3 ? TrigramIndex.precompute_hashes(raw) : nil
          EqPred.new(
            col: col_name,
            lit: lit,
            str_val: raw,
            str_hash: sh,
            has_str_hash: true,
            legacy_str: raw,
            trigram_hashes: th,
          )
        when Bytes
          sh = Querious::Bloom::Hasher.hash_slice(raw)
          EqPred.new(col: col_name, lit: lit, str_hash: sh, has_str_hash: true)
        when Int64
          i32_ok = raw >= Int32::MIN && raw <= Int32::MAX
          u64_ok = raw >= 0_i64
          u32_ok = raw >= 0_i64 && raw <= UInt32::MAX.to_i64
          EqPred.new(
            col: col_name,
            lit: lit,
            i64_hash: Querious::Bloom::Hasher.hash_i64(raw),
            has_i64_hash: true,
            i32_hash: i32_ok ? Querious::Bloom::Hasher.hash_i32(raw.to_i32) : 0_u64,
            has_i32_hash: i32_ok,
            i32_out_of_range: !i32_ok,
            u64_hash: u64_ok ? Querious::Bloom::Hasher.hash_u64(raw.to_u64) : 0_u64,
            has_u64_hash: u64_ok,
            u64_out_of_range: !u64_ok,
            u32_hash: u32_ok ? Querious::Bloom::Hasher.hash_u32(raw.to_u32) : 0_u64,
            has_u32_hash: u32_ok,
            u32_out_of_range: !u32_ok,
            f64_hash: Querious::Bloom::Hasher.hash_f64(raw.to_f64),
            has_f64_hash: true,
            f32_hash: Querious::Bloom::Hasher.hash_f32(raw.to_f32),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when Int32, Int16, Int8
          i64v = raw.to_i64
          i32v = raw.to_i32
          non_neg = i64v >= 0_i64
          EqPred.new(
            col: col_name,
            lit: lit,
            i64_hash: Querious::Bloom::Hasher.hash_i64(i64v),
            has_i64_hash: true,
            i32_hash: Querious::Bloom::Hasher.hash_i32(i32v),
            has_i32_hash: true,
            u64_hash: non_neg ? Querious::Bloom::Hasher.hash_u64(i64v.to_u64) : 0_u64,
            has_u64_hash: non_neg,
            u64_out_of_range: !non_neg,
            u32_hash: non_neg ? Querious::Bloom::Hasher.hash_u32(i32v.to_u32) : 0_u64,
            has_u32_hash: non_neg,
            u32_out_of_range: !non_neg,
            f64_hash: Querious::Bloom::Hasher.hash_f64(i64v.to_f64),
            has_f64_hash: true,
            f32_hash: Querious::Bloom::Hasher.hash_f32(i64v.to_f32),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when UInt64, UInt32, UInt16, UInt8
          u64v = raw.to_u64
          i64_ok = u64v <= Int64::MAX.to_u64
          i32_ok = u64v <= Int32::MAX.to_u64
          u32_ok = u64v <= UInt32::MAX.to_u64
          EqPred.new(
            col: col_name,
            lit: lit,
            i64_hash: i64_ok ? Querious::Bloom::Hasher.hash_i64(u64v.to_i64) : 0_u64,
            has_i64_hash: i64_ok,
            i32_hash: i32_ok ? Querious::Bloom::Hasher.hash_i32(u64v.to_i32) : 0_u64,
            has_i32_hash: i32_ok,
            i32_out_of_range: !i32_ok,
            u64_hash: Querious::Bloom::Hasher.hash_u64(u64v),
            has_u64_hash: true,
            u32_hash: u32_ok ? Querious::Bloom::Hasher.hash_u32(u64v.to_u32) : 0_u64,
            has_u32_hash: u32_ok,
            u32_out_of_range: !u32_ok,
            f64_hash: Querious::Bloom::Hasher.hash_f64(u64v.to_f64),
            has_f64_hash: true,
            f32_hash: Querious::Bloom::Hasher.hash_f32(u64v.to_f32),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when Float64, Float32
          f64v = raw.to_f64
          f32v = raw.to_f32
          EqPred.new(
            col: col_name,
            lit: lit,
            f64_hash: Querious::Bloom::Hasher.hash_f64(f64v),
            has_f64_hash: true,
            f32_hash: Querious::Bloom::Hasher.hash_f32(f32v),
            has_f32_hash: true,
            legacy_str: raw.to_s,
          )
        when Bool
          EqPred.new(
            col: col_name,
            lit: lit,
            bool_hash: Querious::Bloom::Hasher.hash_value(raw),
            has_bool_hash: true,
            legacy_str: raw.to_s,
          )
        else
          EqPred.new(col: col_name, lit: lit, legacy_str: raw.try(&.to_s))
        end
      end

      # Splits SQL LIKE/ILIKE pattern on `%` and `_` without regex overhead and
      # pre-computes trigram hashes for every literal fragment >= 3 bytes.
      private def self.extract_like_trigram_groups(pattern : String) : Array(Array({UInt64, UInt64}))
        groups = [] of Array({UInt64, UInt64})
        bytes = pattern.to_slice
        len = bytes.size
        start = 0
        i = 0
        while i <= len
          if i == len || bytes[i] == '%'.ord || bytes[i] == '_'.ord
            frag_len = i - start
            if frag_len >= 3
              frag = String.new(bytes[start, frag_len])
              h = TrigramIndex.precompute_hashes(frag)
              groups << h unless h.empty?
            end
            start = i + 1
          end
          i += 1
        end
        groups
      end

      private def self.each_conjunct(expr : LogicalExpr, &) : Nil
        unless expr.is_a?(BinaryExpr) && expr.op.and?
          yield expr
          return
        end
        stack = [expr.right, expr.left]
        while cur = stack.pop?
          if cur.is_a?(BinaryExpr) && cur.op.and?
            stack << cur.right
            stack << cur.left
          else
            yield cur
          end
        end
      end

      private def self.extract_col_op_lit(expr : BinaryExpr) : {String?, BinaryOp?, ScalarValue?}
        if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
          {expr.left.as(ColumnExpr).name, expr.op, expr.right.as(LiteralExpr).value}
        elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
          flipped = flip_comparison(expr.op)
          {expr.right.as(ColumnExpr).name, flipped, expr.left.as(LiteralExpr).value}
        else
          {nil, nil, nil}
        end
      end

      private def self.flip_comparison(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      private def self.scalar_to_int64(lit : ScalarValue) : Int64?
        case raw = lit.value
        when Int64  then raw
        when Int32  then raw.to_i64
        when UInt64 then raw <= Int64::MAX.to_u64 ? raw.to_i64 : nil
        when UInt32 then raw.to_i64
        else             nil
        end
      end

      @[AlwaysInline]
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
    end
  end
end
