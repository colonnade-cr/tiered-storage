require "digest/crc32"
require "./query_scope"

module Querious
  module Tiered
    # On-disk wire format for `ObjectWal` segments and watermark files.
    enum WalFormat : UInt8
      # Native Querious framed WAL (`QWAL` magic + CRC32 + ASCII `watermark.txt`).
      Qwal
      # Swift/Rust Sequins wire-compatible WAL (`[u64 LE len][bincode WalEntry][optional CRC32]`
      # in `segment_{8-digit}.wal` + 8-byte raw LE `u64` `watermark`).
      SequinsBincode
    end

    # A single verified write-ahead log entry returned by `ObjectWal#replay`.
    struct WalEntry
      getter seq : UInt64
      getter tag : String
      getter timestamp_ns : Int64
      getter payload : Bytes

      def initialize(
        @seq : UInt64,
        @tag : String,
        @timestamp_ns : Int64,
        @payload : Bytes,
      )
      end
    end

    # Per-node append-only Write-Ahead Log persisted on any `IOStore::ObjectStore`
    # under `{root}/{node_id}/wal/segment_*.wal`.
    #
    # Uses group-commit buffering and **immutable micro-segments** to eliminate
    # O(N^2) full-segment rewrites on object stores: each flush writes a new
    # immutable segment object once and never overwrites it.
    #
    # Supports IEEE CRC32 checksums on ALL formats (native `QWAL` and v2
    # checksummed `SequinsBincode` trailer), remains backward-compatible reading
    # legacy v1 unchecksummed `SequinsBincode` entries, and surfaces corrupt-entry
    # counters instead of silently swallowing errors.
    class ObjectWal
      ENTRY_MAGIC           = 0x5157414C_u32 # "QWAL"
      HEADER_SIZE           =             28 # 4 magic + 8 seq + 8 ts + 4 tag_len + 4 payload_len
      CRC_SIZE              =              4
      BINCODE_FIXED_HEADER  =             25 # 8 seq + 8 ts + 1 tag + 8 proto_len
      SEGMENT_PREFIX        = "segment_"
      SEGMENT_SUFFIX        = ".wal"
      WATERMARK_TEXT_FILE   = "watermark.txt"
      WATERMARK_BINARY_FILE = "watermark"

      DEFAULT_GROUP_COMMIT_BYTES = 64_i64 * 1024 # 64 KiB micro-segment batching

      getter store : IOStore::ObjectStore
      getter node_id : String
      getter root : String
      getter max_segment_bytes : Int64
      getter format : WalFormat
      getter? include_legacy_root_wal : Bool
      getter group_commit_bytes : Int64
      getter group_commit_interval : Time::Span?
      getter? bincode_checksum : Bool

      @mutex = Mutex.new
      @next_seq : UInt64 = 1_u64
      @next_segment_num : UInt64 = 1_u64
      @pending_buf = IO::Memory.new
      @pending_count : Int32 = 0
      @pending_first_seq : UInt64 = 0_u64
      @pending_since : Time::Instant? = nil
      @corrupt_entries_count = Atomic(Int64).new(0_i64)
      @segment_writes_count = Atomic(Int64).new(0_i64)
      @bytes_written_total = Atomic(Int64).new(0_i64)

      def initialize(
        @store : IOStore::ObjectStore,
        @node_id : String = "local",
        @root : String = "",
        @max_segment_bytes : Int64 = 4_i64 * 1024 * 1024,
        @format : WalFormat = WalFormat::Qwal,
        @include_legacy_root_wal : Bool = false,
        @group_commit_bytes : Int64 = DEFAULT_GROUP_COMMIT_BYTES,
        @group_commit_interval : Time::Span? = nil,
        @bincode_checksum : Bool = true,
      )
        raise ArgumentError.new("max_segment_bytes must be > 0") if @max_segment_bytes <= 0_i64
        raise ArgumentError.new("group_commit_bytes must be >= 0") if @group_commit_bytes < 0_i64
        recover_next_seq
      end

      def corrupt_entries_count : Int64
        @corrupt_entries_count.get
      end

      def reset_corrupt_entries_count : Nil
        @corrupt_entries_count.set(0_i64)
      end

      def segment_writes_count : Int64
        @segment_writes_count.get
      end

      def bytes_written_total : Int64
        @bytes_written_total.get
      end

      def pending_entries_count : Int32
        @mutex.synchronize { @pending_count }
      end

      def wal_dir : String
        StorePaths.join(@root, @node_id, "wal")
      end

      def legacy_root_wal_dir : String
        StorePaths.join(@root, "wal")
      end

      def watermark_path : String
        fname = @format.sequins_bincode? ? WATERMARK_BINARY_FILE : WATERMARK_TEXT_FILE
        StorePaths.join(wal_dir, fname)
      end

      def segment_path(seg_id : UInt64) : String
        width = @format.sequins_bincode? ? 8 : 20
        StorePaths.join(wal_dir, "#{SEGMENT_PREFIX}#{seg_id.to_s.rjust(width, '0')}#{SEGMENT_SUFFIX}")
      end

      # Returns all WAL segment object paths in ascending order.
      # Flushes any pending buffered entries first so callers observe all appended records.
      def segment_paths : Array(String)
        @mutex.synchronize do
          flush_pending_unlocked if @pending_count > 0
          list_all_segment_paths_unlocked
        end
      end

      private def list_all_segment_paths_unlocked : Array(String)
        found = list_segments_in(wal_dir)
        if found.empty? && @include_legacy_root_wal
          lroot = legacy_root_wal_dir
          found = list_segments_in(lroot) unless lroot == wal_dir
        end
        found.sort_by! { |p| File.basename(p) }
        found
      end

      private def list_segments_in(dir : String) : Array(String)
        prefix = "#{dir}/"
        found = [] of String
        StorePaths.list_recursive(@store, prefix).each do |p|
          base = File.basename(p)
          if base.starts_with?(SEGMENT_PREFIX) && base.ends_with?(SEGMENT_SUFFIX)
            found << p
          end
        end
        found
      end

      def segment_count : Int32
        segment_paths.size
      end

      # Buffers an entry in memory and flushes an immutable micro-segment once
      # the effective group-commit size (`min(group_commit_bytes, max_segment_bytes)`)
      # or `group_commit_interval` threshold is reached. Never rewrites an already
      # uploaded segment!
      def append(
        tag : String,
        payload : Bytes,
        timestamp_ns : Int64 = Time.utc.to_unix_ns.to_i64,
      ) : UInt64
        @mutex.synchronize do
          seq = buffer_entry_unlocked(tag, payload, timestamp_ns)

          threshold = effective_flush_threshold_bytes
          should_flush = (@pending_buf.size.to_i64 >= threshold)
          if !should_flush && (iv = @group_commit_interval) && (since = @pending_since)
            should_flush = (Time.instant - since) >= iv
          end

          flush_pending_unlocked if should_flush
          seq
        end
      end

      # Group-commits multiple `{tag, payload, timestamp_ns}` entries in a single
      # immutable micro-segment flush.
      def append_batch(entries : Array({String, Bytes, Int64})) : Array(UInt64)
        return [] of UInt64 if entries.empty?
        @mutex.synchronize do
          seqs = Array(UInt64).new(entries.size)
          entries.each do |tag, payload, ts|
            seqs << buffer_entry_unlocked(tag, payload, ts)
            if @pending_buf.size.to_i64 >= @max_segment_bytes
              flush_pending_unlocked
            end
          end
          flush_pending_unlocked if @pending_count > 0
          seqs
        end
      end

      # Explicitly flushes all buffered entries as a single immutable micro-segment.
      # Returns the number of entries flushed.
      def sync : Int32
        @mutex.synchronize { flush_pending_unlocked }
      end

      # Replays all valid entries across all segments in ascending `seq` order
      # with `entry.seq > after_seq`, stopping cleanly on any torn or corrupted tail
      # while incrementing `corrupt_entries_count`.
      def replay(after_seq : UInt64 = 0_u64, &block : WalEntry ->) : Nil
        paths = segment_paths
        paths.each do |path|
          next unless @store.exists?(path)
          bytes = @store.get(path)
          parse_segment(bytes) do |entry|
            yield entry if entry.seq > after_seq
          end
        end
      end

      # Deletes every WAL segment whose maximum valid entry sequence is
      # `<= durable_watermark`. Returns the number of deleted segments.
      def truncate_before(durable_watermark : UInt64) : Int32
        @mutex.synchronize do
          flush_pending_unlocked if @pending_count > 0
          to_delete = [] of String
          list_all_segment_paths_unlocked.each do |path|
            next unless @store.exists?(path)
            bytes = @store.get(path)
            max_seq = 0_u64
            has_entries = false
            parse_segment(bytes) do |entry|
              has_entries = true
              max_seq = entry.seq if entry.seq > max_seq
            end

            if !has_entries || max_seq <= durable_watermark
              to_delete << path
            end
          end

          return 0 if to_delete.empty?
          @store.delete_many(to_delete)
          to_delete.size
        end
      end

      def persist_watermark(watermark : UInt64) : Nil
        @mutex.synchronize do
          flush_pending_unlocked if @pending_count > 0
          if @format.sequins_bincode?
            buf = Bytes.new(8)
            IO::ByteFormat::LittleEndian.encode(watermark, buf)
            @store.put(StorePaths.join(wal_dir, WATERMARK_BINARY_FILE), buf)
          else
            @store.put(StorePaths.join(wal_dir, WATERMARK_TEXT_FILE), watermark.to_s.to_slice)
          end
        end
      end

      def load_watermark : UInt64
        @mutex.synchronize do
          load_watermark_unlocked
        end
      end

      def self.tag_to_bincode_u8(tag : String) : UInt8
        case tag.downcase
        when "traces", "spans", "otlp.traces" then 0_u8
        when "logs", "otlp.logs"              then 1_u8
        when "metrics", "otlp.metrics"        then 2_u8
        when "profiles", "otlp.profiles"      then 3_u8
        else                                       0_u8
        end
      end

      def self.bincode_u8_to_tag(code : UInt8) : String
        case code
        when 0_u8 then "traces"
        when 1_u8 then "logs"
        when 2_u8 then "metrics"
        when 3_u8 then "profiles"
        else           "unknown_#{code}"
        end
      end

      private def effective_flush_threshold_bytes : Int64
        return 0_i64 if @group_commit_bytes == 0_i64
        Math.min(@group_commit_bytes, @max_segment_bytes)
      end

      private def buffer_entry_unlocked(tag : String, payload : Bytes, timestamp_ns : Int64) : UInt64
        seq = @next_seq
        @next_seq += 1_u64

        if @pending_count == 0
          @pending_first_seq = seq
          @pending_since = Time.instant
        end

        if @format.sequins_bincode?
          encode_bincode_entry(@pending_buf, seq, tag, timestamp_ns, payload)
        else
          encode_qwal_entry(@pending_buf, seq, tag, timestamp_ns, payload)
        end

        @pending_count += 1
        seq
      end

      private def flush_pending_unlocked : Int32
        return 0 if @pending_count == 0
        count = @pending_count
        seg_id = if @format.sequins_bincode?
                   num = @next_segment_num
                   @next_segment_num += 1_u64
                   num
                 else
                   @pending_first_seq
                 end
        path = segment_path(seg_id)
        data = @pending_buf.to_slice
        @store.put(path, data)
        @segment_writes_count.add(1_i64)
        @bytes_written_total.add(data.size.to_i64)

        @pending_buf.clear
        @pending_count = 0
        @pending_first_seq = 0_u64
        @pending_since = nil
        count
      end

      private def load_watermark_unlocked : UInt64
        candidates = if @format.sequins_bincode?
                       [
                         StorePaths.join(wal_dir, WATERMARK_BINARY_FILE),
                         StorePaths.join(wal_dir, WATERMARK_TEXT_FILE),
                       ]
                     else
                       [
                         StorePaths.join(wal_dir, WATERMARK_TEXT_FILE),
                         StorePaths.join(wal_dir, WATERMARK_BINARY_FILE),
                       ]
                     end
        if @include_legacy_root_wal
          lroot = legacy_root_wal_dir
          if lroot != wal_dir
            candidates << StorePaths.join(lroot, WATERMARK_BINARY_FILE)
            candidates << StorePaths.join(lroot, WATERMARK_TEXT_FILE)
          end
        end

        best = 0_u64
        candidates.each do |path|
          next unless @store.exists?(path)
          raw = @store.get(path)
          val = decode_watermark_bytes(path, raw)
          best = val if val > best
        end
        best
      end

      private def decode_watermark_bytes(path : String, raw : Bytes) : UInt64
        return 0_u64 if raw.empty?
        if File.basename(path) == WATERMARK_BINARY_FILE && raw.size == 8
          IO::ByteFormat::LittleEndian.decode(UInt64, raw)
        else
          str = String.new(raw).strip
          if parsed = str.to_u64?
            parsed
          elsif raw.size == 8
            IO::ByteFormat::LittleEndian.decode(UInt64, raw)
          else
            0_u64
          end
        end
      end

      private def recover_next_seq : Nil
        max_seq = load_watermark_unlocked
        max_seg_num = 0_u64
        paths = list_all_segment_paths_unlocked

        paths.each do |path|
          base = File.basename(path)
          if File.dirname(path) == wal_dir && base.starts_with?(SEGMENT_PREFIX) && base.ends_with?(SEGMENT_SUFFIX)
            stem = base[SEGMENT_PREFIX.size...(base.size - SEGMENT_SUFFIX.size)]
            if num = stem.to_u64?
              max_seg_num = num if num > max_seg_num
            end
          end
        end

        # Inspect the last segment (fast O(1) startup even with hundreds of segments) to find max_seq
        if last_path = paths.last?
          if @store.exists?(last_path)
            parse_segment(@store.get(last_path)) do |entry|
              max_seq = entry.seq if entry.seq > max_seq
            end
          end
        end

        @next_seq = max_seq + 1_u64
        @next_segment_num = max_seg_num + 1_u64
      end

      private def encode_qwal_entry(
        io : IO::Memory,
        seq : UInt64,
        tag : String,
        timestamp_ns : Int64,
        payload : Bytes,
      ) : Nil
        tag_bytes = tag.to_slice
        frame_len = HEADER_SIZE + tag_bytes.size + payload.size
        frame_io = IO::Memory.new(frame_len)
        frame_io.write_bytes(ENTRY_MAGIC, IO::ByteFormat::LittleEndian)
        frame_io.write_bytes(seq, IO::ByteFormat::LittleEndian)
        frame_io.write_bytes(timestamp_ns, IO::ByteFormat::LittleEndian)
        frame_io.write_bytes(tag_bytes.size.to_u32, IO::ByteFormat::LittleEndian)
        frame_io.write_bytes(payload.size.to_u32, IO::ByteFormat::LittleEndian)
        frame_io.write(tag_bytes) if tag_bytes.size > 0
        frame_io.write(payload) if payload.size > 0

        frame_slice = frame_io.to_slice
        crc = Digest::CRC32.checksum(frame_slice)

        io.write(frame_slice)
        io.write_bytes(crc, IO::ByteFormat::LittleEndian)
      end

      # Encodes Sequins bincode entry:
      # - v2 checksummed (`@bincode_checksum == true`):
      #   `[u64 LE entry_len = 25 + proto_len + 4][u64 seq][u64 ts][u8 tag][u64 proto_len][proto][u32 LE crc32]`
      # - legacy v1 (`@bincode_checksum == false`):
      #   `[u64 LE entry_len = 25 + proto_len][u64 seq][u64 ts][u8 tag][u64 proto_len][proto]`
      private def encode_bincode_entry(
        io : IO::Memory,
        seq : UInt64,
        tag : String,
        timestamp_ns : Int64,
        payload : Bytes,
      ) : Nil
        body_len = BINCODE_FIXED_HEADER + payload.size
        body_io = IO::Memory.new(body_len)
        body_io.write_bytes(seq, IO::ByteFormat::LittleEndian)
        body_io.write_bytes(timestamp_ns.to_u64!, IO::ByteFormat::LittleEndian)
        body_io.write_byte(ObjectWal.tag_to_bincode_u8(tag))
        body_io.write_bytes(payload.size.to_u64, IO::ByteFormat::LittleEndian)
        body_io.write(payload) unless payload.empty?
        body_slice = body_io.to_slice

        if @bincode_checksum
          entry_len = (body_len + CRC_SIZE).to_u64
          crc = Digest::CRC32.checksum(body_slice)
          io.write_bytes(entry_len, IO::ByteFormat::LittleEndian)
          io.write(body_slice)
          io.write_bytes(crc, IO::ByteFormat::LittleEndian)
        else
          io.write_bytes(body_len.to_u64, IO::ByteFormat::LittleEndian)
          io.write(body_slice)
        end
      end

      private def parse_segment(bytes : Bytes, &block : WalEntry ->) : Nil
        return if bytes.empty?
        if bytes.size < 4
          @corrupt_entries_count.add(1_i64)
          return
        end
        first_u32 = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, 4])
        if first_u32 == ENTRY_MAGIC
          parse_qwal_segment(bytes) { |e| yield e }
        else
          parse_bincode_segment(bytes) { |e| yield e }
        end
      end

      private def parse_qwal_segment(bytes : Bytes, &block : WalEntry ->) : Nil
        pos = 0
        total = bytes.size

        while pos < total
          if pos + HEADER_SIZE + CRC_SIZE > total
            @corrupt_entries_count.add(1_i64)
            break
          end

          magic = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos, 4])
          unless magic == ENTRY_MAGIC
            @corrupt_entries_count.add(1_i64)
            break
          end

          seq = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[pos + 4, 8])
          timestamp_ns = IO::ByteFormat::LittleEndian.decode(Int64, bytes[pos + 12, 8])
          tag_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 20, 4]).to_i64
          payload_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 24, 4]).to_i64

          if tag_len < 0 || payload_len < 0
            @corrupt_entries_count.add(1_i64)
            break
          end

          frame_len_i64 = HEADER_SIZE.to_i64 + tag_len + payload_len
          if pos.to_i64 + frame_len_i64 + CRC_SIZE.to_i64 > total.to_i64
            @corrupt_entries_count.add(1_i64)
            break
          end

          frame_len = frame_len_i64.to_i32
          frame_slice = bytes[pos, frame_len]
          stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + frame_len, CRC_SIZE])
          actual_crc = Digest::CRC32.checksum(frame_slice)
          unless stored_crc == actual_crc
            @corrupt_entries_count.add(1_i64)
            break
          end

          tag_start = pos + HEADER_SIZE
          tag = tag_len > 0 ? String.new(bytes[tag_start, tag_len.to_i32]) : ""

          payload_start = tag_start + tag_len.to_i32
          payload_copy = Bytes.new(payload_len.to_i32)
          if payload_len > 0
            bytes[payload_start, payload_len.to_i32].copy_to(payload_copy)
          end

          yield WalEntry.new(seq, tag, timestamp_ns, payload_copy)
          pos += frame_len + CRC_SIZE
        end
      end

      private def parse_bincode_segment(bytes : Bytes, &block : WalEntry ->) : Nil
        pos = 0
        total = bytes.size

        while pos < total
          if pos + 8 > total
            @corrupt_entries_count.add(1_i64)
            break
          end

          entry_len_u64 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[pos, 8])
          if entry_len_u64 < BINCODE_FIXED_HEADER.to_u64 || pos.to_u64 + 8_u64 + entry_len_u64 > total.to_u64
            @corrupt_entries_count.add(1_i64)
            break
          end

          entry_start = pos + 8
          entry_len = entry_len_u64.to_i32

          seq = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[entry_start, 8])
          ts_u64 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[entry_start + 8, 8])
          tag_code = bytes[entry_start + 16]
          proto_len_u64 = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[entry_start + 17, 8])

          body_len_u64 = BINCODE_FIXED_HEADER.to_u64 + proto_len_u64
          if entry_len_u64 == body_len_u64 + CRC_SIZE.to_u64
            # Checksummed v2 SequinsBincode entry: verify IEEE CRC32 trailer
            body_len = body_len_u64.to_i32
            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[entry_start + body_len, CRC_SIZE])
            actual_crc = Digest::CRC32.checksum(bytes[entry_start, body_len])
            unless stored_crc == actual_crc
              @corrupt_entries_count.add(1_i64)
              break
            end
          elsif entry_len_u64 == body_len_u64
            # Legacy v1 unchecksummed SequinsBincode entry (backward-compatible)
          else
            @corrupt_entries_count.add(1_i64)
            break
          end

          proto_len = proto_len_u64.to_i32
          payload_copy = Bytes.new(proto_len)
          if proto_len > 0
            bytes[entry_start + BINCODE_FIXED_HEADER, proto_len].copy_to(payload_copy)
          end

          yield WalEntry.new(seq, ObjectWal.bincode_u8_to_tag(tag_code), ts_u64.to_i64!, payload_copy)
          pos = entry_start + entry_len
        end
      end
    end
  end
end
