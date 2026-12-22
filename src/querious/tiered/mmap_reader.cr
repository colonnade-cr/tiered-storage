require "sync"
require "querious-engine"

module Querious
  module Tiered
    # Reference-counted read-only `mmap` backing for immutable local cold files
    # (`.vortex` / `.parquet`). Closes the OS file descriptor immediately after
    # mapping so hundreds of cached cold files consume zero open FDs, and unmaps
    # deterministically when the final reader + cache reference is released.
    class MmapRegion
      getter size : Int64

      @ptr : Pointer(UInt8)
      @ref_count : Atomic(Int32)
      @unmapped : Atomic(Bool)

      def self.open(full_path : String) : MmapRegion?
        {% if flag?(:unix) %}
          file = File.open(full_path, "rb")
          begin
            fsize = file.size.to_i64
            return nil if fsize <= 0_i64 || fsize > Int32::MAX.to_i64
            mapped = LibC.mmap(
              Pointer(Void).null,
              fsize.to_u64,
              LibC::PROT_READ,
              LibC::MAP_PRIVATE,
              file.fd,
              0,
            )
            return nil if mapped == LibC::MAP_FAILED
            new(mapped.as(Pointer(UInt8)), fsize)
          ensure
            file.close unless file.closed?
          end
        {% else %}
          nil
        {% end %}
      end

      def initialize(@ptr : Pointer(UInt8), @size : Int64)
        @ref_count = Atomic(Int32).new(1)
        @unmapped = Atomic(Bool).new(false)
      end

      def retain : self
        @ref_count.add(1)
        self
      end

      def release : Nil
        if @ref_count.sub(1) == 1
          unmap!
        end
      end

      def unmapped? : Bool
        @unmapped.get
      end

      def to_slice : Bytes
        Bytes.new(@ptr, @size.to_i32)
      end

      private def unmap! : Nil
        return if @unmapped.swap(true)
        {% if flag?(:unix) %}
          unless @ptr.null? || @size <= 0_i64
            LibC.munmap(@ptr.as(Pointer(Void)), @size.to_u64)
          end
        {% end %}
      end

      def finalize : Nil
        unmap!
      end
    end

    # Zero-copy read-only `IO::Memory` view over a retained `MmapRegion`.
    # Because it subclasses `IO::Memory`, `Vortex::Reader` and `Parquet::Reader`
    # resolve file size in O(1) without syscalls and perform `seek`/`read_fully`
    # directly against OS page-cache memory.
    class MmapSliceIO < IO::Memory
      @region : MmapRegion?
      @released : Atomic(Bool)

      def initialize(region : MmapRegion)
        @region = region
        @released = Atomic(Bool).new(false)
        super(region.to_slice, writable: false)
      end

      def close : Nil
        super
        release_region!
      end

      private def release_region! : Nil
        return if @released.swap(true)
        if r = @region
          @region = nil
          r.release
        end
      end

      def finalize : Nil
        release_region!
      end
    end

    # Bounded thread-safe LRU cache of `MmapRegion` handles for immutable local cold files.
    class MmapFileCache
      getter max_entries : Int32

      @mutex = Sync::Mutex.new
      @map = Hash(String, MmapRegion).new
      @hits : Int64 = 0_i64
      @misses : Int64 = 0_i64

      def initialize(@max_entries : Int32 = 256)
        raise ArgumentError.new("max_entries must be >= 0, got #{@max_entries}") if @max_entries < 0
      end

      def size : Int32
        @mutex.synchronize { @map.size }
      end

      def hits : Int64
        @mutex.synchronize { @hits }
      end

      def misses : Int64
        @mutex.synchronize { @misses }
      end

      def size_of?(logical_path : String) : Int64?
        return nil if @max_entries == 0
        @mutex.synchronize do
          @map[logical_path]?.try(&.size)
        end
      end

      # Returns a retained `MmapRegion` owned by the caller (who MUST call `#release`),
      # or `nil` if the file cannot be mmapped (e.g. empty, >2 GiB, or non-Unix).
      # Raises `File::NotFoundError` if `full_path` does not exist.
      def acquire(logical_path : String, full_path : String) : MmapRegion?
        if @max_entries == 0
          return MmapRegion.open(full_path)
        end

        cached = @mutex.synchronize do
          if region = @map[logical_path]?
            @hits += 1_i64
            if @map.size > (@max_entries >> 1)
              @map.delete(logical_path)
              @map[logical_path] = region
            end
            region.retain
          else
            @misses += 1_i64
            nil
          end
        end
        return cached if cached

        opened = MmapRegion.open(full_path)
        return nil unless opened

        evicted = [] of MmapRegion
        result = @mutex.synchronize do
          if existing = @map[logical_path]?
            # Another fiber mapped the same immutable file concurrently
            evicted << opened
            existing.retain
          else
            while @map.size >= @max_entries
              _, old_region = @map.shift
              evicted << old_region
            end
            @map[logical_path] = opened
            opened.retain
          end
        end
        evicted.each(&.release)
        result
      end

      def evict(logical_path : String) : Nil
        removed = @mutex.synchronize { @map.delete(logical_path) }
        removed.try(&.release)
      end

      def clear : Nil
        removed = @mutex.synchronize do
          vals = @map.values
          @map.clear
          vals
        end
        removed.each(&.release)
      end

      def finalize : Nil
        clear
      end
    end

    # Read-accelerated `IOStore::ObjectStore` adapter wrapping an
    # `IOStore::LocalObjectStore` with a bounded `MmapFileCache` for zero-copy
    # `mmap` cold file scans (`Vortex` / `Parquet`) without open-FD churn.
    class MmapLocalReadStore
      include IOStore::ObjectStore

      getter local : IOStore::LocalObjectStore
      getter cache : MmapFileCache

      def initialize(@local : IOStore::LocalObjectStore, max_entries : Int32 = 256)
        @cache = MmapFileCache.new(max_entries)
      end

      def open_read_io(path : String) : IO
        full = @local.resolve(path)
        region = begin
          @cache.acquire(path, full)
        rescue File::NotFoundError
          raise IOStore::NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
        end

        if r = region
          MmapSliceIO.new(r)
        else
          @local.open_read_io(path)
        end
      end

      def open_read(path : String, &)
        io = open_read_io(path)
        begin
          yield io
        ensure
          io.close
        end
      end

      def head_size(path : String) : Int64
        if sz = @cache.size_of?(path)
          return sz
        end
        @local.head_size(path)
      end

      def get_range(path : String, offset : Int64, length : Int64) : Bytes
        return Bytes.empty if length <= 0_i64
        full = @local.resolve(path)
        region = begin
          @cache.acquire(path, full)
        rescue File::NotFoundError
          raise IOStore::NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
        end

        if r = region
          begin
            slice = r.to_slice
            total = slice.size.to_i64
            start = offset < 0_i64 ? 0_i64 : offset
            return Bytes.empty if start >= total
            actual_len = Math.min(Math.min(length, total - start), Int32::MAX.to_i64).to_i32
            result = Bytes.new(actual_len)
            slice[start.to_i32, actual_len].copy_to(result)
            result
          ensure
            r.release
          end
        else
          @local.get_range(path, offset, length)
        end
      end

      def get(path : String) : Bytes
        @local.get(path)
      end

      def get_if_exists(path : String) : Bytes?
        @local.get_if_exists(path)
      end

      def put(path : String, data : Bytes) : Nil
        @cache.evict(path)
        @local.put(path, data)
      end

      def put_if_absent(path : String, data : Bytes) : Bool
        @local.put_if_absent(path, data)
      end

      def list(prefix : String = "") : Array(String)
        @local.list(prefix)
      end

      def exists?(path : String) : Bool
        @local.exists?(path)
      end

      def delete(path : String) : Nil
        @cache.evict(path)
        @local.delete(path)
      end

      def delete_many(paths : Array(String)) : Int32
        paths.each { |p| @cache.evict(p) }
        @local.delete_many(paths)
      end

      def evict(path : String) : Nil
        @cache.evict(path)
      end

      def evict_all : Nil
        @cache.clear
      end
    end
  end
end
