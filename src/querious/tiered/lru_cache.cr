require "sync"

module Querious
  module Tiered
    # Thread-safe bounded LRU cache backed by an insertion-ordered `Hash(K, V)`.
    #
    # Distinguishes between a cache miss and a cached `nil` value (e.g. negative
    # caching of absent `.cidx`/`.fts` sidecars) via `#fetch_if_present`.
    class LruCache(K, V)
      getter max_entries : Int32

      @mutex = Sync::Mutex.new
      @map : Hash(K, V)
      @hits : Int64 = 0_i64
      @misses : Int64 = 0_i64
      @evictions : Int64 = 0_i64

      def initialize(@max_entries : Int32 = 1024)
        raise ArgumentError.new("max_entries must be >= 0, got #{@max_entries}") if @max_entries < 0
        @map = Hash(K, V).new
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

      def evictions : Int64
        @mutex.synchronize { @evictions }
      end

      # Returns `{true, value}` on hit (promoting `key` to MRU tail when cache
      # approaches capacity) or `{false, nil}` on miss.
      def fetch_if_present(key : K) : {Bool, V?}
        return {false, nil} if @max_entries == 0
        @mutex.synchronize do
          missing = false
          val = @map.fetch(key) do
            missing = true
            nil
          end
          if missing
            @misses += 1_i64
            {false, nil}
          else
            typed_val = val.as(V)
            if @map.size > (@max_entries >> 1)
              @map.delete(key)
              @map[key] = typed_val
            end
            @hits += 1_i64
            {true, typed_val}
          end
        end
      end

      def get?(key : K) : V?
        found, val = fetch_if_present(key)
        found ? val : nil
      end

      def put(key : K, value : V) : V
        return value if @max_entries == 0
        @mutex.synchronize do
          if @map.has_key?(key)
            @map.delete(key)
          else
            while @map.size >= @max_entries
              @map.shift
              @evictions += 1_i64
            end
          end
          @map[key] = value
          value
        end
      end

      def delete(key : K) : Nil
        @mutex.synchronize { @map.delete(key) }
      end

      def clear : Nil
        @mutex.synchronize { @map.clear }
      end
    end
  end
end
