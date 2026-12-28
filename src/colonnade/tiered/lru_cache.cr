require "lru-cache"

module Colonnade
  module Tiered
    # Thread-safe bounded LRU cache delegated to `::LruCache::Cache`.
    #
    # Distinguishes between a cache miss and a cached `nil` value (e.g. negative
    # caching of absent `.cidx`/`.fts` sidecars) via `#fetch_if_present`.
    #
    # ```
    # cache = Colonnade::Tiered::LruCache(String, String?).new(max_entries: 128)
    # cache.put("part-0001.cidx", nil)
    #
    # found, value = cache.fetch_if_present("part-0001.cidx")
    # found # => true
    # value # => nil
    # ```
    alias LruCache = ::LruCache::Cache
  end
end
