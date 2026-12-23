require "lru-cache"

module Querious
  module Tiered
    # Thread-safe bounded LRU cache delegated to `::LruCache::Cache`.
    #
    # Distinguishes between a cache miss and a cached `nil` value (e.g. negative
    # caching of absent `.cidx`/`.fts` sidecars) via `#fetch_if_present`.
    alias LruCache = ::LruCache::Cache
  end
end
