# colonnade-tiered-storage

Generalized hot/cold tiered columnar storage engine for Colonnade—combining an in-memory streaming hot tier (`BatchChain`), durable object-store WAL (`ObjectWal`), and immutable cold Apache Parquet ([`arrow-cr/arrow-parquet`](https://github.com/arrow-cr/arrow-parquet)) or Vortex ([`arrow-cr/arrow-vortex`](https://github.com/arrow-cr/arrow-vortex)) files with co-located companion skip indexes. Plays a role similar to Apache DataFusion's tiered lakehouse / InfluxDB IOx / Quickwit split storage engines.

## Features

- **Hot/cold unified `TieredTable`:** Ingests live `Arrow::RecordBatch`es into an append-only `BatchChain` hot tier and seamlessly flushes write-then-evict segments to cold Parquet (`arrow-parquet`) or Vortex (`arrow-vortex`) files on any `ObjectStore` without double-counting rows.
- **Durable WAL & manifest tracking:** `ObjectWal` guarantees crash recovery for hot-tier batches via immutable micro-segments, while `ManifestStore` / `TableManifest` snapshots track cold file inventories, column statistics, time bounds, point-in-time recovery, and multi-tenant isolation.
- **Co-located companion skip indexes:** Automatically writes Split-Block Bloom Filter (`colonnade-bloom`) and trigram `CompanionIndex` (`.cidx`) sidecars, BM25 full-text segments (`colonnade-search`, `.fts`), and `TraceIndexManager` lookup indexes alongside cold files for high-selectivity point and substring pruning.
- **Smart query routing & caching (`QueryScope`):** Supports `QueryScope::All`, `HotOnly`, and `ColdOnly` scans, bounded thread-safe metadata LRU caching (`LruCache`, backed by [`algo-cr/lru-cache`](https://github.com/algo-cr/lru-cache)), local `mmap` cold reads (`MmapLocalReadStore`), parallel cold-file prefetching, and `TieredSchemaEvolution`.
- **Compaction, rollups & retention:** Built-in `RollupManager` for pre-aggregated downsampling tiers, time-bucketed cold-segment compaction, GDPR row/predicate/tenant deletion, and time-based retention eviction.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-tiered-storage:
    github: colonnade-cr/tiered-storage
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, `libssl-dev`, and the Rust toolchain (`cargo` / `rustc`) for [`arrow-cr/arrow-parquet`](https://github.com/arrow-cr/arrow-parquet) and [`arrow-cr/arrow-vortex`](https://github.com/arrow-cr/arrow-vortex) (`pco_shim`) support.

## Quick Example

```crystal
require "colonnade-tiered-storage"

pool = Arrow::MemoryPool.new
store = ObjectStore::MemoryObjectStore.new
schema = Arrow::Schema.new([
  Arrow::Field.new("ts", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
])

config = Colonnade::Tiered::TieredConfig.new(
  table_name: "logs",
  cold_root: "logs",
  time_column: "ts",
  bloom_columns: ["service"],
)
table = Colonnade::Tiered::TieredTable.new(schema, store, config)

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_700_000_000_000_000_000_i64], pool: pool),
  Arrow::Utf8ViewArray.from_values(["api"], pool: pool),
] of Arrow::ColumnArray)
table.append(batch)
flushed_rows = table.flush_to_cold(pool)
puts "Flushed #{flushed_rows} row(s) to cold storage"
table.release
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT — see [LICENSE](LICENSE).
