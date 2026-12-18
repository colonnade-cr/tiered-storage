# querious-tiered-storage

Generalized hot/cold tiered columnar storage engine for Querious—combining an in-memory streaming hot tier (`BatchChain`), durable object-store WAL (`ObjectWal`), and immutable cold Parquet/Vortex files with co-located companion skip indexes. Plays a role similar to Apache DataFusion's tiered lakehouse / InfluxDB IOx / Quickwit split storage engines.

## Features

- **Hot/cold unified `TieredTable`:** Ingests live `RecordBatch`es into an append-only `BatchChain` hot tier and seamlessly flushes write-then-evict segments to cold Parquet or Vortex files on any `ObjectStore` without double-counting rows.
- **Durable WAL & manifest tracking:** `ObjectWal` guarantees crash recovery for hot-tier batches, while `Manifest` snapshots track cold file inventories, time bounds, and multi-tenant isolation.
- **Co-located companion skip indexes:** Automatically writes Bloom filter and trigram `CompanionIndex` sidecars plus `TraceIndex` lookup indexes alongside cold files for high-selectivity point and substring pruning.
- **Smart query routing (`QueryScope`):** Supports `QueryScope::All`, `HotOnly`, and `ColdOnly` scans, metadata LRU caching (`LruCache`), parallel cold-file prefetching, and `TieredSchemaEvolution`.
- **Compaction, rollups & retention:** Built-in `RollupManager` for pre-aggregated downsampling tiers, cold-segment compaction, and time-based retention eviction.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-tiered-storage:
    github: querious-cr/tiered-storage
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and the Rust toolchain (`cargo` / `rustc`) for transitive `querious-parquet` and `querious-vortex` (`pco_shim`) support.

## Quick Example

```crystal
require "querious-tiered-storage"

pool = Querious::Columnar::MemoryPool.new
store = Querious::IOStore::MemoryObjectStore.new
schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
  Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
])

config = Querious::Tiered::TieredConfig.new(
  table_name: "logs",
  cold_root: "logs",
  time_column: "ts",
  bloom_columns: ["service"],
)
table = Querious::Tiered::TieredTable.new(schema, store, config)

batch = Querious::Columnar::RecordBatch.new(schema, [
  Querious::Columnar::Int64Array.from_values([1_700_000_000_000_000_000_i64], pool: pool),
  Querious::Columnar::Utf8ViewArray.from_values(["api"], pool: pool),
] of Querious::Columnar::ColumnArray)
table.append(batch)
table.flush_to_cold(pool)
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
