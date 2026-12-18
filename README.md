# querious-lsm

Embedded pure-Crystal Log-Structured Merge-Tree (LSM) storage engine for Querious—comparable to Rust's `rocksdb` / `fjall` / `slate-db` embedded engines, tightly integrated with Querious SQL (`LsmTable`) and streaming operator checkpointing (`LsmStateStore`).

## Features

- **Durable Write-Ahead Log (`WriteAheadLog`):** Append-only WAL with CRC32 integrity checks, optional `fsync`, point puts/deletes, range tombstones, and atomic `WriteBatch` commits.
- **Sorted SSTables & Bloom filters:** Multi-level immutable `SSTableWriter` / `SSTableReader` files with binary-search block indexes, optional Zstd block compression, LRU `BlockCache`, and configurable `BloomFilter`s for fast negative point lookups.
- **Leveled compaction & MVCC snapshots:** Background/triggered L0-to-Ln compaction tracked via atomic `Manifest` logs, plus consistent point-in-time `Snapshot`s and range `Iterator`s.
- **SQL & streaming state integration:** Exposes `LsmTable` as a queryable `TableProvider` and `LsmStateStore` as a durable `StateStore` backend for stateful streaming aggregations and joins.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-lsm:
    github: querious-cr/lsm
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (for Zstd SSTable block compression).

## Quick Example

```crystal
require "querious-lsm"

engine = Querious::LSM::Engine.new("/tmp/querious-lsm-demo")
engine.put("user:1".to_slice, "alice".to_slice)
engine.put("user:2".to_slice, "bob".to_slice)

if value = engine.get("user:1".to_slice)
  puts String.new(value) # => "alice"
end
engine.close
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
