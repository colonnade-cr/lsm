# colonnade-lsm

Embedded pure-Crystal Log-Structured Merge-Tree (LSM) storage engine for [Colonnade](https://github.com/colonnade-cr/colonnade)—comparable to Rust's `rocksdb` / `fjall` / `slate-db` embedded engines, tightly integrated with Colonnade SQL (`LsmTable`) and streaming operator checkpointing (`LsmStateStore`).

## Features

- **Durable Write-Ahead Log (`WriteAheadLog`):** Append-only WAL with CRC32 integrity checks, optional `fsync`, point puts/deletes, range tombstones, and atomic `WriteBatch` commits.
- **Sorted SSTables & Bloom filters:** Multi-level immutable `SSTableWriter` / `SSTableReader` files with binary-search block indexes, optional Zstd block compression, LRU `BlockCache`, and configurable `BloomFilter`s for fast negative point lookups.
- **Leveled compaction & MVCC snapshots:** Background/triggered L0-to-Ln compaction tracked via atomic `Manifest` logs, plus consistent point-in-time `Snapshot`s and range `Iterator`s.
- **SQL & streaming state integration:** Exposes `LsmTable` (with order-preserving primary-key encoding and point/range filter pushdown via `LsmScanExec`) as a queryable `TableProvider`, and `LsmStateStore` as a durable `StateStore` backend for stateful streaming aggregations and joins.

## Architecture / Built On

`colonnade-lsm` wraps the standalone [`algo-cr/lsm`](https://github.com/algo-cr/lsm) shard. All core LSM engine types (`Engine`, `MemTable`, `WriteAheadLog`, `SSTableWriter`, `SSTableReader`, `BloomFilter`, `BlockCache`, `Manifest`, `Snapshot`, `Iterator`, `WriteBatch`, etc.) are re-exported as `::Lsm::*` aliases under `Colonnade::LSM`, while `colonnade-lsm` adds the Colonnade SQL & streaming storage adapters:

- `Colonnade::LSM::KeyCodec` and `Colonnade::LSM::RowCodec` — order-preserving primary-key encoding and `Arrow::RowEncoder`-compatible row serialization
- `Colonnade::LSM::LsmTable` & `Colonnade::LSM::LsmScanExec` — durable SQL `TableProvider` with `RecordBatch` ingestion and primary-key equality/range pushdown
- `Colonnade::LSM::LsmStateStore` — disk-backed `Colonnade::StateStore` for streaming operator checkpointing

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-lsm:
    github: colonnade-cr/lsm
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (for Zstd SSTable block compression).

## Quick Example

```crystal
require "colonnade-lsm"

# 1. Direct key-value Engine usage
engine = Colonnade::LSM::Engine.new("/tmp/colonnade-lsm-demo")
engine.put("user:1".to_slice, "alice".to_slice)
engine.put("user:2".to_slice, "bob".to_slice)

if value = engine.get("user:1".to_slice)
  puts String.new(value) # => "alice"
end
engine.close

# 2. SQL-queryable LsmTable
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
])
table = Colonnade::LSM::LsmTable.open("/tmp/colonnade-lsm-table", schema, primary_key: "id")
table.upsert({1_i64, "alice"})
table.upsert({2_i64, "bob"})

session = Colonnade::Session.new
session.register_table("users", table)
batches = session.collect(session.sql("SELECT id, name FROM users WHERE id = 1"))
batches.each(&.release)
table.close
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
