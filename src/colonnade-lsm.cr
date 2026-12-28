require "lsm"
require "colonnade-engine"

module Colonnade
  # Embedded Log-Structured Merge-Tree (LSM) storage engine (re-exported from
  # `algo-cr/lsm`) together with Colonnade SQL (`LsmTable`, `LsmScanExec`) and
  # durable streaming checkpoint (`LsmStateStore`) adapters.
  #
  # ```
  # require "colonnade-lsm"
  #
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
  # ])
  # table = Colonnade::LSM::LsmTable.open("/tmp/users-lsm", schema, primary_key: "id")
  # table.upsert({1_i64, "alice"})
  #
  # session = Colonnade::Session.new
  # session.register_table("users", table)
  # batches = session.collect(session.sql("SELECT id, name FROM users WHERE id = 1"))
  # batches.each(&.release)
  # table.close
  # ```
  module LSM
    # Base error class for LSM storage operations, delegated to `::Lsm::Error`.
    alias Error = ::Lsm::Error
    # Error raised when checksum or on-disk format corruption is detected, delegated to `::Lsm::CorruptionError`.
    alias CorruptionError = ::Lsm::CorruptionError
    # Per-SSTable Bloom filter delegated to `::Lsm::BloomFilter`.
    alias BloomFilter = ::Lsm::BloomFilter
    # Sharded LRU block cache for SSTable data blocks, delegated to `::Lsm::BlockCache`.
    alias BlockCache = ::Lsm::BlockCache
    # Durable LSM level manifest tracking active SSTables, delegated to `::Lsm::Manifest`.
    alias Manifest = ::Lsm::Manifest
    # Append-only write-ahead log for crash recovery, delegated to `::Lsm::WriteAheadLog`.
    alias WriteAheadLog = ::Lsm::WriteAheadLog
    # Shorthand alias for `WriteAheadLog`, delegated to `::Lsm::Wal`.
    alias Wal = ::Lsm::Wal
    # SSTable block compression codec enum, delegated to `::Lsm::Compression`.
    alias Compression = ::Lsm::Compression
    # Range-deletion marker spanning `[start_key, end_key)`, delegated to `::Lsm::RangeTombstone`.
    alias RangeTombstone = ::Lsm::RangeTombstone
    # Immutable sorted string table namespace, delegated to `::Lsm::SSTable`.
    alias SSTable = ::Lsm::SSTable
    # Shorthand alias for `SSTable`, delegated to `::Lsm::Sstable`.
    alias Sstable = ::Lsm::Sstable
    # Sequential SSTable file builder delegated to `::Lsm::SSTableWriter`.
    alias SSTableWriter = ::Lsm::SSTableWriter
    # Random-access SSTable file reader delegated to `::Lsm::SSTableReader`.
    alias SSTableReader = ::Lsm::SSTableReader
    # Ordered iterator over entries in an SSTable, delegated to `::Lsm::SSTableIterator`.
    alias SSTableIterator = ::Lsm::SSTableIterator
    # Atomic batch of put/delete mutations delegated to `::Lsm::WriteBatch`.
    alias WriteBatch = ::Lsm::WriteBatch
    # In-memory mutable skip-list write buffer delegated to `::Lsm::MemTable`.
    alias MemTable = ::Lsm::MemTable
    # Point-in-time consistent read snapshot delegated to `::Lsm::Snapshot`.
    alias Snapshot = ::Lsm::Snapshot
    # Merging iterator across memtables and SSTable levels, delegated to `::Lsm::Iterator`.
    alias Iterator = ::Lsm::Iterator
    # Embedded Log-Structured Merge-Tree key-value storage engine delegated to `::Lsm::Engine`.
    alias Engine = ::Lsm::Engine

    # Lexicographically compares two unsigned byte slices `a` and `b`, returning `< 0`, `0`, or `> 0`.
    #
    # ```
    # Colonnade::LSM.compare_bytes("a".to_slice, "b".to_slice) # => -1
    # ```
    @[AlwaysInline]
    def self.compare_bytes(a : Bytes, b : Bytes) : Int32
      ::Lsm.compare_bytes(a, b)
    end

    # Computes the exclusive upper bound byte slice for prefix scans matching `prefix`,
    # or returns `nil` if `prefix` consists solely of `0xFF` bytes.
    #
    # ```
    # Colonnade::LSM.prefix_upper_bound("user:".to_slice) # => Bytes[117, 115, 101, 114, 59]
    # ```
    def self.prefix_upper_bound(prefix : Bytes) : Bytes?
      ::Lsm.prefix_upper_bound(prefix)
    end

    # Fsyncs the directory entry metadata at `dir_path` for crash durability.
    def self.fsync_dir(dir_path : String) : Nil
      ::Lsm.fsync_dir(dir_path)
    end
  end
end

require "./colonnade/lsm/lsm_table"
