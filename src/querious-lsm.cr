require "lsm"
require "querious-engine"

module Querious
  module LSM
    alias Error = ::Lsm::Error
    alias CorruptionError = ::Lsm::CorruptionError
    alias BloomFilter = ::Lsm::BloomFilter
    alias BlockCache = ::Lsm::BlockCache
    alias Manifest = ::Lsm::Manifest
    alias WriteAheadLog = ::Lsm::WriteAheadLog
    alias Wal = ::Lsm::Wal
    alias Compression = ::Lsm::Compression
    alias RangeTombstone = ::Lsm::RangeTombstone
    alias SSTable = ::Lsm::SSTable
    alias Sstable = ::Lsm::Sstable
    alias SSTableWriter = ::Lsm::SSTableWriter
    alias SSTableReader = ::Lsm::SSTableReader
    alias SSTableIterator = ::Lsm::SSTableIterator
    alias WriteBatch = ::Lsm::WriteBatch
    alias MemTable = ::Lsm::MemTable
    alias Snapshot = ::Lsm::Snapshot
    alias Iterator = ::Lsm::Iterator
    alias Engine = ::Lsm::Engine

    @[AlwaysInline]
    def self.compare_bytes(a : Bytes, b : Bytes) : Int32
      ::Lsm.compare_bytes(a, b)
    end

    def self.prefix_upper_bound(prefix : Bytes) : Bytes?
      ::Lsm.prefix_upper_bound(prefix)
    end

    def self.fsync_dir(dir_path : String) : Nil
      ::Lsm.fsync_dir(dir_path)
    end
  end
end

require "./querious/lsm/lsm_table"
