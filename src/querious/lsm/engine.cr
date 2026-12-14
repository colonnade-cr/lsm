require "./bloom_filter"
require "./wal"
require "./sstable"

module Querious
  module LSM
    # Mutable in-memory write buffer holding recent puts and tombstones before
    # flushing to an immutable `SSTable`.
    class MemTable
      ENTRY_OVERHEAD = 32_i64

      getter byte_size : Int64 = 0_i64

      @entries = {} of Bytes => Bytes?

      def size : Int32
        @entries.size
      end

      def empty? : Bool
        @entries.empty?
      end

      def put(key : Bytes, value : Bytes) : Nil
        if @entries.has_key?(key)
          old_val = @entries[key]
          @byte_size -= old_val ? old_val.size.to_i64 : 0_i64
          @entries[key] = value
          @byte_size += value.size.to_i64
        else
          @entries[key] = value
          @byte_size += key.size.to_i64 + value.size.to_i64 + ENTRY_OVERHEAD
        end
      end

      def delete(key : Bytes) : Nil
        if @entries.has_key?(key)
          old_val = @entries[key]
          @byte_size -= old_val ? old_val.size.to_i64 : 0_i64
          @entries[key] = nil
        else
          @entries[key] = nil
          @byte_size += key.size.to_i64 + ENTRY_OVERHEAD
        end
      end

      # Returns `{found, value_or_nil_tombstone}`.
      def get(key : Bytes) : {Bool, Bytes?}
        if @entries.has_key?(key)
          {true, @entries[key]}
        else
          {false, nil}
        end
      end

      # Returns all entries sorted in ascending lexicographical key order,
      # optionally bounded by `[start_key, end_key)` (or inclusive if
      # `end_inclusive` is true).
      def sorted_entries(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Array({Bytes, Bytes?})
        result = Array({Bytes, Bytes?}).new(@entries.size)
        @entries.each do |k, v|
          if sk = start_key
            next if LSM.compare_bytes(k, sk) < 0
          end
          if ek = end_key
            cmp = LSM.compare_bytes(k, ek)
            next if end_inclusive ? cmp > 0 : cmp >= 0
          end
          result << {k, v}
        end
        result.sort! { |a, b| LSM.compare_bytes(a[0], b[0]) }
        result
      end

      def clear : Nil
        @entries.clear
        @byte_size = 0_i64
      end
    end

    # Thread-safe embedded Log-Structured Merge-Tree (LSM) key-value storage
    # engine backed by an append-only CRC32 `WriteAheadLog` and immutable sorted
    # `SSTable` files with sparse block indexes and Bloom filters.
    class Engine
      WAL_FILENAME           = "wal.log"
      DEFAULT_MEMTABLE_LIMIT = 4_i64 * 1024 * 1024

      getter dir : String
      getter memtable_limit : Int64
      getter block_size : Int32
      getter bits_per_key : Int32
      getter? fsync : Bool
      getter? closed : Bool = false

      @mutex = Mutex.new
      @memtable = MemTable.new
      @sstables = [] of SSTableReader # Ordered newest-first (descending SST ID)
      @next_sst_id : UInt64 = 1_u64
      @wal : WriteAheadLog

      def initialize(
        @dir : String,
        @memtable_limit : Int64 = DEFAULT_MEMTABLE_LIMIT,
        @block_size : Int32 = SSTable::DEFAULT_BLOCK_SIZE,
        @bits_per_key : Int32 = BloomFilter::DEFAULT_BITS_PER_KEY,
        @fsync : Bool = false,
      )
        raise ArgumentError.new("memtable_limit must be >= 1, got #{@memtable_limit}") if @memtable_limit < 1
        Dir.mkdir_p(@dir)

        # Clean up any leftover temporary files from an aborted flush/compaction
        # and discover existing durable SSTables sorted newest-first.
        sst_entries = [] of {UInt64, String}
        Dir.each_child(@dir) do |child|
          full_path = File.join(@dir, child)
          if child.ends_with?(".sst.tmp")
            File.delete?(full_path)
          elsif child.ends_with?(".sst")
            stem = child.rchop(".sst")
            if id = stem.to_u64?
              sst_entries << {id, full_path}
            end
          end
        end

        # Sort descending by SST ID so index 0 is always the newest SSTable
        sst_entries.sort! { |a, b| b[0] <=> a[0] }
        if first = sst_entries.first?
          @next_sst_id = first[0] + 1_u64
        end

        wal = begin
          sst_entries.each do |_, path|
            @sstables << SSTableReader.open(path)
          end

          # Replay existing WAL (gracefully stopping at & repairing any torn tail)
          wal_path = File.join(@dir, WAL_FILENAME)
          WriteAheadLog.replay(wal_path, repair: true) do |entry|
            case entry.op
            when .put?
              @memtable.put(entry.key, entry.value)
            when .delete?
              @memtable.delete(entry.key)
            end
          end

          WriteAheadLog.new(wal_path, fsync: @fsync)
        rescue ex
          @sstables.each(&.close)
          @sstables.clear
          raise ex
        end
        @wal = wal
      end

      # Inserts or overwrites `key` with `value`, durably logging to WAL first.
      # Automatically flushes the MemTable to an SSTable when `memtable_limit` is reached.
      def put(key : Bytes, value : Bytes) : Nil
        key_copy = copy_bytes(key)
        val_copy = copy_bytes(value)

        @mutex.synchronize do
          ensure_open!
          @wal.append_put(key_copy, val_copy)
          @memtable.put(key_copy, val_copy)
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Writes a tombstone for `key`, durably logging to WAL first.
      def delete(key : Bytes) : Nil
        key_copy = copy_bytes(key)

        @mutex.synchronize do
          ensure_open!
          @wal.append_delete(key_copy)
          @memtable.delete(key_copy)
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Retrieves the latest live value for `key`, or `nil` if absent/deleted.
      def get(key : Bytes) : Bytes?
        @mutex.synchronize do
          ensure_open!

          found, val = @memtable.get(key)
          return val ? copy_bytes(val) : nil if found

          @sstables.each do |sst|
            sst_found, sst_val = sst.get(key)
            return sst_val if sst_found
          end

          nil
        end
      end

      # Range scan over `[start_key, end_key)` (or inclusive if `end_inclusive`
      # is true), performing a multi-way merge across the MemTable and all
      # SSTables in newest-first priority order, dropping tombstones and
      # shadowed older versions.
      def scan(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Array({Bytes, Bytes})
        @mutex.synchronize do
          ensure_open!

          sources = Array(Array({Bytes, Bytes?})).new(@sstables.size + 1)
          mem_entries = @memtable.sorted_entries(start_key, end_key, end_inclusive)
          sources << mem_entries unless mem_entries.empty?

          @sstables.each do |sst|
            sst_entries = sst.scan(start_key, end_key, end_inclusive)
            sources << sst_entries unless sst_entries.empty?
          end

          merge_live_entries(sources)
        end
      end

      # Flushes the active MemTable (if non-empty) to a new immutable SSTable
      # and truncates the WAL cleanly.
      def flush : Nil
        @mutex.synchronize do
          ensure_open!
          flush_locked
        end
      end

      # Compacts the MemTable (if non-empty) and all SSTables into a single
      # bottom-level SSTable, dropping all tombstones and shadowed older keys
      # and deleting obsolete `.sst` files.
      def compact : Nil
        @mutex.synchronize do
          ensure_open!
          flush_locked unless @memtable.empty?
          return if @sstables.empty?

          sources = Array(Array({Bytes, Bytes?})).new(@sstables.size)
          @sstables.each do |sst|
            entries = sst.scan
            sources << entries unless entries.empty?
          end

          merged = merge_live_entries(sources)
          old_sstables = @sstables

          if merged.empty?
            @sstables = [] of SSTableReader
          else
            new_path = next_sst_path
            writer = SSTableWriter.new(
              new_path,
              expected_keys: merged.size,
              block_size: @block_size,
              bits_per_key: @bits_per_key,
              fsync: @fsync,
            )
            begin
              merged.each { |k, v| writer.add(k, v) }
              writer.finish
            rescue ex
              writer.abort
              raise ex
            end

            new_reader = SSTableReader.open(new_path)
            @sstables = [new_reader] of SSTableReader
          end

          old_sstables.each do |old_sst|
            old_sst.close
            File.delete?(old_sst.path)
          end
        end
      end

      # Returns the number of live on-disk SSTable files currently open.
      def sstable_count : Int32
        @mutex.synchronize { @sstables.size }
      end

      # Returns the current approximate MemTable size in bytes.
      def memtable_bytes : Int64
        @mutex.synchronize { @memtable.byte_size }
      end

      # Returns the number of entries (puts + tombstones) in the active MemTable.
      def memtable_size : Int32
        @mutex.synchronize { @memtable.size }
      end

      # Flushes the active MemTable cleanly and closes the WAL and all SSTables.
      # Idempotent.
      def close : Nil
        @mutex.synchronize do
          return if @closed
          begin
            flush_locked unless @memtable.empty?
          ensure
            @wal.close
            @sstables.each(&.close)
            @sstables.clear
            @closed = true
          end
        end
      end

      private def ensure_open! : Nil
        raise IO::Error.new("LSM::Engine is closed") if @closed
      end

      private def next_sst_path : String
        id = @next_sst_id
        @next_sst_id += 1_u64
        File.join(@dir, sprintf("%016d.sst", id))
      end

      private def flush_locked : Nil
        return if @memtable.empty?

        sorted = @memtable.sorted_entries
        sst_path = next_sst_path
        writer = SSTableWriter.new(
          sst_path,
          expected_keys: sorted.size,
          block_size: @block_size,
          bits_per_key: @bits_per_key,
          fsync: @fsync,
        )
        begin
          sorted.each { |k, v| writer.add(k, v) }
          writer.finish
        rescue ex
          writer.abort
          raise ex
        end

        reader = SSTableReader.open(sst_path)
        @sstables.unshift(reader)

        # Durable SSTable is now on disk; safely clear MemTable and rotate WAL.
        @wal.truncate
        @memtable.clear
      end

      # Multi-way merge over sorted entry arrays ordered newest-first (`sources[0]`
      # has highest precedence). Drops tombstones and older shadowed versions.
      private def merge_live_entries(sources : Array(Array({Bytes, Bytes?}))) : Array({Bytes, Bytes})
        return [] of {Bytes, Bytes} if sources.empty?

        cursors = Array(Int32).new(sources.size, 0)
        result = [] of {Bytes, Bytes}

        loop do
          best_src = -1
          best_key : Bytes? = nil

          sources.each_with_index do |src, idx|
            pos = cursors[idx]
            next if pos >= src.size

            cand_key = src[pos][0]
            if bk = best_key
              cmp = LSM.compare_bytes(cand_key, bk)
              if cmp < 0
                best_key = cand_key
                best_src = idx
              end
              # When cmp == 0, keep the earlier (newer) source index as winner.
            else
              best_key = cand_key
              best_src = idx
            end
          end

          break if best_src < 0

          winning_key = best_key.not_nil!
          winning_val = sources[best_src][cursors[best_src]][1]

          # Advance every source currently positioned at `winning_key`
          sources.each_with_index do |src, idx|
            pos = cursors[idx]
            if pos < src.size && LSM.compare_bytes(src[pos][0], winning_key) == 0
              cursors[idx] = pos + 1
            end
          end

          if val = winning_val
            result << {copy_bytes(winning_key), copy_bytes(val)}
          end
        end

        result
      end

      @[AlwaysInline]
      private def copy_bytes(src : Bytes) : Bytes
        return Bytes.empty if src.empty?
        dst = Bytes.new(src.size)
        src.copy_to(dst)
        dst
      end
    end
  end
end
