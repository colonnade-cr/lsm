require "./bloom_filter"
require "./wal"
require "./sstable"

module Querious
  module LSM
    # Mutable in-memory write buffer holding recent puts and tombstones before
    # flushing to an immutable `SSTable`.
    #
    # Uses a bump-allocated slab arena (reused across flushes) and a fast
    # power-of-2 open-addressing index table with min/max key bounds tracking
    # for zero-allocation puts and O(1) out-of-range lookup rejection.
    class MemTable
      ENTRY_OVERHEAD = 32_i64
      SLAB_SIZE      = 262_144 # 256 KB reusable byte slabs

      getter byte_size : Int64 = 0_i64

      @keys : Array(Bytes)
      @vals : Array(Bytes?)
      @hashes : Array(UInt64)
      @buckets : Array(Int32)
      @mask : Int32
      @slabs : Array(Bytes)
      @slab_idx : Int32 = 0
      @slab_pos : Int32 = 0
      @min_key : Bytes? = nil
      @max_key : Bytes? = nil
      @is_sorted : Bool = true

      def initialize(initial_buckets : Int32 = 1024)
        cap = 16
        while cap < initial_buckets
          cap <<= 1
        end
        @keys = Array(Bytes).new(256)
        @vals = Array(Bytes?).new(256)
        @hashes = Array(UInt64).new(256)
        @buckets = Array(Int32).new(cap, 0)
        @mask = cap - 1
        @slabs = [Bytes.new(SLAB_SIZE)]
      end

      def size : Int32
        @keys.size
      end

      def empty? : Bool
        @keys.empty?
      end

      def put(key : Bytes, value : Bytes) : Nil
        h = fast_hash(key)
        slot, existing = find_slot(key, h)
        if existing >= 0
          old_val = @vals.to_unsafe[existing]
          old_size = old_val ? old_val.size : 0
          @byte_size -= old_size.to_i64
          new_val = if old_val && value.size <= old_val.size
                      if value.empty?
                        Bytes.empty
                      else
                        value.copy_to(old_val)
                        old_val[0, value.size]
                      end
                    else
                      arena_copy(value)
                    end
          @vals.to_unsafe[existing] = new_val
          @byte_size += value.size.to_i64
        else
          key_copy = arena_copy(key)
          val_copy = arena_copy(value)
          insert_new(slot, h, key_copy, val_copy)
          @byte_size += key.size.to_i64 + value.size.to_i64 + ENTRY_OVERHEAD
        end
      end

      def delete(key : Bytes) : Nil
        h = fast_hash(key)
        slot, existing = find_slot(key, h)
        if existing >= 0
          old_val = @vals.to_unsafe[existing]
          @byte_size -= old_val ? old_val.size.to_i64 : 0_i64
          @vals.to_unsafe[existing] = nil
        else
          key_copy = arena_copy(key)
          insert_new(slot, h, key_copy, nil)
          @byte_size += key.size.to_i64 + ENTRY_OVERHEAD
        end
      end

      # Returns `{found, value_or_nil_tombstone}`.
      def get(key : Bytes) : {Bool, Bytes?}
        return {false, nil} if @keys.empty?
        if mk = @min_key
          return {false, nil} if LSM.compare_bytes(key, mk) < 0
        end
        if xk = @max_key
          return {false, nil} if LSM.compare_bytes(key, xk) > 0
        end

        h = fast_hash(key)
        _, idx = find_slot(key, h)
        if idx >= 0
          {true, @vals.to_unsafe[idx]}
        else
          {false, nil}
        end
      end

      # Yields all entries in strictly ascending key order (zero copy & O(N) fast
      # path when keys were inserted monotonically).
      protected def each_sorted_entry(& : Bytes, Bytes? ->) : Nil
        n = @keys.size
        return if n == 0

        if @is_sorted
          kptr = @keys.to_unsafe
          vptr = @vals.to_unsafe
          i = 0
          while i < n
            yield kptr[i], vptr[i]
            i += 1
          end
        else
          order = Array(Int32).new(n) { |i| i }
          kptr = @keys.to_unsafe
          vptr = @vals.to_unsafe
          order.sort! { |a, b| LSM.compare_bytes(kptr[a], kptr[b]) }
          optr = order.to_unsafe
          i = 0
          while i < n
            idx = optr[i]
            yield kptr[idx], vptr[idx]
            i += 1
          end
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
        n = @keys.size
        return [] of {Bytes, Bytes?} if n == 0

        if sk = start_key
          if xk = @max_key
            return [] of {Bytes, Bytes?} if LSM.compare_bytes(sk, xk) > 0
          end
        end
        if ek = end_key
          if mk = @min_key
            cmp = LSM.compare_bytes(mk, ek)
            return [] of {Bytes, Bytes?} if end_inclusive ? cmp > 0 : cmp >= 0
          end
        end

        kptr = @keys.to_unsafe
        vptr = @vals.to_unsafe

        if @is_sorted
          start_idx = 0
          if sk = start_key
            lo = 0
            hi = n
            while lo < hi
              mid = lo + ((hi - lo) >> 1)
              if LSM.compare_bytes(kptr[mid], sk) < 0
                lo = mid + 1
              else
                hi = mid
              end
            end
            start_idx = lo
          end

          result = [] of {Bytes, Bytes?}
          i = start_idx
          while i < n
            k = kptr[i]
            if ek = end_key
              cmp = LSM.compare_bytes(k, ek)
              break if end_inclusive ? cmp > 0 : cmp >= 0
            end
            result << {k, vptr[i]}
            i += 1
          end
          return result
        end

        result = Array({Bytes, Bytes?}).new(n)
        i = 0
        while i < n
          k = kptr[i]
          i += 1
          if sk = start_key
            next if LSM.compare_bytes(k, sk) < 0
          end
          if ek = end_key
            cmp = LSM.compare_bytes(k, ek)
            next if end_inclusive ? cmp > 0 : cmp >= 0
          end
          result << {k, vptr[i - 1]}
        end
        result.sort! { |a, b| LSM.compare_bytes(a[0], b[0]) }
        result
      end

      def clear : Nil
        @keys.clear
        @vals.clear
        @hashes.clear
        @buckets.to_unsafe.clear(@buckets.size)
        @slab_idx = 0
        @slab_pos = 0
        @min_key = nil
        @max_key = nil
        @is_sorted = true
        @byte_size = 0_i64
      end

      @[AlwaysInline]
      private def insert_new(slot : Int32, h : UInt64, key_copy : Bytes, val_copy : Bytes?) : Nil
        if @keys.empty?
          @min_key = key_copy
          @max_key = key_copy
          @is_sorted = true
        else
          if @is_sorted && LSM.compare_bytes(key_copy, @keys.to_unsafe[@keys.size - 1]) <= 0
            @is_sorted = false
          end
          if (mk = @min_key) && LSM.compare_bytes(key_copy, mk) < 0
            @min_key = key_copy
          end
          if (xk = @max_key) && LSM.compare_bytes(key_copy, xk) > 0
            @max_key = key_copy
          end
        end

        new_idx = @keys.size
        @keys << key_copy
        @vals << val_copy
        @hashes << h
        @buckets.to_unsafe[slot] = new_idx + 1

        if @keys.size * 10 >= @buckets.size * 6
          rehash(@buckets.size << 1)
        end
      end

      @[AlwaysInline]
      private def find_slot(key : Bytes, h : UInt64) : {Int32, Int32}
        bptr = @buckets.to_unsafe
        hptr = @hashes.to_unsafe
        kptr = @keys.to_unsafe
        mask = @mask
        klen = key.size
        kbytes = key.to_unsafe
        slot = (h & mask.to_u64).to_i32

        loop do
          entry = bptr[slot]
          return {slot, -1} if entry == 0
          idx = entry - 1
          if hptr[idx] == h
            ek = kptr[idx]
            if ek.size == klen && (klen == 0 || ek.to_unsafe.memcmp(kbytes, klen) == 0)
              return {slot, idx}
            end
          end
          slot = (slot + 1) & mask
        end
      end

      private def rehash(new_cap : Int32) : Nil
        new_buckets = Array(Int32).new(new_cap, 0)
        bptr = new_buckets.to_unsafe
        hptr = @hashes.to_unsafe
        mask = new_cap - 1
        n = @keys.size
        i = 0
        while i < n
          slot = (hptr[i] & mask.to_u64).to_i32
          while bptr[slot] != 0
            slot = (slot + 1) & mask
          end
          bptr[slot] = i + 1
          i += 1
        end
        @buckets = new_buckets
        @mask = mask
      end

      @[AlwaysInline]
      private def arena_copy(src : Bytes) : Bytes
        len = src.size
        return Bytes.empty if len == 0

        if len > SLAB_SIZE
          dst = Bytes.new(len)
          src.copy_to(dst)
          return dst
        end

        slab = @slabs.to_unsafe[@slab_idx]
        if @slab_pos + len > slab.size
          @slab_idx += 1
          if @slab_idx >= @slabs.size
            @slabs << Bytes.new(SLAB_SIZE)
          end
          slab = @slabs.to_unsafe[@slab_idx]
          @slab_pos = 0
        end

        ptr = slab.to_unsafe + @slab_pos
        ptr.copy_from(src.to_unsafe, len)
        @slab_pos += len
        Slice.new(ptr, len)
      end

      @[AlwaysInline]
      private def fast_hash(key : Bytes) : UInt64
        ptr = key.to_unsafe
        len = key.size
        h = 0x9e3779b97f4a7c15_u64 ^ len.to_u64
        i = 0
        while i + 8 <= len
          w = (ptr + i).as(Pointer(UInt64)).value
          h = (h ^ w) &* 0xbf58476d1ce4e5b9_u64
          h ^= h >> 31
          i += 8
        end
        while i < len
          h = (h ^ ptr[i].to_u64) &* 0x100000001b3_u64
          i += 1
        end
        h ^= h >> 33
        h &*= 0xff51afd7ed558ccd_u64
        h ^= h >> 33
        h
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
        @mutex.synchronize do
          ensure_open!
          @wal.append_unlocked(WriteAheadLog::Op::Put, key, value)
          @memtable.put(key, value)
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Writes a tombstone for `key`, durably logging to WAL first.
      def delete(key : Bytes) : Nil
        @mutex.synchronize do
          ensure_open!
          @wal.append_unlocked(WriteAheadLog::Op::Delete, key, Bytes.empty)
          @memtable.delete(key)
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Retrieves the latest live value for `key`, or `nil` if absent/deleted.
      def get(key : Bytes) : Bytes?
        @mutex.synchronize do
          ensure_open!

          found, val = @memtable.get(key)
          return val ? copy_bytes(val) : nil if found

          hashed = false
          h1 = 0_u64
          h2 = 0_u64

          sst_ptr = @sstables.to_unsafe
          sst_cnt = @sstables.size
          i = 0
          while i < sst_cnt
            sst = sst_ptr[i]
            i += 1
            next unless sst.key_in_range?(key)
            unless hashed
              h1, h2 = BloomFilter.double_hash(key)
              hashed = true
            end
            sst_found, sst_val = sst.get_with_hashes(key, h1, h2)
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
            sst_entries = sst.scan_views(start_key, end_key, end_inclusive)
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
            entries = sst.scan_views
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

        sst_path = next_sst_path
        writer = SSTableWriter.new(
          sst_path,
          expected_keys: @memtable.size,
          block_size: @block_size,
          bits_per_key: @bits_per_key,
          fsync: @fsync,
        )
        begin
          @memtable.each_sorted_entry { |k, v| writer.add(k, v) }
          writer.finish
        rescue ex
          writer.abort
          raise ex
        end

        reader = SSTableReader.open(sst_path)
        @sstables.unshift(reader)

        # Durable SSTable is now on disk; safely clear MemTable and rotate WAL.
        @wal.truncate_unlocked
        @memtable.clear
      end

      # Multi-way merge over sorted entry arrays ordered newest-first (`sources[0]`
      # has highest precedence). Drops tombstones and older shadowed versions.
      private def merge_live_entries(sources : Array(Array({Bytes, Bytes?}))) : Array({Bytes, Bytes})
        return [] of {Bytes, Bytes} if sources.empty?

        # Fast path when a single source covers the range.
        if sources.size == 1
          src = sources[0]
          result = Array({Bytes, Bytes}).new(src.size)
          sptr = src.to_unsafe
          slen = src.size
          i = 0
          while i < slen
            k, v = sptr[i]
            if val = v
              result << {copy_bytes(k), copy_bytes(val)}
            end
            i += 1
          end
          return result
        end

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
