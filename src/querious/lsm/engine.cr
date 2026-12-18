require "./bloom_filter"
require "./block_cache"
require "./manifest"
require "./wal"
require "./sstable"

module Querious
  module LSM
    # Atomic batch of `put`, `delete`, and `delete_range` mutations committed as
    # a single CRC32-checksummed WAL record and applied atomically to `Engine`.
    class WriteBatch
      enum OpKind : UInt8
        Put         = 1
        Delete      = 2
        DeleteRange = 3
      end

      struct Op
        getter kind : OpKind
        getter key : Bytes
        getter value : Bytes

        def initialize(@kind : OpKind, @key : Bytes, @value : Bytes = Bytes.empty)
        end
      end

      getter ops = [] of Op

      def initialize
      end

      def put(key : Bytes, value : Bytes) : self
        @ops << Op.new(OpKind::Put, copy_bytes(key), copy_bytes(value))
        self
      end

      def delete(key : Bytes) : self
        @ops << Op.new(OpKind::Delete, copy_bytes(key), Bytes.empty)
        self
      end

      def delete_range(start_key : Bytes, end_key : Bytes) : self
        return self if LSM.compare_bytes(start_key, end_key) >= 0
        @ops << Op.new(OpKind::DeleteRange, copy_bytes(start_key), copy_bytes(end_key))
        self
      end

      def size : Int32
        @ops.size
      end

      def empty? : Bool
        @ops.empty?
      end

      def clear : Nil
        @ops.clear
      end

      # Encodes all batch operations into a compact binary payload for WAL storage.
      def encode : Bytes
        io = IO::Memory.new(@ops.size * 32 + 4)
        io.write_bytes(@ops.size.to_u32, IO::ByteFormat::LittleEndian)
        @ops.each do |op|
          io.write_byte(op.kind.value)
          io.write_bytes(op.key.size.to_u32, IO::ByteFormat::LittleEndian)
          io.write_bytes(op.value.size.to_u32, IO::ByteFormat::LittleEndian)
          io.write(op.key) unless op.key.empty?
          io.write(op.value) unless op.value.empty?
        end
        io.to_slice
      end

      def self.decode(payload : Bytes) : Array(Op)
        raise IO::Error.new("Truncated WriteBatch payload") if payload.size < 4
        count = IO::ByteFormat::LittleEndian.decode(UInt32, payload[0, 4]).to_i32
        offset = 4
        result = Array(Op).new(count)
        count.times do
          raise IO::Error.new("Truncated WriteBatch op header") if offset + 9 > payload.size
          kind = OpKind.from_value?(payload[offset]) || raise IO::Error.new("Invalid WriteBatch op kind #{payload[offset]}")
          klen = IO::ByteFormat::LittleEndian.decode(UInt32, payload[offset + 1, 4]).to_i32
          vlen = IO::ByteFormat::LittleEndian.decode(UInt32, payload[offset + 5, 4]).to_i32
          offset += 9
          if klen < 0 || vlen < 0 || offset.to_i64 + klen.to_i64 + vlen.to_i64 > payload.size.to_i64
            raise IO::Error.new("Truncated WriteBatch op payload")
          end
          key = Bytes.new(klen)
          payload[offset, klen].copy_to(key) if klen > 0
          offset += klen
          val = Bytes.new(vlen)
          payload[offset, vlen].copy_to(val) if vlen > 0
          offset += vlen
          result << Op.new(kind, key, val)
        end
        result
      end

      private def copy_bytes(src : Bytes) : Bytes
        return Bytes.empty if src.empty?
        dst = Bytes.new(src.size)
        src.copy_to(dst)
        dst
      end
    end

    # Mutable in-memory write buffer holding recent puts, point tombstones,
    # MVCC version chains (when snapshots are active), and range tombstones
    # before flushing to an immutable `SSTable`.
    class MemTable
      ENTRY_OVERHEAD = 32_i64
      SLAB_SIZE      = 262_144 # 256 KB reusable byte slabs

      getter byte_size : Int64 = 0_i64
      getter range_tombstones = [] of RangeTombstone

      @keys : Array(Bytes)
      @vals : Array(Bytes?)
      @seqs : Array(UInt64)
      @next_older : Array(Int32)
      @hashes : Array(UInt64)
      @buckets : Array(Int32) # 1-based index of newest version for each unique key
      @mask : Int32
      @unique_keys : Int32 = 0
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
        @seqs = Array(UInt64).new(256)
        @next_older = Array(Int32).new(256)
        @hashes = Array(UInt64).new(256)
        @buckets = Array(Int32).new(cap, 0)
        @mask = cap - 1
        @slabs = [Bytes.new(SLAB_SIZE)]
      end

      def size : Int32
        @keys.size
      end

      def empty? : Bool
        @keys.empty? && @range_tombstones.empty?
      end

      def put(key : Bytes, value : Bytes, seq : UInt64 = 0_u64, keep_history : Bool = false) : Nil
        h = fast_hash(key)
        slot, existing = find_slot(key, h)
        if existing >= 0
          if keep_history && seq > 0_u64 && seq > @seqs.to_unsafe[existing]
            key_ref = @keys.to_unsafe[existing]
            val_copy = arena_copy(value)
            new_idx = @keys.size
            @keys << key_ref
            @vals << val_copy
            @seqs << seq
            @next_older << existing
            @hashes << h
            @buckets.to_unsafe[slot] = new_idx + 1
            @is_sorted = false
            @byte_size += value.size.to_i64 + ENTRY_OVERHEAD
          else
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
            @seqs.to_unsafe[existing] = seq
            @byte_size += value.size.to_i64
          end
        else
          key_copy = arena_copy(key)
          val_copy = arena_copy(value)
          insert_new(slot, h, key_copy, val_copy, seq)
          @byte_size += key.size.to_i64 + value.size.to_i64 + ENTRY_OVERHEAD
        end
      end

      def delete(key : Bytes, seq : UInt64 = 0_u64, keep_history : Bool = false) : Nil
        h = fast_hash(key)
        slot, existing = find_slot(key, h)
        if existing >= 0
          if keep_history && seq > 0_u64 && seq > @seqs.to_unsafe[existing]
            key_ref = @keys.to_unsafe[existing]
            new_idx = @keys.size
            @keys << key_ref
            @vals << nil
            @seqs << seq
            @next_older << existing
            @hashes << h
            @buckets.to_unsafe[slot] = new_idx + 1
            @is_sorted = false
            @byte_size += ENTRY_OVERHEAD
          else
            old_val = @vals.to_unsafe[existing]
            @byte_size -= old_val ? old_val.size.to_i64 : 0_i64
            @vals.to_unsafe[existing] = nil
            @seqs.to_unsafe[existing] = seq
          end
        else
          key_copy = arena_copy(key)
          insert_new(slot, h, key_copy, nil, seq)
          @byte_size += key.size.to_i64 + ENTRY_OVERHEAD
        end
      end

      def delete_range(start_key : Bytes, end_key : Bytes, seq : UInt64) : Nil
        return if LSM.compare_bytes(start_key, end_key) >= 0
        sk = arena_copy(start_key)
        ek = arena_copy(end_key)
        @range_tombstones << RangeTombstone.new(sk, ek, seq)
        @byte_size += sk.size.to_i64 + ek.size.to_i64 + ENTRY_OVERHEAD
      end

      # Returns `{found, value_or_nil_tombstone}` at latest seq.
      def get(key : Bytes) : {Bool, Bytes?}
        found, val, _seq = get_at(key, UInt64::MAX)
        {found, val}
      end

      # MVCC lookup returning `{found, value_or_nil_tombstone, entry_seq}` for
      # the newest version of `key` with `entry_seq <= read_seq`.
      def get_at(key : Bytes, read_seq : UInt64 = UInt64::MAX) : {Bool, Bytes?, UInt64}
        return {false, nil, 0_u64} if @keys.empty?
        if mk = @min_key
          return {false, nil, 0_u64} if LSM.compare_bytes(key, mk) < 0
        end
        if xk = @max_key
          return {false, nil, 0_u64} if LSM.compare_bytes(key, xk) > 0
        end

        h = fast_hash(key)
        _, idx = find_slot(key, h)
        while idx >= 0
          s = @seqs.to_unsafe[idx]
          if s <= read_seq
            return {true, @vals.to_unsafe[idx], s}
          end
          idx = @next_older.to_unsafe[idx]
        end
        {false, nil, 0_u64}
      end

      def covering_range_tombstone_seq(key : Bytes, read_seq : UInt64 = UInt64::MAX) : UInt64
        max_rt = 0_u64
        @range_tombstones.each do |rt|
          next if rt.seq > read_seq
          if LSM.compare_bytes(key, rt.start_key) >= 0 && LSM.compare_bytes(key, rt.end_key) < 0
            max_rt = rt.seq if rt.seq > max_rt
          end
        end
        max_rt
      end

      # Yields all entries ordered by `(key ASC, seq DESC)`.
      protected def each_sorted_entry(& : Bytes, Bytes? ->) : Nil
        each_sorted_entry_with_seq do |k, v, _seq|
          yield k, v
        end
      end

      protected def each_sorted_entry_with_seq(& : Bytes, Bytes?, UInt64 ->) : Nil
        n = @keys.size
        return if n == 0

        kptr = @keys.to_unsafe
        vptr = @vals.to_unsafe
        sptr = @seqs.to_unsafe

        if @is_sorted
          i = 0
          while i < n
            yield kptr[i], vptr[i], sptr[i]
            i += 1
          end
        else
          order = Array(Int32).new(n) { |i| i }
          order.sort! do |a, b|
            cmp = LSM.compare_bytes(kptr[a], kptr[b])
            cmp != 0 ? cmp : (sptr[b] <=> sptr[a])
          end
          optr = order.to_unsafe
          i = 0
          while i < n
            idx = optr[i]
            yield kptr[idx], vptr[idx], sptr[idx]
            i += 1
          end
        end
      end

      # Returns all entries sorted by `(key ASC, seq DESC)` bounded by `[start_key, end_key)`.
      def sorted_entries(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Array({Bytes, Bytes?})
        sorted_entries_with_seq(start_key, end_key, end_inclusive).map { |k, v, _| {k, v} }
      end

      protected def sorted_entries_with_seq(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
        read_seq : UInt64 = UInt64::MAX,
        copy : Bool = false,
      ) : Array({Bytes, Bytes?, UInt64})
        n = @keys.size
        return [] of {Bytes, Bytes?, UInt64} if n == 0

        if sk = start_key
          if xk = @max_key
            return [] of {Bytes, Bytes?, UInt64} if LSM.compare_bytes(sk, xk) > 0
          end
        end
        if ek = end_key
          if mk = @min_key
            cmp = LSM.compare_bytes(mk, ek)
            return [] of {Bytes, Bytes?, UInt64} if end_inclusive ? cmp > 0 : cmp >= 0
          end
        end

        kptr = @keys.to_unsafe
        vptr = @vals.to_unsafe
        sptr = @seqs.to_unsafe

        result = Array({Bytes, Bytes?, UInt64}).new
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

          i = start_idx
          while i < n
            k = kptr[i]
            if ek = end_key
              cmp = LSM.compare_bytes(k, ek)
              break if end_inclusive ? cmp > 0 : cmp >= 0
            end
            s = sptr[i]
            if s <= read_seq
              v = vptr[i]
              if copy
                result << {dup_bytes(k), (v ? dup_bytes(v) : nil), s}
              else
                result << {k, v, s}
              end
            end
            i += 1
          end
          return result
        end

        i = 0
        while i < n
          k = kptr[i]
          v = vptr[i]
          s = sptr[i]
          i += 1
          next if s > read_seq
          if sk = start_key
            next if LSM.compare_bytes(k, sk) < 0
          end
          if ek = end_key
            cmp = LSM.compare_bytes(k, ek)
            next if end_inclusive ? cmp > 0 : cmp >= 0
          end
          if copy
            result << {dup_bytes(k), (v ? dup_bytes(v) : nil), s}
          else
            result << {k, v, s}
          end
        end
        result.sort! do |a, b|
          cmp = LSM.compare_bytes(a[0], b[0])
          cmp != 0 ? cmp : (b[2] <=> a[2])
        end
        result
      end

      def clear : Nil
        @keys.clear
        @vals.clear
        @seqs.clear
        @next_older.clear
        @hashes.clear
        @range_tombstones.clear
        @buckets.to_unsafe.clear(@buckets.size)
        @unique_keys = 0
        @slab_idx = 0
        @slab_pos = 0
        @min_key = nil
        @max_key = nil
        @is_sorted = true
        @byte_size = 0_i64
      end

      @[AlwaysInline]
      private def insert_new(slot : Int32, h : UInt64, key_copy : Bytes, val_copy : Bytes?, seq : UInt64) : Nil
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
        @seqs << seq
        @next_older << -1
        @hashes << h
        @buckets.to_unsafe[slot] = new_idx + 1
        @unique_keys += 1

        if @unique_keys * 10 >= @buckets.size * 6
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
        @buckets.each do |entry|
          next if entry == 0
          idx = entry - 1
          slot = (hptr[idx] & mask.to_u64).to_i32
          while bptr[slot] != 0
            slot = (slot + 1) & mask
          end
          bptr[slot] = entry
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
      private def dup_bytes(src : Bytes) : Bytes
        return Bytes.empty if src.empty?
        dst = Bytes.new(src.size)
        src.copy_to(dst)
        dst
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

    # Point-in-time consistent MVCC `Snapshot` handle on `LSM::Engine`.
    # Prevents compaction from discarding versions or tombstones visible at `#seq`
    # until `#release` is called.
    class Snapshot
      getter seq : UInt64
      getter? released : Bool = false

      @engine : Engine
      @mutex = Mutex.new

      protected def initialize(@engine : Engine, @seq : UInt64)
      end

      def finalize : Nil
        release
      end

      def get(key : Bytes) : Bytes?
        ensure_active!
        @engine.get_at(key, @seq)
      end

      def scan(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Array({Bytes, Bytes})
        ensure_active!
        @engine.scan_at(start_key, end_key, end_inclusive, @seq)
      end

      def iterator(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Iterator
        ensure_active!
        @engine.iterator(start_key, end_key, end_inclusive, read_seq: @seq)
      end

      def release : Nil
        should_unreg = @mutex.synchronize do
          return if @released
          @released = true
          true
        end
        @engine.release_snapshot_seq(@seq) if should_unreg
      end

      private def ensure_active! : Nil
        raise IO::Error.new("LSM::Snapshot has been released") if @released
      end
    end

    # Lazy streaming iterator over an `LSM::Engine` (or `Snapshot`) supporting
    # forward (`seek_to_first`, `seek`, `next`) and reverse (`seek_to_last`,
    # `seek_for_prev`, `prev`) traversal in O(K * block_size) memory.
    class Iterator
      # Unified internal source wrapping either an in-memory sorted array (MemTable)
      # or a lazy block-at-a-time `SSTableIterator`.
      private abstract class Source
        abstract def seek_to_first : Nil
        abstract def seek_to_last : Nil
        abstract def seek(target : Bytes) : Nil
        abstract def seek_for_prev(target : Bytes) : Nil
        abstract def next : Nil
        abstract def prev : Nil
        abstract def valid? : Bool
        abstract def key : Bytes
        abstract def value : Bytes?
        abstract def seq : UInt64
        abstract def close : Nil
      end

      private class ArraySource < Source
        @entries : Array({Bytes, Bytes?, UInt64})
        @idx : Int32 = -1

        def initialize(@entries : Array({Bytes, Bytes?, UInt64}))
        end

        def seek_to_first : Nil
          @idx = @entries.empty? ? -1 : 0
        end

        def seek_to_last : Nil
          @idx = @entries.empty? ? -1 : (@entries.size - 1)
        end

        def seek(target : Bytes) : Nil
          lo = 0
          hi = @entries.size
          while lo < hi
            mid = lo + ((hi - lo) >> 1)
            if LSM.compare_bytes(@entries[mid][0], target) < 0
              lo = mid + 1
            else
              hi = mid
            end
          end
          @idx = lo < @entries.size ? lo : -1
        end

        def seek_for_prev(target : Bytes) : Nil
          lo = 0
          hi = @entries.size
          while lo < hi
            mid = lo + ((hi - lo) >> 1)
            if LSM.compare_bytes(@entries[mid][0], target) <= 0
              lo = mid + 1
            else
              hi = mid
            end
          end
          @idx = lo > 0 ? (lo - 1) : -1
        end

        def next : Nil
          return if @idx < 0
          @idx += 1
          @idx = -1 if @idx >= @entries.size
        end

        def prev : Nil
          return if @idx < 0
          @idx -= 1
        end

        def valid? : Bool
          @idx >= 0 && @idx < @entries.size
        end

        def key : Bytes
          @entries[@idx][0]
        end

        def value : Bytes?
          @entries[@idx][1]
        end

        def seq : UInt64
          @entries[@idx][2]
        end

        def close : Nil
          @idx = -1
        end
      end

      private class TableSource < Source
        @iter : SSTableIterator

        def initialize(@iter : SSTableIterator)
        end

        def seek_to_first : Nil
          @iter.seek_to_first
        end

        def seek_to_last : Nil
          @iter.seek_to_last
        end

        def seek(target : Bytes) : Nil
          @iter.seek(target)
        end

        def seek_for_prev(target : Bytes) : Nil
          @iter.seek_for_prev(target)
        end

        def next : Nil
          @iter.next
        end

        def prev : Nil
          @iter.prev
        end

        def valid? : Bool
          @iter.valid?
        end

        def key : Bytes
          @iter.key
        end

        def value : Bytes?
          @iter.value
        end

        def seq : UInt64
          @iter.seq
        end

        def close : Nil
          @iter.close
        end
      end

      private enum Direction
        Forward
        Reverse
      end

      @sources : Array(Source) # Ordered newest-first (priority 0 = MemTable, then L0 newest->oldest, L1, L2...)
      @range_tombstones : Array(RangeTombstone)
      @start_key : Bytes?
      @end_key : Bytes?
      @end_inclusive : Bool
      @read_seq : UInt64
      @owned_snapshot : Snapshot?
      @direction : Direction = Direction::Forward
      @cur_key : Bytes = Bytes.empty
      @cur_val : Bytes = Bytes.empty
      @valid : Bool = false
      @closed : Bool = false

      protected def initialize(
        mem_entries : Array({Bytes, Bytes?, UInt64}),
        sst_readers : Array(SSTableReader),
        @range_tombstones : Array(RangeTombstone),
        @start_key : Bytes?,
        @end_key : Bytes?,
        @end_inclusive : Bool,
        @read_seq : UInt64,
        @owned_snapshot : Snapshot?,
      )
        @sources = Array(Source).new(sst_readers.size + 1)
        @sources << ArraySource.new(mem_entries) unless mem_entries.empty?
        sst_readers.each do |reader|
          @sources << TableSource.new(reader.iterator)
        end
      end

      def finalize : Nil
        close
      end

      def valid? : Bool
        @valid && !@closed
      end

      def closed? : Bool
        @closed
      end

      def key : Bytes
        raise IO::Error.new("LSM::Iterator is not positioned at a valid entry") unless valid?
        @cur_key
      end

      def value : Bytes
        raise IO::Error.new("LSM::Iterator is not positioned at a valid entry") unless valid?
        @cur_val
      end

      def seek_to_first : Nil
        ensure_open!
        @direction = Direction::Forward
        if sk = @start_key
          @sources.each(&.seek(sk))
        else
          @sources.each(&.seek_to_first)
        end
        advance_forward!
      end

      def seek(target : Bytes) : Nil
        ensure_open!
        @direction = Direction::Forward
        effective = if sk = @start_key
                      LSM.compare_bytes(target, sk) < 0 ? sk : target
                    else
                      target
                    end
        @sources.each(&.seek(effective))
        advance_forward!
      end

      def seek_to_last : Nil
        ensure_open!
        @direction = Direction::Reverse
        if ek = @end_key
          @sources.each(&.seek_for_prev(ek))
          # If exclusive upper bound, step back past any entries == ek
          unless @end_inclusive
            @sources.each do |src|
              while src.valid? && LSM.compare_bytes(src.key, ek) >= 0
                src.prev
              end
            end
          end
        else
          @sources.each(&.seek_to_last)
        end
        advance_reverse!
      end

      def seek_for_prev(target : Bytes) : Nil
        ensure_open!
        @direction = Direction::Reverse
        effective = target
        exclusive_ek = false
        if ek = @end_key
          cmp = LSM.compare_bytes(target, ek)
          if cmp > 0 || (cmp == 0 && !@end_inclusive)
            effective = ek
            exclusive_ek = !@end_inclusive
          end
        end
        @sources.each(&.seek_for_prev(effective))
        if exclusive_ek
          @sources.each do |src|
            while src.valid? && LSM.compare_bytes(src.key, effective) >= 0
              src.prev
            end
          end
        end
        advance_reverse!
      end

      def next : Nil
        ensure_open!
        return unless @valid
        if @direction != Direction::Forward
          saved = @cur_key
          @direction = Direction::Forward
          @sources.each do |src|
            src.seek(saved)
            while src.valid? && LSM.compare_bytes(src.key, saved) <= 0
              src.next
            end
          end
        end
        advance_forward!
      end

      def prev : Nil
        ensure_open!
        return unless @valid
        if @direction != Direction::Reverse
          saved = @cur_key
          @direction = Direction::Reverse
          @sources.each do |src|
            src.seek_for_prev(saved)
            while src.valid? && LSM.compare_bytes(src.key, saved) >= 0
              src.prev
            end
          end
        end
        advance_reverse!
      end

      def each(& : Bytes, Bytes ->) : Nil
        seek_to_first
        while valid?
          yield @cur_key, @cur_val
          self.next
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        @valid = false
        @sources.each(&.close)
        @sources.clear
        @owned_snapshot.try(&.release)
        @owned_snapshot = nil
      end

      private def ensure_open! : Nil
        raise IO::Error.new("LSM::Iterator is closed") if @closed
      end

      private def advance_forward! : Nil
        @valid = false
        loop do
          # Find smallest user key across all valid sources
          best_key : Bytes? = nil
          @sources.each do |src|
            next unless src.valid?
            k = src.key
            if bk = best_key
              best_key = k if LSM.compare_bytes(k, bk) < 0
            else
              best_key = k
            end
          end

          return unless winning_key = best_key

          # Check upper bound
          if ek = @end_key
            cmp = LSM.compare_bytes(winning_key, ek)
            return if @end_inclusive ? cmp > 0 : cmp >= 0
          end

          # Copy winning_key because advancing sources may overwrite block views
          wk_copy = copy_bytes(winning_key)

          # Across all sources positioned at `wk_copy`, pick the newest visible
          # version (`seq <= @read_seq`, highest `seq`, tie-break by lowest source index)
          # and advance all sources past `wk_copy`.
          found_visible = false
          best_val : Bytes? = nil
          best_seq = 0_u64
          best_src_idx = Int32::MAX

          @sources.each_with_index do |src, sidx|
            while src.valid? && LSM.compare_bytes(src.key, wk_copy) == 0
              s = src.seq
              if s <= @read_seq
                if !found_visible || s > best_seq || (s == best_seq && sidx < best_src_idx)
                  found_visible = true
                  best_seq = s
                  best_src_idx = sidx
                  v = src.value
                  best_val = v ? copy_bytes(v) : nil
                end
              end
              src.next
            end
          end

          next unless found_visible
          next unless val = best_val
          next if covered_by_range_tombstone?(wk_copy, best_seq)

          @cur_key = wk_copy
          @cur_val = val
          @valid = true
          return
        end
      end

      private def advance_reverse! : Nil
        @valid = false
        loop do
          # Find largest user key across all valid sources
          best_key : Bytes? = nil
          @sources.each do |src|
            next unless src.valid?
            k = src.key
            if bk = best_key
              best_key = k if LSM.compare_bytes(k, bk) > 0
            else
              best_key = k
            end
          end

          return unless winning_key = best_key

          # Check lower bound
          if sk = @start_key
            return if LSM.compare_bytes(winning_key, sk) < 0
          end

          wk_copy = copy_bytes(winning_key)

          found_visible = false
          best_val : Bytes? = nil
          best_seq = 0_u64
          best_src_idx = Int32::MAX

          @sources.each_with_index do |src, sidx|
            while src.valid? && LSM.compare_bytes(src.key, wk_copy) == 0
              s = src.seq
              if s <= @read_seq
                if !found_visible || s > best_seq || (s == best_seq && sidx < best_src_idx)
                  found_visible = true
                  best_seq = s
                  best_src_idx = sidx
                  v = src.value
                  best_val = v ? copy_bytes(v) : nil
                end
              end
              src.prev
            end
          end

          next unless found_visible
          next unless val = best_val
          next if covered_by_range_tombstone?(wk_copy, best_seq)

          @cur_key = wk_copy
          @cur_val = val
          @valid = true
          return
        end
      end

      @[AlwaysInline]
      private def covered_by_range_tombstone?(key : Bytes, entry_seq : UInt64) : Bool
        @range_tombstones.any? { |rt| rt.covers?(key, entry_seq, @read_seq) }
      end

      @[AlwaysInline]
      private def copy_bytes(src : Bytes) : Bytes
        return Bytes.empty if src.empty?
        dst = Bytes.new(src.size)
        src.copy_to(dst)
        dst
      end
    end

    # Thread-safe embedded Log-Structured Merge-Tree (LSM) key-value storage
    # engine with:
    # - Atomic versioned `MANIFEST` + `CURRENT` crash-safe metadata & orphan cleanup
    # - Append-only CRC32 `WriteAheadLog` with `msync(MS_SYNC)` + `fsync`
    # - Leveled compaction (`L0 -> L1 -> L2...`) via O(K)-RAM streaming min-heap k-way merge
    # - Bounded LRU `BlockCache` shared across all SSTable readers
    # - Monotonic sequence numbers, MVCC `Snapshot`s, lazy forward/reverse `Iterator`
    # - Range tombstones (`delete_range`), atomic `WriteBatch`, optional Zstd compression
    class Engine
      WAL_FILENAME               = "wal.log"
      DEFAULT_MEMTABLE_LIMIT     = 4_i64 * 1024 * 1024
      DEFAULT_L0_COMPACTION_TRIG = 6
      DEFAULT_LEVEL_BASE_BYTES    = 10_i64 * 1024 * 1024
      DEFAULT_LEVEL_MULTIPLIER    = 10
      DEFAULT_TARGET_FILE_SIZE    = 2_i64 * 1024 * 1024
      DEFAULT_BLOCK_CACHE_BYTES   = BlockCache::DEFAULT_CAPACITY_BYTES

      private struct LevelTable
        getter id : UInt64
        getter reader : SSTableReader

        def initialize(@id : UInt64, @reader : SSTableReader)
        end
      end

      # Min-heap node for streaming k-way merge during compaction (O(K) RAM).
      private struct HeapItem
        getter src_idx : Int32
        getter key : Bytes
        getter value : Bytes?
        getter seq : UInt64

        def initialize(@src_idx : Int32, @key : Bytes, @value : Bytes?, @seq : UInt64)
        end
      end

      getter dir : String
      getter memtable_limit : Int64
      getter block_size : Int32
      getter bits_per_key : Int32
      getter? fsync : Bool
      getter? closed : Bool = false
      getter compression : Compression
      getter block_cache : BlockCache
      getter l0_compaction_trigger : Int32

      @mutex = Mutex.new
      @memtable = MemTable.new
      @levels = [[] of LevelTable] # @levels[0] = L0 (newest-first), @levels[1+] = sorted non-overlapping
      @next_sst_id : UInt64 = 1_u64
      @manifest_number : UInt64 = 0_u64
      @seq : UInt64 = 0_u64
      @active_snapshots = [] of UInt64
      @level_base_bytes : Int64
      @level_multiplier : Int32
      @target_file_size : Int64
      @wal : WriteAheadLog

      def initialize(
        @dir : String,
        @memtable_limit : Int64 = DEFAULT_MEMTABLE_LIMIT,
        @block_size : Int32 = SSTable::DEFAULT_BLOCK_SIZE,
        @bits_per_key : Int32 = BloomFilter::DEFAULT_BITS_PER_KEY,
        @fsync : Bool = false,
        @compression : Compression = Compression::None,
        block_cache : BlockCache? = nil,
        block_cache_bytes : Int64 = DEFAULT_BLOCK_CACHE_BYTES,
        @l0_compaction_trigger : Int32 = DEFAULT_L0_COMPACTION_TRIG,
        @level_base_bytes : Int64 = DEFAULT_LEVEL_BASE_BYTES,
        @level_multiplier : Int32 = DEFAULT_LEVEL_MULTIPLIER,
        @target_file_size : Int64 = DEFAULT_TARGET_FILE_SIZE,
      )
        raise ArgumentError.new("memtable_limit must be >= 1, got #{@memtable_limit}") if @memtable_limit < 1
        raise ArgumentError.new("l0_compaction_trigger must be >= 1, got #{@l0_compaction_trigger}") if @l0_compaction_trigger < 1
        @block_cache = block_cache || BlockCache.new(block_cache_bytes)

        Dir.mkdir_p(@dir)

        # Clean up any leftover temporary files from an aborted flush/compaction/manifest commit
        Dir.each_child(@dir) do |child|
          if child.ends_with?(".tmp")
            File.delete?(File.join(@dir, child))
          end
        end

        wal = begin
          if manifest_state = Manifest.load(@dir)
            recover_from_manifest(manifest_state)
          else
            recover_legacy_directory
          end

          # Replay existing WAL (gracefully stopping at & repairing any torn tail)
          wal_path = File.join(@dir, WAL_FILENAME)
          WriteAheadLog.replay(wal_path, repair: true) do |entry|
            apply_wal_entry_on_recovery(entry)
          end

          WriteAheadLog.new(wal_path, fsync: @fsync)
        rescue ex
          close_all_tables!
          raise ex
        end
        @wal = wal
      end

      # Returns the current highest assigned sequence number.
      def latest_sequence : UInt64
        @mutex.synchronize { @seq }
      end

      # Inserts or overwrites `key` with `value`, durably logging to WAL first.
      # Automatically flushes the MemTable when `memtable_limit` is reached.
      def put(key : Bytes, value : Bytes) : Nil
        @mutex.synchronize do
          ensure_open!
          @wal.append_unlocked(WriteAheadLog::Op::Put, key, value)
          @seq += 1_u64
          @memtable.put(key, value, seq: @seq, keep_history: !@active_snapshots.empty?)
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Writes a tombstone for `key`, durably logging to WAL first.
      def delete(key : Bytes) : Nil
        @mutex.synchronize do
          ensure_open!
          @wal.append_unlocked(WriteAheadLog::Op::Delete, key, Bytes.empty)
          @seq += 1_u64
          @memtable.delete(key, seq: @seq, keep_history: !@active_snapshots.empty?)
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Writes a durable range tombstone deleting all keys in `[start_key, end_key)`.
      def delete_range(start_key : Bytes, end_key : Bytes) : Nil
        return if LSM.compare_bytes(start_key, end_key) >= 0
        @mutex.synchronize do
          ensure_open!
          @wal.append_unlocked(WriteAheadLog::Op::DeleteRange, start_key, end_key)
          @seq += 1_u64
          @memtable.delete_range(start_key, end_key, @seq)
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Atomically commits all operations in `batch` as a single CRC32-checksummed
      # WAL record and applies them atomically under the engine lock.
      def write(batch : WriteBatch) : Nil
        return if batch.empty?
        encoded = batch.encode
        @mutex.synchronize do
          ensure_open!
          @wal.append_unlocked(WriteAheadLog::Op::Batch, Bytes.empty, encoded)
          keep_hist = !@active_snapshots.empty?
          batch.ops.each do |op|
            @seq += 1_u64
            case op.kind
            when .put?
              @memtable.put(op.key, op.value, seq: @seq, keep_history: keep_hist)
            when .delete?
              @memtable.delete(op.key, seq: @seq, keep_history: keep_hist)
            when .delete_range?
              @memtable.delete_range(op.key, op.value, @seq)
            end
          end
          flush_locked if @memtable.byte_size >= @memtable_limit
        end
      end

      # Retrieves the latest live value for `key`, or `nil` if absent/deleted.
      def get(key : Bytes) : Bytes?
        get_at(key, UInt64::MAX)
      end

      # MVCC point lookup returning the latest live value visible at `read_seq`.
      def get_at(key : Bytes, read_seq : UInt64) : Bytes?
        @mutex.synchronize do
          ensure_open!
          get_at_locked(key, read_seq)
        end
      end

      # Creates a consistent point-in-time MVCC `Snapshot`. Caller must call `#release`.
      def snapshot : Snapshot
        @mutex.synchronize do
          ensure_open!
          snap_seq = @seq
          @active_snapshots << snap_seq
          Snapshot.new(self, snap_seq)
        end
      end

      # Block helper for `snapshot`: automatically releases the snapshot on exit.
      def snapshot(& : Snapshot -> T) : T forall T
        snap = snapshot
        begin
          yield snap
        ensure
          snap.release
        end
      end

      # Opens a lazy forward/reverse streaming `Iterator` over `[start_key, end_key)`.
      def iterator(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
        read_seq : UInt64? = nil,
      ) : Iterator
        @mutex.synchronize do
          ensure_open!
          effective_seq : UInt64
          owned_snap : Snapshot? = nil
          if rs = read_seq
            effective_seq = rs
          else
            effective_seq = @seq
            @active_snapshots << effective_seq
            owned_snap = Snapshot.new(self, effective_seq)
          end

          begin
            mem_entries = @memtable.sorted_entries_with_seq(
              start_key,
              end_key,
              end_inclusive,
              read_seq: effective_seq,
              copy: true,
            )

            rts = [] of RangeTombstone
            @memtable.range_tombstones.each do |rt|
              rts << rt if rt.seq <= effective_seq
            end

            readers = [] of SSTableReader
            each_table_newest_first do |tbl|
              r = tbl.reader
              r.range_tombstones.each do |rt|
                rts << rt if rt.seq <= effective_seq
              end
              next if r.block_count == 0
              if sk = start_key
                next if LSM.compare_bytes(sk, r.last_key) > 0
              end
              if ek = end_key
                cmp = LSM.compare_bytes(r.first_key, ek)
                next if end_inclusive ? cmp > 0 : cmp >= 0
              end
              readers << r
            end

            Iterator.new(
              mem_entries: mem_entries,
              sst_readers: readers,
              range_tombstones: rts,
              start_key: start_key ? copy_bytes(start_key) : nil,
              end_key: end_key ? copy_bytes(end_key) : nil,
              end_inclusive: end_inclusive,
              read_seq: effective_seq,
              owned_snapshot: owned_snap,
            )
          rescue ex
            owned_snap.try(&.release)
            raise ex
          end
        end
      end

      # Range scan over `[start_key, end_key)` (or inclusive if `end_inclusive`
      # is true), returning all live `{key, value}` pairs in ascending key order.
      def scan(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Array({Bytes, Bytes})
        scan_at(start_key, end_key, end_inclusive, UInt64::MAX)
      end

      protected def scan_at(
        start_key : Bytes?,
        end_key : Bytes?,
        end_inclusive : Bool,
        read_seq : UInt64,
      ) : Array({Bytes, Bytes})
        iter = iterator(start_key, end_key, end_inclusive, read_seq: read_seq == UInt64::MAX ? nil : read_seq)
        begin
          result = [] of {Bytes, Bytes}
          iter.each do |k, v|
            result << {k, v}
          end
          result
        ensure
          iter.close
        end
      end

      # Flushes the active MemTable (if non-empty) to a new L0 SSTable, commits
      # the `MANIFEST` + `CURRENT`, truncates the WAL, and triggers automatic
      # leveled compaction if L0 exceeds `l0_compaction_trigger`.
      def flush : Nil
        @mutex.synchronize do
          ensure_open!
          flush_locked
        end
      end

      # Compacts the MemTable (if non-empty) and ALL SSTables across all levels
      # via O(K)-RAM streaming min-heap k-way merge into a single bottom-level
      # SSTable, atomically commits `MANIFEST` + `CURRENT`, and deletes obsolete
      # `.sst` files.
      def compact : Nil
        @mutex.synchronize do
          ensure_open!
          flush_locked(trigger_auto_compact: false) unless @memtable.empty?
          all_tables = collect_all_tables_newest_first
          return if all_tables.empty?

          new_tables = streaming_merge_tables(
            input_tables: all_tables,
            target_level: 1,
            is_bottom_level: true,
            split_output: false,
          )

          old_tables = all_tables
          @levels.clear
          @levels << [] of LevelTable # L0 empty
          @levels << new_tables unless new_tables.empty?

          commit_manifest_locked!

          old_tables.each do |tbl|
            tbl.reader.close(unlink_when_unused: true)
          end
        end
      end

      # Returns the total number of live on-disk SSTable files across all levels.
      def sstable_count : Int32
        @mutex.synchronize do
          total = 0
          @levels.each { |lvl| total += lvl.size }
          total
        end
      end

      # Returns the number of SSTable files at a specific level (0 = L0, 1 = L1, ...).
      def level_sstable_count(level : Int32) : Int32
        @mutex.synchronize do
          return 0 if level < 0 || level >= @levels.size
          @levels[level].size
        end
      end

      # Returns the number of active levels currently populated.
      def level_count : Int32
        @mutex.synchronize { @levels.size }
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
            flush_locked(trigger_auto_compact: false) unless @memtable.empty?
          ensure
            @wal.close
            close_all_tables!
            @closed = true
          end
        end
      end

      protected def release_snapshot_seq(seq : UInt64) : Nil
        @mutex.synchronize do
          if idx = @active_snapshots.index(seq)
            @active_snapshots.delete_at(idx)
          end
        end
      end

      private def ensure_open! : Nil
        raise IO::Error.new("LSM::Engine is closed") if @closed
      end

      private def recover_from_manifest(state : Manifest::State) : Nil
        @manifest_number = state.manifest_number
        @next_sst_id = state.next_sst_id
        @seq = state.last_seq

        live_files = Set(String).new
        max_level = 0
        state.tables.each { |tm| max_level = tm.level if tm.level > max_level }
        @levels = Array(Array(LevelTable)).new(max_level + 1) { [] of LevelTable }

        state.tables.each do |tm|
          full_path = File.join(@dir, tm.file_name)
          unless File.exists?(full_path)
            raise IO::Error.new("Committed MANIFEST references missing SSTable #{full_path.inspect}")
          end
          reader = SSTableReader.open(full_path, block_cache: @block_cache)
          @levels[tm.level] << LevelTable.new(tm.id, reader)
          @seq = reader.max_seq if reader.max_seq > @seq
          @next_sst_id = tm.id + 1_u64 if tm.id >= @next_sst_id
          live_files << tm.file_name
        end

        # Ensure L0 is newest-first and L1+ are sorted by first_key ASC
        @levels[0].sort! { |a, b| b.id <=> a.id }
        (1...@levels.size).each do |lvl|
          @levels[lvl].sort! { |a, b| LSM.compare_bytes(a.reader.first_key, b.reader.first_key) }
        end

        # Delete any orphaned/uncommitted/obsolete `.sst` files NOT in committed MANIFEST!
        Dir.each_child(@dir) do |child|
          if child.ends_with?(".sst") && !live_files.includes?(child)
            File.delete?(File.join(@dir, child))
          end
        end
      end

      # Backward-compatible recovery for pre-MANIFEST legacy directories.
      private def recover_legacy_directory : Nil
        sst_entries = [] of {UInt64, String}
        Dir.each_child(@dir) do |child|
          if child.ends_with?(".sst")
            stem = child.rchop(".sst")
            if id = stem.to_u64?
              sst_entries << {id, File.join(@dir, child)}
            end
          end
        end

        sst_entries.sort! { |a, b| b[0] <=> a[0] }
        if first = sst_entries.first?
          @next_sst_id = first[0] + 1_u64
        end

        @levels = [[] of LevelTable]
        sst_entries.each do |id, path|
          reader = SSTableReader.open(path, block_cache: @block_cache)
          @levels[0] << LevelTable.new(id, reader)
          @seq = reader.max_seq if reader.max_seq > @seq
        end

        # Commit an initial MANIFEST if legacy SSTables were discovered
        commit_manifest_locked! unless sst_entries.empty?
      end

      private def apply_wal_entry_on_recovery(entry : WriteAheadLog::Entry) : Nil
        case entry.op
        when .put?
          @seq += 1_u64
          @memtable.put(entry.key, entry.value, seq: @seq)
        when .delete?
          @seq += 1_u64
          @memtable.delete(entry.key, seq: @seq)
        when .delete_range?
          @seq += 1_u64
          @memtable.delete_range(entry.key, entry.value, @seq)
        when .batch?
          ops = WriteBatch.decode(entry.value)
          ops.each do |op|
            @seq += 1_u64
            case op.kind
            when .put?
              @memtable.put(op.key, op.value, seq: @seq)
            when .delete?
              @memtable.delete(op.key, seq: @seq)
            when .delete_range?
              @memtable.delete_range(op.key, op.value, @seq)
            end
          end
        end
      end

      private def get_at_locked(key : Bytes, read_seq : UInt64) : Bytes?
        best_rt_seq = @memtable.covering_range_tombstone_seq(key, read_seq)

        found, val, entry_seq = @memtable.get_at(key, read_seq)
        if found
          return nil if best_rt_seq > 0_u64 && best_rt_seq >= entry_seq
          return val ? copy_bytes(val) : nil
        end

        hashed = false
        h1 = 0_u64
        h2 = 0_u64

        # Search L0 newest-first (overlapping key ranges)
        @levels[0].each do |tbl|
          sst = tbl.reader
          if sst.has_range_tombstones?
            rt_seq = sst.covering_range_tombstone_seq(key, read_seq)
            best_rt_seq = rt_seq if rt_seq > best_rt_seq
          end
          next unless sst.key_in_range?(key)
          unless hashed
            h1, h2 = BloomFilter.double_hash(key)
            hashed = true
          end
          sst_found, sst_val, sst_seq = sst.get_at_with_hashes(key, h1, h2, read_seq)
          if sst_found
            return nil if best_rt_seq > 0_u64 && best_rt_seq >= sst_seq
            return sst_val
          end
        end

        # Search L1, L2, ... (non-overlapping sorted runs; binary search per level)
        level_idx = 1
        while level_idx < @levels.size
          lvl = @levels[level_idx]
          unless lvl.empty?
            # Check any range tombstones on this level (rare; skip loop if none)
            lvl.each do |tbl|
              if tbl.reader.has_range_tombstones?
                rt_seq = tbl.reader.covering_range_tombstone_seq(key, read_seq)
                best_rt_seq = rt_seq if rt_seq > best_rt_seq
              end
            end

            if candidate = binary_search_level_table(lvl, key)
              sst = candidate.reader
              if sst.key_in_range?(key)
                unless hashed
                  h1, h2 = BloomFilter.double_hash(key)
                  hashed = true
                end
                sst_found, sst_val, sst_seq = sst.get_at_with_hashes(key, h1, h2, read_seq)
                if sst_found
                  return nil if best_rt_seq > 0_u64 && best_rt_seq >= sst_seq
                  return sst_val
                end
              end
            end
          end
          level_idx += 1
        end

        nil
      end

      private def binary_search_level_table(lvl : Array(LevelTable), key : Bytes) : LevelTable?
        lo = 0
        hi = lvl.size - 1
        ans = -1
        while lo <= hi
          mid = lo + ((hi - lo) >> 1)
          if LSM.compare_bytes(lvl[mid].reader.first_key, key) <= 0
            ans = mid
            lo = mid + 1
          else
            hi = mid - 1
          end
        end
        ans >= 0 ? lvl[ans] : nil
      end

      private def allocate_sst_id_and_path : {UInt64, String}
        id = @next_sst_id
        @next_sst_id += 1_u64
        {id, File.join(@dir, sprintf("%016d.sst", id))}
      end

      private def flush_locked(trigger_auto_compact : Bool = true) : Nil
        return if @memtable.empty?

        id, sst_path = allocate_sst_id_and_path
        writer = SSTableWriter.new(
          sst_path,
          expected_keys: Math.max(1, @memtable.size),
          block_size: @block_size,
          bits_per_key: @bits_per_key,
          fsync: @fsync,
          compression: @compression,
        )
        begin
          @memtable.each_sorted_entry_with_seq { |k, v, s| writer.add(k, v, seq: s) }
          @memtable.range_tombstones.each { |rt| writer.add_range_tombstone(rt) }
          writer.finish
        rescue ex
          writer.abort
          raise ex
        end

        reader = SSTableReader.open(sst_path, block_cache: @block_cache)
        @levels[0].unshift(LevelTable.new(id, reader))

        # Atomically commit new L0 SSTable to MANIFEST + CURRENT BEFORE truncating WAL!
        commit_manifest_locked!

        @wal.truncate_unlocked
        @memtable.clear

        maybe_compact_locked if trigger_auto_compact
      end

      private def maybe_compact_locked : Nil
        # 1. L0 -> L1 compaction when L0 file count reaches trigger
        if @levels[0].size >= @l0_compaction_trigger
          compact_l0_to_l1_locked
        end

        # 2. L(i) -> L(i+1) leveled size-ratio compaction
        lvl = 1
        while lvl < @levels.size
          max_bytes = max_bytes_for_level(lvl)
          break if level_bytes(lvl) <= max_bytes
          compact_level_to_next_locked(lvl)
          lvl += 1
        end
      end

      private def compact_l0_to_l1_locked : Nil
        l0_tables = @levels[0]
        return if l0_tables.empty?

        ensure_level_exists(1)
        l1_tables = @levels[1]

        # Compute key range spanned by all L0 tables (including range tombstones)
        min_k, max_k = key_bounds_of(l0_tables)

        overlapping_l1 = [] of LevelTable
        non_overlapping_l1 = [] of LevelTable
        l1_tables.each do |tbl|
          if table_overlaps?(tbl.reader, min_k, max_k)
            overlapping_l1 << tbl
          else
            non_overlapping_l1 << tbl
          end
        end

        # Input order MUST be newest-first: L0 (newest->oldest) followed by overlapping L1
        inputs = Array(LevelTable).new(l0_tables.size + overlapping_l1.size)
        inputs.concat(l0_tables)
        inputs.concat(overlapping_l1)

        is_bottom = @levels.size <= 2 || (2...@levels.size).all? { |l| @levels[l].empty? }
        outputs = streaming_merge_tables(
          input_tables: inputs,
          target_level: 1,
          is_bottom_level: is_bottom,
          split_output: true,
        )

        @levels[0] = [] of LevelTable
        new_l1 = non_overlapping_l1 + outputs
        new_l1.sort! { |a, b| LSM.compare_bytes(a.reader.first_key, b.reader.first_key) }
        @levels[1] = new_l1

        commit_manifest_locked!

        inputs.each { |tbl| tbl.reader.close(unlink_when_unused: true) }
      end

      private def compact_level_to_next_locked(level : Int32) : Nil
        src_level = @levels[level]
        return if src_level.empty?

        next_lvl = level + 1
        ensure_level_exists(next_lvl)
        dst_level = @levels[next_lvl]

        # Pick the largest table in `level` to compact down into `next_lvl`
        victim = src_level.max_by(&.reader.file_size)
        remaining_src = src_level.reject { |t| t.id == victim.id }

        min_k, max_k = key_bounds_of([victim])
        overlapping_dst = [] of LevelTable
        non_overlapping_dst = [] of LevelTable
        dst_level.each do |tbl|
          if table_overlaps?(tbl.reader, min_k, max_k)
            overlapping_dst << tbl
          else
            non_overlapping_dst << tbl
          end
        end

        inputs = Array(LevelTable).new(1 + overlapping_dst.size)
        inputs << victim
        inputs.concat(overlapping_dst)

        is_bottom = ((next_lvl + 1)...@levels.size).all? { |l| @levels[l].empty? }
        outputs = streaming_merge_tables(
          input_tables: inputs,
          target_level: next_lvl,
          is_bottom_level: is_bottom,
          split_output: true,
        )

        @levels[level] = remaining_src
        new_dst = non_overlapping_dst + outputs
        new_dst.sort! { |a, b| LSM.compare_bytes(a.reader.first_key, b.reader.first_key) }
        @levels[next_lvl] = new_dst

        commit_manifest_locked!

        inputs.each { |tbl| tbl.reader.close(unlink_when_unused: true) }
      end

      # Streaming O(K)-RAM min-heap k-way merge writing directly to 1 or more
      # new SSTable files without loading the entire dataset into memory!
      private def streaming_merge_tables(
        input_tables : Array(LevelTable),
        target_level : Int32,
        is_bottom_level : Bool,
        split_output : Bool,
      ) : Array(LevelTable)
        snaps = @active_snapshots.dup.sort!
        min_snap_seq = snaps.empty? ? UInt64::MAX : snaps[0]

        # Collect all range tombstones from inputs
        all_rts = [] of RangeTombstone
        input_tables.each do |tbl|
          all_rts.concat(tbl.reader.range_tombstones)
        end

        # Range tombstones to retain in output table(s)
        retained_rts = if is_bottom_level
                         all_rts.select { |rt| rt.seq > min_snap_seq }
                       else
                         all_rts
                       end

        iters = Array(SSTableIterator).new(input_tables.size)
        heap = Array(HeapItem).new(input_tables.size)

        outputs = [] of LevelTable
        current_writer : SSTableWriter? = nil
        current_id : UInt64 = 0_u64
        current_path : String = ""
        current_written_est : Int64 = 0_i64
        total_est_keys = input_tables.sum(0_u64, &.reader.entry_count).clamp(1_u64, Int32::MAX.to_u64).to_i32

        begin
          input_tables.each_with_index do |tbl, idx|
            it = tbl.reader.iterator
            iters << it
            it.seek_to_first
            if it.valid?
              v = it.value
              heap_push(heap, HeapItem.new(idx, copy_bytes(it.key), (v ? copy_bytes(v) : nil), it.seq))
            end
          end

          last_user_key : Bytes? = nil
          last_emitted_bucket : UInt64 = 0_u64
          has_emitted_bucket = false

          while !heap.empty?
            item = heap_pop(heap)

            # Advance the source iterator that produced `item` and re-insert into heap
            src_it = iters[item.src_idx]
            src_it.next
            if src_it.valid?
              nv = src_it.value
              heap_push(heap, HeapItem.new(item.src_idx, copy_bytes(src_it.key), (nv ? copy_bytes(nv) : nil), src_it.seq))
            end

            same_key = (lk = last_user_key) && LSM.compare_bytes(item.key, lk) == 0
            unless same_key
              # Split output SSTable cleanly ONLY at user-key boundaries
              if split_output && current_writer && current_written_est >= @target_file_size
                retained_rts.each { |rt| current_writer.add_range_tombstone(rt) }
                current_writer.finish
                outputs << LevelTable.new(current_id, SSTableReader.open(current_path, block_cache: @block_cache))
                current_writer = nil
                current_written_est = 0_i64
              end

              last_user_key = item.key
              has_emitted_bucket = false
            end

            # Snapshot-aware deduplication: keep only the newest version within
            # each distinct snapshot visibility bucket.
            bucket = snapshot_bucket_for(item.seq, snaps)
            if has_emitted_bucket && bucket == last_emitted_bucket
              next
            end
            has_emitted_bucket = true
            last_emitted_bucket = bucket

            # Check if shadowed by a covering range tombstone in the same snapshot bucket
            if shadowed_by_range_tombstone?(item.key, item.seq, bucket, all_rts)
              next
            end

            # Drop bottom-level tombstones when no active snapshot can see older data
            if is_bottom_level && item.value.nil? && item.seq <= min_snap_seq
              next
            end

            # Lazily create writer only when we have at least one live/retained entry
            unless current_writer
              current_id, current_path = allocate_sst_id_and_path
              current_writer = SSTableWriter.new(
                current_path,
                expected_keys: total_est_keys,
                block_size: @block_size,
                bits_per_key: @bits_per_key,
                fsync: @fsync,
                compression: @compression,
              )
              current_written_est = 0_i64
            end

            w = current_writer.not_nil!
            w.add(item.key, item.value, seq: item.seq)
            current_written_est += SSTable::V2_ENTRY_HEADER_SIZE.to_i64 + item.key.size.to_i64 + (item.value.try(&.size) || 0).to_i64
          end

          # Finish final writer (or create one if only retained range tombstones remain)
          if w = current_writer
            retained_rts.each { |rt| w.add_range_tombstone(rt) }
            w.finish
            outputs << LevelTable.new(current_id, SSTableReader.open(current_path, block_cache: @block_cache))
          elsif !retained_rts.empty?
            rid, rpath = allocate_sst_id_and_path
            rw = SSTableWriter.new(
              rpath,
              expected_keys: 1,
              block_size: @block_size,
              bits_per_key: @bits_per_key,
              fsync: @fsync,
              compression: @compression,
            )
            begin
              retained_rts.each { |rt| rw.add_range_tombstone(rt) }
              rw.finish
            rescue ex
              rw.abort
              raise ex
            end
            outputs << LevelTable.new(rid, SSTableReader.open(rpath, block_cache: @block_cache))
          end

          outputs
        rescue ex
          current_writer.try(&.abort)
          outputs.each { |t| t.reader.close(unlink_when_unused: true) }
          raise ex
        ensure
          iters.each(&.close)
        end
      end

      # Returns the smallest snapshot seq `>= entry_seq`, or `UInt64::MAX` if
      # `entry_seq` is newer than all active snapshots.
      @[AlwaysInline]
      private def snapshot_bucket_for(entry_seq : UInt64, sorted_snaps : Array(UInt64)) : UInt64
        sorted_snaps.each do |s|
          return s if entry_seq <= s
        end
        UInt64::MAX
      end

      @[AlwaysInline]
      private def shadowed_by_range_tombstone?(
        key : Bytes,
        entry_seq : UInt64,
        bucket : UInt64,
        rts : Array(RangeTombstone),
      ) : Bool
        rts.any? do |rt|
          rt.seq <= bucket && rt.seq >= entry_seq &&
            LSM.compare_bytes(key, rt.start_key) >= 0 &&
            LSM.compare_bytes(key, rt.end_key) < 0
        end
      end

      @[AlwaysInline]
      private def heap_less?(a : HeapItem, b : HeapItem) : Bool
        cmp = LSM.compare_bytes(a.key, b.key)
        return cmp < 0 if cmp != 0
        return a.seq > b.seq if a.seq != b.seq
        a.src_idx < b.src_idx
      end

      private def heap_push(heap : Array(HeapItem), item : HeapItem) : Nil
        heap << item
        idx = heap.size - 1
        while idx > 0
          parent = (idx - 1) >> 1
          break unless heap_less?(heap[idx], heap[parent])
          heap.swap(idx, parent)
          idx = parent
        end
      end

      private def heap_pop(heap : Array(HeapItem)) : HeapItem
        top = heap[0]
        last = heap.pop
        unless heap.empty?
          heap[0] = last
          n = heap.size
          idx = 0
          loop do
            left = (idx << 1) + 1
            break if left >= n
            smallest = left
            right = left + 1
            if right < n && heap_less?(heap[right], heap[left])
              smallest = right
            end
            break unless heap_less?(heap[smallest], heap[idx])
            heap.swap(idx, smallest)
            idx = smallest
          end
        end
        top
      end

      private def commit_manifest_locked! : Nil
        @manifest_number += 1_u64
        table_metas = [] of Manifest::TableMeta
        @levels.each_with_index do |lvl, lvl_idx|
          lvl.each do |tbl|
            table_metas << Manifest::TableMeta.new(
              id: tbl.id,
              level: lvl_idx,
              file_name: File.basename(tbl.reader.path),
              file_size: tbl.reader.file_size,
              max_seq: tbl.reader.max_seq,
            )
          end
        end

        state = Manifest::State.new(
          manifest_number: @manifest_number,
          next_sst_id: @next_sst_id,
          last_seq: @seq,
          tables: table_metas,
        )
        # Always fsync MANIFEST + CURRENT for crash-safe atomic visibility!
        Manifest.commit(@dir, state, fsync: true)
      end

      private def ensure_level_exists(level : Int32) : Nil
        while @levels.size <= level
          @levels << [] of LevelTable
        end
      end

      private def level_bytes(level : Int32) : Int64
        return 0_i64 if level >= @levels.size
        @levels[level].sum(0_i64, &.reader.file_size)
      end

      private def max_bytes_for_level(level : Int32) : Int64
        bytes = @level_base_bytes
        (level - 1).times { bytes *= @level_multiplier.to_i64 }
        bytes
      end

      private def key_bounds_of(tables : Array(LevelTable)) : {Bytes?, Bytes?}
        min_k : Bytes? = nil
        max_k : Bytes? = nil
        tables.each do |tbl|
          r = tbl.reader
          if r.block_count > 0
            min_k = min_k.nil? || LSM.compare_bytes(r.first_key, min_k) < 0 ? r.first_key : min_k
            max_k = max_k.nil? || LSM.compare_bytes(r.last_key, max_k) > 0 ? r.last_key : max_k
          end
          r.range_tombstones.each do |rt|
            min_k = min_k.nil? || LSM.compare_bytes(rt.start_key, min_k) < 0 ? rt.start_key : min_k
            max_k = max_k.nil? || LSM.compare_bytes(rt.end_key, max_k) > 0 ? rt.end_key : max_k
          end
        end
        {min_k, max_k}
      end

      private def table_overlaps?(reader : SSTableReader, min_k : Bytes?, max_k : Bytes?) : Bool
        return true if min_k.nil? || max_k.nil?
        if reader.block_count > 0
          return true if LSM.compare_bytes(reader.first_key, max_k) <= 0 && LSM.compare_bytes(reader.last_key, min_k) >= 0
        end
        reader.range_tombstones.any? { |rt| rt.overlaps_range?(min_k, max_k) }
      end

      private def each_table_newest_first(& : LevelTable ->) : Nil
        @levels.each do |lvl|
          lvl.each { |tbl| yield tbl }
        end
      end

      private def collect_all_tables_newest_first : Array(LevelTable)
        out_tables = [] of LevelTable
        each_table_newest_first { |t| out_tables << t }
        out_tables
      end

      private def close_all_tables! : Nil
        @levels.each do |lvl|
          lvl.each { |tbl| tbl.reader.close }
          lvl.clear
        end
        @levels = [[] of LevelTable]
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
