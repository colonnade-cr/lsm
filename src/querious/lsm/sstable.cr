require "digest/crc32"
{% if flag?(:unix) %}
  require "c/sys/mman"
{% end %}
require "./bloom_filter"

module Querious
  module LSM
    # Immutable sorted on-disk Sorted String Table (SSTable) with sparse block
    # indexing, embedded `BloomFilter`, tombstone flags, and checksummed footer.
    #
    # On-disk format (little-endian):
    # ```
    # [Header] (8 bytes)
    #   magic:   "QSSM" (4 bytes)
    #   version: UInt32 (1)
    #
    # [Data Blocks]
    #   Repeated blocks of sorted entries:
    #     flags:   UInt8  (0 = Value, 1 = Tombstone)
    #     key_len: UInt32
    #     val_len: UInt32 (0 for Tombstone)
    #     key:     Bytes[key_len]
    #     val:     Bytes[val_len]
    #
    # [Sparse Block Index] (at index_offset)
    #   block_count: UInt32
    #   For each block:
    #     key_len:      UInt32
    #     first_key:    Bytes[key_len]
    #     block_offset: UInt64
    #     block_size:   UInt32
    #     entry_count:  UInt32
    #
    # [Bloom Filter] (at bloom_offset)
    #   Serialized BloomFilter bytes
    #
    # [Footer] (40 bytes at EOF)
    #   index_offset: UInt64 (8)
    #   index_size:   UInt32 (4)
    #   bloom_offset: UInt64 (8)
    #   bloom_size:   UInt32 (4)
    #   entry_count:  UInt64 (8)
    #   crc32:        UInt32 (4)  # CRC32 of first 32 bytes of footer
    #   magic:        "QSSM" (4)
    # ```
    module SSTable
      MAGIC              = "QSSM".to_slice
      FORMAT_VERSION     = 1_u32
      HEADER_SIZE        =     8
      FOOTER_SIZE        =    40
      ENTRY_HEADER_SIZE  =     9 # flags (1) + key_len (4) + val_len (4)
      FLAG_VALUE         =  0_u8
      FLAG_TOMBSTONE     =  1_u8
      DEFAULT_BLOCK_SIZE =  4096

      struct IndexEntry
        getter first_key : Bytes
        getter block_offset : UInt64
        getter block_size : UInt32
        getter entry_count : UInt32

        def initialize(
          @first_key : Bytes,
          @block_offset : UInt64,
          @block_size : UInt32,
          @entry_count : UInt32,
        )
        end
      end
    end

    # Streams sorted key-value / tombstone entries to a temporary file, builds
    # the sparse block index and `BloomFilter`, writes the checksummed footer,
    # and atomically renames into place on `#finish`.
    class SSTableWriter
      getter path : String
      getter entry_count : UInt64 = 0_u64

      @tmp_path : String
      @block_size : Int32
      @fsync : Bool
      @file : File
      @bloom : BloomFilter
      @index = [] of SSTable::IndexEntry
      @block_buf : Bytes
      @block_pos : Int32 = 0
      @block_first_key : Bytes? = nil
      @block_entry_count = 0_u32
      @last_key_buf = Bytes.new(256)
      @last_key_len = -1
      @bytes_written = 0_u64
      @finished = false

      def initialize(
        @path : String,
        expected_keys : Int32 = 1024,
        @block_size : Int32 = SSTable::DEFAULT_BLOCK_SIZE,
        bits_per_key : Int32 = BloomFilter::DEFAULT_BITS_PER_KEY,
        @fsync : Bool = false,
      )
        raise ArgumentError.new("block_size must be >= 64, got #{@block_size}") if @block_size < 64
        parent = File.dirname(@path)
        Dir.mkdir_p(parent) unless parent.empty? || Dir.exists?(parent)

        @tmp_path = "#{@path}.tmp"
        @bloom = BloomFilter.new(Math.max(1, expected_keys), bits_per_key)
        @block_buf = Bytes.new(@block_size + 512)
        @file = File.open(@tmp_path, "wb")
        @file.buffer_size = 65536

        begin
          header = uninitialized UInt8[SSTable::HEADER_SIZE]
          SSTable::MAGIC.copy_to(header.to_slice)
          IO::ByteFormat::LittleEndian.encode(SSTable::FORMAT_VERSION, header.to_slice[4, 4])
          @file.write(header.to_slice)
          @bytes_written = SSTable::HEADER_SIZE.to_u64
        rescue ex
          cleanup_tmp
          raise ex
        end
      end

      # Appends a sorted entry (`value == nil` writes a tombstone).
      # Keys must be added in strictly ascending lexicographical byte order.
      def add(key : Bytes, value : Bytes?) : Nil
        raise IO::Error.new("SSTableWriter already finished") if @finished

        if @last_key_len >= 0
          prev = Slice.new(@last_key_buf.to_unsafe, @last_key_len)
          if LSM.compare_bytes(key, prev) <= 0
            raise ArgumentError.new("SSTableWriter keys must be added in strictly ascending order")
          end
        end

        if key.size > @last_key_buf.size
          new_cap = @last_key_buf.size * 2
          new_cap = key.size if new_cap < key.size
          @last_key_buf = Bytes.new(new_cap)
        end
        key.copy_to(@last_key_buf) unless key.empty?
        @last_key_len = key.size

        if @block_first_key.nil?
          first_copy = Bytes.new(key.size)
          key.copy_to(first_copy) unless key.empty?
          @block_first_key = first_copy
        end

        flags = value.nil? ? SSTable::FLAG_TOMBSTONE : SSTable::FLAG_VALUE
        val_bytes = value || Bytes.empty
        entry_len = SSTable::ENTRY_HEADER_SIZE + key.size + val_bytes.size
        needed = @block_pos + entry_len
        if needed > @block_buf.size
          new_cap = @block_buf.size * 2
          new_cap = needed if new_cap < needed
          nb = Bytes.new(new_cap)
          nb.to_unsafe.copy_from(@block_buf.to_unsafe, @block_pos) if @block_pos > 0
          @block_buf = nb
        end

        bptr = @block_buf.to_unsafe + @block_pos
        bptr[0] = flags
        {% if flag?(:big_endian) %}
          IO::ByteFormat::LittleEndian.encode(key.size.to_u32, @block_buf[@block_pos + 1, 4])
          IO::ByteFormat::LittleEndian.encode(val_bytes.size.to_u32, @block_buf[@block_pos + 5, 4])
        {% else %}
          (bptr + 1).as(Pointer(UInt32)).value = key.size.to_u32
          (bptr + 5).as(Pointer(UInt32)).value = val_bytes.size.to_u32
        {% end %}
        (bptr + SSTable::ENTRY_HEADER_SIZE).copy_from(key.to_unsafe, key.size) unless key.empty?
        (bptr + SSTable::ENTRY_HEADER_SIZE + key.size).copy_from(val_bytes.to_unsafe, val_bytes.size) unless val_bytes.empty?
        @block_pos += entry_len

        @bloom.add(key)
        @block_entry_count += 1_u32
        @entry_count += 1_u64

        if @block_pos >= @block_size
          flush_block
        end
      end

      # Flushes remaining data, writes sparse index, Bloom filter, and footer,
      # fsyncs if enabled, and atomically renames the file to `@path`.
      # Returns total written file size in bytes.
      def finish : Int64
        raise IO::Error.new("SSTableWriter already finished") if @finished
        @finished = true

        begin
          flush_block if @block_entry_count > 0

          # Write sparse block index
          index_offset = @bytes_written
          index_io = IO::Memory.new(@index.size * 32 + 8)
          index_io.write_bytes(@index.size.to_u32, IO::ByteFormat::LittleEndian)
          @index.each do |entry|
            index_io.write_bytes(entry.first_key.size.to_u32, IO::ByteFormat::LittleEndian)
            index_io.write(entry.first_key) unless entry.first_key.empty?
            index_io.write_bytes(entry.block_offset, IO::ByteFormat::LittleEndian)
            index_io.write_bytes(entry.block_size, IO::ByteFormat::LittleEndian)
            index_io.write_bytes(entry.entry_count, IO::ByteFormat::LittleEndian)
          end
          index_bytes = index_io.to_slice
          @file.write(index_bytes)
          index_size = index_bytes.size.to_u32
          @bytes_written += index_size.to_u64

          # Write Bloom filter
          bloom_offset = @bytes_written
          bloom_bytes = @bloom.to_bytes
          @file.write(bloom_bytes)
          bloom_size = bloom_bytes.size.to_u32
          @bytes_written += bloom_size.to_u64

          # Write checksummed 40-byte footer
          footer = uninitialized UInt8[SSTable::FOOTER_SIZE]
          fslice = footer.to_slice
          IO::ByteFormat::LittleEndian.encode(index_offset, fslice[0, 8])
          IO::ByteFormat::LittleEndian.encode(index_size, fslice[8, 4])
          IO::ByteFormat::LittleEndian.encode(bloom_offset, fslice[12, 8])
          IO::ByteFormat::LittleEndian.encode(bloom_size, fslice[20, 4])
          IO::ByteFormat::LittleEndian.encode(@entry_count, fslice[24, 8])
          crc = Digest::CRC32.checksum(fslice[0, 32])
          IO::ByteFormat::LittleEndian.encode(crc, fslice[32, 4])
          SSTable::MAGIC.copy_to(fslice + 36)
          @file.write(fslice)
          @bytes_written += SSTable::FOOTER_SIZE.to_u64

          @file.flush
          @file.fsync if @fsync
          total_size = @bytes_written.to_i64
          @file.close

          File.rename(@tmp_path, @path)
          total_size
        rescue ex
          cleanup_tmp
          raise ex
        end
      end

      def abort : Nil
        return if @finished
        @finished = true
        cleanup_tmp
      end

      private def flush_block : Nil
        block_offset = @bytes_written
        block_bytes = Slice.new(@block_buf.to_unsafe, @block_pos)
        @file.write(block_bytes)
        @bytes_written += @block_pos.to_u64

        @index << SSTable::IndexEntry.new(
          first_key: @block_first_key.not_nil!,
          block_offset: block_offset,
          block_size: @block_pos.to_u32,
          entry_count: @block_entry_count,
        )

        @block_pos = 0
        @block_first_key = nil
        @block_entry_count = 0_u32
      end

      private def cleanup_tmp : Nil
        @file.close unless @file.closed?
      rescue
      ensure
        File.delete?(@tmp_path)
      end
    end

    # Thread-safe immutable SSTable reader using mmap zero-copy block access,
    # min/max key bounds pruning, Bloom filter rejection, and binary search
    # over the in-memory sparse block index.
    class SSTableReader
      getter path : String
      getter entry_count : UInt64
      getter file_size : Int64
      getter bloom_filter : BloomFilter
      getter? closed : Bool = false

      @file : File
      @index : Array(SSTable::IndexEntry)
      @first_key : Bytes = Bytes.empty
      @last_key : Bytes = Bytes.empty
      @mmap_ptr : Pointer(UInt8) = Pointer(UInt8).null
      @mmap_size : LibC::SizeT = 0_u64
      @mutex = Mutex.new

      def self.open(path : String) : SSTableReader
        new(path)
      end

      def initialize(@path : String)
        file = File.open(@path, "rb")
        mmap_ptr = Pointer(UInt8).null
        mmap_size = 0_u64

        file_size, entry_count, index, bloom_filter, first_key, last_key = begin
          fsize = file.size.to_i64
          min_size = (SSTable::HEADER_SIZE + SSTable::FOOTER_SIZE).to_i64
          if fsize < min_size
            raise IO::Error.new("Corrupted SSTable #{@path}: file too small (#{fsize} bytes)")
          end

          {% if flag?(:unix) %}
            mapped = LibC.mmap(
              Pointer(Void).null,
              fsize.to_u64,
              LibC::PROT_READ,
              LibC::MAP_PRIVATE,
              file.fd,
              0,
            )
            if mapped != LibC::MAP_FAILED
              mmap_ptr = mapped.as(Pointer(UInt8))
              mmap_size = fsize.to_u64
            end
          {% end %}

          if !mmap_ptr.null?
            raw = Slice.new(mmap_ptr, fsize.to_i32)

            unless raw[0, 4] == SSTable::MAGIC
              raise IO::Error.new("Invalid SSTable magic in header of #{@path}")
            end
            version = IO::ByteFormat::LittleEndian.decode(UInt32, raw[4, 4])
            unless version == SSTable::FORMAT_VERSION
              raise IO::Error.new("Unsupported SSTable version #{version} in #{@path}")
            end

            footer = raw[fsize - SSTable::FOOTER_SIZE, SSTable::FOOTER_SIZE]
            unless footer[36, 4] == SSTable::MAGIC
              raise IO::Error.new("Invalid SSTable magic in footer of #{@path}")
            end
            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, footer[32, 4])
            computed_crc = Digest::CRC32.checksum(footer[0, 32])
            unless stored_crc == computed_crc
              raise IO::Error.new("Corrupted SSTable footer CRC32 in #{@path}")
            end

            index_offset = IO::ByteFormat::LittleEndian.decode(UInt64, footer[0, 8])
            index_size = IO::ByteFormat::LittleEndian.decode(UInt32, footer[8, 4])
            bloom_offset = IO::ByteFormat::LittleEndian.decode(UInt64, footer[12, 8])
            bloom_size = IO::ByteFormat::LittleEndian.decode(UInt32, footer[20, 4])
            entries = IO::ByteFormat::LittleEndian.decode(UInt64, footer[24, 8])

            decoded_index = decode_index(raw[index_offset.to_i64, index_size.to_i32])
            decoded_bloom = BloomFilter.from_bytes(raw[bloom_offset.to_i64, bloom_size.to_i32])

            fk = decoded_index.empty? ? Bytes.empty : decoded_index[0].first_key
            lk = if decoded_index.empty?
                   Bytes.empty
                 else
                   last_meta = decoded_index.last
                   extract_last_key(mmap_ptr + last_meta.block_offset, last_meta.entry_count)
                 end

            {fsize, entries, decoded_index, decoded_bloom, fk, lk}
          else
            # Fallback for non-unix or failed mmap
            header = Bytes.new(SSTable::HEADER_SIZE)
            file.read_fully(header)
            unless header[0, 4] == SSTable::MAGIC
              raise IO::Error.new("Invalid SSTable magic in header of #{@path}")
            end
            version = IO::ByteFormat::LittleEndian.decode(UInt32, header[4, 4])
            unless version == SSTable::FORMAT_VERSION
              raise IO::Error.new("Unsupported SSTable version #{version} in #{@path}")
            end

            file.seek(fsize - SSTable::FOOTER_SIZE, IO::Seek::Set)
            footer = Bytes.new(SSTable::FOOTER_SIZE)
            file.read_fully(footer)
            unless footer[36, 4] == SSTable::MAGIC
              raise IO::Error.new("Invalid SSTable magic in footer of #{@path}")
            end

            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, footer[32, 4])
            computed_crc = Digest::CRC32.checksum(footer[0, 32])
            unless stored_crc == computed_crc
              raise IO::Error.new("Corrupted SSTable footer CRC32 in #{@path}")
            end

            index_offset = IO::ByteFormat::LittleEndian.decode(UInt64, footer[0, 8])
            index_size = IO::ByteFormat::LittleEndian.decode(UInt32, footer[8, 4])
            bloom_offset = IO::ByteFormat::LittleEndian.decode(UInt64, footer[12, 8])
            bloom_size = IO::ByteFormat::LittleEndian.decode(UInt32, footer[20, 4])
            entries = IO::ByteFormat::LittleEndian.decode(UInt64, footer[24, 8])

            file.seek(index_offset.to_i64, IO::Seek::Set)
            index_bytes = Bytes.new(index_size.to_i32)
            file.read_fully(index_bytes)
            decoded_index = decode_index(index_bytes)

            file.seek(bloom_offset.to_i64, IO::Seek::Set)
            bloom_bytes = Bytes.new(bloom_size.to_i32)
            file.read_fully(bloom_bytes)
            decoded_bloom = BloomFilter.from_bytes(bloom_bytes)

            fk = decoded_index.empty? ? Bytes.empty : decoded_index[0].first_key
            lk = if decoded_index.empty?
                   Bytes.empty
                 else
                   last_meta = decoded_index.last
                   file.seek(last_meta.block_offset.to_i64, IO::Seek::Set)
                   last_block = Bytes.new(last_meta.block_size.to_i32)
                   file.read_fully(last_block)
                   extract_last_key(last_block.to_unsafe, last_meta.entry_count)
                 end

            {fsize, entries, decoded_index, decoded_bloom, fk, lk}
          end
        rescue ex
          {% if flag?(:unix) %}
            if !mmap_ptr.null?
              LibC.munmap(mmap_ptr.as(Pointer(Void)), mmap_size)
            end
          {% end %}
          file.close unless file.closed?
          raise ex
        end

        @file = file
        @mmap_ptr = mmap_ptr
        @mmap_size = mmap_size
        @file_size = file_size
        @entry_count = entry_count
        @index = index
        @bloom_filter = bloom_filter
        @first_key = first_key
        @last_key = last_key
      end

      def finalize : Nil
        unmap!
      end

      def block_count : Int32
        @index.size
      end

      # Returns `true` if `key` falls within `[first_key, last_key]` of this SSTable.
      @[AlwaysInline]
      def key_in_range?(key : Bytes) : Bool
        return false if @index.empty?
        LSM.compare_bytes(key, @first_key) >= 0 && LSM.compare_bytes(key, @last_key) <= 0
      end

      # Point lookup returning `{found, value_or_nil_tombstone}`:
      # - `{false, nil}`: key is not in this SSTable
      # - `{true, Bytes}`: key found with live value
      # - `{true, nil}`: key found as a tombstone (deleted)
      def get(key : Bytes) : {Bool, Bytes?}
        raise IO::Error.new("SSTableReader is closed") if @closed
        return {false, nil} if @index.empty?
        return {false, nil} if LSM.compare_bytes(key, @first_key) < 0 || LSM.compare_bytes(key, @last_key) > 0
        return {false, nil} unless @bloom_filter.might_contain?(key)

        lookup_in_blocks(key)
      end

      # Point lookup reusing precomputed Bloom filter hashes `(h1, h2)` after
      # O(1) min/max key bounds pruning.
      protected def get_with_hashes(key : Bytes, h1 : UInt64, h2 : UInt64) : {Bool, Bytes?}
        raise IO::Error.new("SSTableReader is closed") if @closed
        return {false, nil} if @index.empty?
        return {false, nil} if LSM.compare_bytes(key, @first_key) < 0 || LSM.compare_bytes(key, @last_key) > 0
        return {false, nil} unless @bloom_filter.might_contain_hashes?(h1, h2)

        lookup_in_blocks(key)
      end

      @[AlwaysInline]
      private def lookup_in_blocks(key : Bytes) : {Bool, Bytes?}
        block_idx = find_block_for_key(key)
        return {false, nil} if block_idx < 0

        meta = @index.to_unsafe[block_idx]
        if !@mmap_ptr.null?
          scan_block_ptr(@mmap_ptr + meta.block_offset, meta.entry_count, key)
        else
          block = read_block_fallback(meta)
          scan_block_ptr(block.to_unsafe, meta.entry_count, key)
        end
      end

      # Iterates entries in `[start_key, end_key)` (or inclusive if `end_inclusive`
      # is true) in ascending key order, yielding copied `{key, value_or_nil_tombstone}`.
      def each_entry(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
        & : Bytes, Bytes? ->
      ) : Nil
        each_entry_view(start_key, end_key, end_inclusive) do |k, v|
          yield copy_slice(k), (v ? copy_slice(v) : nil)
        end
      end

      # Zero-copy range iterator yielding `Bytes` slices directly backed by the
      # mapped SSTable (or temporary block buffer). Callers must not retain the
      # yielded slices past `close` without copying.
      protected def each_entry_view(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
        & : Bytes, Bytes? ->
      ) : Nil
        raise IO::Error.new("SSTableReader is closed") if @closed
        return if @index.empty?

        if sk = start_key
          return if LSM.compare_bytes(sk, @last_key) > 0
        end
        if ek = end_key
          cmp = LSM.compare_bytes(@first_key, ek)
          return if end_inclusive ? cmp > 0 : cmp >= 0
        end

        block_idx = if sk = start_key
                      idx = find_block_for_key(sk)
                      idx < 0 ? 0 : idx
                    else
                      0
                    end

        idx_ptr = @index.to_unsafe
        idx_size = @index.size
        mmap_ptr = @mmap_ptr
        use_mmap = !mmap_ptr.null?

        while block_idx < idx_size
          meta = idx_ptr[block_idx]
          if ek = end_key
            cmp = LSM.compare_bytes(meta.first_key, ek)
            break if end_inclusive ? cmp > 0 : cmp >= 0
          end

          bptr = use_mmap ? (mmap_ptr + meta.block_offset) : read_block_fallback(meta).to_unsafe
          offset = 0
          done = false
          count = meta.entry_count
          i = 0_u32

          while i < count
            flags = bptr[offset]
            key_len = decode_u32_le(bptr + offset + 1).to_i32
            val_len = decode_u32_le(bptr + offset + 5).to_i32
            offset += SSTable::ENTRY_HEADER_SIZE

            entry_key = Slice.new(bptr + offset, key_len)
            offset += key_len

            entry_val : Bytes? = if flags == SSTable::FLAG_TOMBSTONE
              offset += val_len
              nil
            else
              v = Slice.new(bptr + offset, val_len)
              offset += val_len
              v
            end

            i += 1_u32

            if sk = start_key
              next if LSM.compare_bytes(entry_key, sk) < 0
            end

            if ek = end_key
              cmp = LSM.compare_bytes(entry_key, ek)
              if end_inclusive ? cmp > 0 : cmp >= 0
                done = true
                break
              end
            end

            yield entry_key, entry_val
          end

          break if done
          block_idx += 1
        end
      end

      # Returns all entries in `[start_key, end_key)` (or inclusive if
      # `end_inclusive` is true) as `Array({Bytes, Bytes?})`, where `nil` value
      # indicates a tombstone.
      def scan(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Array({Bytes, Bytes?})
        result = [] of {Bytes, Bytes?}
        each_entry(start_key, end_key, end_inclusive) do |k, v|
          result << {k, v}
        end
        result
      end

      # Zero-copy range scan used internally by `LSM::Engine` before final merge copy.
      protected def scan_views(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
      ) : Array({Bytes, Bytes?})
        result = [] of {Bytes, Bytes?}
        each_entry_view(start_key, end_key, end_inclusive) do |k, v|
          result << {k, v}
        end
        result
      end

      def close : Nil
        @mutex.synchronize do
          return if @closed
          @closed = true
          unmap!
          @file.close
        end
      end

      private def unmap! : Nil
        {% if flag?(:unix) %}
          unless @mmap_ptr.null?
            LibC.munmap(@mmap_ptr.as(Pointer(Void)), @mmap_size)
            @mmap_ptr = Pointer(UInt8).null
            @mmap_size = 0_u64
          end
        {% end %}
      end

      # Binary search returning the largest block index with `first_key <= key`,
      # or `-1` if `key < @index[0].first_key`.
      @[AlwaysInline]
      private def find_block_for_key(key : Bytes) : Int32
        idx_ptr = @index.to_unsafe
        return -1 if LSM.compare_bytes(key, idx_ptr[0].first_key) < 0

        lo = 0
        hi = @index.size - 1
        ans = 0
        while lo <= hi
          mid = lo + ((hi - lo) >> 1)
          cmp = LSM.compare_bytes(idx_ptr[mid].first_key, key)
          if cmp <= 0
            ans = mid
            lo = mid + 1
          else
            hi = mid - 1
          end
        end
        ans
      end

      private def read_block_fallback(meta : SSTable::IndexEntry) : Bytes
        buf = Bytes.new(meta.block_size.to_i32)
        @mutex.synchronize do
          raise IO::Error.new("SSTableReader is closed") if @closed
          @file.seek(meta.block_offset.to_i64, IO::Seek::Set)
          @file.read_fully(buf)
        end
        buf
      end

      @[AlwaysInline]
      private def scan_block_ptr(bptr : Pointer(UInt8), count : UInt32, key : Bytes) : {Bool, Bytes?}
        kptr = key.to_unsafe
        klen = key.size
        offset = 0
        i = 0_u32
        while i < count
          flags = bptr[offset]
          key_len = decode_u32_le(bptr + offset + 1).to_i32
          val_len = decode_u32_le(bptr + offset + 5).to_i32
          offset += SSTable::ENTRY_HEADER_SIZE

          ekptr = bptr + offset
          offset += key_len

          min_len = key_len < klen ? key_len : klen
          cmp = min_len > 0 ? ekptr.memcmp(kptr, min_len) : 0
          cmp = key_len <=> klen if cmp == 0

          if cmp == 0
            if flags == SSTable::FLAG_TOMBSTONE
              return {true, nil}
            else
              return {true, copy_slice(Slice.new(bptr + offset, val_len))}
            end
          elsif cmp > 0
            return {false, nil}
          end

          offset += val_len
          i += 1_u32
        end
        {false, nil}
      end

      private def extract_last_key(bptr : Pointer(UInt8), count : UInt32) : Bytes
        offset = 0
        last_kptr = bptr
        last_klen = 0
        count.times do
          key_len = decode_u32_le(bptr + offset + 1).to_i32
          val_len = decode_u32_le(bptr + offset + 5).to_i32
          offset += SSTable::ENTRY_HEADER_SIZE
          last_kptr = bptr + offset
          last_klen = key_len
          offset += key_len + val_len
        end
        copy_slice(Slice.new(last_kptr, last_klen))
      end

      @[AlwaysInline]
      private def decode_u32_le(ptr : Pointer(UInt8)) : UInt32
        {% if flag?(:big_endian) %}
          IO::ByteFormat::LittleEndian.decode(UInt32, Slice.new(ptr, 4))
        {% else %}
          ptr.as(Pointer(UInt32)).value
        {% end %}
      end

      private def decode_index(bytes : Bytes) : Array(SSTable::IndexEntry)
        raise IO::Error.new("Truncated SSTable index") if bytes.size < 4
        count = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, 4]).to_i32
        offset = 4
        entries = Array(SSTable::IndexEntry).new(count)
        count.times do
          key_len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[offset, 4]).to_i32
          offset += 4
          first_key = copy_slice(bytes[offset, key_len])
          offset += key_len
          block_offset = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[offset, 8])
          offset += 8
          block_size = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[offset, 4])
          offset += 4
          entry_count = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[offset, 4])
          offset += 4
          entries << SSTable::IndexEntry.new(first_key, block_offset, block_size, entry_count)
        end
        entries
      end

      @[AlwaysInline]
      private def copy_slice(src : Bytes) : Bytes
        return Bytes.empty if src.empty?
        dst = Bytes.new(src.size)
        src.copy_to(dst)
        dst
      end
    end
  end
end
