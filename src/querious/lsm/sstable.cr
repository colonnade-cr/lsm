require "digest/crc32"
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
      @block_buf = IO::Memory.new
      @block_first_key : Bytes? = nil
      @block_entry_count = 0_u32
      @last_key : Bytes? = nil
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
        @file = File.open(@tmp_path, "wb")

        begin
          header = Bytes.new(SSTable::HEADER_SIZE)
          SSTable::MAGIC.copy_to(header)
          IO::ByteFormat::LittleEndian.encode(SSTable::FORMAT_VERSION, header[4, 4])
          @file.write(header)
        rescue ex
          cleanup_tmp
          raise ex
        end
      end

      # Appends a sorted entry (`value == nil` writes a tombstone).
      # Keys must be added in strictly ascending lexicographical byte order.
      def add(key : Bytes, value : Bytes?) : Nil
        raise IO::Error.new("SSTableWriter already finished") if @finished

        if prev = @last_key
          if LSM.compare_bytes(key, prev) <= 0
            raise ArgumentError.new("SSTableWriter keys must be added in strictly ascending order")
          end
        end

        key_copy = Bytes.new(key.size)
        key.copy_to(key_copy) unless key.empty?
        @last_key = key_copy

        if @block_first_key.nil?
          @block_first_key = key_copy
        end

        flags = value.nil? ? SSTable::FLAG_TOMBSTONE : SSTable::FLAG_VALUE
        val_bytes = value || Bytes.empty

        entry_header = uninitialized UInt8[SSTable::ENTRY_HEADER_SIZE]
        entry_header[0] = flags
        IO::ByteFormat::LittleEndian.encode(key.size.to_u32, entry_header.to_slice[1, 4])
        IO::ByteFormat::LittleEndian.encode(val_bytes.size.to_u32, entry_header.to_slice[5, 4])

        @block_buf.write(entry_header.to_slice)
        @block_buf.write(key) unless key.empty?
        @block_buf.write(val_bytes) unless val_bytes.empty?

        @bloom.add(key)
        @block_entry_count += 1_u32
        @entry_count += 1_u64

        if @block_buf.size >= @block_size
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
          index_offset = @file.pos.to_u64
          index_io = IO::Memory.new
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

          # Write Bloom filter
          bloom_offset = @file.pos.to_u64
          bloom_bytes = @bloom.to_bytes
          @file.write(bloom_bytes)
          bloom_size = bloom_bytes.size.to_u32

          # Write checksummed 40-byte footer
          footer = Bytes.new(SSTable::FOOTER_SIZE)
          IO::ByteFormat::LittleEndian.encode(index_offset, footer[0, 8])
          IO::ByteFormat::LittleEndian.encode(index_size, footer[8, 4])
          IO::ByteFormat::LittleEndian.encode(bloom_offset, footer[12, 8])
          IO::ByteFormat::LittleEndian.encode(bloom_size, footer[20, 4])
          IO::ByteFormat::LittleEndian.encode(@entry_count, footer[24, 8])
          crc = Digest::CRC32.checksum(footer[0, 32])
          IO::ByteFormat::LittleEndian.encode(crc, footer[32, 4])
          SSTable::MAGIC.copy_to(footer + 36)
          @file.write(footer)

          @file.flush
          @file.fsync if @fsync
          total_size = @file.pos.to_i64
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
        block_offset = @file.pos.to_u64
        block_bytes = @block_buf.to_slice
        @file.write(block_bytes)

        @index << SSTable::IndexEntry.new(
          first_key: @block_first_key.not_nil!,
          block_offset: block_offset,
          block_size: block_bytes.size.to_u32,
          entry_count: @block_entry_count,
        )

        @block_buf.clear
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

    # Thread-safe immutable SSTable reader using Bloom filter rejection +
    # binary search over the in-memory sparse block index.
    class SSTableReader
      getter path : String
      getter entry_count : UInt64
      getter file_size : Int64
      getter bloom_filter : BloomFilter
      getter? closed : Bool = false

      @file : File
      @index : Array(SSTable::IndexEntry)
      @mutex = Mutex.new

      def self.open(path : String) : SSTableReader
        new(path)
      end

      def initialize(@path : String)
        file = File.open(@path, "rb")
        file_size, entry_count, index, bloom_filter = begin
          fsize = file.size.to_i64
          min_size = (SSTable::HEADER_SIZE + SSTable::FOOTER_SIZE).to_i64
          if fsize < min_size
            raise IO::Error.new("Corrupted SSTable #{@path}: file too small (#{fsize} bytes)")
          end

          # Validate header
          header = Bytes.new(SSTable::HEADER_SIZE)
          file.read_fully(header)
          unless header[0, 4] == SSTable::MAGIC
            raise IO::Error.new("Invalid SSTable magic in header of #{@path}")
          end
          version = IO::ByteFormat::LittleEndian.decode(UInt32, header[4, 4])
          unless version == SSTable::FORMAT_VERSION
            raise IO::Error.new("Unsupported SSTable version #{version} in #{@path}")
          end

          # Read and validate footer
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

          # Load sparse block index
          file.seek(index_offset.to_i64, IO::Seek::Set)
          index_bytes = Bytes.new(index_size.to_i32)
          file.read_fully(index_bytes)
          decoded_index = decode_index(index_bytes)

          # Load Bloom filter
          file.seek(bloom_offset.to_i64, IO::Seek::Set)
          bloom_bytes = Bytes.new(bloom_size.to_i32)
          file.read_fully(bloom_bytes)
          decoded_bloom = BloomFilter.from_bytes(bloom_bytes)

          {fsize, entries, decoded_index, decoded_bloom}
        rescue ex
          file.close unless file.closed?
          raise ex
        end

        @file = file
        @file_size = file_size
        @entry_count = entry_count
        @index = index
        @bloom_filter = bloom_filter
      end

      def block_count : Int32
        @index.size
      end

      # Point lookup returning `{found, value_or_nil_tombstone}`:
      # - `{false, nil}`: key is not in this SSTable
      # - `{true, Bytes}`: key found with live value
      # - `{true, nil}`: key found as a tombstone (deleted)
      def get(key : Bytes) : {Bool, Bytes?}
        return {false, nil} if @index.empty?
        return {false, nil} unless @bloom_filter.might_contain?(key)

        block_idx = find_block_for_key(key)
        return {false, nil} if block_idx < 0

        block = read_block(@index[block_idx])
        scan_block_for_key(block, @index[block_idx].entry_count, key)
      end

      # Iterates entries in `[start_key, end_key)` (or inclusive if `end_inclusive`
      # is true) in ascending key order, yielding `{key, value_or_nil_tombstone}`.
      def each_entry(
        start_key : Bytes? = nil,
        end_key : Bytes? = nil,
        end_inclusive : Bool = false,
        & : Bytes, Bytes? ->
      ) : Nil
        return if @index.empty?

        block_idx = if sk = start_key
                      idx = find_block_for_key(sk)
                      idx < 0 ? 0 : idx
                    else
                      0
                    end

        while block_idx < @index.size
          meta = @index[block_idx]
          if ek = end_key
            cmp = LSM.compare_bytes(meta.first_key, ek)
            break if end_inclusive ? cmp > 0 : cmp >= 0
          end

          block = read_block(meta)
          offset = 0
          done = false

          meta.entry_count.times do
            flags = block[offset]
            key_len = IO::ByteFormat::LittleEndian.decode(UInt32, block[offset + 1, 4]).to_i32
            val_len = IO::ByteFormat::LittleEndian.decode(UInt32, block[offset + 5, 4]).to_i32
            offset += SSTable::ENTRY_HEADER_SIZE

            entry_key = copy_slice(block[offset, key_len])
            offset += key_len

            entry_val : Bytes? = if flags == SSTable::FLAG_TOMBSTONE
              offset += val_len
              nil
            else
              v = copy_slice(block[offset, val_len])
              offset += val_len
              v
            end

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

      def close : Nil
        @mutex.synchronize do
          return if @closed
          @file.close
          @closed = true
        end
      end

      # Binary search returning the largest block index with `first_key <= key`,
      # or `-1` if `key < @index[0].first_key`.
      private def find_block_for_key(key : Bytes) : Int32
        return -1 if LSM.compare_bytes(key, @index[0].first_key) < 0

        lo = 0
        hi = @index.size - 1
        ans = 0
        while lo <= hi
          mid = lo + ((hi - lo) >> 1)
          cmp = LSM.compare_bytes(@index[mid].first_key, key)
          if cmp <= 0
            ans = mid
            lo = mid + 1
          else
            hi = mid - 1
          end
        end
        ans
      end

      private def read_block(meta : SSTable::IndexEntry) : Bytes
        buf = Bytes.new(meta.block_size.to_i32)
        @mutex.synchronize do
          raise IO::Error.new("SSTableReader is closed") if @closed
          @file.seek(meta.block_offset.to_i64, IO::Seek::Set)
          @file.read_fully(buf)
        end
        buf
      end

      private def scan_block_for_key(block : Bytes, count : UInt32, key : Bytes) : {Bool, Bytes?}
        offset = 0
        count.times do
          flags = block[offset]
          key_len = IO::ByteFormat::LittleEndian.decode(UInt32, block[offset + 1, 4]).to_i32
          val_len = IO::ByteFormat::LittleEndian.decode(UInt32, block[offset + 5, 4]).to_i32
          offset += SSTable::ENTRY_HEADER_SIZE

          entry_key = block[offset, key_len]
          offset += key_len

          cmp = LSM.compare_bytes(entry_key, key)
          if cmp == 0
            if flags == SSTable::FLAG_TOMBSTONE
              return {true, nil}
            else
              return {true, copy_slice(block[offset, val_len])}
            end
          elsif cmp > 0
            return {false, nil}
          end

          offset += val_len
        end
        {false, nil}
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
