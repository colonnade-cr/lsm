require "digest/crc32"

module Querious
  module LSM
    # Append-only Write-Ahead Log (WAL) providing crash durability for `LSM::Engine`.
    #
    # On-disk record layout (little-endian):
    # ```
    # [op : UInt8 (Put=1 | Delete=2)]
    # [key_len : UInt32]
    # [val_len : UInt32]
    # [key : Bytes[key_len]]
    # [val : Bytes[val_len]]
    # [crc32 : UInt32]  # IEEE CRC32 over op + key_len + val_len + key + val
    # ```
    #
    # Crash recovery (`#replay`) validates every record's framing and CRC32 and
    # stops gracefully at any torn or corrupted tail record.
    class WriteAheadLog
      enum Op : UInt8
        Put    = 1
        Delete = 2
      end

      struct Entry
        getter op : Op
        getter key : Bytes
        getter value : Bytes

        def initialize(@op : Op, @key : Bytes, @value : Bytes)
        end

        def put? : Bool
          @op.put?
        end

        def delete? : Bool
          @op.delete?
        end
      end

      HEADER_SIZE  = 9 # op (1) + key_len (4) + val_len (4)
      TRAILER_SIZE = 4 # crc32 (4)

      getter path : String
      getter? fsync : Bool
      getter? closed : Bool = false

      @file : File
      @mutex = Mutex.new

      def initialize(@path : String, @fsync : Bool = false)
        parent = File.dirname(@path)
        Dir.mkdir_p(parent) unless parent.empty? || Dir.exists?(parent)
        @file = File.open(@path, "a+")
        @file.seek(0, IO::Seek::End)
      end

      # Appends a `Put` record to the WAL.
      def append_put(key : Bytes, value : Bytes) : Nil
        append(Op::Put, key, value)
      end

      # Appends a `Delete` (tombstone) record to the WAL.
      def append_delete(key : Bytes) : Nil
        append(Op::Delete, key, Bytes.empty)
      end

      # Appends a framed, CRC32-checksummed record to the WAL in a single write.
      def append(op : Op, key : Bytes, value : Bytes = Bytes.empty) : Nil
        @mutex.synchronize do
          raise IO::Error.new("WriteAheadLog is closed") if @closed

          val_slice = op.delete? ? Bytes.empty : value
          payload_len = HEADER_SIZE + key.size + val_slice.size
          record = Bytes.new(payload_len + TRAILER_SIZE)

          record[0] = op.value
          IO::ByteFormat::LittleEndian.encode(key.size.to_u32, record[1, 4])
          IO::ByteFormat::LittleEndian.encode(val_slice.size.to_u32, record[5, 4])
          key.copy_to(record + HEADER_SIZE) unless key.empty?
          val_slice.copy_to(record + HEADER_SIZE + key.size) unless val_slice.empty?

          crc = Digest::CRC32.checksum(record[0, payload_len])
          IO::ByteFormat::LittleEndian.encode(crc, record[payload_len, TRAILER_SIZE])

          @file.seek(0, IO::Seek::End)
          @file.write(record)
          @file.flush
          @file.fsync if @fsync
        end
      end

      # Flushes and fsyncs the underlying WAL file.
      def sync : Nil
        @mutex.synchronize do
          return if @closed
          @file.flush
          @file.fsync
        end
      end

      # Returns the current WAL file size in bytes.
      def size : Int64
        @mutex.synchronize do
          return 0_i64 if @closed
          @file.flush
          @file.size.to_i64
        end
      end

      # Truncates the WAL to zero bytes (called after a durable MemTable flush).
      def truncate : Nil
        @mutex.synchronize do
          raise IO::Error.new("WriteAheadLog is closed") if @closed
          @file.flush
          @file.truncate(0)
          @file.seek(0, IO::Seek::Set)
          @file.fsync if @fsync
        end
      end

      # Closes the WAL idempotently.
      def close : Nil
        @mutex.synchronize do
          return if @closed
          @file.flush
          @file.fsync if @fsync
          @file.close
          @closed = true
        end
      end

      # Replays all valid records from `path`, stopping gracefully at any torn or
      # corrupted tail record. When `repair` is true, truncates any torn tail
      # bytes after the last valid record so future appends remain cleanly aligned.
      def self.replay(path : String, repair : Bool = false, & : Entry ->) : Int64
        return 0_i64 unless File.exists?(path)

        valid_offset = 0_i64
        file_size = File.size(path).to_i64

        File.open(path, "rb") do |file|
          header = Bytes.new(HEADER_SIZE)
          crc_buf = Bytes.new(TRAILER_SIZE)

          while valid_offset < file_size
            remaining = file_size - valid_offset
            break if remaining < HEADER_SIZE + TRAILER_SIZE

            read_bytes = read_exact(file, header)
            break if read_bytes < HEADER_SIZE

            op_byte = header[0]
            op = Op.from_value?(op_byte)
            break unless op

            key_len = IO::ByteFormat::LittleEndian.decode(UInt32, header[1, 4]).to_i64
            val_len = IO::ByteFormat::LittleEndian.decode(UInt32, header[5, 4]).to_i64
            break if op.delete? && val_len != 0_i64

            record_total = HEADER_SIZE.to_i64 + key_len + val_len + TRAILER_SIZE.to_i64
            break if record_total > remaining

            key = Bytes.new(key_len.to_i32)
            if key_len > 0
              break if read_exact(file, key) < key_len
            end

            val = Bytes.new(val_len.to_i32)
            if val_len > 0
              break if read_exact(file, val) < val_len
            end

            break if read_exact(file, crc_buf) < TRAILER_SIZE
            stored_crc = IO::ByteFormat::LittleEndian.decode(UInt32, crc_buf)

            crc = Digest::CRC32.initial
            crc = Digest::CRC32.update(header, crc)
            crc = Digest::CRC32.update(key, crc) unless key.empty?
            crc = Digest::CRC32.update(val, crc) unless val.empty?

            break unless crc == stored_crc

            valid_offset += record_total
            yield Entry.new(op, key, val)
          end
        end

        if repair && valid_offset < file_size
          File.open(path, "r+") do |file|
            file.truncate(valid_offset)
            file.flush
          end
        end

        valid_offset
      end

      # Replays all valid records from `path` into an `Array(Entry)`.
      def self.replay(path : String, repair : Bool = false) : Array(Entry)
        entries = [] of Entry
        replay(path, repair: repair) { |entry| entries << entry }
        entries
      end

      private def self.read_exact(io : IO, buf : Bytes) : Int32
        total = 0
        while total < buf.size
          n = io.read(buf[total, buf.size - total])
          break if n == 0
          total += n
        end
        total
      end
    end
  end
end
