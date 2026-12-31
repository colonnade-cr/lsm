require "queryflow-engine"

module QueryFlow
  module LSM
    # Order-preserving binary primary-key codec so unsigned `memcmp` over
    # encoded keys matches SQL ascending order across all scalar types.
    module KeyCodec
      extend self

      # Encodes a scalar primary-key `value` of `data_type` into an order-preserving byte slice.
      # Raises `ArgumentError` if `value` is null.
      #
      # ```
      # k1 = QueryFlow::LSM::KeyCodec.encode_scalar(-5_i64, Arrow::DataType.int64)
      # k2 = QueryFlow::LSM::KeyCodec.encode_scalar(5_i64, Arrow::DataType.int64)
      # QueryFlow::LSM.compare_bytes(k1, k2) < 0 # => true
      # ```
      def encode_scalar(value : ScalarValue | ScalarValue::RawValue, data_type : Arrow::DataType) : Bytes
        scalar = ScalarValue.from(value).cast_to(data_type)
        raw = scalar.value
        raise ArgumentError.new("Primary key value cannot be null") if raw.nil?

        case data_type.kind
        when .boolean?
          b = raw.as(Bool)
          Bytes[b ? 1_u8 : 0_u8]
        when .int8?
          encode_u8(raw.as(Int8).unsafe_as(UInt8) ^ 0x80_u8)
        when .int16?
          encode_be16(raw.as(Int16).unsafe_as(UInt16) ^ 0x8000_u16)
        when .int32?, .date32?
          encode_be32(raw.as(Int32).unsafe_as(UInt32) ^ 0x8000_0000_u32)
        when .int64?, .timestamp?, .duration?
          encode_be64(raw.as(Int64).unsafe_as(UInt64) ^ 0x8000_0000_0000_0000_u64)
        when .uint8?
          encode_u8(raw.as(UInt8))
        when .uint16?
          encode_be16(raw.as(UInt16))
        when .uint32?
          encode_be32(raw.as(UInt32))
        when .uint64?
          encode_be64(raw.as(UInt64))
        when .float32?
          bits = Arrow::RowEncoder.canonical_f32_bits(raw.as(Float32))
          ordered = (bits & 0x8000_0000_u32) != 0_u32 ? ~bits : (bits ^ 0x8000_0000_u32)
          encode_be32(ordered)
        when .float64?
          bits = Arrow::RowEncoder.canonical_f64_bits(raw.as(Float64))
          ordered = (bits & 0x8000_0000_0000_0000_u64) != 0_u64 ? ~bits : (bits ^ 0x8000_0000_0000_0000_u64)
          encode_be64(ordered)
        when .utf8_view?
          str = raw.as(String)
          slice = str.to_slice
          buf = Bytes.new(slice.size)
          slice.copy_to(buf) unless slice.empty?
          buf
        else
          raise UnsupportedError.new("LsmTable primary key does not support type #{data_type}")
        end
      end

      # Encodes the non-null primary-key value at `row` of `col` into an order-preserving byte slice.
      # Raises `ArgumentError` if `col.null?(row)` is `true`.
      def encode_from_column(col : Arrow::ColumnArray, row : Int32) : Bytes
        raise ArgumentError.new("Primary key value at row #{row} cannot be null") if col.null?(row)

        case col
        when Arrow::BooleanArray
          Bytes[col.raw_value(row) ? 1_u8 : 0_u8]
        when Arrow::Int8Array
          encode_u8(col.raw_value(row).unsafe_as(UInt8) ^ 0x80_u8)
        when Arrow::Int16Array
          encode_be16(col.raw_value(row).unsafe_as(UInt16) ^ 0x8000_u16)
        when Arrow::Int32Array
          encode_be32(col.raw_value(row).unsafe_as(UInt32) ^ 0x8000_0000_u32)
        when Arrow::Int64Array
          encode_be64(col.raw_value(row).unsafe_as(UInt64) ^ 0x8000_0000_0000_0000_u64)
        when Arrow::UInt8Array
          encode_u8(col.raw_value(row))
        when Arrow::UInt16Array
          encode_be16(col.raw_value(row))
        when Arrow::UInt32Array
          encode_be32(col.raw_value(row))
        when Arrow::UInt64Array
          encode_be64(col.raw_value(row))
        when Arrow::Float32Array
          bits = Arrow::RowEncoder.canonical_f32_bits(col.raw_value(row))
          ordered = (bits & 0x8000_0000_u32) != 0_u32 ? ~bits : (bits ^ 0x8000_0000_u32)
          encode_be32(ordered)
        when Arrow::Float64Array
          bits = Arrow::RowEncoder.canonical_f64_bits(col.raw_value(row))
          ordered = (bits & 0x8000_0000_0000_0000_u64) != 0_u64 ? ~bits : (bits ^ 0x8000_0000_0000_0000_u64)
          encode_be64(ordered)
        when Arrow::Utf8ViewArray
          src = col.raw_bytes(row)
          buf = Bytes.new(src.size)
          src.copy_to(buf) unless src.empty?
          buf
        else
          raise UnsupportedError.new("LsmTable primary key does not support #{col.class}")
        end
      end

      @[AlwaysInline]
      private def encode_u8(v : UInt8) : Bytes
        Bytes[v]
      end

      @[AlwaysInline]
      private def encode_be16(v : UInt16) : Bytes
        buf = Bytes.new(2)
        IO::ByteFormat::BigEndian.encode(v, buf)
        buf
      end

      @[AlwaysInline]
      private def encode_be32(v : UInt32) : Bytes
        buf = Bytes.new(4)
        IO::ByteFormat::BigEndian.encode(v, buf)
        buf
      end

      @[AlwaysInline]
      private def encode_be64(v : UInt64) : Bytes
        buf = Bytes.new(8)
        IO::ByteFormat::BigEndian.encode(v, buf)
        buf
      end
    end

    # Single-row binary codec wire-compatible with `Arrow::RowEncoder`.
    module RowCodec
      extend self

      # Encodes typed scalar row values into canonical `RowEncoder` wire bytes.
      def encode_row(schema : Arrow::Schema, values : Array(ScalarValue)) : Bytes
        unless values.size == schema.size
          raise SchemaError.new("Row has #{values.size} values, expected #{schema.size} for schema #{schema}")
        end

        io = IO::Memory.new
        schema.fields.each_with_index do |field, idx|
          scalar = values[idx].cast_to(field.data_type)
          raw = scalar.value
          if raw.nil?
            unless field.nullable?
              raise SchemaError.new("Non-nullable column #{field.name.inspect} cannot be null")
            end
            io.write_byte(0_u8)
            next
          end

          io.write_byte(1_u8)
          case field.data_type.kind
          when .int8?  then io.write_bytes(raw.as(Int8), IO::ByteFormat::LittleEndian)
          when .int16? then io.write_bytes(raw.as(Int16), IO::ByteFormat::LittleEndian)
          when .int32?, .date32?
            io.write_bytes(raw.as(Int32), IO::ByteFormat::LittleEndian)
          when .int64?, .timestamp?, .duration?
            io.write_bytes(raw.as(Int64), IO::ByteFormat::LittleEndian)
          when .uint8?  then io.write_bytes(raw.as(UInt8), IO::ByteFormat::LittleEndian)
          when .uint16? then io.write_bytes(raw.as(UInt16), IO::ByteFormat::LittleEndian)
          when .uint32? then io.write_bytes(raw.as(UInt32), IO::ByteFormat::LittleEndian)
          when .uint64? then io.write_bytes(raw.as(UInt64), IO::ByteFormat::LittleEndian)
          when .float32?
            io.write_bytes(Arrow::RowEncoder.canonical_f32_bits(raw.as(Float32)), IO::ByteFormat::LittleEndian)
          when .float64?
            io.write_bytes(Arrow::RowEncoder.canonical_f64_bits(raw.as(Float64)), IO::ByteFormat::LittleEndian)
          when .boolean?
            io.write_byte(raw.as(Bool) ? 1_u8 : 0_u8)
          when .utf8_view?
            bytes = raw.as(String).to_slice
            io.write_bytes(bytes.size.to_u32, IO::ByteFormat::LittleEndian)
            io.write(bytes) unless bytes.empty?
          else
            raise UnsupportedError.new("RowCodec does not support #{field.data_type}")
          end
        end

        slice = io.to_slice
        buf = Bytes.new(slice.size)
        slice.copy_to(buf) unless slice.empty?
        buf
      end

      # Decodes a single `RowEncoder`-encoded byte slice into `Array(ScalarValue::RawValue)`.
      def decode_row(schema : Arrow::Schema, bytes : Bytes) : Array(ScalarValue::RawValue)
        result = Array(ScalarValue::RawValue).new(schema.size)
        pos = 0
        schema.fields.each do |field|
          tag = bytes[pos]
          pos += 1
          if tag == 0_u8
            result << nil
            next
          end

          case field.data_type.kind
          when .int8?
            result << IO::ByteFormat::LittleEndian.decode(Int8, bytes[pos, 1])
            pos += 1
          when .int16?
            result << IO::ByteFormat::LittleEndian.decode(Int16, bytes[pos, 2])
            pos += 2
          when .int32?, .date32?
            result << IO::ByteFormat::LittleEndian.decode(Int32, bytes[pos, 4])
            pos += 4
          when .int64?, .timestamp?, .duration?
            result << IO::ByteFormat::LittleEndian.decode(Int64, bytes[pos, 8])
            pos += 8
          when .uint8?
            result << bytes[pos]
            pos += 1
          when .uint16?
            result << IO::ByteFormat::LittleEndian.decode(UInt16, bytes[pos, 2])
            pos += 2
          when .uint32?
            result << IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos, 4])
            pos += 4
          when .uint64?
            result << IO::ByteFormat::LittleEndian.decode(UInt64, bytes[pos, 8])
            pos += 8
          when .float32?
            bits = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos, 4])
            result << bits.unsafe_as(Float32)
            pos += 4
          when .float64?
            bits = IO::ByteFormat::LittleEndian.decode(UInt64, bytes[pos, 8])
            result << bits.unsafe_as(Float64)
            pos += 8
          when .boolean?
            result << (bytes[pos] != 0_u8)
            pos += 1
          when .utf8_view?
            len = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos, 4]).to_i32
            pos += 4
            result << String.new(bytes[pos, len])
            pos += len
          else
            raise UnsupportedError.new("RowCodec does not support #{field.data_type}")
          end
        end
        result
      end
    end

    # Durable SQL-queryable `TableProvider` backed by `LSM::Engine`.
    #
    # Stores typed columnar rows keyed by a designated primary-key column using
    # order-preserving binary keys and `Arrow::RowEncoder`-compatible row
    # payloads. Supports point upserts/deletes/lookups, columnar `RecordBatch`
    # ingestion, compaction, crash recovery, and zero-leak SQL queries via
    # `Session`.
    #
    # ```
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("score", Arrow::DataType.float64, nullable: false),
    # ])
    # table = QueryFlow::LSM::LsmTable.open("/tmp/scores-lsm", schema, primary_key: "id")
    # table.upsert({10_i64, 98.5})
    # table.get_row(10_i64) # => [10_i64, 98.5]
    # table.close
    # ```
    class LsmTable
      include TableProvider

      # Arrow schema describing all columns stored in this table.
      getter schema : Arrow::Schema
      # Name of the designated primary-key column.
      getter primary_key : String
      # Zero-based column index of `#primary_key` in `#schema`.
      getter primary_key_index : Int32
      # Underlying `LSM::Engine` storing primary-key-indexed rows.
      getter engine : Engine

      # Opens (or creates) an `Engine` at `dir` and wraps it as an `LsmTable`.
      def self.open(
        dir : String,
        schema : Arrow::Schema,
        primary_key : String,
        memtable_limit : Int64 = Engine::DEFAULT_MEMTABLE_LIMIT,
        block_size : Int32 = SSTable::DEFAULT_BLOCK_SIZE,
        bits_per_key : Int32 = BloomFilter::DEFAULT_BITS_PER_KEY,
        fsync : Bool = false,
      ) : LsmTable
        engine = Engine.new(
          dir: dir,
          memtable_limit: memtable_limit,
          block_size: block_size,
          bits_per_key: bits_per_key,
          fsync: fsync,
        )
        new(schema, primary_key, engine)
      end

      # Scoped block form of `.open`: opens an `LsmTable`, yields it to the block,
      # and guarantees `#close` when the block exits.
      def self.open(
        dir : String,
        schema : Arrow::Schema,
        primary_key : String,
        memtable_limit : Int64 = Engine::DEFAULT_MEMTABLE_LIMIT,
        block_size : Int32 = SSTable::DEFAULT_BLOCK_SIZE,
        bits_per_key : Int32 = BloomFilter::DEFAULT_BITS_PER_KEY,
        fsync : Bool = false,
        & : LsmTable -> U
      ) : U forall U
        table = open(
          dir: dir,
          schema: schema,
          primary_key: primary_key,
          memtable_limit: memtable_limit,
          block_size: block_size,
          bits_per_key: bits_per_key,
          fsync: fsync,
        )
        begin
          yield table
        ensure
          table.close
        end
      end

      # Wraps an existing `LSM::Engine` with `schema` and `primary_key`.
      def initialize(
        @schema : Arrow::Schema,
        @primary_key : String,
        @engine : Engine,
      )
        @primary_key_index = @schema.index_of(@primary_key)
      end

      # Opens (or creates) an `LSM::Engine` at `dir` for a table with `schema` and `primary_key`.
      def initialize(
        @schema : Arrow::Schema,
        @primary_key : String,
        dir : String,
        memtable_limit : Int64 = Engine::DEFAULT_MEMTABLE_LIMIT,
        block_size : Int32 = SSTable::DEFAULT_BLOCK_SIZE,
        bits_per_key : Int32 = BloomFilter::DEFAULT_BITS_PER_KEY,
        fsync : Bool = false,
      )
        @primary_key_index = @schema.index_of(@primary_key)
        @engine = Engine.new(
          dir: dir,
          memtable_limit: memtable_limit,
          block_size: block_size,
          bits_per_key: bits_per_key,
          fsync: fsync,
        )
      end

      # Returns the `Arrow::DataType` of the designated primary-key column.
      def primary_key_type : Arrow::DataType
        @schema[@primary_key_index].data_type
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Upserts a row provided as an ordered sequence (e.g. `Array` or `Tuple`)
      # matching `#schema` column order.
      def upsert(row_values : Indexable) : Nil
        unless row_values.size == @schema.size
          raise SchemaError.new("Row has #{row_values.size} values, expected #{@schema.size}")
        end

        scalars = Array(ScalarValue).new(@schema.size) do |i|
          ScalarValue.from(row_values[i]).cast_to(@schema[i].data_type)
        end

        key_bytes = KeyCodec.encode_scalar(scalars[@primary_key_index], primary_key_type)
        val_bytes = RowCodec.encode_row(@schema, scalars)
        @engine.put(key_bytes, val_bytes)
      end

      # Upserts a row provided as a `Hash` mapping column names to values.
      def upsert(row_values : Hash) : Nil
        scalars = Array(ScalarValue).new(@schema.size) do |i|
          field = @schema[i]
          raw = row_values[field.name]?
          ScalarValue.from(raw).cast_to(field.data_type)
        end

        key_bytes = KeyCodec.encode_scalar(scalars[@primary_key_index], primary_key_type)
        val_bytes = RowCodec.encode_row(@schema, scalars)
        @engine.put(key_bytes, val_bytes)
      end

      # Inserts or updates every logical row of a columnar `RecordBatch` using
      # `Arrow::RowEncoder`. Deterministically releases temporary off-GC buffers.
      def insert_batch(
        batch : Arrow::RecordBatch,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Int64
        unless batch.column_count == @schema.size
          raise SchemaError.new("Batch has #{batch.column_count} columns, expected #{@schema.size}")
        end
        @schema.fields.each_with_index do |field, idx|
          unless batch.columns[idx].data_type == field.data_type
            raise TypeError.new(
              "Batch column #{idx} has type #{batch.columns[idx].data_type}, expected #{field.data_type}"
            )
          end
        end

        return 0_i64 if batch.empty?

        encoded = Arrow::RowEncoder.encode(batch.columns, batch.physical_row_count, pool)
        begin
          pk_col = batch.columns[@primary_key_index]
          count = 0_i64
          if sel = batch.selection
            sel.length.times do |i|
              phys_row = sel[i].to_i32
              key_bytes = KeyCodec.encode_from_column(pk_col, phys_row)
              @engine.put(key_bytes, encoded.row_bytes(phys_row))
              count += 1_i64
            end
          else
            batch.physical_row_count.times do |phys_row|
              key_bytes = KeyCodec.encode_from_column(pk_col, phys_row)
              @engine.put(key_bytes, encoded.row_bytes(phys_row))
              count += 1_i64
            end
          end
          count
        ensure
          encoded.release
        end
      end

      # Deletes a row by primary key value (writes a durable tombstone).
      def delete_key(key_value : ScalarValue | ScalarValue::RawValue) : Nil
        key_bytes = KeyCodec.encode_scalar(key_value, primary_key_type)
        @engine.delete(key_bytes)
      end

      # Retrieves a single row by primary key value, or `nil` if absent/deleted.
      def get_row(key_value : ScalarValue | ScalarValue::RawValue) : Array(ScalarValue::RawValue)?
        key_bytes = KeyCodec.encode_scalar(key_value, primary_key_type)
        raw = @engine.get(key_bytes)
        return nil unless raw
        RowCodec.decode_row(@schema, raw)
      end

      # Flushes the active memtable to an immutable L0 SSTable.
      def flush : Nil
        @engine.flush
      end

      # Triggers leveled compaction across SSTable levels.
      def compact : Nil
        @engine.compact
      end

      # Flushes and closes the underlying `LSM::Engine`.
      def close : Nil
        @engine.close
      end

      # Reports `Inexact` pushdown support for primary-key equality and range
      # predicates so the query engine can exploit Bloom-filter point lookups
      # and LSM range bounds while preserving exact residual filtering.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |expr|
          if pk_predicate?(expr)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Builds a physical `LsmScanExec` plan with optional column `projection`,
      # pushed-down primary-key `filters`, and row limit `fetch`.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        LsmScanExec.new(self, @schema, projection, filters, fetch)
      end

      private def pk_predicate?(expr : LogicalExpr) : Bool
        return false unless expr.is_a?(BinaryExpr)
        case expr.op
        when .eq?, .gt?, .gte?, .lt?, .lte?
          col_and_lit?(expr.left, expr.right) || col_and_lit?(expr.right, expr.left)
        else
          false
        end
      end

      private def col_and_lit?(col_expr : LogicalExpr, lit_expr : LogicalExpr) : Bool
        col_expr.is_a?(ColumnExpr) &&
          col_expr.name == @primary_key &&
          lit_expr.is_a?(LiteralExpr) &&
          !lit_expr.value.null?
      end
    end

    # Physical `ExecutionPlan` scanning an `LsmTable` and materializing fresh
    # columnar `RecordBatch`es onto `context.memory_pool`.
    class LsmScanExec < ExecutionPlan
      # Source `LsmTable` being scanned.
      getter table : LsmTable
      # Unprojected full schema of `#table`.
      getter full_schema : Arrow::Schema
      # Output Arrow schema after applying `#projection`.
      getter schema : Arrow::Schema
      # Optional column projection indices applied to decoded batches.
      getter projection : Array(Int32)?
      # Pushed-down filter expressions inspected for primary-key point/range bounds.
      getter filters : Array(LogicalExpr)
      # Optional maximum row limit pushed down to the scan stream.
      getter fetch : Int64?

      # Creates a physical scan operator over `table` with optional `projection`, `filters`, and `fetch`.
      def initialize(
        @table : LsmTable,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `LsmScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0`, performing a primary-key point lookup or range scan
      # when filters permit and streaming freshly decoded `Arrow::RecordBatch` chunks.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("LsmScanExec only has 1 partition, got #{partition}") unless partition == 0

        rows = fetch_candidate_rows
        LsmScanStream.new(
          @full_schema,
          @schema,
          @projection,
          rows,
          @fetch,
          context.memory_pool,
          context.batch_size,
          context.cancellation,
        )
      end

      # Writes a human-readable `EXPLAIN` description of this LSM scan to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["LsmScanExec: pk=#{@table.primary_key}"]
        if proj = @projection
          parts << "projection=[#{proj.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        unless @filters.empty?
          parts << "filters=#{@filters.size}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Uses pushed-down primary-key predicates to perform O(log N) Bloom-filter
      # point lookups or tight LSM range scans whenever possible.
      private def fetch_candidate_rows : Array(Bytes)
        eq_key : Bytes? = nil
        impossible = false
        start_key : Bytes? = nil
        end_key : Bytes? = nil
        end_inclusive = true

        pk_name = @table.primary_key
        pk_type = @table.primary_key_type

        @filters.each do |expr|
          next unless expr.is_a?(BinaryExpr)
          op = expr.op
          lit : ScalarValue? = nil

          if expr.left.is_a?(ColumnExpr) && expr.left.as(ColumnExpr).name == pk_name && expr.right.is_a?(LiteralExpr)
            lit = expr.right.as(LiteralExpr).value
          elsif expr.right.is_a?(ColumnExpr) && expr.right.as(ColumnExpr).name == pk_name && expr.left.is_a?(LiteralExpr)
            lit = expr.left.as(LiteralExpr).value
            op = flip_op(op)
          end

          next unless lit && !lit.null?

          encoded = begin
            KeyCodec.encode_scalar(lit, pk_type)
          rescue
            next
          end

          case op
          when .eq?
            if existing = eq_key
              impossible = true if LSM.compare_bytes(existing, encoded) != 0
            else
              eq_key = encoded
            end
          when .gte?, .gt?
            if sk = start_key
              start_key = encoded if LSM.compare_bytes(encoded, sk) > 0
            else
              start_key = encoded
            end
          when .lte?
            if ek = end_key
              cmp = LSM.compare_bytes(encoded, ek)
              if cmp < 0
                end_key = encoded
                end_inclusive = true
              end
            else
              end_key = encoded
              end_inclusive = true
            end
          when .lt?
            if ek = end_key
              cmp = LSM.compare_bytes(encoded, ek)
              if cmp < 0 || (cmp == 0 && end_inclusive)
                end_key = encoded
                end_inclusive = false
              end
            else
              end_key = encoded
              end_inclusive = false
            end
          end
        end

        return [] of Bytes if impossible

        if target = eq_key
          if val = @table.engine.get(target)
            return [val] of Bytes
          else
            return [] of Bytes
          end
        end

        if (sk = start_key) && (ek = end_key)
          cmp = LSM.compare_bytes(sk, ek)
          return [] of Bytes if end_inclusive ? cmp > 0 : cmp >= 0
        end

        entries = @table.engine.scan(start_key, end_key, end_inclusive: end_inclusive)
        entries.map { |_, val| val }
      end

      private def flip_op(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      private class LsmScanStream < RecordBatchStream
        getter schema : Arrow::Schema

        @full_schema : Arrow::Schema
        @full_types : Array(Arrow::DataType)
        @projection : Array(Int32)?
        @rows : Array(Bytes)
        @fetch : Int64?
        @pool : Arrow::MemoryPool
        @batch_size : Int32
        @cancellation : CancellationToken
        @cursor = 0
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        def initialize(
          @full_schema : Arrow::Schema,
          @schema : Arrow::Schema,
          @projection : Array(Int32)?,
          @rows : Array(Bytes),
          @fetch : Int64?,
          @pool : Arrow::MemoryPool,
          @batch_size : Int32,
          @cancellation : CancellationToken,
        )
          @full_types = @full_schema.fields.map(&.data_type)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @cancellation.cancelled?

          if @cursor < @rows.size
            if (f = @fetch) && @emitted >= f
              # Reached fetch limit; transition to Watermark::MAX + EndOfStream
            else
              chunk_len = Math.min(@batch_size, @rows.size - @cursor)
              if f = @fetch
                remaining = (f - @emitted).to_i32
                chunk_len = Math.min(chunk_len, remaining)
              end

              if chunk_len > 0
                batch = decode_chunk(@cursor, chunk_len)
                @cursor += chunk_len
                @emitted += chunk_len.to_i64
                return batch
              end
            end
          end

          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end

          @closed = true
          EndOfStream.new
        end

        def close : Nil
          @closed = true
        end

        private def decode_chunk(start_idx : Int32, count : Int32) : Arrow::RecordBatch
          total_bytes = 0
          count.times { |i| total_bytes += @rows[start_idx + i].size }

          data_buf = Arrow::AlignedBuffer.allocate(Math.max(1, total_bytes), pool: @pool, zero: false)
          offsets_buf = Arrow::AlignedBuffer.allocate((count + 1) * sizeof(UInt32), pool: @pool, zero: false)

          begin
            off_ptr = offsets_buf.as_ptr(UInt32)
            write_pos = 0
            count.times do |i|
              off_ptr[i] = write_pos.to_u32
              row = @rows[start_idx + i]
              unless row.empty?
                (data_buf.data_ptr + write_pos).copy_from(row.to_unsafe, row.size)
                write_pos += row.size
              end
            end
            off_ptr[count] = write_pos.to_u32

            cols = Arrow::RowEncoder.decode(
              data_buf.data_ptr,
              off_ptr,
              count,
              @full_types,
              @pool,
            )

            full_batch = begin
              Arrow::RecordBatch.new(@full_schema, cols, count)
            rescue ex
              cols.each(&.release)
              raise ex
            end

            if proj = @projection
              begin
                full_batch.project(proj)
              ensure
                full_batch.release
              end
            else
              full_batch
            end
          ensure
            data_buf.release
            offsets_buf.release
          end
        end
      end
    end

    # Durable disk-backed streaming checkpoint `StateStore` implemented on top
    # of `LSM::Engine` so operator state snapshots survive process restarts.
    #
    # Key namespace layout (big-endian epoch for lexicographical range queries):
    # - Commit markers: `"c:" + be64(epoch)` -> `be64(epoch)`
    # - Snapshots:      `"s:" + be64(epoch) + be32(op_len) + op_bytes + be32(partition)` -> `payload`
    #
    # ```
    # store = QueryFlow::LSM::LsmStateStore.new("/tmp/queryflow-checkpoints")
    # store.put(1_u64, "agg_1", 0, Bytes[1, 2, 3])
    # store.commit_epoch(1_u64)
    # store.latest_epoch # => 1_u64
    # store.close
    # ```
    class LsmStateStore
      include QueryFlow::StateStore

      # Key prefix for durable epoch commit markers (`"c:"`).
      COMMIT_PREFIX = "c:".to_slice
      # Exclusive upper bound key for scanning all commit markers (`"c;"`).
      COMMIT_PREFIX_END = "c;".to_slice
      # Key prefix for operator partition snapshot payloads (`"s:"`).
      SNAP_PREFIX = "s:".to_slice
      # Exclusive upper bound key for scanning all snapshot payloads (`"s;"`).
      SNAP_PREFIX_END = "s;".to_slice

      # Underlying `LSM::Engine` storing checkpoint snapshots and commit markers.
      getter engine : Engine

      # Opens (or creates) an `LSM::Engine` at `dir` for durable checkpoint storage.
      def initialize(
        dir : String,
        memtable_limit : Int64 = Engine::DEFAULT_MEMTABLE_LIMIT,
        block_size : Int32 = SSTable::DEFAULT_BLOCK_SIZE,
        bits_per_key : Int32 = BloomFilter::DEFAULT_BITS_PER_KEY,
        fsync : Bool = false,
      )
        @engine = Engine.new(
          dir: dir,
          memtable_limit: memtable_limit,
          block_size: block_size,
          bits_per_key: bits_per_key,
          fsync: fsync,
        )
      end

      # Wraps an existing `LSM::Engine` as a streaming checkpoint `StateStore`.
      def initialize(@engine : Engine)
      end

      # Returns the filesystem directory backing the underlying `LSM::Engine`.
      def dir : String
        @engine.dir
      end

      # Persists an operator partition snapshot `payload` for `epoch`.
      def put(epoch : UInt64, operator_id : String, partition : Int32, payload : Bytes) : Nil
        @engine.put(snapshot_key(epoch, operator_id, partition), payload)
      end

      # Reads the persisted snapshot payload for `(epoch, operator_id, partition)`, or `nil`.
      def get(epoch : UInt64, operator_id : String, partition : Int32) : Bytes?
        @engine.get(snapshot_key(epoch, operator_id, partition))
      end

      # Records `epoch` as durably committed.
      def commit_epoch(epoch : UInt64) : Nil
        val = Bytes.new(8)
        IO::ByteFormat::BigEndian.encode(epoch, val)
        @engine.put(commit_key(epoch), val)
      end

      # Returns the highest committed checkpoint epoch, or `nil` if none exist.
      def latest_epoch : UInt64?
        entries = @engine.scan(COMMIT_PREFIX, COMMIT_PREFIX_END)
        return nil if entries.empty?
        decode_commit_epoch(entries.last[0])
      end

      # Returns all committed epochs in ascending order.
      def committed_epochs : Array(UInt64)
        @engine.scan(COMMIT_PREFIX, COMMIT_PREFIX_END).map { |k, _| decode_commit_epoch(k) }
      end

      # Lists all `{operator_id, partition}` pairs stored under `epoch`.
      def list_snapshots(epoch : UInt64) : Array({String, Int32})
        start_k = epoch_snap_prefix(epoch)
        end_k = epoch == UInt64::MAX ? SNAP_PREFIX_END : epoch_snap_prefix(epoch + 1_u64)

        @engine.scan(start_k, end_k).map do |k, _|
          decode_snapshot_meta(k)
        end
      end

      # Deletes all snapshot payloads and commit markers strictly older than `epoch`.
      def prune_before(epoch : UInt64) : Nil
        snap_end = epoch_snap_prefix(epoch)
        @engine.scan(SNAP_PREFIX, snap_end).each do |k, _|
          @engine.delete(k)
        end

        commit_end = commit_key(epoch)
        @engine.scan(COMMIT_PREFIX, commit_end).each do |k, _|
          @engine.delete(k)
        end
      end

      # Flushes the active memtable to an immutable L0 SSTable.
      def flush : Nil
        @engine.flush
      end

      # Triggers leveled compaction across SSTable levels.
      def compact : Nil
        @engine.compact
      end

      # Flushes and closes the underlying `LSM::Engine`.
      def close : Nil
        @engine.close
      end

      private def commit_key(epoch : UInt64) : Bytes
        key = Bytes.new(2 + 8)
        COMMIT_PREFIX.copy_to(key)
        IO::ByteFormat::BigEndian.encode(epoch, key[2, 8])
        key
      end

      private def decode_commit_epoch(key : Bytes) : UInt64
        IO::ByteFormat::BigEndian.decode(UInt64, key[2, 8])
      end

      private def epoch_snap_prefix(epoch : UInt64) : Bytes
        key = Bytes.new(2 + 8)
        SNAP_PREFIX.copy_to(key)
        IO::ByteFormat::BigEndian.encode(epoch, key[2, 8])
        key
      end

      private def snapshot_key(epoch : UInt64, operator_id : String, partition : Int32) : Bytes
        op_bytes = operator_id.to_slice
        key = Bytes.new(2 + 8 + 4 + op_bytes.size + 4)
        SNAP_PREFIX.copy_to(key)
        IO::ByteFormat::BigEndian.encode(epoch, key[2, 8])
        IO::ByteFormat::BigEndian.encode(op_bytes.size.to_u32, key[10, 4])
        op_bytes.copy_to(key + 14) unless op_bytes.empty?
        IO::ByteFormat::BigEndian.encode(partition, key[14 + op_bytes.size, 4])
        key
      end

      private def decode_snapshot_meta(key : Bytes) : {String, Int32}
        op_len = IO::ByteFormat::BigEndian.decode(UInt32, key[10, 4]).to_i32
        op_id = String.new(key[14, op_len])
        partition = IO::ByteFormat::BigEndian.decode(Int32, key[14 + op_len, 4])
        {op_id, partition}
      end
    end
  end
end
