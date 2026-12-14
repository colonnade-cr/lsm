require "./spec_helper"

describe Querious::LSM::BloomFilter do
  it "guarantees zero false negatives and low false-positive rate" do
    n = 2_000
    bf = Querious::LSM::BloomFilter.new(expected_keys: n, bits_per_key: 10)

    n.times do |i|
      bf.add("key_#{i}".to_slice)
    end

    # Zero false negatives
    n.times do |i|
      bf.might_contain?("key_#{i}".to_slice).should be_true
    end

    # Measure false-positive rate on 10,000 unseen keys (theoretical ~0.82%)
    trials = 10_000
    false_positives = 0
    trials.times do |i|
      false_positives += 1 if bf.might_contain?("missing_key_#{i}".to_slice)
    end

    fp_rate = false_positives.to_f64 / trials.to_f64
    fp_rate.should be < 0.025
  end

  it "round-trips through binary serialization and rejects corrupted headers" do
    keys = (0...250).map { |i| "item-#{i}".to_slice }
    bf = Querious::LSM::BloomFilter.build(keys, bits_per_key: 12)

    raw = bf.to_bytes
    restored = Querious::LSM::BloomFilter.from_bytes(raw)

    restored.num_bits.should eq(bf.num_bits)
    restored.num_hashes.should eq(bf.num_hashes)
    keys.each { |k| restored.might_contain?(k).should be_true }

    expect_raises(ArgumentError) do
      Querious::LSM::BloomFilter.from_bytes(Bytes[1, 2, 3])
    end

    # Empty key round-trip
    bf.add(Bytes.empty)
    bf.might_contain?(Bytes.empty).should be_true
    Querious::LSM::BloomFilter.from_bytes(bf.to_bytes).might_contain?(Bytes.empty).should be_true
  end
end

describe Querious::LSM::WriteAheadLog do
  it "appends puts/deletes and replays cleanly" do
    with_temp_dir do |dir|
      wal_path = File.join(dir, "test.wal")
      wal = Querious::LSM::WriteAheadLog.new(wal_path, fsync: true)
      begin
        wal.append_put("k1".to_slice, "v1".to_slice)
        wal.append_put("k2".to_slice, "v2".to_slice)
        wal.append_delete("k1".to_slice)
      ensure
        wal.close
      end

      entries = Querious::LSM::WriteAheadLog.replay(wal_path)
      entries.size.should eq(3)
      entries[0].op.should eq(Querious::LSM::WriteAheadLog::Op::Put)
      String.new(entries[0].key).should eq("k1")
      String.new(entries[0].value).should eq("v1")
      entries[1].op.should eq(Querious::LSM::WriteAheadLog::Op::Put)
      String.new(entries[1].key).should eq("k2")
      String.new(entries[1].value).should eq("v2")
      entries[2].op.should eq(Querious::LSM::WriteAheadLog::Op::Delete)
      String.new(entries[2].key).should eq("k1")
      entries[2].value.size.should eq(0)
    end
  end

  it "gracefully stops at torn or CRC-corrupted tail records and repairs" do
    with_temp_dir do |dir|
      wal_path = File.join(dir, "torn.wal")
      wal = Querious::LSM::WriteAheadLog.new(wal_path)
      wal.append_put("alpha".to_slice, "100".to_slice)
      wal.append_put("beta".to_slice, "200".to_slice)
      good_size = wal.size
      wal.close

      # Simulate crash leaving a partial record at the tail
      File.open(wal_path, "ab") do |f|
        f.write(Bytes[1_u8, 10_u8, 0_u8, 0_u8, 0_u8, 5_u8, 0_u8, 0_u8, 0_u8, 65_u8, 66_u8])
      end

      entries = Querious::LSM::WriteAheadLog.replay(wal_path, repair: true)
      entries.size.should eq(2)
      String.new(entries[0].key).should eq("alpha")
      String.new(entries[1].key).should eq("beta")
      File.size(wal_path).should eq(good_size)

      # Corrupt the CRC of a newly appended record
      wal2 = Querious::LSM::WriteAheadLog.new(wal_path)
      wal2.append_put("gamma".to_slice, "300".to_slice)
      wal2.close

      raw = File.read(wal_path).to_slice.dup
      raw[raw.size - 1] ^= 0xFF_u8
      File.write(wal_path, raw)

      recovered = Querious::LSM::WriteAheadLog.replay(wal_path)
      recovered.size.should eq(2)
      String.new(recovered[1].key).should eq("beta")
    end
  end

  it "supports empty values, truncate, and missing WAL replay" do
    with_temp_dir do |dir|
      missing = File.join(dir, "does_not_exist.wal")
      Querious::LSM::WriteAheadLog.replay(missing).should be_empty

      wal_path = File.join(dir, "trunc.wal")
      wal = Querious::LSM::WriteAheadLog.new(wal_path)
      begin
        wal.append_put("empty_val".to_slice, Bytes.empty)
        wal.size.should be > 0
        wal.truncate
        wal.size.should eq(0_i64)
        wal.append_put("after_trunc".to_slice, "ok".to_slice)
      ensure
        wal.close
      end

      entries = Querious::LSM::WriteAheadLog.replay(wal_path)
      entries.size.should eq(1)
      String.new(entries[0].key).should eq("after_trunc")
      String.new(entries[0].value).should eq("ok")
    end
  end
end

describe Querious::LSM::SSTable do
  it "writes multi-block sorted entries with tombstones, Bloom filter, and binary-searched index" do
    with_temp_dir do |dir|
      path = File.join(dir, "0001.sst")
      writer = Querious::LSM::SSTableWriter.new(path, expected_keys: 200, block_size: 128)
      200.times do |i|
        k = sprintf("key_%04d", i).to_slice
        if i % 10 == 0
          writer.add(k, nil) # Tombstone
        else
          writer.add(k, "value_payload_#{i}".to_slice)
        end
      end
      writer.finish

      reader = Querious::LSM::SSTableReader.open(path)
      begin
        reader.entry_count.should eq(200_u64)
        reader.block_count.should be > 5

        found, val = reader.get("key_0042".to_slice)
        found.should be_true
        String.new(val.not_nil!).should eq("value_payload_42")

        # Tombstone returns {true, nil}
        t_found, t_val = reader.get("key_0020".to_slice)
        t_found.should be_true
        t_val.should be_nil

        # Absent key returns {false, nil}
        m_found, m_val = reader.get("key_9999".to_slice)
        m_found.should be_false
        m_val.should be_nil

        # Range scan [key_0018, key_0023)
        range = reader.scan("key_0018".to_slice, "key_0023".to_slice)
        range.map { |k, _| String.new(k) }.should eq(["key_0018", "key_0019", "key_0020", "key_0021", "key_0022"])
        range[2][1].should be_nil
        String.new(range[3][1].not_nil!).should eq("value_payload_21")

        # Inclusive range scan [key_0018, key_0020]
        incl = reader.scan("key_0018".to_slice, "key_0020".to_slice, end_inclusive: true)
        incl.map { |k, _| String.new(k) }.should eq(["key_0018", "key_0019", "key_0020"])
      ensure
        reader.close
      end
    end
  end

  it "rejects out-of-order keys and detects corrupted SSTable footers" do
    with_temp_dir do |dir|
      path = File.join(dir, "ordered.sst")
      writer = Querious::LSM::SSTableWriter.new(path)
      writer.add("b".to_slice, "2".to_slice)
      expect_raises(ArgumentError) { writer.add("a".to_slice, "1".to_slice) }
      expect_raises(ArgumentError) { writer.add("b".to_slice, "dup".to_slice) }
      writer.finish

      # Flip a byte inside the footer CRC
      raw = File.read(path).to_slice.dup
      raw[raw.size - 6] ^= 0x01_u8
      corrupt_path = File.join(dir, "corrupt.sst")
      File.write(corrupt_path, raw)

      expect_raises(IO::Error) do
        Querious::LSM::SSTableReader.open(corrupt_path)
      end
    end
  end
end

describe Querious::LSM::Engine do
  it "handles put, get, overwrite, delete, range scan across flushes and compaction" do
    with_temp_dir do |dir|
      # Small memtable_limit triggers multiple automatic flushes -> multiple SSTables
      engine = Querious::LSM::Engine.new(dir, memtable_limit: 512_i64, block_size: 128)
      begin
        # Batch 1: k000..k039
        40.times do |i|
          engine.put(sprintf("k%03d", i).to_slice, "v1_#{i}".to_slice)
        end
        engine.sstable_count.should be >= 2

        # Overwrite even keys and delete multiples of 5 across newer flushes
        40.times do |i|
          if i % 5 == 0
            engine.delete(sprintf("k%03d", i).to_slice)
          elsif i % 2 == 0
            engine.put(sprintf("k%03d", i).to_slice, "v2_#{i}".to_slice)
          end
        end

        # Verify point lookups across MemTable + multiple SSTables
        engine.get("k000".to_slice).should be_nil
        engine.get("k005".to_slice).should be_nil
        String.new(engine.get("k002".to_slice).not_nil!).should eq("v2_2")
        String.new(engine.get("k003".to_slice).not_nil!).should eq("v1_3")
        engine.get("k999".to_slice).should be_nil

        # Verify range scan [k004, k012) drops tombstones and shadowed old values
        scanned = engine.scan("k004".to_slice, "k012".to_slice)
        scanned.map { |k, v| {String.new(k), String.new(v)} }.should eq([
          {"k004", "v2_4"},
          {"k006", "v2_6"},
          {"k007", "v1_7"},
          {"k008", "v2_8"},
          {"k009", "v1_9"},
          {"k011", "v1_11"},
        ])

        engine.sstable_count.should be > 1

        # Compact all SSTables -> single compacted SSTable with zero tombstones
        engine.compact
        engine.sstable_count.should eq(1)

        sst_files = Dir.children(dir).select(&.ends_with?(".sst"))
        sst_files.size.should eq(1)

        # Verify the compacted SSTable itself has zero tombstones and exact 32 live keys
        reader = Querious::LSM::SSTableReader.open(File.join(dir, sst_files[0]))
        begin
          reader.entry_count.should eq(32_u64)
          raw_entries = reader.scan
          raw_entries.all? { |_, v| !v.nil? }.should be_true
        ensure
          reader.close
        end

        # Verify all 40 keys still read identically after compaction
        40.times do |i|
          res = engine.get(sprintf("k%03d", i).to_slice)
          if i % 5 == 0
            res.should be_nil
          elsif i % 2 == 0
            String.new(res.not_nil!).should eq("v2_#{i}")
          else
            String.new(res.not_nil!).should eq("v1_#{i}")
          end
        end
      ensure
        engine.close
      end
    end
  end

  it "recovers durably from WAL + SSTables across restart and ignores torn WAL tail" do
    with_temp_dir do |dir|
      # Session 1: write flushed SSTable data + unflushed WAL data, then simulate crash (no close)
      engine1 = Querious::LSM::Engine.new(dir, memtable_limit: 1024_i64)
      engine1.put("a".to_slice, "1".to_slice)
      engine1.put("b".to_slice, "2".to_slice)
      engine1.put("c".to_slice, "3".to_slice)
      engine1.flush # Durable SSTable #1, WAL truncated

      # Now write to WAL + MemTable without flushing
      engine1.put("b".to_slice, "2_updated".to_slice)
      engine1.delete("c".to_slice)
      engine1.put("d".to_slice, "4_wal_only".to_slice)

      # Append a simulated torn write to wal.log before reopening
      wal_path = File.join(dir, Querious::LSM::Engine::WAL_FILENAME)
      File.open(wal_path, "ab") do |f|
        f.write(Bytes[1_u8, 20_u8, 0_u8, 0_u8, 0_u8, 20_u8, 0_u8, 0_u8, 0_u8, 99_u8])
      end

      # Reopen from disk
      engine2 = Querious::LSM::Engine.new(dir, memtable_limit: 1024_i64)
      begin
        String.new(engine2.get("a".to_slice).not_nil!).should eq("1")
        String.new(engine2.get("b".to_slice).not_nil!).should eq("2_updated")
        engine2.get("c".to_slice).should be_nil
        String.new(engine2.get("d".to_slice).not_nil!).should eq("4_wal_only")

        all = engine2.scan.map { |k, v| {String.new(k), String.new(v)} }
        all.should eq([
          {"a", "1"},
          {"b", "2_updated"},
          {"d", "4_wal_only"},
        ])

        # Verify further writes succeed cleanly after WAL repair
        engine2.put("e".to_slice, "5".to_slice)
      ensure
        engine2.close
      end

      # Reopen once more after clean close
      engine3 = Querious::LSM::Engine.new(dir)
      begin
        String.new(engine3.get("e".to_slice).not_nil!).should eq("5")
        engine3.get("c".to_slice).should be_nil
      ensure
        engine3.close
      end
    end
  end

  it "reclaims all SSTables when every key is deleted and compacted, cleans up .sst.tmp, and handles concurrent fibers" do
    with_temp_dir do |dir|
      # Drop a stale temporary file that should be cleaned on open
      stale_tmp = File.join(dir, "0000000000000099.sst.tmp")
      File.write(stale_tmp, "partial")

      engine = Querious::LSM::Engine.new(dir, memtable_limit: 256_i64)
      begin
        File.exists?(stale_tmp).should be_false

        done = Channel(Nil).new(4)
        4.times do |worker|
          spawn do
            15.times do |i|
              k = "w#{worker}_k#{sprintf("%02d", i)}".to_slice
              engine.put(k, "val_#{worker}_#{i}".to_slice)
            end
            done.send(nil)
          end
        end
        4.times { done.receive }

        engine.scan.size.should eq(60)

        # Delete every key and compact -> 0 SSTables remaining
        engine.scan.each { |k, _| engine.delete(k) }
        engine.compact
        engine.sstable_count.should eq(0)
        engine.scan.should be_empty
      ensure
        engine.close
        engine.close # Idempotent close
      end

      expect_raises(IO::Error) { engine.get("anything".to_slice) }
    end
  end
end

describe Querious::LSM::LsmTable do
  it "persists rows across reopen, supports batch inserts, and executes SQL SELECT/WHERE/GROUP BY with zero leaks" do
    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("dept", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("salary", Querious::Columnar::DataType.float64, nullable: false),
      Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: true),
    ])

    with_temp_dir do |dir|
      with_checked_pool do |pool|
        # Phase 1: create table, upsert rows, insert a RecordBatch, update & delete, then close
        table = Querious::LSM::LsmTable.open(dir, schema, "id", memtable_limit: 512_i64)
        begin
          table.upsert([1_i64, "eng", 120.0, true])
          table.upsert([2_i64, "eng", 150.0, true])
          table.upsert({"id" => 3_i64, "dept" => "sales", "salary" => 90.0, "active" => false})
          table.upsert([4_i64, "sales", 110.0, nil])

          # Insert a columnar RecordBatch via RowEncoder
          ids = Querious::Columnar::Int64Array.from_values([5_i64, 6_i64], pool: pool)
          depts = Querious::Columnar::Utf8ViewArray.from_values(["eng", "ops"], pool: pool)
          salaries = Querious::Columnar::Float64Array.from_values([180.0, 95.0], pool: pool)
          actives = Querious::Columnar::BooleanArray.from_nullable([true, true], pool: pool)
          batch = Querious::Columnar::RecordBatch.new(schema, [ids, depts, salaries, actives] of Querious::Columnar::ColumnArray)
          begin
            table.insert_batch(batch, pool: pool).should eq(2_i64)
          ensure
            batch.release
          end

          # Overwrite id=2 and delete id=6
          table.upsert([2_i64, "eng", 160.0, true])
          table.delete_key(6_i64)

          table.get_row(2_i64).should eq([2_i64, "eng", 160.0, true])
          table.get_row(4_i64).should eq([4_i64, "sales", 110.0, nil])
          table.get_row(6_i64).should be_nil

          table.compact
        ensure
          table.close
        end

        # Phase 2: reopen from disk and run SQL queries via SessionContext
        reopened = Querious::LSM::LsmTable.open(dir, schema, "id")
        begin
          env = Querious::RuntimeEnv.new(memory_pool: pool, default_batch_size: 2)
          ctx = Querious::Session.new(runtime_env: env)
          ctx.register_table("employees", reopened)

          # 1. SELECT + WHERE on non-PK column + ORDER BY
          batches = ctx.collect(ctx.sql("SELECT id, salary FROM employees WHERE dept = 'eng' ORDER BY id ASC"))
          begin
            out_ids = [] of Int64
            out_sals = [] of Float64
            batches.each do |b|
              id_col = b["id"].as(Querious::Columnar::Int64Array)
              sal_col = b["salary"].as(Querious::Columnar::Float64Array)
              b.row_count.times do |r|
                idx = b.selection.try(&.[](r).to_i32) || r
                out_ids << id_col[idx].not_nil!
                out_sals << sal_col[idx].not_nil!
              end
            end
            out_ids.should eq([1_i64, 2_i64, 5_i64])
            out_sals.should eq([120.0, 160.0, 180.0])
          ensure
            batches.each(&.release)
          end

          # 2. Point-lookup WHERE on primary key (exercises Bloom-filter pushdown!)
          pk_batches = ctx.collect(ctx.sql("SELECT id, dept, salary FROM employees WHERE id = 5"))
          begin
            total_rows = pk_batches.sum(&.row_count)
            total_rows.should eq(1)
            b = pk_batches.find { |x| x.row_count > 0 }.not_nil!
            idx = b.selection.try(&.[](0).to_i32) || 0
            b["id"].as(Querious::Columnar::Int64Array)[idx].should eq(5_i64)
            b["dept"].as(Querious::Columnar::Utf8ViewArray)[idx].should eq("eng")
            b["salary"].as(Querious::Columnar::Float64Array)[idx].should eq(180.0)
          ensure
            pk_batches.each(&.release)
          end

          # 3. GROUP BY + aggregates + ORDER BY
          agg_batches = ctx.collect(ctx.sql(
            "SELECT dept, COUNT(id) AS cnt, SUM(salary) AS total_salary FROM employees GROUP BY dept ORDER BY dept ASC"
          ))
          begin
            results = [] of {String, Int64, Float64}
            agg_batches.each do |b|
              dept_col = b["dept"].as(Querious::Columnar::Utf8ViewArray)
              cnt_col = b["cnt"].as(Querious::Columnar::Int64Array)
              sum_col = b["total_salary"].as(Querious::Columnar::Float64Array)
              b.row_count.times do |r|
                idx = b.selection.try(&.[](r).to_i32) || r
                results << {dept_col[idx].not_nil!, cnt_col[idx].not_nil!, sum_col[idx].not_nil!}
              end
            end
            results.should eq([
              {"eng", 3_i64, 460.0},
              {"sales", 2_i64, 200.0},
            ])
          ensure
            agg_batches.each(&.release)
          end

          # 4. LIMIT query (verifies clean early-exit zero memory leaks)
          lim_batches = ctx.collect(ctx.sql("SELECT id FROM employees LIMIT 2"))
          begin
            lim_batches.sum(&.row_count).should eq(2)
          ensure
            lim_batches.each(&.release)
          end

          # 5. Range-predicate pushdown on primary key
          range_batches = ctx.collect(ctx.sql("SELECT id FROM employees WHERE id >= 2 AND id <= 4 ORDER BY id ASC"))
          begin
            range_ids = [] of Int64
            range_batches.each do |b|
              col = b["id"].as(Querious::Columnar::Int64Array)
              b.row_count.times do |r|
                idx = b.selection.try(&.[](r).to_i32) || r
                range_ids << col[idx].not_nil!
              end
            end
            range_ids.should eq([2_i64, 3_i64, 4_i64])
          ensure
            range_batches.each(&.release)
          end
        ensure
          reopened.close
        end
      end
    end
  end

  it "preserves signed integer primary-key ordering and supports filtered RecordBatch inserts with zero leaks" do
    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("label", Querious::Columnar::DataType.utf8_view, nullable: false),
    ])

    with_temp_dir do |dir|
      with_checked_pool do |pool|
        table = Querious::LSM::LsmTable.open(dir, schema, "k")
        begin
          ks = Querious::Columnar::Int64Array.from_values([10_i64, -50_i64, 0_i64, -1_i64, 999_i64], pool: pool)
          labels = Querious::Columnar::Utf8ViewArray.from_values(["ten", "neg50", "zero", "neg1", "skip_me"], pool: pool)
          sel = Querious::Columnar::SelectionVector.from_indices([0_u32, 1_u32, 2_u32, 3_u32], pool: pool)
          batch = Querious::Columnar::RecordBatch.new(schema, [ks, labels] of Querious::Columnar::ColumnArray, selection: sel)
          begin
            table.insert_batch(batch, pool: pool).should eq(4_i64)
          ensure
            batch.release
          end

          env = Querious::RuntimeEnv.new(memory_pool: pool)
          ctx = Querious::Session.new(runtime_env: env)
          ctx.register_table("signed_tbl", table)

          # Native LSM scan order should already be ascending signed integer order!
          batches = ctx.collect(ctx.sql("SELECT k, label FROM signed_tbl"))
          begin
            rows = [] of {Int64, String}
            batches.each do |b|
              k_col = b["k"].as(Querious::Columnar::Int64Array)
              l_col = b["label"].as(Querious::Columnar::Utf8ViewArray)
              b.row_count.times do |r|
                idx = b.selection.try(&.[](r).to_i32) || r
                rows << {k_col[idx].not_nil!, l_col[idx].not_nil!}
              end
            end
            rows.should eq([{-50_i64, "neg50"}, {-1_i64, "neg1"}, {0_i64, "zero"}, {10_i64, "ten"}])
          ensure
            batches.each(&.release)
          end
        ensure
          table.close
        end
      end
    end
  end
end

describe Querious::LSM::LsmStateStore do
  it "implements Querious::StateStore with durable checkpoint save, restore, list, and prune across reopen" do
    with_temp_dir do |dir|
      store = Querious::LSM::LsmStateStore.new(dir, memtable_limit: 512_i64)
      # Verify interface conformance to Querious::StateStore
      iface : Querious::StateStore = store
      begin
        iface.latest_epoch.should be_nil

        iface.put(1_u64, "agg_op", 0, "epoch1_p0".to_slice)
        iface.put(1_u64, "agg_op", 1, "epoch1_p1".to_slice)
        iface.commit_epoch(1_u64)

        iface.put(2_u64, "agg_op", 0, "epoch2_p0".to_slice)
        iface.put(2_u64, "join_op", 0, "epoch2_join".to_slice)
        iface.commit_epoch(2_u64)

        # Uncommitted epoch 3 snapshot
        iface.put(3_u64, "agg_op", 0, "epoch3_uncommitted".to_slice)

        iface.latest_epoch.should eq(2_u64)
        store.committed_epochs.should eq([1_u64, 2_u64])
        store.list_snapshots(2_u64).should eq([{"agg_op", 0}, {"join_op", 0}])
      ensure
        store.close
      end

      # Reopen from disk and verify full durability
      reopened = Querious::LSM::LsmStateStore.new(dir)
      begin
        reopened.latest_epoch.should eq(2_u64)
        reopened.committed_epochs.should eq([1_u64, 2_u64])
        String.new(reopened.get(1_u64, "agg_op", 1).not_nil!).should eq("epoch1_p1")
        String.new(reopened.get(2_u64, "join_op", 0).not_nil!).should eq("epoch2_join")
        reopened.list_snapshots(1_u64).should eq([{"agg_op", 0}, {"agg_op", 1}])

        # Prune before epoch 2, compact, and verify cleanup persists across another reopen
        reopened.prune_before(2_u64)
        reopened.get(1_u64, "agg_op", 0).should be_nil
        reopened.get(1_u64, "agg_op", 1).should be_nil
        reopened.committed_epochs.should eq([2_u64])
        reopened.latest_epoch.should eq(2_u64)
        reopened.compact
      ensure
        reopened.close
      end

      final_store = Querious::LSM::LsmStateStore.new(dir)
      begin
        final_store.latest_epoch.should eq(2_u64)
        final_store.committed_epochs.should eq([2_u64])
        final_store.get(1_u64, "agg_op", 0).should be_nil
        String.new(final_store.get(2_u64, "agg_op", 0).not_nil!).should eq("epoch2_p0")
      ensure
        final_store.close
      end
    end
  end

  it "handles operator IDs with delimiters/unicode and snapshot overwrites" do
    with_temp_dir do |dir|
      store = Querious::LSM::LsmStateStore.new(dir)
      begin
        op_id = "pipeline:window/agg_λ"
        store.put(10_u64, op_id, 3, "v1".to_slice)
        store.put(10_u64, op_id, 3, "v2_overwritten".to_slice)
        store.commit_epoch(10_u64)
        store.flush

        String.new(store.get(10_u64, op_id, 3).not_nil!).should eq("v2_overwritten")
        store.list_snapshots(10_u64).should eq([{op_id, 3}])
      ensure
        store.close
      end
    end
  end
end
