require "file_utils"
require "../src/queryflow-lsm"

module LsmInteropValidator
  extend self

  KEY_COUNT = 160
  PREFIXES  = ["p0", "p1", "p2", "p3"]

  private def fail!(msg : String) : NoReturn
    STDERR.puts "FAIL: #{msg}"
    exit 1
  end

  private def assert!(cond : Bool, msg : String) : Nil
    fail!(msg) unless cond
  end

  private def key_name(idx : Int32) : String
    prefix = PREFIXES[idx % PREFIXES.size]
    "#{prefix}:k#{idx.to_s.rjust(3, '0')}"
  end

  private def log_sync(file : File, line : String) : Nil
    file.puts(line)
    file.flush
    file.fsync
  end

  # Apply a single journal op description (everything after "BEGIN <id> ") to an in-memory oracle map.
  private def apply_op_desc(state : Hash(String, String), desc : String) : Nil
    parts = desc.split(' ', 4)
    kind = parts[0]
    case kind
    when "PUT"
      state[parts[1]] = parts[2]
    when "DEL"
      state.delete(parts[1])
    when "DELRANGE"
      sk = parts[1]
      ek = parts[2]
      state.reject! { |k, _| k >= sk && k < ek }
    when "BATCH"
      items = parts[1].split(';')
      items.each do |item|
        next if item.empty?
        sub = item.split('|', 3)
        case sub[0]
        when "P"
          state[sub[1]] = sub[2]
        when "D"
          state.delete(sub[1])
        when "R"
          sk = sub[1]
          ek = sub[2]
          state.reject! { |k, _| k >= sk && k < ek }
        else
          fail!("Unknown batch item kind: #{item.inspect}")
        end
      end
    else
      fail!("Unknown journal op kind: #{desc.inspect}")
    end
  end

  # Parse a worker's BEGIN/COMMIT journal file, ignoring any torn trailing line without '\n'.
  # Returns {committed_ops, inflight_op_or_nil, max_op_id}.
  private def parse_journal(path : String) : {Array(String), String?, UInt64}
    return {[] of String, nil, 0_u64} unless File.exists?(path)
    raw = File.read(path)
    # Drop any incomplete trailing line (mid-write during SIGKILL)
    if !raw.empty? && !raw.ends_with?('\n')
      last_nl = raw.rindex('\n')
      raw = last_nl ? raw[0..last_nl] : ""
    end

    committed = [] of String
    pending_id : UInt64? = nil
    pending_desc : String? = nil
    max_id = 0_u64

    raw.each_line do |line|
      next if line.empty?
      if line.starts_with?("BEGIN ")
        rest = line[6..]
        sp = rest.index(' ')
        next unless sp
        id = rest[0...sp].to_u64?
        next unless id
        desc = rest[(sp + 1)..]
        pending_id = id
        pending_desc = desc
        max_id = id if id > max_id
      elsif line.starts_with?("COMMIT ")
        id = line[7..].strip.to_u64?
        next unless id
        if pending_id == id && (d = pending_desc)
          committed << d
          pending_id = nil
          pending_desc = nil
        end
        max_id = id if id > max_id
      end
    end

    {committed, pending_desc, max_id}
  end

  private def sorted_pairs(map : Hash(String, String)) : Array({String, String})
    map.to_a.sort_by! { |k, _| k }
  end

  # Worker entry point:
  #   --worker <lsm_dir> <journal_path> <seed_u64> <ready_file> <start_op_id> <use_zstd_0_or_1>
  def run_worker(args : Array(String)) : Nil
    if args.size < 6
      STDERR.puts "Usage: validate --worker <lsm_dir> <journal_path> <seed_u64> <ready_file> <start_op_id> <use_zstd>"
      exit 2
    end

    lsm_dir = args[0]
    journal_path = args[1]
    seed = args[2].to_u64
    ready_file = args[3]
    op_id = args[4].to_u64
    use_zstd = args[5] == "1"

    rng = Random::PCG32.new(seed)
    compression = use_zstd ? QueryFlow::LSM::Compression::Zstd : QueryFlow::LSM::Compression::None

    # Aggressive memtable_limit & l0_compaction_trigger force frequent WAL rotations,
    # SSTable flushes, leveled compactions, and MANIFEST/CURRENT atomic swaps.
    engine = QueryFlow::LSM::Engine.new(
      lsm_dir,
      memtable_limit: 2_048_i64,
      block_size: 256,
      fsync: true,
      compression: compression,
      l0_compaction_trigger: 3,
      level_base_bytes: 4_096_i64,
      level_multiplier: 2,
      target_file_size: 4_096_i64,
    )

    ref_file = File.open(journal_path, "a")
    ops_done = 0
    ready_signaled = false
    max_ops = 50_000 # safety bound if parent exits unexpectedly

    while ops_done < max_ops
      op_id += 1_u64
      roll = rng.rand(100)

      if roll < 44
        k = key_name(rng.rand(KEY_COUNT))
        v = "v_#{op_id}_#{rng.rand(100_000)}"
        log_sync(ref_file, "BEGIN #{op_id} PUT #{k} #{v}")
        engine.put(k.to_slice, v.to_slice)
        log_sync(ref_file, "COMMIT #{op_id}")
      elsif roll < 60
        k = key_name(rng.rand(KEY_COUNT))
        log_sync(ref_file, "BEGIN #{op_id} DEL #{k}")
        engine.delete(k.to_slice)
        log_sync(ref_file, "COMMIT #{op_id}")
      elsif roll < 69
        prefix = PREFIXES[rng.rand(PREFIXES.size)]
        s_idx = rng.rand(KEY_COUNT - 10)
        e_idx = Math.min(KEY_COUNT, s_idx + 1 + rng.rand(14))
        sk = "#{prefix}:k#{s_idx.to_s.rjust(3, '0')}"
        ek = "#{prefix}:k#{e_idx.to_s.rjust(3, '0')}"
        log_sync(ref_file, "BEGIN #{op_id} DELRANGE #{sk} #{ek}")
        engine.delete_range(sk.to_slice, ek.to_slice)
        log_sync(ref_file, "COMMIT #{op_id}")
      elsif roll < 88
        wb = QueryFlow::LSM::WriteBatch.new
        desc_parts = [] of String
        n_items = 2 + rng.rand(4)
        n_items.times do |j|
          sub = rng.rand(100)
          if sub < 55
            k = key_name(rng.rand(KEY_COUNT))
            v = "b_#{op_id}_#{j}_#{rng.rand(10_000)}"
            wb.put(k.to_slice, v.to_slice)
            desc_parts << "P|#{k}|#{v}"
          elsif sub < 85
            k = key_name(rng.rand(KEY_COUNT))
            wb.delete(k.to_slice)
            desc_parts << "D|#{k}"
          else
            prefix = PREFIXES[rng.rand(PREFIXES.size)]
            s_idx = rng.rand(KEY_COUNT - 6)
            e_idx = Math.min(KEY_COUNT, s_idx + 1 + rng.rand(6))
            sk = "#{prefix}:k#{s_idx.to_s.rjust(3, '0')}"
            ek = "#{prefix}:k#{e_idx.to_s.rjust(3, '0')}"
            wb.delete_range(sk.to_slice, ek.to_slice)
            desc_parts << "R|#{sk}|#{ek}"
          end
        end
        log_sync(ref_file, "BEGIN #{op_id} BATCH #{desc_parts.join(';')}")
        engine.write(wb)
        log_sync(ref_file, "COMMIT #{op_id}")
      elsif roll < 96
        engine.flush
      else
        engine.compact
      end

      ops_done += 1
      if !ready_signaled && ops_done >= 55
        File.write(ready_file, "#{op_id}\n")
        ready_signaled = true
      end
    end
  end

  private def verify_recovered_db!(
    lsm_dir : String,
    oracle_state : Hash(String, String),
    committed_ops : Array(String),
    inflight_op : String?,
    cycle : Int32,
  ) : Hash(String, String)
    committed_state = oracle_state.dup
    committed_ops.each { |d| apply_op_desc(committed_state, d) }

    inflight_state : Hash(String, String)? = nil
    if inf = inflight_op
      st = committed_state.dup
      apply_op_desc(st, inf)
      inflight_state = st
    end

    engine = QueryFlow::LSM::Engine.new(
      lsm_dir,
      memtable_limit: 2_048_i64,
      block_size: 256,
      fsync: true,
      l0_compaction_trigger: 3,
      level_base_bytes: 4_096_i64,
      level_multiplier: 2,
      target_file_size: 4_096_i64,
    )

    begin
      actual_pairs = engine.scan.map { |k, v| {String.new(k), String.new(v)} }
      committed_pairs = sorted_pairs(committed_state)
      inflight_pairs = inflight_state ? sorted_pairs(inflight_state) : nil

      matched_state : Hash(String, String)
      if actual_pairs == committed_pairs
        matched_state = committed_state
      elsif inflight_pairs && actual_pairs == inflight_pairs
        matched_state = inflight_state.not_nil!
      else
        fail!(
          "Cycle #{cycle}: recovered DB state does not match committed (#{committed_pairs.size} keys) " \
          "nor inflight (#{inflight_pairs.try(&.size)}) oracle! Actual keys=#{actual_pairs.size}"
        )
      end

      # Verify point lookups across the ENTIRE keyspace (live keys + deleted/absent keys -> zero resurrected tombstones)
      KEY_COUNT.times do |i|
        k = key_name(i)
        got = engine.get(k.to_slice).try { |b| String.new(b) }
        expected = matched_state[k]?
        if got != expected
          fail!("Cycle #{cycle}: point lookup mismatch for #{k}: got #{got.inspect}, expected #{expected.inspect}")
        end
      end

      # Verify prefix scans for every prefix
      PREFIXES.each do |pfx|
        sk = "#{pfx}:"
        ek = "#{pfx};" # ';' immediately follows ':' in ASCII
        got_pfx = engine.scan(sk.to_slice, ek.to_slice).map { |k, v| {String.new(k), String.new(v)} }
        exp_pfx = matched_state.select { |k, _| k.starts_with?(sk) }.to_a.sort_by! { |k, _| k }
        assert!(
          got_pfx == exp_pfx,
          "Cycle #{cycle}: prefix scan #{pfx.inspect} mismatch (got #{got_pfx.size}, expected #{exp_pfx.size})"
        )
      end

      # Verify inclusive sub-range scan and reverse iterator
      got_sub = engine.scan("p1:k010".to_slice, "p2:k090".to_slice, end_inclusive: true).map { |k, v| {String.new(k), String.new(v)} }
      exp_sub = matched_state.select { |k, _| k >= "p1:k010" && k <= "p2:k090" }.to_a.sort_by! { |k, _| k }
      assert!(got_sub == exp_sub, "Cycle #{cycle}: inclusive range scan mismatch")

      rev_pairs = [] of {String, String}
      iter = engine.iterator
      begin
        iter.seek_to_last
        while iter.valid?
          rev_pairs << {String.new(iter.key), String.new(iter.value)}
          iter.prev
        end
      ensure
        iter.close
      end
      assert!(rev_pairs == actual_pairs.reverse, "Cycle #{cycle}: reverse iterator mismatch")

      # Verify post-recovery writes succeed cleanly
      marker_k = "post:cycle_#{cycle.to_s.rjust(2, '0')}"
      marker_v = "ok_after_sigkill_#{cycle}"
      engine.put(marker_k.to_slice, marker_v.to_slice)
      got_marker = engine.get(marker_k.to_slice).try { |b| String.new(b) }
      assert!(got_marker == marker_v, "Cycle #{cycle}: post-recovery write verification failed")
      matched_state[marker_k] = marker_v

      matched_state
    ensure
      engine.close
    end
  end

  def test_sstable_corruption_detection(base_dir : String) : Nil
    corrupt_dir = File.join(base_dir, "sstable_corrupt")
    Dir.mkdir_p(corrupt_dir)

    engine = QueryFlow::LSM::Engine.new(
      corrupt_dir,
      memtable_limit: 256_i64 * 1024,
      block_size: 256,
      fsync: true,
    )
    begin
      80.times do |i|
        k = "ckey_#{i.to_s.rjust(4, '0')}"
        v = "payload_value_for_corruption_check_#{i}"
        engine.put(k.to_slice, v.to_slice)
      end
      engine.flush
    ensure
      engine.close
    end

    sst_files = Dir.children(corrupt_dir).select(&.ends_with?(".sst")).sort!
    assert!(!sst_files.empty?, "Expected at least one flushed .sst file for corruption check")
    sst_path = File.join(corrupt_dir, sst_files.first)
    original_bytes = File.read(sst_path).to_slice.dup

    # 1. Corrupt a byte inside the first data block payload -> Engine read MUST raise CorruptionError (CRC32)
    bad_data = original_bytes.dup
    bad_data[24] ^= 0x5A_u8
    File.write(sst_path, bad_data)

    data_rejected = false
    reopened = QueryFlow::LSM::Engine.new(corrupt_dir, fsync: true)
    begin
      begin
        reopened.get("ckey_0000".to_slice)
      rescue ex : QueryFlow::LSM::CorruptionError
        data_rejected = true
      end
    ensure
      reopened.close
    end
    assert!(data_rejected, "Corrupted SSTable data block did NOT raise CorruptionError on read!")

    # 2. Restore original, corrupt a byte inside the SSTable footer -> Engine open MUST raise CorruptionError
    bad_footer = original_bytes.dup
    bad_footer[bad_footer.size - 8] ^= 0xA5_u8
    File.write(sst_path, bad_footer)

    footer_rejected = false
    begin
      e = QueryFlow::LSM::Engine.new(corrupt_dir, fsync: true)
      e.close
    rescue ex : QueryFlow::LSM::CorruptionError
      footer_rejected = true
    end
    assert!(footer_rejected, "Corrupted SSTable footer did NOT raise CorruptionError on open!")

    # 3. Restore original, corrupt a byte inside the index block -> Engine open MUST raise CorruptionError
    footer = original_bytes[original_bytes.size - QueryFlow::LSM::SSTable::V2_FOOTER_SIZE, QueryFlow::LSM::SSTable::V2_FOOTER_SIZE]
    idx_off = IO::ByteFormat::LittleEndian.decode(UInt64, footer[0, 8]).to_i32
    bad_idx = original_bytes.dup
    bad_idx[idx_off + 2] ^= 0xFF_u8
    File.write(sst_path, bad_idx)

    idx_rejected = false
    begin
      e = QueryFlow::LSM::Engine.new(corrupt_dir, fsync: true)
      e.close
    rescue ex : QueryFlow::LSM::CorruptionError
      idx_rejected = true
    end
    assert!(idx_rejected, "Corrupted SSTable index block did NOT raise CorruptionError on open!")

    # 4. Restore original -> Engine reopens cleanly and all 80 keys match
    File.write(sst_path, original_bytes)
    clean = QueryFlow::LSM::Engine.new(corrupt_dir, fsync: true)
    begin
      assert!(clean.scan.size == 80, "Restored clean SSTable expected 80 keys")
    ensure
      clean.close
    end

    puts "  [PASS] SSTable corruption detection (data block CRC32, footer checksum, index block CRC32)"
  end

  def run_controller : Nil
    mode = {% if flag?(:execution_context) %} "execution_context" {% else %} "standard" {% end %}
    puts "=== QueryFlow::LSM SIGKILL Crash-Recovery & Corruption Validation (#{mode}) ==="

    tmp_dir = File.tempname("queryflow_lsm_interop")
    Dir.mkdir_p(tmp_dir)
    active_child : Process? = nil

    begin
      worker_bin = File.join(tmp_dir, "lsm_worker")
      build_args = ["build"]
      {% if flag?(:execution_context) %}
        build_args << "-Dexecution_context"
      {% end %}
      build_args << File.join("interop", "validate.cr")
      build_args << "-o"
      build_args << worker_bin

      build_out = IO::Memory.new
      build_err = IO::Memory.new
      status = Process.run("crystal", build_args, output: build_out, error: build_err)
      unless status.success?
        fail!("Failed to build worker binary:\n#{build_err}")
      end
      puts "  [INFO] Built worker binary: #{worker_bin}"

      lsm_dir = File.join(tmp_dir, "lsm_data")
      Dir.mkdir_p(lsm_dir)

      oracle_state = {} of String => String
      next_op_id = 0_u64
      cycles = 12
      total_committed = 0
      rng = Random::PCG32.new(2026_0012_u64)

      cycles.times do |cycle|
        journal_path = File.join(tmp_dir, "journal_#{cycle}.log")
        ready_file = File.join(tmp_dir, "ready_#{cycle}.flag")
        seed = 10_000_u64 + cycle.to_u64 * 997_u64
        use_zstd = (cycle % 2 == 1) ? "1" : "0"

        proc = Process.new(
          worker_bin,
          ["--worker", lsm_dir, journal_path, seed.to_s, ready_file, next_op_id.to_s, use_zstd],
          output: Process::Redirect::Close,
          error: Process::Redirect::Inherit,
        )
        active_child = proc

        # Wait for worker to signal readiness (>= 55 ops completed), then jitter before SIGKILL
        deadline = Time.instant + 15.seconds
        while !File.exists?(ready_file)
          if proc.terminated?
            fail!("Cycle #{cycle}: worker terminated prematurely before signaling ready")
          end
          if Time.instant > deadline
            proc.signal(Signal::KILL) rescue nil
            proc.wait rescue nil
            fail!("Cycle #{cycle}: timed out waiting for worker ready file")
          end
          sleep 5.milliseconds
        end

        # Random mid-flight jitter so SIGKILL lands across WAL appends, flushes, compactions, and batches
        jitter_ms = 5 + rng.rand(30)
        sleep jitter_ms.milliseconds

        proc.signal(Signal::KILL)
        proc.wait
        active_child = nil

        committed_ops, inflight_op, max_id = parse_journal(journal_path)
        assert!(committed_ops.size >= 40, "Cycle #{cycle}: expected >= 40 committed ops, got #{committed_ops.size}")
        total_committed += committed_ops.size
        next_op_id = Math.max(next_op_id, max_id) + 1_u64

        oracle_state = verify_recovered_db!(lsm_dir, oracle_state, committed_ops, inflight_op, cycle)
      end

      puts "  [PASS] #{cycles} real OS SIGKILL crash-recovery cycles (#{total_committed} committed ops, #{oracle_state.size} live keys verified)"

      test_sstable_corruption_detection(tmp_dir)

      puts "=== ALL QueryFlow::LSM interop checks PASSED ==="
    ensure
      if child = active_child
        child.signal(Signal::KILL) rescue nil
        child.wait rescue nil
      end
      FileUtils.rm_rf(tmp_dir)
    end
  end
end

if ARGV.first? == "--worker"
  LsmInteropValidator.run_worker(ARGV[1..])
else
  LsmInteropValidator.run_controller
end
