require "spec"
require "file_utils"
require "../src/querious-lsm"

def with_checked_pool(limit_bytes : Int64? = nil, &block : Querious::Columnar::MemoryPool ->)
  pool = Querious::Columnar::MemoryPool.new(limit_bytes: limit_bytes)
  begin
    yield pool
    pool.used_bytes.should eq(0_i64)
    pool.live_allocations.should eq(0_i64)
  ensure
    pool.trim_cache
  end
end

def with_temp_dir(prefix : String = "querious_lsm_spec_", &block : String ->)
  dir = File.join(Dir.tempdir, "#{prefix}#{Process.pid}_#{Random.rand(1_000_000_000)}")
  Dir.mkdir_p(dir)
  begin
    yield dir
  ensure
    FileUtils.rm_rf(dir)
  end
end
