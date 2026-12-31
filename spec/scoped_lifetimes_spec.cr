require "./spec_helper"
require "file_utils"

describe "QueryFlow::LSM::LsmTable.open block form" do
  it "yields the opened table and closes it automatically" do
    dir = File.tempname("qf-lsm-scoped")
    Dir.mkdir_p(dir)
    begin
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
      ])
      val = QueryFlow::LSM::LsmTable.open(dir, schema, primary_key: "id") do |table|
        Arrow::RecordBatch.from(id: [1_i64], name: ["alice"]) do |batch|
          table.insert_batch(batch)
        end
        table.get_row(1_i64).not_nil![1].as(String)
      end
      val.should eq("alice")
    ensure
      FileUtils.rm_rf(dir)
    end
  end
end
