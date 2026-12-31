require "./spec_helper"

describe "QueryFlow::Tiered::TieredTable.open" do
  it "releases hot batches automatically on block exit" do
    pool = Arrow::MemoryPool.new
    store = ObjectStore::MemoryObjectStore.new
    schema = Arrow::Schema.new([
      Arrow::Field.new("ts", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
    ])
    config = QueryFlow::Tiered::TieredConfig.new(
      table_name: "logs",
      cold_root: "logs",
      time_column: "ts",
    )

    rows = QueryFlow::Tiered::TieredTable.open(schema, store, config) do |table|
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_700_000_000_000_000_000_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["api"], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        table.append(batch)
      ensure
        batch.release
      end
      table.hot_row_count
    end

    rows.should eq(1_i64)
    pool.used_bytes.should eq(0)
  end
end
