require "./spec_helper"

describe "Manifest Zone-Map Pruning & Compact Serialization" do
  it "omits nil ColumnStatSummary & ManifestFileEntry fields in JSON and round-trips losslessly" do
    entry = Colonnade::Tiered::ManifestFileEntry.new(
      path: "cold/part-1.vortex",
      tenant_id: "acme",
      min_time_ns: 100_i64,
      max_time_ns: 200_i64,
      row_count: 500_i64,
      size_bytes: 4096_i64,
      column_stats: {
        "latency_ms" => Colonnade::Tiered::ColumnStatSummary.new(min_i64: 10_i64, max_i64: 90_i64, null_count: 0_i64),
        "service"    => Colonnade::Tiered::ColumnStatSummary.new(min_str: "auth", max_str: "auth", null_count: 0_i64),
      },
    )
    manifest = Colonnade::Tiered::TableManifest.new(snapshot_id: 7_u64, files: [entry])
    json = manifest.to_json
    json.includes?("\"min_f64\":null").should be_false
    json.includes?("\"tombstone_path\":null").should be_false

    parsed = Colonnade::Tiered::TableManifest.from_json(json)
    parsed.snapshot_id.should eq(7_u64)
    parsed.files.size.should eq(1)
    parsed.files[0].column_stats["latency_ms"].min_i64.should eq(10_i64)
    parsed.files[0].column_stats["service"].min_str.should eq("auth")
  end

  it "prunes files zero-IO using Int64, Float64, String, IN, IS NULL, and IS NOT NULL zone maps without false negatives" do
    entries = [
      Colonnade::Tiered::ManifestFileEntry.new(
        path: "f1.vortex",
        tenant_id: "t1",
        min_time_ns: 100_i64,
        max_time_ns: 199_i64,
        row_count: 100_i64,
        column_stats: {
          "service" => Colonnade::Tiered::ColumnStatSummary.new(min_str: "auth", max_str: "billing", null_count: 0_i64),
          "status"  => Colonnade::Tiered::ColumnStatSummary.new(min_i64: 200_i64, max_i64: 204_i64, null_count: 0_i64),
          "score"   => Colonnade::Tiered::ColumnStatSummary.new(min_f64: 0.1, max_f64: 0.5, null_count: 0_i64),
          "err_msg" => Colonnade::Tiered::ColumnStatSummary.new(null_count: 100_i64), # all nulls
        },
      ),
      Colonnade::Tiered::ManifestFileEntry.new(
        path: "f2.vortex",
        tenant_id: "t1",
        min_time_ns: 100_i64,
        max_time_ns: 199_i64,
        row_count: 100_i64,
        column_stats: {
          "service" => Colonnade::Tiered::ColumnStatSummary.new(min_str: "checkout", max_str: "orders", null_count: 0_i64),
          "status"  => Colonnade::Tiered::ColumnStatSummary.new(min_i64: 500_i64, max_i64: 503_i64, null_count: 0_i64),
          "score"   => Colonnade::Tiered::ColumnStatSummary.new(min_f64: 0.8, max_f64: 0.99, null_count: 2_i64),
          "err_msg" => Colonnade::Tiered::ColumnStatSummary.new(min_str: "boom", max_str: "timeout", null_count: 10_i64),
        },
      ),
      # Legacy file with empty column_stats -> MUST NEVER be false-negative pruned!
      Colonnade::Tiered::ManifestFileEntry.new(
        path: "f3_legacy.vortex",
        tenant_id: "t1",
        min_time_ns: 100_i64,
        max_time_ns: 199_i64,
        row_count: 50_i64,
      ),
    ]
    manifest = Colonnade::Tiered::TableManifest.new(snapshot_id: 1_u64, files: entries)

    # 1. String Eq + Int Gte -> prunes f1, keeps f2 + f3_legacy
    f_str_int = [
      Colonnade::BinaryExpr.new(
        Colonnade::ColumnExpr.new("service"),
        Colonnade::BinaryOp::Eq,
        Colonnade::LiteralExpr.new(Colonnade::ScalarValue.new(Arrow::DataType.utf8_view, "checkout")),
      ).as(Colonnade::LogicalExpr),
      Colonnade::BinaryExpr.new(
        Colonnade::ColumnExpr.new("status"),
        Colonnade::BinaryOp::Gte,
        Colonnade::LiteralExpr.new(Colonnade::ScalarValue.new(Arrow::DataType.int64, 500_i64)),
      ).as(Colonnade::LogicalExpr),
    ]
    matched, pruned = manifest.prune_files(f_str_int, time_column: "ts", tenant_id: "t1")
    matched.map(&.path).should eq(["f2.vortex", "f3_legacy.vortex"])
    pruned.should eq(1)

    # 2. Float range + IS NOT NULL on err_msg -> prunes f1 (all-null err_msg and score <= 0.5)
    f_null = [
      Colonnade::IsNullExpr.new(Colonnade::ColumnExpr.new("err_msg"), negated: true).as(Colonnade::LogicalExpr),
      Colonnade::BinaryExpr.new(
        Colonnade::ColumnExpr.new("score"),
        Colonnade::BinaryOp::Gt,
        Colonnade::LiteralExpr.new(Colonnade::ScalarValue.new(Arrow::DataType.float64, 0.7)),
      ).as(Colonnade::LogicalExpr),
    ]
    matched2, pruned2 = manifest.prune_files(f_null)
    matched2.map(&.path).should eq(["f2.vortex", "f3_legacy.vortex"])
    pruned2.should eq(1)

    # 3. IN list matching only f1
    f_in = [
      Colonnade::InListExpr.new(
        Colonnade::ColumnExpr.new("status"),
        [
          Colonnade::LiteralExpr.new(Colonnade::ScalarValue.new(Arrow::DataType.int64, 200_i64)).as(Colonnade::LogicalExpr),
          Colonnade::LiteralExpr.new(Colonnade::ScalarValue.new(Arrow::DataType.int64, 201_i64)).as(Colonnade::LogicalExpr),
        ],
      ).as(Colonnade::LogicalExpr),
    ]
    matched3, pruned3 = manifest.prune_files(f_in)
    matched3.map(&.path).should eq(["f1.vortex", "f3_legacy.vortex"])
    pruned3.should eq(1)

    # 4. IS NULL on score -> prunes f1 (null_count == 0), keeps f2 (null_count == 2) + f3_legacy
    f_is_null = [
      Colonnade::IsNullExpr.new(Colonnade::ColumnExpr.new("score"), negated: false).as(Colonnade::LogicalExpr),
    ]
    matched4, pruned4 = manifest.prune_files(f_is_null)
    matched4.map(&.path).should eq(["f2.vortex", "f3_legacy.vortex"])
    pruned4.should eq(1)
  end

  it "integrates zero-IO zone-map pruning into TieredTable#scan_with_scope without reading missing .cidx files" do
    schema = Arrow::Schema.new([
      Arrow::Field.new("time_ns", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("latency", Arrow::DataType.int64, nullable: false),
    ])
    store = Colonnade::IOStore::MemoryObjectStore.new
    cfg = Colonnade::Tiered::TieredConfig.new(
      table_name: "zm_scan_test",
      time_column: "time_ns",
      use_manifest: true,
      write_companion_index: false,
      write_fts_index: false,
    )
    table = Colonnade::Tiered::TieredTable.new(schema, store, cfg)

    entries = Array(Colonnade::Tiered::ManifestFileEntry).new(1_000) do |i|
      svc = "svc-#{i % 20}"
      Colonnade::Tiered::ManifestFileEntry.new(
        path: "cold/part-#{i.to_s.rjust(4, '0')}.vortex",
        min_time_ns: 1000_i64,
        max_time_ns: 2000_i64,
        row_count: 100_i64,
        column_stats: {
          "service" => Colonnade::Tiered::ColumnStatSummary.new(min_str: svc, max_str: svc, null_count: 0_i64),
          "latency" => Colonnade::Tiered::ColumnStatSummary.new(min_i64: (i % 10).to_i64 * 100, max_i64: (i % 10).to_i64 * 100 + 50, null_count: 0_i64),
        },
      )
    end
    manifest = Colonnade::Tiered::TableManifest.new(snapshot_id: 1_u64, files: entries)
    raw = manifest.to_json.to_slice
    store.put(table.manifest_store.version_path(1_u64), raw)
    store.put(table.manifest_store.latest_path, raw)

    filters = [
      Colonnade::BinaryExpr.new(
        Colonnade::ColumnExpr.new("service"),
        Colonnade::BinaryOp::Eq,
        Colonnade::LiteralExpr.new(Colonnade::ScalarValue.new(Arrow::DataType.utf8_view, "svc-7")),
      ).as(Colonnade::LogicalExpr),
      Colonnade::BinaryExpr.new(
        Colonnade::ColumnExpr.new("latency"),
        Colonnade::BinaryOp::Gte,
        Colonnade::LiteralExpr.new(Colonnade::ScalarValue.new(Arrow::DataType.int64, 700_i64)),
      ).as(Colonnade::LogicalExpr),
    ]
    scan = table.scan_with_scope(Colonnade::Tiered::QueryScope::ColdOnly, nil, filters, nil).as(Colonnade::Tiered::TieredScanExec)
    # svc-7 occurs every 20 files -> i % 20 == 7 -> i % 10 == 7 -> latency in [700, 750] -> 50 matching files out of 1000!
    scan.matched_cold_files.should eq(50)
    scan.pruned_cold_files.should eq(950)
    table.cidx_reads_count.should eq(0_i64)
    table.release
  end
end
