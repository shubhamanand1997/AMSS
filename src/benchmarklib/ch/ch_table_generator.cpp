#include "ch_table_generator.hpp"

#include <array>
#include <cstdint>
#include <filesystem>
#include <format>
#include <initializer_list>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "tpch/tpch_constants.hpp"
#include "tpch/tpch_table_generator.hpp"
#include "abstract_table_generator.hpp"
#include "benchmark_config.hpp"
#include "storage/chunk.hpp"
#include "storage/mvcc_data.hpp"
#include "storage/table.hpp"
#include "storage/table_column_definition.hpp"
#include "tpcc/constants.hpp"
#include "types.hpp"

namespace hyrise {

// ─────────────────────────────────────────────────────────────────────
// STOCK, extended with S_SUPPLIER_ID
//
// This is a duplicate of TPCCTableGenerator::generate_stock_table() (the
// original isn't decomposable enough to extend by composition — there's
// no hook to inject one extra column into the middle of its column list)
// with a single S_SUPPLIER_ID column added.
//
// S_SUPPLIER_ID formula per Cole et al.: s_i_id * s_w_id mod 10,000 =
// s_suppkey. We add +1 to map the result into SUPPLIER's 1-based key
// range (1..NUM_SUPPLIERS) rather than the raw mod's 0..9,999 — this is
// our own consistent offsetting choice, not a literal transcription of
// the spec's formula, so re-derive it yourself if you need bit-for-bit
// fidelity to a specific published implementation.
// ─────────────────────────────────────────────────────────────────────
std::shared_ptr<Table> CHTableGenerator::generate_stock_table_ch() {
  auto cardinalities = std::make_shared<std::vector<size_t>>(
      std::initializer_list<size_t>{num_warehouses, NUM_STOCK_ITEMS_PER_WAREHOUSE});

  // indices[0] = warehouse, indices[1] = stock/item
  auto segments_by_chunk = std::vector<Segments>{};
  auto column_definitions = TableColumnDefinitions{};

  auto original_ids = random_gen.select_unique_ids(NUM_ITEMS / 10, NUM_ITEMS);

  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_I_ID", cardinalities,
                        [&](const std::vector<size_t>& indices) {
                          return indices[1] + 1;
                        });
  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_W_ID", cardinalities,
                        [&](const std::vector<size_t>& indices) {
                          return indices[0] + 1;
                        });
  // NEW: links this stock row to a supplier in the shared SUPPLIER table.
  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_SUPPLIER_ID", cardinalities,
                        [&](const std::vector<size_t>& indices) {
                          const auto s_i_id = static_cast<int64_t>(indices[1] + 1);
                          const auto s_w_id = static_cast<int64_t>(indices[0] + 1);
                          return static_cast<int32_t>(((s_i_id * s_w_id) % CHTableGenerator::NUM_SUPPLIERS) + 1);
                        });
  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_QUANTITY", cardinalities,
                        [&](const std::vector<size_t>& /*indices*/) {
                          return random_gen.random_number(10, 100);
                        });
  for (auto district_i = int32_t{1}; district_i <= 10; district_i++) {
    _add_column<pmr_string>(segments_by_chunk, column_definitions, std::format("S_DIST_{:0>2}", district_i),
                             cardinalities, [&](const std::vector<size_t>& /*indices*/) {
                               return pmr_string{random_gen.astring(24, 24)};
                             });
  }
  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_YTD", cardinalities,
                        [&](const std::vector<size_t>& /*indices*/) {
                          return 0;
                        });
  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_ORDER_CNT", cardinalities,
                        [&](const std::vector<size_t>& /*indices*/) {
                          return 0;
                        });
  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_REMOTE_CNT", cardinalities,
                        [&](const std::vector<size_t>& /*indices*/) {
                          return 0;
                        });
  _add_column<pmr_string>(
      segments_by_chunk, column_definitions, "S_DATA", cardinalities, [&](const std::vector<size_t>& indices) {
        auto data = random_gen.astring(26, 50);
        if (original_ids.contains(indices[1])) {
          const auto original_string = std::string{"ORIGINAL"};
          const auto start_pos = random_gen.random_number(0, data.length() - 1 - original_string.length());
          data.replace(start_pos, original_string.length(), original_string);
        }
        return pmr_string{data};
      });

  auto table = std::make_shared<Table>(column_definitions, TableType::Data, _benchmark_config->chunk_size, UseMvcc::Yes);
  for (const auto& segments : segments_by_chunk) {
    const auto mvcc_data = std::make_shared<MvccData>(segments.front()->size(), CommitID{0});
    table->append_chunk(segments, mvcc_data);
  }

  return table;
}

// ─────────────────────────────────────────────────────────────────────
// SUPPLIER (fixed at NUM_SUPPLIERS rows regardless of warehouse count)
// ─────────────────────────────────────────────────────────────────────
std::shared_ptr<Table> CHTableGenerator::generate_supplier_table() {
  auto cardinalities = std::make_shared<std::vector<size_t>>(std::initializer_list<size_t>{
      static_cast<size_t>(NUM_SUPPLIERS)});

  // indices[0] = supplier
  auto segments_by_chunk = std::vector<Segments>{};
  auto column_definitions = TableColumnDefinitions{};

  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_SUPPKEY", cardinalities,
                        [&](const std::vector<size_t>& indices) {
                          return static_cast<int32_t>(indices[0] + 1);
                        });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "S_NAME", cardinalities,
                           [&](const std::vector<size_t>& indices) {
                             return pmr_string{std::format("Supplier#{:09d}", indices[0] + 1)};
                           });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "S_ADDRESS", cardinalities,
                           [&](const std::vector<size_t>& /*indices*/) {
                             return pmr_string{random_gen.astring(10, 40)};
                           });
  _add_column<int32_t>(segments_by_chunk, column_definitions, "S_NATIONKEY", cardinalities,
                        [&](const std::vector<size_t>& /*indices*/) {
                          return static_cast<int32_t>(random_gen.random_number(0, NUM_NATIONS - 1));
                        });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "S_PHONE", cardinalities,
                           [&](const std::vector<size_t>& /*indices*/) {
                             return pmr_string{std::format("{:0>2}-{}-{}-{}", random_gen.random_number(10, 34),
                                                            random_gen.nstring(3, 3), random_gen.nstring(3, 3),
                                                            random_gen.nstring(4, 4))};
                           });
  _add_column<float>(segments_by_chunk, column_definitions, "S_ACCTBAL", cardinalities,
                      [&](const std::vector<size_t>& /*indices*/) {
                        // Cents in [-99999, 999999] -> dollars in [-999.99, 9999.99], matching TPC-H's range.
                        const auto cents = static_cast<int64_t>(random_gen.random_number(0, 1'099'998)) - 99'999;
                        return static_cast<float>(cents) / 100.f;
                      });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "S_COMMENT", cardinalities,
                           [&](const std::vector<size_t>& /*indices*/) {
                             return pmr_string{random_gen.astring(25, 100)};
                           });

  auto table = std::make_shared<Table>(column_definitions, TableType::Data, _benchmark_config->chunk_size, UseMvcc::Yes);
  for (const auto& segments : segments_by_chunk) {
    const auto mvcc_data = std::make_shared<MvccData>(segments.front()->size(), CommitID{0});
    table->append_chunk(segments, mvcc_data);
  }

  return table;
}

// ─────────────────────────────────────────────────────────────────────
// NATION (25 rows) — name + region-key pairs copied verbatim from
// nations_list[] in third_party/tpch-dbgen/tpch_dbgen.c. Array index is
// the nation key (0-based); the second element of each pair is the
// region key it belongs to (also 0-based, see REGION below).
// ─────────────────────────────────────────────────────────────────────
std::shared_ptr<Table> CHTableGenerator::generate_nation_table() {
  static constexpr auto kNations = std::array<std::pair<const char*, int32_t>, 25>{{
      {"ALGERIA", 0},        {"ARGENTINA", 1},      {"BRAZIL", 1},   {"CANADA", 1},  {"EGYPT", 4},
      {"ETHIOPIA", 0},       {"FRANCE", 3},         {"GERMANY", 3},  {"INDIA", 2},   {"INDONESIA", 2},
      {"IRAN", 4},           {"IRAQ", 4},           {"JAPAN", 2},    {"JORDAN", 4},  {"KENYA", 0},
      {"MOROCCO", 0},        {"MOZAMBIQUE", 0},     {"PERU", 1},     {"CHINA", 2},   {"ROMANIA", 3},
      {"SAUDI ARABIA", 4},   {"VIETNAM", 2},        {"RUSSIA", 3},   {"UNITED KINGDOM", 3},
      {"UNITED STATES", 1},
  }};

  auto cardinalities = std::make_shared<std::vector<size_t>>(std::initializer_list<size_t>{
      static_cast<size_t>(NUM_NATIONS)});

  auto segments_by_chunk = std::vector<Segments>{};
  auto column_definitions = TableColumnDefinitions{};

  _add_column<int32_t>(segments_by_chunk, column_definitions, "N_NATIONKEY", cardinalities,
                        [&](const std::vector<size_t>& indices) {
                          return static_cast<int32_t>(indices[0]);
                        });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "N_NAME", cardinalities,
                           [&](const std::vector<size_t>& indices) {
                             return pmr_string{kNations[indices[0]].first};
                           });
  _add_column<int32_t>(segments_by_chunk, column_definitions, "N_REGIONKEY", cardinalities,
                        [&](const std::vector<size_t>& indices) {
                          return kNations[indices[0]].second;
                        });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "N_COMMENT", cardinalities,
                           [&](const std::vector<size_t>& /*indices*/) {
                             // Synthetic — not dbgen's actual generated nation comment text, which isn't
                             // referenced by any of the standard 22 queries' predicates.
                             return pmr_string{random_gen.astring(31, 114)};
                           });

  auto table = std::make_shared<Table>(column_definitions, TableType::Data, _benchmark_config->chunk_size, UseMvcc::Yes);
  for (const auto& segments : segments_by_chunk) {
    const auto mvcc_data = std::make_shared<MvccData>(segments.front()->size(), CommitID{0});
    table->append_chunk(segments, mvcc_data);
  }

  return table;
}

// ─────────────────────────────────────────────────────────────────────
// REGION (5 rows) — copied verbatim from regions_list[] in
// third_party/tpch-dbgen/tpch_dbgen.c.
// ─────────────────────────────────────────────────────────────────────
std::shared_ptr<Table> CHTableGenerator::generate_region_table() {
  static constexpr auto kRegions = std::array<const char*, 5>{
      "AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST",
  };

  auto cardinalities = std::make_shared<std::vector<size_t>>(std::initializer_list<size_t>{
      static_cast<size_t>(NUM_REGIONS)});

  auto segments_by_chunk = std::vector<Segments>{};
  auto column_definitions = TableColumnDefinitions{};

  _add_column<int32_t>(segments_by_chunk, column_definitions, "R_REGIONKEY", cardinalities,
                        [&](const std::vector<size_t>& indices) {
                          return static_cast<int32_t>(indices[0]);
                        });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "R_NAME", cardinalities,
                           [&](const std::vector<size_t>& indices) {
                             return pmr_string{kRegions[indices[0]]};
                           });
  _add_column<pmr_string>(segments_by_chunk, column_definitions, "R_COMMENT", cardinalities,
                           [&](const std::vector<size_t>& /*indices*/) {
                             return pmr_string{random_gen.astring(31, 115)};
                           });

  auto table = std::make_shared<Table>(column_definitions, TableType::Data, _benchmark_config->chunk_size, UseMvcc::Yes);
  for (const auto& segments : segments_by_chunk) {
    const auto mvcc_data = std::make_shared<MvccData>(segments.front()->size(), CommitID{0});
    table->append_chunk(segments, mvcc_data);
  }

  return table;
}

// ─────────────────────────────────────────────────────────────────────
// Assembles the full CH-benCHmark schema: TPC-C's own tables (via the
// inherited generate_*_table() methods, unmodified except STOCK) plus
// SUPPLIER/NATION/REGION. Deliberately does NOT call
// TPCCTableGenerator::generate() — that would build a STOCK table
// without S_SUPPLIER_ID that we'd just have to discard.
// ─────────────────────────────────────────────────────────────────────
std::unordered_map<std::string, BenchmarkTableInfo> CHTableGenerator::generate() {
  // Namespaced separately from plain "tpcc_cached_tables/" so a cache from
  // a prior plain-TPCC run is never mistaken for (or overwritten by) a
  // CH-extended one, and vice versa.
  /*const auto cache_directory = std::string{"ch_cached_tables/sf-"} + std::to_string(num_warehouses);
  if (_benchmark_config->cache_binary_tables && std::filesystem::is_directory(cache_directory)) {
    return _load_binary_tables_from_path(cache_directory);
  }
*/
const auto cache_directory =
    std::string{"ch_cached_tables/sf-"} + std::to_string(num_warehouses);

// Cache loading disabled: always generate fresh CH tables.
  const auto item_table = generate_item_table();
  const auto warehouse_table = generate_warehouse_table();
  const auto stock_table = generate_stock_table_ch();
  const auto district_table = generate_district_table();
  const auto customer_table = generate_customer_table();
  const auto history_table = generate_history_table();
  const auto new_order_table = generate_new_order_table();

  const auto order_line_counts = generate_order_line_counts();
  const auto order_table = generate_order_table(order_line_counts);
  const auto order_line_table = generate_order_line_table(order_line_counts);
const auto supplier_table = generate_supplier_table();
const auto nation_table = generate_nation_table();

const auto region_table = generate_region_table();


TPCHTableGenerator tpch_generator{
    1.0f,
    ClusteringConfiguration::None,
    _benchmark_config
};

auto tpch_table_info = tpch_generator.generate();
  auto table_info_by_name = std::unordered_map<std::string, BenchmarkTableInfo>({
      {"ITEM", BenchmarkTableInfo{item_table}},
      {"WAREHOUSE", BenchmarkTableInfo{warehouse_table}},
      {"STOCK", BenchmarkTableInfo{stock_table}},
      {"DISTRICT", BenchmarkTableInfo{district_table}},
      {"CUSTOMER", BenchmarkTableInfo{customer_table}},
      {"HISTORY", BenchmarkTableInfo{history_table}},
      {"ORDER", BenchmarkTableInfo{order_table}},
      {"ORDER_LINE", BenchmarkTableInfo{order_line_table}},
      {"NEW_ORDER", BenchmarkTableInfo{new_order_table}},
      {"SUPPLIER", BenchmarkTableInfo{supplier_table}},
      {"NATION", BenchmarkTableInfo{nation_table}},
      {"REGION", BenchmarkTableInfo{region_table}},
  });

// Add TPC-H analytical tables required by CH queries.
// SUPPLIER/NATION/REGION are already generated by CHTableGenerator.
for (auto& [table_name, table_info] : tpch_table_info) {

  if (table_name == "SUPPLIER" ||
      table_name == "NATION" ||
      table_name == "REGION") {
    continue;
  }

  table_info_by_name.emplace(
      table_name,
      std::move(table_info));
}

  if (_benchmark_config->cache_binary_tables) {
    std::filesystem::create_directories(cache_directory);
    for (auto& [table_name, table_info] : table_info_by_name) {
      table_info.binary_file_path = cache_directory + "/" + table_name + ".bin";
    }
  }

  return table_info_by_name;
}

AbstractTableGenerator::IndexesByTable CHTableGenerator::_indexes_by_table() const {
  // Start from TPC-C's own indexes, then extend STOCK's entry and add the
  // three new tables.
  auto indexes = TPCCTableGenerator::_indexes_by_table();
  indexes["STOCK"].push_back({"S_SUPPLIER_ID"});
  indexes["SUPPLIER"] = {{"S_SUPPKEY"}, {"S_NATIONKEY"}};
  indexes["NATION"] = {{"N_NATIONKEY"}, {"N_REGIONKEY"}};
  indexes["REGION"] = {{"R_REGIONKEY"}};
  return indexes;
}

// NOTE: TPCCTableGenerator::_add_constraints() (inherited, not overridden
// here) declares primary/foreign-key constraints for the original TPC-C
// tables only. SUPPLIER/NATION/REGION and STOCK.S_SUPPLIER_ID get no
// declared constraints. This doesn't affect query correctness (Hyrise
// doesn't require FK constraints to plan or execute joins), but if your
// evaluation relies on the optimizer's constraint-based rewrites, you'll
// want to add an override here using the same primary_key_constraint /
// foreign_key_constraint helpers TPCCTableGenerator::_add_constraints
// uses (storage/constraints/constraint_utils.hpp).

}  // namespace hyrise
