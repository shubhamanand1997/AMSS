#pragma once

// ═══════════════════════════════════════════════════════════════════════
// CHTableGenerator
//
// Generates the actual CH-benCHmark schema: TPC-C's schema, completely
// unmodified, plus the three tables CH-benCHmark adds from TPC-H
// (SUPPLIER, NATION, REGION), plus a CH-benCHmark-specific S_SUPPLIER_ID
// column appended to STOCK that links each stock row to a supplier.
//
// This is the piece that makes "OLTP and OLAP share the same tables"
// literally true: unlike the original orchestrator, which ran
// TPCCTableGenerator and TPCHTableGenerator independently (producing two
// disjoint schemas that happened to coexist in the same process), this
// generator is run ONCE and populates Hyrise's single global
// StorageManager (Hyrise::get().storage_manager) with one shared schema.
// Both the OLTP item runner (TPCCBenchmarkItemRunner, unmodified — the
// CH-benCHmark spec keeps all five TPC-C transactions as-is) and the OLAP
// item runner (the new FileBasedBenchmarkItemRunner running ch_queries/)
// then read and write the SAME Table objects.
//
// Implementation note: this derives from TPCCTableGenerator rather than
// AbstractTableGenerator directly, specifically so it can reuse
// TPCCTableGenerator's protected `_add_column` helper and `random_gen`
// member instead of reimplementing the chunked-column-building machinery.
// generate() below does NOT call TPCCTableGenerator::generate() — it
// re-invokes the individual generate_*_table() methods directly so that
// generate_stock_table_ch() (which adds S_SUPPLIER_ID) is used in place
// of the unmodified generate_stock_table().
//
// Table/column naming and the S_SUPPLIER_ID formula follow:
//   Cole et al., "The Mixed Workload CH-benCHmark", DBTest 2011.
// NATION/REGION seed data below is copied verbatim from the nations_list/
// regions_list arrays in third_party/tpch-dbgen/tpch_dbgen.c (the same
// reference generator TPCHTableGenerator already depends on), so it is
// the real TPC-H 25-nation/5-region set, not reconstructed from memory.
// ═══════════════════════════════════════════════════════════════════════

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>

#include "abstract_table_generator.hpp"
#include "benchmark_config.hpp"
#include "tpcc/tpcc_table_generator.hpp"

namespace hyrise {

class Table;

class CHTableGenerator : public TPCCTableGenerator {
 public:
  // Inherit TPCCTableGenerator's constructors unchanged — CHTableGenerator
  // takes the same (num_warehouses, benchmark_config) arguments.
  using TPCCTableGenerator::TPCCTableGenerator;

  // STOCK, extended with S_SUPPLIER_ID (CH-benCHmark's link from stock to
  // supplier). Replaces TPCCTableGenerator::generate_stock_table() in the
  // table map returned by generate() below.
  std::shared_ptr<Table> generate_stock_table_ch();

  // New tables, not present in plain TPC-C.
  std::shared_ptr<Table> generate_supplier_table();
  std::shared_ptr<Table> generate_nation_table();
  std::shared_ptr<Table> generate_region_table();

  std::unordered_map<std::string, BenchmarkTableInfo> generate() override;

  // Per the CH-benCHmark spec, SUPPLIER is fixed-size (not scaled by
  // warehouse count): "Supplier is fixed at 10,000." NATION/REGION use
  // the standard TPC-H cardinalities (25 / 5) — see the header comment
  // above re: the seed-data source. Some secondary descriptions of
  // CH-benCHmark mention an expanded 62-row NATION variant; we use the
  // standard 25-row TPC-H set here since it's the one we can source
  // verbatim and verify, and note the alternative for anyone who wants
  // strict fidelity to that specific variant.
  static constexpr int32_t NUM_SUPPLIERS = 10'000;
  static constexpr int32_t NUM_NATIONS = 25;
  static constexpr int32_t NUM_REGIONS = 5;

 protected:
  IndexesByTable _indexes_by_table() const override;
};

}  // namespace hyrise
