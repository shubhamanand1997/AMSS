#include "ch_benchmark_item_runner.hpp"

#include <numeric>
#include <string>

#include "benchmark_sql_executor.hpp"

#include "storage/chunk_sealing/amss2_olap_tracker.hpp"
#include "tpcc/procedures/tpcc_delivery.hpp"
#include "tpcc/procedures/tpcc_new_order.hpp"
#include "tpcc/procedures/tpcc_order_status.hpp"
#include "tpcc/procedures/tpcc_payment.hpp"
#include "tpcc/procedures/tpcc_stock_level.hpp"
#include "tpch/tpch_benchmark_item_runner.hpp"

#include "tpch/tpch_queries.hpp"

#include "utils/assert.hpp"


namespace hyrise {


CHBenchmarkItemRunner::CHBenchmarkItemRunner(
    const std::shared_ptr<BenchmarkConfig>& config,
    int num_warehouses)
    :
    AbstractBenchmarkItemRunner(config),
    _num_warehouses(num_warehouses) {


  /*
   * CH-benCHmark workload
   *
   * 0-4   TPC-C transactions
   * 5-26  TPC-H queries
   */


  _items.resize(
      5 + tpch_queries.size());


  std::iota(
      _items.begin(),
      _items.end(),
      BenchmarkItemID{0});



}



const std::vector<BenchmarkItemID>&
CHBenchmarkItemRunner::items() const {

  return _items;
}




bool CHBenchmarkItemRunner::_on_execute_item(
    const BenchmarkItemID item_id,
    BenchmarkSQLExecutor& executor) {

  /*std::cout
      << "\n[CH ITEM EXECUTING] "
      << item_name(item_id)
      << " (id="
      << static_cast<uint32_t>(item_id)
      << ")"
      << std::endl;
*/

  /*
   * existing code continues here
   */


  switch (item_id) {

    case 0:
      return TPCCDelivery{
          _num_warehouses,
          executor}.execute();


    case 1:
      return TPCCNewOrder{
          _num_warehouses,
          executor}.execute();


    case 2:
      return TPCCOrderStatus{
          _num_warehouses,
          executor}.execute();


    case 3:
      return TPCCPayment{
          _num_warehouses,
          executor}.execute();


    case 4:
      return TPCCStockLevel{
          _num_warehouses,
          executor}.execute();


    default:
      break;
  }


  /*
   * TPCH query execution
   *
   * item 5 -> Q1
   * item 6 -> Q2
   * ...
   */


const auto query_id =
    item_id - BenchmarkItemID{5};

AMSS2OlapTracker::instance().active_olap_queries.fetch_add(1);
bool success = false;
try {
  TPCHBenchmarkItemRunner tpch_runner(
      _config,
      false,
      1.0f,
      ClusteringConfiguration::None
  );
  const auto sql =
      tpch_runner._build_query(BenchmarkItemID{query_id});
  const auto [status, table] =
      executor.execute(sql);
  success = (status == SQLPipelineStatus::Success);
} catch (...) {
  AMSS2OlapTracker::instance().active_olap_queries.fetch_sub(1);
  throw;
}
AMSS2OlapTracker::instance().active_olap_queries.fetch_sub(1);
return success;

}

std::string CHBenchmarkItemRunner::item_name(
    const BenchmarkItemID item_id) const {


  switch (item_id) {


    case 0:
      return "Delivery";

    case 1:
      return "NewOrder";

    case 2:
      return "OrderStatus";

    case 3:
      return "Payment";

    case 4:
      return "StockLevel";

    default:
      break;
  }


  return "TPCH-Q" +
      std::to_string(
          item_id - BenchmarkItemID{4});
}


} // namespace hyrise
