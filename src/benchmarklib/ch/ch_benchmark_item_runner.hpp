#pragma once

#include <memory>
#include <vector>

#include "abstract_benchmark_item_runner.hpp"
#include "benchmark_config.hpp"


namespace hyrise {


class CHBenchmarkItemRunner : public AbstractBenchmarkItemRunner {
 public:

  CHBenchmarkItemRunner(
      const std::shared_ptr<BenchmarkConfig>& config,
      int num_warehouses);


  const std::vector<BenchmarkItemID>& items() const override;


 protected:

  bool _on_execute_item(
      BenchmarkItemID item_id,
      BenchmarkSQLExecutor& executor) override;


  std::string item_name(
      BenchmarkItemID item_id) const override;


 private:

  int _num_warehouses;

  std::vector<BenchmarkItemID> _items;
};


} // namespace hyrise
