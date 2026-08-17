#include "ch_benchmark_runner.hpp"

#include <chrono>
#include <iostream>
#include <thread>

namespace hyrise {

CHBenchmarkRunner::CHBenchmarkRunner(
    const CHBenchmarkRunnerConfiguration& config)
    : _config(config) {}

RunSummary CHBenchmarkRunner::run() {
  std::cout << "[CH] Preparing benchmark\n";

  _prepare_schema();

  _start_monitor();

  _start_oltp();

  std::this_thread::sleep_for(
      std::chrono::seconds(_config.tpch_delay));

  _start_olap();

  _wait();

  _stop_monitor();

  return _collect_results();
}

void CHBenchmarkRunner::_prepare_schema() {}

void CHBenchmarkRunner::_start_monitor() {}

void CHBenchmarkRunner::_stop_monitor() {}

void CHBenchmarkRunner::_start_oltp() {}

void CHBenchmarkRunner::_start_olap() {}

void CHBenchmarkRunner::_wait() {}

RunSummary CHBenchmarkRunner::_collect_results() {
  RunSummary summary;

  summary.scheduler = _config.scheduler;

  summary.warehouses = _config.warehouses;

  summary.run_id = _config.run_id;

  return summary;
}

std::shared_ptr<BenchmarkConfig>
CHBenchmarkRunner::_create_tpcc_config() {
  return std::make_shared<BenchmarkConfig>();
}

std::shared_ptr<BenchmarkConfig>
CHBenchmarkRunner::_create_olap_config() {
  return std::make_shared<BenchmarkConfig>();
}

}  // namespace hyrise
