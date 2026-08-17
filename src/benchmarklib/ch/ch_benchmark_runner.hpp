#pragma once

#include <memory>
#include <string>

#include "benchmark_config.hpp"

namespace hyrise {

class MetricCollector;
class SystemMonitor;
class ResultAggregator;

class BenchmarkRunner;

struct RunSummary {
  std::string scheduler;

  uint32_t warehouses{1};

  uint32_t run_id{0};

  double duration_sec{0.0};

  double oltp_tps{0.0};

  double scheduler_overhead{0.0};

  uint64_t compressed_chunks{0};
};

struct CHBenchmarkRunnerConfiguration {
  uint32_t warehouses{1};

  uint32_t oltp_clients{4};

  uint32_t olap_clients{1};

  uint32_t chunk_size{100000};

  uint32_t duration{300};

  uint32_t warmup{30};

  uint32_t tpch_delay{30};

  uint32_t run_id{1};

  std::string scheduler;

  std::string query_path;

  std::string output_prefix;
};

class CHBenchmarkRunner {
 public:
  explicit CHBenchmarkRunner(
      const CHBenchmarkRunnerConfiguration& config);

  RunSummary run();

 private:
  void _prepare_schema();

  void _start_monitor();

  void _stop_monitor();

  void _start_oltp();

  void _start_olap();

  void _wait();

  RunSummary _collect_results();

  std::shared_ptr<BenchmarkConfig> _create_tpcc_config();

  std::shared_ptr<BenchmarkConfig> _create_olap_config();

 private:
  CHBenchmarkRunnerConfiguration _config;

  std::shared_ptr<BenchmarkConfig> _tpcc_config;

  std::shared_ptr<BenchmarkConfig> _olap_config;

  std::unique_ptr<BenchmarkRunner> _tpcc_runner;

  std::unique_ptr<BenchmarkRunner> _olap_runner;

  std::unique_ptr<MetricCollector> _metrics;

  std::unique_ptr<SystemMonitor> _monitor;
};

}  // namespace hyrise
