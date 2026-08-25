#include <chrono>
#include <iostream>
#include <memory>

#include <cxxopts.hpp>

#include "benchmarklib/benchmark_runner.hpp"
#include "benchmark_config.hpp"
#include "storage/chunk_sealing/amss2_background_scheduler.hpp"
#include "storage/chunk_sealing/scheduler_mode.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"
#include "storage/chunk_sealing/amss2_parameters.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"
#include "benchmarklib/ch/ch_benchmark_item_runner.hpp"
#include "benchmarklib/ch/ch_table_generator.hpp"


namespace hyrise {


class CHBenchmark {

 public:

  CHBenchmark(
      int argc,
      char** argv)
      : _argc(argc),
        _argv(argv) {}



  void run() {


    std::cout
        << "[CH] Starting CH-benCHmark\n";



    auto config =
        std::make_shared<BenchmarkConfig>();
config->encode_tables = false;


auto options =
    BenchmarkRunner::get_basic_cli_options(
        "hyriseBenchmarkCH");


options.add_options()

(
    "duration",
    "Benchmark duration in seconds",
    cxxopts::value<int>()
        ->default_value("60")
)
(
    "chunk_scheduler",
    "Chunk sealing scheduler: amss2, no_merge, delta_threshold, latency_deferral, workload_aware, reactive_consensus",
    cxxopts::value<std::string>()->default_value("amss2")
)
("amss2_verbose",
 "Enable AMSS2 verbose debugging",
 cxxopts::value<bool>()->default_value("false"))
(
    "warehouses",
    "Number of warehouses",
    cxxopts::value<int>()
        ->default_value("1")
);


    auto args =
        options.parse(
            _argc,
            _argv);

const auto scheduler_name =
args["chunk_scheduler"].as<std::string>();
if (scheduler_name == "amss2") {
    g_scheduler_mode = SchedulerMode::AMSS2;
} else if (scheduler_name == "delta_threshold") {
    g_scheduler_mode = SchedulerMode::DeltaThreshold;
}  else if (scheduler_name == "no_merge") {
    g_scheduler_mode = SchedulerMode::NoMerge;
} else if (scheduler_name == "latency_deferral") {
    g_scheduler_mode = SchedulerMode::LatencyDeferral;
} else if (scheduler_name == "workload_aware") {
    g_scheduler_mode = SchedulerMode::WorkloadAware;
} else if (scheduler_name == "reactive_consensus") {
    g_scheduler_mode = SchedulerMode::ReactiveConsensus;
} else {
    std::cerr << "Unknown scheduler: "
              << scheduler_name
              << std::endl;
    return;
}
g_amss2_verbose = args["amss2_verbose"].as<bool>();

AMSS2Parameters::instance().verbose_logging =
    g_amss2_verbose;

config->max_duration =
    std::chrono::seconds{
        args["duration"].as<int>()
    };
config->cache_binary_tables = !args["dont_cache_binary_tables"].as<bool>();
    if(args.count("help")) {

      std::cout
          << options.help()
          << std::endl;

      return;

    }



if(args.count("output")) {

    config->output_file_path =
        args["output"].as<std::string>();

}


if(args.count("system_metrics")) {

    config->system_metrics = true;

}


if(args.count("duration")) {

    config->max_duration =
        std::chrono::seconds{
            args["duration"].as<int>()
        };

}
else {

    config->max_duration =
        std::chrono::seconds{300};

}


config->warmup_duration = std::chrono::seconds{
    args.count("warmup")
        ? static_cast<int64_t>(args["warmup"].as<uint64_t>())
        : 10
};
if (args.count("mode") && args["mode"].as<std::string>() == "Shuffled") {
    config->benchmark_mode = BenchmarkMode::Shuffled;
} else {
    config->benchmark_mode = BenchmarkMode::Ordered;
}

config->clients = args.count("clients")
    ? args["clients"].as<uint32_t>()
    : 8;

config->enable_scheduler = args["scheduler"].as<bool>();
config->cores = args.count("cores") ? args["cores"].as<uint32_t>() : 0;

    const auto warehouses =
        args["warehouses"]
            .as<int>();





    auto context =
        BenchmarkRunner::create_context(
            *config);




auto runner =
    std::make_unique<BenchmarkRunner>(

        *config,

        std::make_unique<CHBenchmarkItemRunner>(
            config,
            warehouses),

        std::make_unique<CHTableGenerator>(
            warehouses,
            config),

        context
    );


    std::cout
        << "[CH] Running mixed workload\n";



 runner->run();

      // Stop AMSS2 before benchmark shutdown/static destruction.
      if (g_scheduler_mode != SchedulerMode::NoMerge) {
        AMSS2BackgroundScheduler::instance().stop();  // stop() calls amss2_stats::print() internally
      } else {
        // No AMSS2 thread was started in no_merge mode, so there's nothing to stop — but we still need
        // the metrics dump (all-zero compression stats + real worker_pool_cpu_ns) for no_merge-vs-amss2
        // comparison in synthetic validation.
        amss2_stats::print();
      }

      std::cout
          << "[CH] Finished";

  }

 private:

  int _argc;

  char** _argv;

};


}



int main(
    int argc,
    char** argv) {


  hyrise::CHBenchmark benchmark(
      argc,
      argv);


  benchmark.run();


  return 0;

}
