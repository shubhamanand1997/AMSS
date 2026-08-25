#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include "storage/chunk_sealing/scheduler.hpp"
#include "storage/chunk_sealing/scheduler_factory.hpp"
#include "storage/chunk_sealing/trackers/staleness_tracker.hpp"
#include "storage/chunk_sealing/trackers/fill_tracker.hpp"
#include "storage/chunk_sealing/trackers/jitter_tracker.hpp"
#include "storage/chunk_sealing/trackers/workload_tracker.hpp"
#include "storage/chunk_sealing/trackers/threshold_adapter.hpp"

namespace hyrise {

class Table;
class Scheduler;
class Chunk;
bool is_chunk_already_encoded(const Table* table, ChunkID chunk_id);
namespace amss2_stats {
  void set_final_worker_pool_cpu_ns(int64_t value);
  void print();
  extern std::atomic<int64_t> sum_latency_during_compression_ns;
  extern std::atomic<int64_t> count_during_compression;
  extern std::atomic<int64_t> sum_latency_idle_ns;
  extern std::atomic<int64_t> count_idle;

  extern std::atomic<int64_t> sum_latency_during_compression_tpch_ns;
  extern std::atomic<int64_t> count_during_compression_tpch;
  extern std::atomic<int64_t> sum_latency_during_compression_tpcc_ns;
  extern std::atomic<int64_t> count_during_compression_tpcc;
  extern std::atomic<int64_t> sum_latency_idle_tpch_ns;
  extern std::atomic<int64_t> count_idle_tpch;
  extern std::atomic<int64_t> sum_latency_idle_tpcc_ns;
  extern std::atomic<int64_t> count_idle_tpcc;

  extern std::atomic<int64_t> sum_latency_during_compression_delivery_ns;
  extern std::atomic<int64_t> count_during_compression_delivery;
  extern std::atomic<int64_t> sum_latency_idle_delivery_ns;
  extern std::atomic<int64_t> count_idle_delivery;
  extern std::atomic<int64_t> sum_latency_during_compression_neworder_ns;
  extern std::atomic<int64_t> count_during_compression_neworder;
  extern std::atomic<int64_t> sum_latency_idle_neworder_ns;
  extern std::atomic<int64_t> count_idle_neworder;
  extern std::atomic<int64_t> sum_latency_during_compression_orderstatus_ns;
  extern std::atomic<int64_t> count_during_compression_orderstatus;
  extern std::atomic<int64_t> sum_latency_idle_orderstatus_ns;
  extern std::atomic<int64_t> count_idle_orderstatus;
  extern std::atomic<int64_t> sum_latency_during_compression_payment_ns;
  extern std::atomic<int64_t> count_during_compression_payment;
  extern std::atomic<int64_t> sum_latency_idle_payment_ns;
  extern std::atomic<int64_t> count_idle_payment;
  extern std::atomic<int64_t> sum_latency_during_compression_stocklevel_ns;
  extern std::atomic<int64_t> count_during_compression_stocklevel;
  extern std::atomic<int64_t> sum_latency_idle_stocklevel_ns;
  extern std::atomic<int64_t> count_idle_stocklevel;
}

class AMSS2BackgroundScheduler {

public:

    static AMSS2BackgroundScheduler& instance();

    ~AMSS2BackgroundScheduler();


    void start();

    void stop();


    uint64_t last_interval_us() const {
        return _last_interval_us.load();
    }


    // Metrics
    static uint64_t get_total_checks();

    static uint64_t get_compression_events();

    static uint64_t get_chunks_encoded();

    static uint64_t get_total_compress_ms();

    static int64_t get_cumulative_compress_cpu_ns();
    static bool is_compression_in_progress();

    static double get_overhead_pct(
        double duration_sec);

    static void reset_stats();

    static void print_stats();



private:

    AMSS2BackgroundScheduler() = default;

StalenessTracker  _generic_staleness_tracker;
FillTracker       _generic_fill_tracker;
JitterTracker     _generic_jitter_tracker;
WorkloadTracker   _generic_workload_tracker;
ThresholdAdapter  _generic_threshold_adapter;
    void _run();


    void _evaluate_table(
       const std::string& table_name,
       Scheduler& scheduler);


    void _compress_table(
        const std::shared_ptr<Table>& table,
        const std::string& table_name,
        ChunkID chunk_count);







private:


    struct TableState {

        size_t last_chunk_count{0};

        size_t last_row_count{0};

    };


    std::unordered_map<std::string, TableState>
        _table_states;



    std::unordered_map<
        std::string,
        std::chrono::steady_clock::time_point>
        _last_compress_time;


    std::mutex _cooldown_mutex;



    std::thread _thread;


    std::atomic<bool> _running{false};


    std::atomic<int64_t>
        _last_interval_us{500000};

};

}
