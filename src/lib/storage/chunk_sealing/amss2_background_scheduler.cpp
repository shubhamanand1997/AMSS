/**
 * amss2_background_scheduler.cpp
 *
 * AMSS2 Background Compression Scheduler.
 *
 * Architecture:
 *   - Runs as a dedicated background thread
 *   - Wakes every 500ms (MONITOR_INTERVAL_MS)
 *   - Iterates over all tables in StorageManager
 *   - For each table builds an ActiveChunkSnapshot
 *   - Passes snapshot through AMSS2Scheduler::should_seal()
 *   - If decision = true, calls ChunkEncoder::encode_chunks()
 *   - Per-table cooldown prevents thrashing
 *   - Never touches Table::append() — storage lifecycle untouched
 *
 * Signal flow (per table per cycle):
 *   staleness_tracker → fill_tracker → jitter_tracker
 *   → workload_tracker → threshold_adapter → decision_engine
 *   → merge executor (if votes >= 2 AND system_calm)
 *
 * Integration:
 *   Started in Hyrise::Hyrise() constructor
 *   Stopped in Hyrise::reset()
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include <ctime>
#include "scheduler/node_queue_scheduler.hpp"
#include "storage/chunk_sealing/amss2_olap_tracker.hpp"
#include "storage/segment_encoding_utils.hpp"
#include "hyrise.hpp"
#include "storage/chunk_encoder.hpp"
#include "storage/chunk_sealing/active_chunk_snapshot.hpp"
#include "storage/chunk_sealing/schedulers/amss2_scheduler.hpp"
#include "storage/chunk_sealing/table_runtime_registry.hpp"
#include "storage/chunk_sealing/table_runtime_state.hpp"
#include "storage/encoding_type.hpp"
#include "storage/storage_manager.hpp"
#include "storage/table.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"
#include "storage/chunk_sealing/amss2_background_scheduler.hpp"
// ═══════════════════════════════════════════════════
// Global scheduler statistics
// Updated by background thread, read by benchmark
// ═══════════════════════════════════════════════════
namespace hyrise {

// ═══════════════════════════════════════════════════
// Global scheduler statistics
// Updated by background thread, read by benchmark
// ═══════════════════════════════════════════════════

namespace {

constexpr uint64_t MONITOR_INTERVAL_MS = 500;
constexpr int64_t COOLDOWN_MS = 5000;

}


// ═══════════════════════════════════════════════════
// AMSS2 statistics
// ═══════════════════════════════════════════════════

namespace amss2_stats {

static std::atomic<uint64_t> total_checks{0};
static std::atomic<uint64_t> total_decisions{0};
static std::atomic<uint64_t> compression_events{0};
static std::atomic<uint64_t> skip_cooldown{0};
static std::atomic<uint64_t> skip_no_chunks{0};
static std::atomic<uint64_t> skip_already_encoded{0};
static std::atomic<uint64_t> chunks_encoded{0};
static std::atomic<uint64_t> segments_encoded{0};
static std::atomic<uint64_t> total_compress_ms{0};
static std::atomic<uint64_t> total_decision_us{0};
static std::atomic<uint64_t> skip_all_encoded_in_batch{0};
static std::atomic<uint64_t> proceed_decisions{0};
static std::atomic<uint64_t> no_runtime_fallback{0};
static std::atomic<uint64_t> gate_jitter_blocks{0};
static std::atomic<uint64_t> gate_olap_active_blocks{0};
static std::atomic<uint64_t> gate_settled_skip_blocks{0};
static std::atomic<uint64_t> not_triggered_sealed_table{0};
static std::atomic<uint64_t> not_triggered_normal_path{0};
static std::atomic<uint64_t> generic_checks{0};
static std::atomic<uint64_t> generic_proceed{0};
static std::atomic<int64_t> cumulative_compress_cpu_ns{0};
static std::atomic<bool> compression_in_progress{false};  // true while _compress_table() is actively encoding chunks
std::atomic<int64_t> sum_latency_during_compression_ns{0};
std::atomic<int64_t> count_during_compression{0};
std::atomic<int64_t> sum_latency_idle_ns{0};
std::atomic<int64_t> count_idle{0};
std::atomic<int64_t> sum_latency_during_compression_tpch_ns{0};
std::atomic<int64_t> count_during_compression_tpch{0};
std::atomic<int64_t> sum_latency_during_compression_tpcc_ns{0};
std::atomic<int64_t> count_during_compression_tpcc{0};
std::atomic<int64_t> sum_latency_idle_tpch_ns{0};
std::atomic<int64_t> count_idle_tpch{0};
std::atomic<int64_t> sum_latency_idle_tpcc_ns{0};
std::atomic<int64_t> count_idle_tpcc{0};
std::atomic<int64_t> sum_latency_during_compression_delivery_ns{0};
std::atomic<int64_t> count_during_compression_delivery{0};
std::atomic<int64_t> sum_latency_idle_delivery_ns{0};
std::atomic<int64_t> count_idle_delivery{0};
std::atomic<int64_t> sum_latency_during_compression_neworder_ns{0};
std::atomic<int64_t> count_during_compression_neworder{0};
std::atomic<int64_t> sum_latency_idle_neworder_ns{0};
std::atomic<int64_t> count_idle_neworder{0};
std::atomic<int64_t> sum_latency_during_compression_orderstatus_ns{0};
std::atomic<int64_t> count_during_compression_orderstatus{0};
std::atomic<int64_t> sum_latency_idle_orderstatus_ns{0};
std::atomic<int64_t> count_idle_orderstatus{0};
std::atomic<int64_t> sum_latency_during_compression_payment_ns{0};
std::atomic<int64_t> count_during_compression_payment{0};
std::atomic<int64_t> sum_latency_idle_payment_ns{0};
std::atomic<int64_t> count_idle_payment{0};
std::atomic<int64_t> sum_latency_during_compression_stocklevel_ns{0};
std::atomic<int64_t> count_during_compression_stocklevel{0};
std::atomic<int64_t> sum_latency_idle_stocklevel_ns{0};
std::atomic<int64_t> count_idle_stocklevel{0};
static std::atomic<int64_t> final_worker_pool_cpu_ns{-1}; 

inline std::atomic<double> generic_staleness_min{1e9};
inline std::atomic<double> generic_staleness_max{-1e9};
inline std::atomic<double> generic_staleness_last{0.0};

inline std::atomic<double> generic_workload_min{1e9};
inline std::atomic<double> generic_workload_max{-1e9};
inline std::atomic<double> generic_workload_last{0.0};

inline std::atomic<double> generic_jitter_min{1e9};
inline std::atomic<double> generic_jitter_max{-1e9};
inline std::atomic<double> generic_jitter_last{0.0};
inline std::atomic<double> generic_fillpct_min{1e9};   // row_count/target_chunk_size
inline std::atomic<double> generic_fillpct_max{-1e9};
inline std::atomic<double> generic_fillpct_last{0.0};
void reset() {

    total_checks = 0;
    total_decisions = 0;
    compression_events = 0;
    skip_cooldown = 0;
    skip_no_chunks = 0;
    skip_already_encoded = 0;
    chunks_encoded = 0;
    segments_encoded = 0;
    total_compress_ms = 0;
    total_decision_us = 0;
    skip_all_encoded_in_batch = 0;

    proceed_decisions = 0;
    no_runtime_fallback = 0;
    gate_jitter_blocks = 0;
    gate_olap_active_blocks = 0;
    gate_settled_skip_blocks = 0;
    not_triggered_normal_path = 0;
    generic_checks = 0;
    generic_proceed = 0;
    sum_latency_during_compression_ns = 0;
    count_during_compression = 0;
    sum_latency_idle_ns = 0;
    count_idle = 0;
    sum_latency_during_compression_tpch_ns = 0;
    count_during_compression_tpch = 0;
    sum_latency_during_compression_tpcc_ns = 0;
    count_during_compression_tpcc = 0;
    sum_latency_idle_tpch_ns = 0;
    count_idle_tpch = 0;
    sum_latency_idle_tpcc_ns = 0;
    count_idle_tpcc = 0;
    sum_latency_during_compression_delivery_ns = 0;
    count_during_compression_delivery = 0;
    sum_latency_idle_delivery_ns = 0;
    count_idle_delivery = 0;
    sum_latency_during_compression_neworder_ns = 0;
    count_during_compression_neworder = 0;
    sum_latency_idle_neworder_ns = 0;
    count_idle_neworder = 0;
    sum_latency_during_compression_orderstatus_ns = 0;
    count_during_compression_orderstatus = 0;
    sum_latency_idle_orderstatus_ns = 0;
    count_idle_orderstatus = 0;
    sum_latency_during_compression_payment_ns = 0;
    count_during_compression_payment = 0;
    sum_latency_idle_payment_ns = 0;
    count_idle_payment = 0;
    sum_latency_during_compression_stocklevel_ns = 0;
    count_during_compression_stocklevel = 0;
    sum_latency_idle_stocklevel_ns = 0;
    count_idle_stocklevel = 0;

}

void set_final_worker_pool_cpu_ns(int64_t value) {
    final_worker_pool_cpu_ns.store(value);
}

void print() {

    std::cout << "\n[AMSS2 METRICS]\n";

    std::cout << "scheduler_checks="
              << total_checks.load()
              << "\n";

std::cout << "proceed_decisions=" << amss2_stats::proceed_decisions.load() << "\n"
          << "no_runtime_fallback=" << amss2_stats::no_runtime_fallback.load() << "\n"
          << "gate_jitter_blocks=" << amss2_stats::gate_jitter_blocks.load() << "\n"
          << "gate_olap_active_blocks=" << amss2_stats::gate_olap_active_blocks.load() << "\n"
          << "gate_settled_skip_blocks=" << amss2_stats::gate_settled_skip_blocks.load() << "\n"
          << "not_triggered_sealed_table=" << amss2_stats::not_triggered_sealed_table.load() << "\n"
          << "not_triggered_normal_path=" << amss2_stats::not_triggered_normal_path.load() << "\n"
          << "generic_checks=" << amss2_stats::generic_checks.load() << "\n"
          << "generic_proceed=" << amss2_stats::generic_proceed.load() << "\n";

// ── Diagnostic: real observed values for generic-path trackers ──
std::cout << "generic_staleness_min=" << amss2_stats::generic_staleness_min.load() << "\n"
          << "generic_staleness_max=" << amss2_stats::generic_staleness_max.load() << "\n"
          << "generic_staleness_last=" << amss2_stats::generic_staleness_last.load() << "\n"
          << "generic_workload_min=" << amss2_stats::generic_workload_min.load() << "\n"
          << "generic_workload_max=" << amss2_stats::generic_workload_max.load() << "\n"
          << "generic_workload_last=" << amss2_stats::generic_workload_last.load() << "\n"
          << "generic_jitter_min=" << amss2_stats::generic_jitter_min.load() << "\n"
          << "generic_jitter_max=" << amss2_stats::generic_jitter_max.load() << "\n"
          << "generic_jitter_last=" << amss2_stats::generic_jitter_last.load() << "\n"
          << "generic_fillpct_min=" << amss2_stats::generic_fillpct_min.load() << "\n"
          << "generic_fillpct_max=" << amss2_stats::generic_fillpct_max.load() << "\n"
          << "generic_fillpct_last=" << amss2_stats::generic_fillpct_last.load() << "\n"
          << "generic_jitter_last=" << amss2_stats::generic_jitter_last.load()
          << std::endl;   // explicit flush — must survive a kill, unlike the per-call prints


    std::cout << "compression_events="
              << compression_events.load()
              << "\n";

    std::cout << "skip_cooldown="
              << skip_cooldown.load()
              << "\n";

    std::cout << "skip_no_chunks="
              << skip_no_chunks.load()
              << "\n";

    std::cout << "skip_already_encoded="
              << skip_already_encoded.load()
              << "\n";

    std::cout << "chunks_encoded="
              << chunks_encoded.load()
              << "\n";

    std::cout << "segments_encoded="
              << segments_encoded.load()
              << "\n";

    std::cout << "total_compress_ms="
              << total_compress_ms.load()
              << "\n";

    std::cout << "cumulative_compress_cpu_ns="
              << cumulative_compress_cpu_ns.load()
              << "\n";

    // ── Worker-pool CPU time (ground-truth contention comparison) ──

std::cout << "worker_pool_cpu_ns=";

if (const auto captured = final_worker_pool_cpu_ns.load(); captured >= 0) {
  std::cout << captured;
} else if (const auto* node_scheduler =
               dynamic_cast<const NodeQueueScheduler*>(
                   Hyrise::get().scheduler().get())) {
  std::cout << node_scheduler->get_total_worker_cpu_ns();
} else {
  std::cout << "unavailable(non_node_queue_scheduler)";
}

std::cout << "\n";
// ── Query-latency inflation signal (Signal B): avg latency during active compression vs idle ──
{
  const auto during_sum = sum_latency_during_compression_ns.load();
  const auto during_count = count_during_compression.load();
  const auto idle_sum = sum_latency_idle_ns.load();
  const auto idle_count = count_idle.load();
  std::cout << "count_queries_during_compression=" << during_count << "\n";
  std::cout << "count_queries_idle=" << idle_count << "\n";
  std::cout << "avg_latency_during_compression_ns=";
  if (during_count > 0) {
    std::cout << (during_sum / during_count);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "avg_latency_idle_ns=";
  if (idle_count > 0) {
    std::cout << (idle_sum / idle_count);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";

  // ── Signal B, split by item type (TPC-H analytical vs TPC-C transactional) ──
  const auto during_sum_tpch = sum_latency_during_compression_tpch_ns.load();
  const auto during_count_tpch = count_during_compression_tpch.load();
  const auto during_sum_tpcc = sum_latency_during_compression_tpcc_ns.load();
  const auto during_count_tpcc = count_during_compression_tpcc.load();
  const auto idle_sum_tpch = sum_latency_idle_tpch_ns.load();
  const auto idle_count_tpch = count_idle_tpch.load();
  const auto idle_sum_tpcc = sum_latency_idle_tpcc_ns.load();
  const auto idle_count_tpcc = count_idle_tpcc.load();

  std::cout << "count_queries_during_compression_tpch=" << during_count_tpch << "\n";
  std::cout << "count_queries_during_compression_tpcc=" << during_count_tpcc << "\n";
  std::cout << "count_queries_idle_tpch=" << idle_count_tpch << "\n";
  std::cout << "count_queries_idle_tpcc=" << idle_count_tpcc << "\n";

  std::cout << "avg_latency_during_compression_tpch_ns=";
  if (during_count_tpch > 0) {
    std::cout << (during_sum_tpch / during_count_tpch);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";

  std::cout << "avg_latency_during_compression_tpcc_ns=";
  if (during_count_tpcc > 0) {
    std::cout << (during_sum_tpcc / during_count_tpcc);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";

  std::cout << "avg_latency_idle_tpch_ns=";
  if (idle_count_tpch > 0) {
    std::cout << (idle_sum_tpch / idle_count_tpch);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";

  std::cout << "avg_latency_idle_tpcc_ns=";
  if (idle_count_tpcc > 0) {
    std::cout << (idle_sum_tpcc / idle_count_tpcc);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";

  // ── TPC-C split further by transaction type (diagnostic for the tpcc reversal) ──
  const auto during_sum_delivery = sum_latency_during_compression_delivery_ns.load();
  const auto during_count_delivery = count_during_compression_delivery.load();
  const auto idle_sum_delivery = sum_latency_idle_delivery_ns.load();
  const auto idle_count_delivery = count_idle_delivery.load();
  const auto during_sum_neworder = sum_latency_during_compression_neworder_ns.load();
  const auto during_count_neworder = count_during_compression_neworder.load();
  const auto idle_sum_neworder = sum_latency_idle_neworder_ns.load();
  const auto idle_count_neworder = count_idle_neworder.load();
  const auto during_sum_orderstatus = sum_latency_during_compression_orderstatus_ns.load();
  const auto during_count_orderstatus = count_during_compression_orderstatus.load();
  const auto idle_sum_orderstatus = sum_latency_idle_orderstatus_ns.load();
  const auto idle_count_orderstatus = count_idle_orderstatus.load();
  const auto during_sum_payment = sum_latency_during_compression_payment_ns.load();
  const auto during_count_payment = count_during_compression_payment.load();
  const auto idle_sum_payment = sum_latency_idle_payment_ns.load();
  const auto idle_count_payment = count_idle_payment.load();
  const auto during_sum_stocklevel = sum_latency_during_compression_stocklevel_ns.load();
  const auto during_count_stocklevel = count_during_compression_stocklevel.load();
  const auto idle_sum_stocklevel = sum_latency_idle_stocklevel_ns.load();
  const auto idle_count_stocklevel = count_idle_stocklevel.load();
  std::cout << "count_queries_during_compression_delivery=" << during_count_delivery << "\n";
  std::cout << "count_queries_idle_delivery=" << idle_count_delivery << "\n";
  std::cout << "avg_latency_during_compression_delivery_ns=";
  if (during_count_delivery > 0) {
    std::cout << (during_sum_delivery / during_count_delivery);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "avg_latency_idle_delivery_ns=";
  if (idle_count_delivery > 0) {
    std::cout << (idle_sum_delivery / idle_count_delivery);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "count_queries_during_compression_neworder=" << during_count_neworder << "\n";
  std::cout << "count_queries_idle_neworder=" << idle_count_neworder << "\n";
  std::cout << "avg_latency_during_compression_neworder_ns=";
  if (during_count_neworder > 0) {
    std::cout << (during_sum_neworder / during_count_neworder);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "avg_latency_idle_neworder_ns=";
  if (idle_count_neworder > 0) {
    std::cout << (idle_sum_neworder / idle_count_neworder);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "count_queries_during_compression_orderstatus=" << during_count_orderstatus << "\n";
  std::cout << "count_queries_idle_orderstatus=" << idle_count_orderstatus << "\n";
  std::cout << "avg_latency_during_compression_orderstatus_ns=";
  if (during_count_orderstatus > 0) {
    std::cout << (during_sum_orderstatus / during_count_orderstatus);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "avg_latency_idle_orderstatus_ns=";
  if (idle_count_orderstatus > 0) {
    std::cout << (idle_sum_orderstatus / idle_count_orderstatus);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "count_queries_during_compression_payment=" << during_count_payment << "\n";
  std::cout << "count_queries_idle_payment=" << idle_count_payment << "\n";
  std::cout << "avg_latency_during_compression_payment_ns=";
  if (during_count_payment > 0) {
    std::cout << (during_sum_payment / during_count_payment);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "avg_latency_idle_payment_ns=";
  if (idle_count_payment > 0) {
    std::cout << (idle_sum_payment / idle_count_payment);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "count_queries_during_compression_stocklevel=" << during_count_stocklevel << "\n";
  std::cout << "count_queries_idle_stocklevel=" << idle_count_stocklevel << "\n";
  std::cout << "avg_latency_during_compression_stocklevel_ns=";
  if (during_count_stocklevel > 0) {
    std::cout << (during_sum_stocklevel / during_count_stocklevel);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
  std::cout << "avg_latency_idle_stocklevel_ns=";
  if (idle_count_stocklevel > 0) {
    std::cout << (idle_sum_stocklevel / idle_count_stocklevel);
  } else {
    std::cout << "n/a";
  }
  std::cout << "\n";
}

    const uint64_t dec =
        total_decisions.load();

    const uint64_t dec_us =
        total_decision_us.load();

    if (dec > 0) {

        std::cout << "avg_decision_us="
                  << (dec_us / dec)
                  << "\n";
    }
}

} // namespace amss2_stats



// ═══════════════════════════════════════════════════
// Singleton implementation
// MUST be outside amss2_stats
// ═══════════════════════════════════════════════════

AMSS2BackgroundScheduler&
AMSS2BackgroundScheduler::instance() {

    static AMSS2BackgroundScheduler scheduler;

    return scheduler;
}
AMSS2BackgroundScheduler::~AMSS2BackgroundScheduler() {

    if (_running) {
        stop();
    }
}


// ═══════════════════════════════════════════════════
// Check AMSS2-owned encoding state
// ═══════════════════════════════════════════════════

bool is_chunk_already_encoded(
        const Table* table,
        ChunkID chunk_id) {

    const auto chunk =
        table->get_chunk(chunk_id);


    if (!chunk)
        return false;


    // Check first segment encoding state
    const auto segment =
        chunk->get_segment(ColumnID{0});


    const auto encoding_spec =
        get_segment_encoding_spec(segment);


    return encoding_spec.encoding_type != EncodingType::Unencoded;
}


void AMSS2BackgroundScheduler::start() {
    // Guard against double-start
    bool expected = false;
    if (!_running.compare_exchange_strong(expected, true)) {
        std::cout << "[AMSS2] Already running\n";
        return;
    }

    amss2_stats::reset();
    _last_interval_us.store(MONITOR_INTERVAL_MS * 1000);

     amss2_stats::final_worker_pool_cpu_ns.store(-1);
    _thread = std::thread(
        &AMSS2BackgroundScheduler::_run, this);

    std::cout << "[AMSS2] Background scheduler started"
              << " (interval=" << MONITOR_INTERVAL_MS << "ms"
              << " cooldown=" << COOLDOWN_MS << "ms)\n";
}

void AMSS2BackgroundScheduler::stop() {
    bool expected = true;
    if (!_running.compare_exchange_strong(expected, false)) {
        return; // was not running
    }

    if (_thread.joinable())
        _thread.join();

    amss2_stats::print();

    std::cout << "[AMSS2] Background scheduler stopped\n";
}

// ═══════════════════════════════════════════════════
// Main loop
// ═══════════════════════════════════════════════════

void AMSS2BackgroundScheduler::_run() {
    auto scheduler = SchedulerFactory::create(g_scheduler_mode);
    // Track wakeup time independently from compression time
    // This ensures jitter measures pure sleep variance
    // not sleep + compression overhead
    auto last_wakeup = std::chrono::steady_clock::now();

    while (_running) {

        // ── 1. Measure interval at TOP of loop ──
        // Must happen before any other work so jitter
        // reflects only sleep duration variance
        const auto now = std::chrono::steady_clock::now();
        const auto interval_us =
            std::chrono::duration_cast<
                std::chrono::microseconds>(
                now - last_wakeup).count();
        last_wakeup = now;

        // Store for JitterTracker to read
        _last_interval_us.store(
            static_cast<int64_t>(interval_us));

        // ── 2. Get all table names ──
        // Copy names to avoid holding lock during compression
        std::vector<std::string> table_names;
        try {
            table_names =
                Hyrise::get().storage_manager.table_names();
        } catch (...) {
            // StorageManager may be resetting
            std::this_thread::sleep_for(
                std::chrono::milliseconds(MONITOR_INTERVAL_MS));
            continue;
        }

        // ── 3. Evaluate each table ──
       for (const auto& table_name : table_names) {
           if (!_running) break;
             _evaluate_table(table_name, *scheduler);
    }
        // ── 4. Sleep fixed interval ──
        // Sleep is separate from interval measurement above
        // so measurement is not contaminated by compression time
        std::this_thread::sleep_for(
            std::chrono::milliseconds(MONITOR_INTERVAL_MS));
    }
}

// ═══════════════════════════════════════════════════
// Per-table evaluation
// ═══════════════════════════════════════════════════

void AMSS2BackgroundScheduler::_evaluate_table(
        const std::string& table_name,
        Scheduler& scheduler) {
/*std::cout
        << "[AMSS2 EVALUATE]"
        << " table=" << table_name
        << std::endl;
*/
    // ── Get table pointer ──
    std::shared_ptr<Table> table;
    try {
        table = Hyrise::get().storage_manager
            .get_table(table_name);
    } catch (...) {
        return;
    }
    if (!table) return;

    const auto chunk_count = table->chunk_count();

    // ── Guard 1: need at least 2 chunks ──
    // 1 mutable (active) + 1 immutable (to compress)
    if (chunk_count < 2) {
        ++amss2_stats::skip_no_chunks;
        return;
    }

    // ── Count mutable and immutable chunks ──
    size_t mutable_chunks   = 0;
    size_t immutable_chunks = 0;

    for (auto chunk_id = ChunkID{0};
         chunk_id < chunk_count; ++chunk_id) {
        const auto chunk = table->get_chunk(chunk_id);
        if (!chunk) continue;

/*std::cout
    << "[AMSS2 CHUNK CHECK]"
    << " table=" << table_name
    << " chunk=" << chunk_id
    << " rows=" << chunk->size()
    << " mutable=" << chunk->is_mutable()
    << std::endl;
*/

if (chunk->is_mutable()) {
    ++mutable_chunks;

    std::cout
        << "[AMSS2 MUTABLE CHUNK]"
        << " table=" << table_name
        << " chunk=" << chunk_id
        << std::endl;
} else {
    ++immutable_chunks;
}
}
    // ── Guard 2: no mutable chunks means all compressed ──
   /* if (mutable_chunks == 0) {
        ++amss2_stats::skip_already_encoded;
        return;
    }
*/
    // ── Guard 3: no immutable chunks means nothing to compress ──
    if (immutable_chunks == 0) {
        ++amss2_stats::skip_no_chunks;
        return;
    }

    // ── Build snapshot ──
    // row_count = active chunk size (last mutable chunk)
    // fill_ratio will be overridden by fill_tracker
    // using mutable/total ratio — not rows/target
    ChunkOffset active_rows{0};
    const auto last_chunk =
        table->get_chunk(ChunkID{chunk_count - 1});
    if (last_chunk && last_chunk->is_mutable())
        active_rows = last_chunk->size();

    ActiveChunkSnapshot snapshot;
    snapshot.table             = table.get();
    snapshot.row_count         = active_rows;
    snapshot.target_chunk_size = table->target_chunk_size();
    snapshot.chunk_count       = chunk_count;
    snapshot.mutable_chunks    = mutable_chunks;
    snapshot.immutable_chunks  = immutable_chunks;

    // fill_ratio: initial estimate — fill_tracker will correct
    snapshot.fill_ratio =
        static_cast<double>(mutable_chunks) /
        static_cast<double>(chunk_count);

    // Attach per-table runtime state
    // This persists across cycles — holds thresholds + history
    snapshot.runtime =
        &TableRuntimeRegistry::instance()
            .runtime(table.get());

if (!dynamic_cast<AMSS2Scheduler*>(&scheduler)) {
    _generic_staleness_tracker.update(snapshot);
    _generic_fill_tracker.update(snapshot);
    _generic_jitter_tracker.update(snapshot);
    _generic_workload_tracker.update(snapshot);
    _generic_threshold_adapter.update(snapshot);
}
 auto update_minmax = [](std::atomic<double>& min_v,
                             std::atomic<double>& max_v,
                             std::atomic<double>& last_v,
                             double value) {
        last_v.store(value, std::memory_order_relaxed);
        double cur_min = min_v.load(std::memory_order_relaxed);
        while (value < cur_min &&
               !min_v.compare_exchange_weak(cur_min, value)) {}
        double cur_max = max_v.load(std::memory_order_relaxed);
        while (value > cur_max &&
               !max_v.compare_exchange_weak(cur_max, value)) {}
    };

    update_minmax(amss2_stats::generic_staleness_min,
                  amss2_stats::generic_staleness_max,
                  amss2_stats::generic_staleness_last,
                  snapshot.staleness);

    update_minmax(amss2_stats::generic_workload_min,
                  amss2_stats::generic_workload_max,
                  amss2_stats::generic_workload_last,
                  snapshot.workload_score);

    update_minmax(amss2_stats::generic_jitter_min,
                  amss2_stats::generic_jitter_max,
                  amss2_stats::generic_jitter_last,
                  snapshot.latency_jitter);

const double fillpct =
    snapshot.target_chunk_size > 0
        ? static_cast<double>(snapshot.row_count) /
          static_cast<double>(snapshot.target_chunk_size)
        : 0.0;

update_minmax(amss2_stats::generic_fillpct_min,
              amss2_stats::generic_fillpct_max,
              amss2_stats::generic_fillpct_last,
              fillpct);
    // ── Ask AMSS2 decision engine ──
    ++amss2_stats::total_checks;

    const auto decision_start =
        std::chrono::steady_clock::now();

    const bool should_compress =
        scheduler.should_seal(snapshot);

    const auto decision_end =
        std::chrono::steady_clock::now();

    const auto decision_us =
        std::chrono::duration_cast<
            std::chrono::microseconds>(
            decision_end - decision_start).count();

    amss2_stats::total_decision_us
        .fetch_add(static_cast<uint64_t>(decision_us));

if (auto* amss2_sched = dynamic_cast<AMSS2Scheduler*>(&scheduler)) {
    switch (amss2_sched->last_decision_outcome()) {
      case DecisionOutcome::Proceed:
        ++amss2_stats::proceed_decisions;
        break;
      case DecisionOutcome::NoRuntimeFallback:
        ++amss2_stats::no_runtime_fallback;
        break;
      case DecisionOutcome::BlockedJitter:
        ++amss2_stats::gate_jitter_blocks;
        break;
      case DecisionOutcome::BlockedOlapActive:
        ++amss2_stats::gate_olap_active_blocks;
        break;
      case DecisionOutcome::BlockedSettledSkip:
        ++amss2_stats::gate_settled_skip_blocks;
        break;
      case DecisionOutcome::NotTriggeredSealedTable:
        ++amss2_stats::not_triggered_sealed_table;
        break;
      case DecisionOutcome::NotTriggeredNormalPath:
        ++amss2_stats::not_triggered_normal_path;
        break;
    }
} else {
    ++amss2_stats::generic_checks;
    if (should_compress) {
        ++amss2_stats::generic_proceed;
    }
}

    /*if (!should_compress) return;

    // ── Per-table cooldown check ──
    // Prevents compressing the same table on every cycle
    // even if decision engine returns true every time
    {
        std::lock_guard<std::mutex> lock(_cooldown_mutex);
        const auto now = std::chrono::steady_clock::now();
        auto it = _last_compress_time.find(table_name);

        if (it != _last_compress_time.end()) {
            const auto elapsed_ms =
                std::chrono::duration_cast<
                    std::chrono::milliseconds>(
                    now - it->second).count();

            if (elapsed_ms < COOLDOWN_MS) {
                ++amss2_stats::skip_cooldown;

                std::cout << "[AMSS2 COOLDOWN]"
                          << " table=" << table_name
                          << " elapsed=" << elapsed_ms
                          << "ms < " << COOLDOWN_MS << "ms\n";
                return;
            }
        }

        // Reserve the slot before releasing lock
        _last_compress_time[table_name] = now;
    }

    // ── Collect chunks to compress ──
    _compress_table(table, table_name, chunk_count);
}
*/

if (!should_compress) {
    return;
}

// ── Per-table cooldown check ──
{
    std::lock_guard<std::mutex> lock(_cooldown_mutex);

    const auto now = std::chrono::steady_clock::now();
    auto it = _last_compress_time.find(table_name);

    if (it != _last_compress_time.end()) {
        const auto elapsed_ms =
            std::chrono::duration_cast<
                std::chrono::milliseconds>(
                now - it->second).count();

        if (elapsed_ms < COOLDOWN_MS) {
            ++amss2_stats::skip_cooldown;
            return;
        }
    }

    _last_compress_time[table_name] = now;
}

// ── AMSS2 seals the active chunk ──
const auto active_chunk_id =
    ChunkID{chunk_count - 1};

const auto active_chunk =
    table->get_chunk(active_chunk_id);

if (!active_chunk ||
    !active_chunk->is_mutable()) {
    return;
}


const auto active_chunk_rows = active_chunk->size();

if (active_chunk_rows == 0) {
    return;
}
const auto sealed =
    active_chunk->try_set_immutable_for_amss2();

if (!sealed) {
    return;
}

std::cout
    << "[AMSS2 SEALED]"
    << " table=" << table_name
    << " chunk=" << active_chunk_id
    << " rows=" << active_chunk_rows
    << " target=" << table->target_chunk_size()
    << "\n";

// ── Encode the newly sealed chunk ──
_compress_table(
    table,
    table_name,
    chunk_count);
}
// ═══════════════════════════════════════════════════
// Compression executor
// ═══════════════════════════════════════════════════

void AMSS2BackgroundScheduler::_compress_table(
        const std::shared_ptr<Table>& table,
        const std::string& table_name,
        const ChunkID chunk_count) {

    std::vector<ChunkID> chunks_to_encode;

 std::cout
        << "[AMSS2 COMPRESS ENTER]"
        << " table=" << table_name
        << " chunk_count=" << chunk_count
        << "\n";

    // Collect immutable unencoded chunks
    // Skip:
    //   - last chunk (still active / mutable)
    //   - already fully dictionary encoded chunks

for (auto chunk_id = ChunkID{0};
     chunk_id < chunk_count;
     ++chunk_id) {

    const auto chunk = table->get_chunk(chunk_id);

    if (!chunk)
        continue;



std::cout
    << "[AMSS2 ENCODING CHECK]"
    << " table=" << table_name
    << " chunk=" << chunk_id
    << " already_encoded="
    << is_chunk_already_encoded(table.get(), chunk_id)
    << "\n";

    if (chunk->is_mutable())
        continue;


    if (is_chunk_already_encoded(table.get(), chunk_id)) {
        ++amss2_stats::skip_already_encoded;
        continue;
    }


    chunks_to_encode.push_back(chunk_id);
}


if (chunks_to_encode.empty()) {
    ++amss2_stats::skip_all_encoded_in_batch;

    auto& runtime =
        TableRuntimeRegistry::instance()
            .runtime(table.get());

    runtime.settled = true;
    runtime.last_immutable_count =
        static_cast<ChunkID>(chunk_count);

    if (g_amss2_verbose) {
        std::cout << "[AMSS2 COMPRESS SKIP]"
                  << " table=" << table_name
                  << " reason=all_already_encoded"
                  << " settled=true"
                  << "\n";
    }

    return;
}
    // ── Log compression attempt ──
    std::cout << "[AMSS2 COMPRESS ATTEMPT]"
              << " table="  << table_name
              << " chunks=" << chunks_to_encode.size()
              << " of "     << (chunk_count - 1)
              << " immutable\n";

    // ── Measure compression time ──
// ── Measure compression time ──
    const auto compress_start =
        std::chrono::steady_clock::now();
    struct timespec cpu_start{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_start);
    amss2_stats::compression_in_progress.store(true);
try {
    auto& runtime =
        TableRuntimeRegistry::instance()
            .runtime(table.get());

    for (auto chunk_id : chunks_to_encode) {
        // Re-check before EACH chunk — bail if a query starts mid-batch
        // instead of holding the lock through an active scan.
        if (AMSS2OlapTracker::instance().active_olap_queries.load() > 0) {
            if (g_amss2_verbose) {
                std::cout << "[AMSS2 GUARD] table=" << table_name
                           << " query started mid-batch, stopping\n";
            }
            break;
        }
        ChunkEncoder::encode_chunks(
            table,
            {chunk_id},
            SegmentEncodingSpec{EncodingType::Dictionary});
        runtime.amss2_encoded_chunks.insert(chunk_id);
    }
} catch (const std::exception& e) {
    struct timespec cpu_end{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_end);
    const auto cpu_ns =
        (static_cast<int64_t>(cpu_end.tv_sec) - static_cast<int64_t>(cpu_start.tv_sec)) * 1000000000LL +
        (static_cast<int64_t>(cpu_end.tv_nsec) - static_cast<int64_t>(cpu_start.tv_nsec));
    amss2_stats::cumulative_compress_cpu_ns.fetch_add(cpu_ns);
    amss2_stats::compression_in_progress.store(false);
    std::cerr
        << "[AMSS2 COMPRESS ERROR]"
        << " table=" << table_name
        << " error=" << e.what()
        << "\n";
    return;
}

    struct timespec cpu_end2{};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_end2);
    const auto cpu_ns2 =
        (static_cast<int64_t>(cpu_end2.tv_sec) - static_cast<int64_t>(cpu_start.tv_sec)) * 1000000000LL +
        (static_cast<int64_t>(cpu_end2.tv_nsec) - static_cast<int64_t>(cpu_start.tv_nsec));
    amss2_stats::cumulative_compress_cpu_ns.fetch_add(cpu_ns2);
    amss2_stats::compression_in_progress.store(false);
    const auto compress_end =
        std::chrono::steady_clock::now();

    const auto compress_ms =
        std::chrono::duration_cast<
            std::chrono::milliseconds>(
            compress_end - compress_start).count();

    // ── Count encoded segments ──
    size_t encoded_segs = 0;
    for (auto chunk_id : chunks_to_encode) {
        const auto chunk = table->get_chunk(chunk_id);
        if (chunk)
            encoded_segs += table->column_count();
    }

    // ── Update stats ──
    ++amss2_stats::compression_events;
    amss2_stats::chunks_encoded
        .fetch_add(chunks_to_encode.size());
    amss2_stats::segments_encoded
        .fetch_add(encoded_segs);
    amss2_stats::total_compress_ms
        .fetch_add(static_cast<uint64_t>(compress_ms));

    // ── Log result ──
    std::cout << "[AMSS2 COMPRESS DONE]"
              << " table="    << table_name
              << " chunks="   << chunks_to_encode.size()
              << " segments=" << encoded_segs
              << " time="     << compress_ms << "ms\n";
}

// ═══════════════════════════════════════════════════
// Check if chunk is already fully encoded
// A chunk is encoded when no ValueSegments remain
// ═══════════════════════════════════════════════════
// ═══════════════════════════════════════════════════
// Static metric accessors for CH-Benchmark
// ═══════════════════════════════════════════════════

uint64_t AMSS2BackgroundScheduler::get_total_checks() {
    return amss2_stats::total_checks.load();
}


uint64_t AMSS2BackgroundScheduler::get_chunks_encoded() {
    return amss2_stats::chunks_encoded.load();
}

uint64_t AMSS2BackgroundScheduler::get_total_compress_ms() {
    return amss2_stats::total_compress_ms.load();
}
uint64_t AMSS2BackgroundScheduler::get_compression_events() {
    return amss2_stats::compression_events.load();
}
int64_t AMSS2BackgroundScheduler::get_cumulative_compress_cpu_ns() {
    return amss2_stats::cumulative_compress_cpu_ns.load();
}
bool AMSS2BackgroundScheduler::is_compression_in_progress() {
    return amss2_stats::compression_in_progress.load();
}
double AMSS2BackgroundScheduler::get_overhead_pct(
        double duration_sec) {
    if (duration_sec <= 0.0) return 0.0;
    return (static_cast<double>(
                amss2_stats::total_compress_ms.load()) /
            (duration_sec * 1000.0)) * 100.0;
}

void AMSS2BackgroundScheduler::reset_stats() {
    amss2_stats::reset();
}

void AMSS2BackgroundScheduler::print_stats() {
    amss2_stats::print();
}

} // namespace hyrise
