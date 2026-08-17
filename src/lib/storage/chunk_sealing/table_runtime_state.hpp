#pragma once

#include <chrono>
#include <deque>
#include <unordered_set>
namespace hyrise {

/*
 * Runtime state maintained for every table.
 *
 * This object persists across multiple calls
 * to Table::append() and allows AMSS2 to learn
 * adaptive thresholds over time.
 */
struct TableRuntimeState {

  //------------------------------------------
  // Adaptive thresholds
  //------------------------------------------

double theta_fill{0.15};

double theta_staleness{0.60};

double theta_jitter{0.30};

  //------------------------------------------
  // Runtime signals
  //------------------------------------------

  double delta_fill{0.0};

  double staleness{0.0};

  double latency_jitter{0.0};

  //------------------------------------------
  // History
  //------------------------------------------

  std::deque<double> fill_history;

  std::deque<double> staleness_history;

std::deque<double> jitter_history;

  std::deque<double> delta_history;

  static constexpr size_t history_window = 100;

  //------------------------------------------
  // Statistics
  //------------------------------------------

  uint64_t seal_count{0};

  uint64_t append_count{0};
  
  //------------------------------------------
// Feedback statistics
//------------------------------------------

double average_fill_at_seal{0.95};

double average_staleness_at_seal{0.0};

double average_jitter_at_seal{0.0};

static constexpr double learning_rate = 0.10;

  //------------------------------------------
  // Timestamp
  //------------------------------------------

  std::chrono::steady_clock::time_point last_seal_time =
    std::chrono::steady_clock::now();

// NEW: tracks the previous scheduler update
std::chrono::steady_clock::time_point last_update_time =
    std::chrono::steady_clock::now();

std::chrono::steady_clock::time_point chunk_creation_time =
    std::chrono::steady_clock::now();

bool settled{false};

ChunkID last_immutable_count{0};

std::unordered_set<ChunkID> amss2_encoded_chunks;

};

}  // namespace hyrise
