#include "storage/chunk_sealing/decision_engine.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iostream>

#include "storage/chunk_sealing/amss2_background_scheduler.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"
#include "storage/chunk_sealing/amss2_olap_tracker.hpp"
#include "storage/chunk_sealing/amss2_parameters.hpp"
#include "storage/chunk_sealing/table_runtime_state.hpp"

namespace hyrise {

bool DecisionEngine::_cooldown_expired(
    const ActiveChunkSnapshot& snapshot) const {

  constexpr auto cooldown = std::chrono::milliseconds(0);

  return std::chrono::steady_clock::now() -
             snapshot.runtime->last_seal_time >
         cooldown;
}

void DecisionEngine::_update_statistics(
    ActiveChunkSnapshot& snapshot,
    double,
    double) const {

  auto& state = *snapshot.runtime;

  ++state.seal_count;

  state.average_fill_at_seal =
      (1.0 - TableRuntimeState::learning_rate) *
          state.average_fill_at_seal +
      TableRuntimeState::learning_rate *
          snapshot.fill_ratio;

  state.average_staleness_at_seal =
      (1.0 - TableRuntimeState::learning_rate) *
          state.average_staleness_at_seal +
      TableRuntimeState::learning_rate *
          snapshot.staleness;

  state.average_jitter_at_seal =
      (1.0 - TableRuntimeState::learning_rate) *
          state.average_jitter_at_seal +
      TableRuntimeState::learning_rate *
          snapshot.latency_jitter;

  state.last_seal_time = std::chrono::steady_clock::now();
  state.chunk_creation_time = std::chrono::steady_clock::now();
}

DecisionOutcome DecisionEngine::decide_with_reason(
    ActiveChunkSnapshot& snapshot) const {

  static uint64_t decisions = 0;
  ++decisions;

  if (g_amss2_verbose) {
    std::cout << "[Decision] #" << decisions << std::endl;
  }

  // ------------------------------------------------------------
  // FALLBACK: no runtime state
  // ------------------------------------------------------------

  if (!snapshot.runtime) {
    return snapshot.fill_ratio >= 0.75
        ? DecisionOutcome::Proceed
        : DecisionOutcome::NoRuntimeFallback;
  }

  auto& state = *snapshot.runtime;

  // ------------------------------------------------------------
  // GATE: jitter protection
  // ------------------------------------------------------------

  const bool system_calm =
      snapshot.latency_jitter <= state.theta_jitter;

  if (!system_calm) {

    if (g_amss2_verbose) {
      std::cout
          << "[AMSS2 GATE] jitter too high, skipping "
          << "(OLTP protection)\n";
    }

    return DecisionOutcome::BlockedJitter;
  }

  // ------------------------------------------------------------
  // GATE: active OLAP query
  // ------------------------------------------------------------

  if (AMSS2OlapTracker::instance().active_olap_queries.load() > 0) {

    if (g_amss2_verbose) {
      std::cout
          << "[AMSS2 GATE] active OLAP query, skipping\n";
    }

    return DecisionOutcome::BlockedOlapActive;
  }

  // ------------------------------------------------------------
  // SPECIAL CASE: fully sealed table
  // ------------------------------------------------------------

  if (snapshot.mutable_chunks == 0) {

    if (state.settled &&
        snapshot.immutable_chunks == state.last_immutable_count) {

      if (g_amss2_verbose) {
        std::cout
            << "[AMSS2 SETTLED SKIP]"
            << " immutable=" << snapshot.immutable_chunks
            << " last=" << state.last_immutable_count
            << "\n";
      }

      return DecisionOutcome::BlockedSettledSkip;
    }

    size_t unencoded_immutable = 0;

    for (auto chunk_id = ChunkID{0};
         chunk_id < snapshot.chunk_count;
         ++chunk_id) {

      const auto chunk = snapshot.table->get_chunk(chunk_id);

      if (chunk &&
          !chunk->is_mutable() &&
          !is_chunk_already_encoded(snapshot.table, chunk_id)) {

        ++unencoded_immutable;
      }
    }

    if (unencoded_immutable == 0) {

      state.settled = true;
      state.last_immutable_count = snapshot.immutable_chunks;

      return DecisionOutcome::BlockedSettledSkip;
    }

    const bool compression_backlog =
        static_cast<double>(unencoded_immutable) /
            static_cast<double>(snapshot.chunk_count) >
        0.5;

    const auto cooldown_ok =
        _cooldown_expired(snapshot);

    const bool final_decision =
        compression_backlog && cooldown_ok;

    if (g_amss2_verbose) {

      std::cout
          << "[AMSS2 SEALED-TABLE PATH]"
          << " backlog=" << compression_backlog
          << " cooldown=" << cooldown_ok
          << std::endl;

      if (final_decision) {
        std::cout
            << "\n========== AMSS2 SEAL "
            << "(fully-sealed table) ==========\n";
      }
    }

    return final_decision
        ? DecisionOutcome::Proceed
        : DecisionOutcome::NotTriggeredSealedTable;
  }

  // ------------------------------------------------------------
  // NORMAL PATH
  // ------------------------------------------------------------

  const bool will_breach =
      snapshot.predicted_fill >=
      state.theta_fill * 0.99;

  const bool reactive =
      snapshot.staleness >=
      state.theta_staleness * 0.99;

  const bool compression_backlog =
      snapshot.chunk_count > 0 &&
      (static_cast<double>(snapshot.immutable_chunks) /
       static_cast<double>(snapshot.chunk_count)) >
          0.5;

  int votes = 0;

  if (will_breach) {
    ++votes;
  }

  if (reactive) {
    ++votes;
  }

  if (compression_backlog) {
    ++votes;
  }

  const auto cooldown_ok =
      _cooldown_expired(snapshot);

  const bool final_decision =
      (votes >= 2) && cooldown_ok;

  // ------------------------------------------------------------
  // DEBUG
  // ------------------------------------------------------------

  if (g_amss2_verbose) {

    std::cout
        << "[Decision Debug]\n"
        << "theta_fill          = "
        << state.theta_fill << "\n"
        << "theta_staleness     = "
        << state.theta_staleness << "\n"
        << "theta_jitter        = "
        << state.theta_jitter << "\n"
        << "will_breach         = "
        << will_breach << "\n"
        << "reactive            = "
        << reactive << "\n"
        << "system_calm         = "
        << system_calm << "\n"
        << "compression_backlog = "
        << compression_backlog << "\n"
        << "votes               = "
        << votes << "\n"
        << "cooldown_ok         = "
        << cooldown_ok << "\n"
        << "final_decision      = "
        << final_decision
        << std::endl;

    std::cout
        << "[AMSS2 CHECK]"
        << " votes=" << votes
        << " final=" << final_decision
        << " cooldown=" << cooldown_ok
        << "\n";
  }

  // ------------------------------------------------------------
  // SEAL
  // ------------------------------------------------------------

  if (final_decision) {

    if (g_amss2_verbose) {

      std::cout
          << "\n========== AMSS2 SEAL ==========\n";

      std::cout
          << "Rows           : "
          << snapshot.row_count
          << std::endl;

      std::cout
          << "Fill Ratio     : "
          << snapshot.fill_ratio
          << std::endl;

      std::cout
          << "Predicted Fill : "
          << snapshot.predicted_fill
          << std::endl;

      std::cout
          << "Delta Fill     : "
          << snapshot.delta_fill
          << std::endl;

      std::cout
          << "Staleness      : "
          << snapshot.staleness
          << std::endl;

      std::cout
          << "Jitter         : "
          << snapshot.latency_jitter
          << std::endl;

      std::cout
          << "Votes          : "
          << votes
          << std::endl;

      std::cout
          << "===============================\n";
    }

    _update_statistics(
        snapshot,
        snapshot.predicted_fill,
        1.0);

    if (g_amss2_verbose) {
      std::cout
          << "[DECISION RETURN TRUE]\n";
    }

    return DecisionOutcome::Proceed;
  }

  if (g_amss2_verbose) {
    std::cout
        << "[DECISION RETURN FALSE]\n";
  }

  return DecisionOutcome::NotTriggeredNormalPath;
}

// ------------------------------------------------------------
// Compatibility wrapper
// ------------------------------------------------------------

bool DecisionEngine::decide(
    ActiveChunkSnapshot& snapshot) const {

  return decide_with_reason(snapshot) ==
         DecisionOutcome::Proceed;
}

}  // namespace hyrise
