#include "storage/chunk_sealing/schedulers/amss2_scheduler.hpp"
#include "storage/chunk_sealing/table_runtime_state.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"
#include <chrono>
#include <iostream>

namespace hyrise {

bool AMSS2Scheduler::should_seal(
    const ActiveChunkSnapshot& snapshot) const {


static std::atomic<uint64_t> scheduler_calls{0};
   ++scheduler_calls;
if (g_amss2_verbose) {
    std::cout
        << "[AMSS2 COMPRESS CHECK] call=" << scheduler_calls.load()
        << " chunks=" << snapshot.chunk_count
        << " rows=" << snapshot.row_count
        << "\n";
}

  auto working_snapshot = snapshot;

  _staleness_tracker.update(working_snapshot);

  _fill_tracker.update(working_snapshot);

  _jitter_tracker.update(working_snapshot);

  _workload_tracker.update(working_snapshot);

  _threshold_adapter.update(working_snapshot);


  if (working_snapshot.runtime) {

    working_snapshot.predicted_fill =
        _predictor.predict(
            working_snapshot.runtime->fill_history,
            working_snapshot.runtime->delta_history,
            working_snapshot.fill_ratio);
  }


  auto start =
      std::chrono::high_resolution_clock::now();


const auto reason =
    _decision_engine.decide_with_reason(working_snapshot);

_last_decision_reason.store(reason);

const bool decision =
    (reason == DecisionOutcome::Proceed);

  auto end =
      std::chrono::high_resolution_clock::now();


if (g_amss2_verbose) {
    std::cout
        << "[AMSS2 DECISION TIME] "
        << std::chrono::duration_cast<std::chrono::microseconds>(
               end - start)
               .count()
        << " us\n";
    std::cout
        << "[AMSS2 COMPRESS DECISION]="
        << std::boolalpha
        << decision
        << "\n";
}

  return decision;
}
}  // namespace hyrise
