#pragma once

#include <atomic>
#include "storage/chunk_sealing/decision_engine.hpp"
#include "storage/chunk_sealing/scheduler.hpp"
#include "storage/chunk_sealing/trackers/delta_trend_predictor.hpp"
#include "storage/chunk_sealing/trackers/fill_tracker.hpp"
#include "storage/chunk_sealing/trackers/jitter_tracker.hpp"
#include "storage/chunk_sealing/trackers/staleness_tracker.hpp"
#include "storage/chunk_sealing/trackers/threshold_adapter.hpp"
#include "storage/chunk_sealing/trackers/workload_tracker.hpp"

namespace hyrise {

class AMSS2Scheduler : public Scheduler {
 public:
  bool should_seal(const ActiveChunkSnapshot& snapshot) const override;

  DecisionOutcome last_decision_reason() const {
    return _last_decision_reason.load();
  }

 private:
  FillTracker _fill_tracker;
  StalenessTracker _staleness_tracker;
  JitterTracker _jitter_tracker;
  WorkloadTracker _workload_tracker;
  DeltaTrendPredictor _predictor;
  ThresholdAdapter _threshold_adapter;
  DecisionEngine _decision_engine;

  mutable std::atomic<DecisionOutcome> _last_decision_reason{
      DecisionOutcome::Proceed};
};

}  // namespace hyrise
