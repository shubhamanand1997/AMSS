#include "storage/chunk_sealing/scheduler_factory.hpp"

#include <memory>

#include "storage/chunk_sealing/schedulers/amss2_scheduler.hpp"
#include "storage/chunk_sealing/schedulers/delta_threshold_scheduler.hpp"
#include "storage/chunk_sealing/schedulers/latency_deferral_scheduler.hpp"
#include "storage/chunk_sealing/schedulers/reactive_consensus_scheduler.hpp"
#include "storage/chunk_sealing/schedulers/workload_aware_scheduler.hpp"
#include "storage/chunk_sealing/schedulers/no_merge_scheduler.hpp"
namespace hyrise {

std::unique_ptr<Scheduler> SchedulerFactory::create(SchedulerMode mode) {

  switch (mode) {

    case SchedulerMode::AMSS2:
      return std::make_unique<AMSS2Scheduler>();

    case SchedulerMode::DeltaThreshold:
      return std::make_unique<DeltaThresholdScheduler>();
    case SchedulerMode::NoMerge:
    return std::make_unique<NoMergeScheduler>();
    case SchedulerMode::LatencyDeferral:
      return std::make_unique<LatencyDeferralScheduler>();

    case SchedulerMode::WorkloadAware:
      return std::make_unique<WorkloadAwareScheduler>();

    case SchedulerMode::ReactiveConsensus:
      return std::make_unique<ReactiveConsensusScheduler>();
  }

  return nullptr;
}

}  // namespace hyrise
