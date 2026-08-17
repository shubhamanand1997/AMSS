#pragma once

namespace hyrise {

/*
 * Available chunk sealing strategies.
 *
 * DecisionEngine selects one of these
 * strategies at runtime.
 */
enum class SchedulerMode {

  // Proposed AMSS2 algorithm
  AMSS2,

  // Seal when fill threshold is reached
  DeltaThreshold,
  NoMerge, 
  // Delay sealing when latency is high
  LatencyDeferral,

  // Adapt sealing using workload intensity
  WorkloadAware,

  // Consensus of multiple baseline strategies
  ReactiveConsensus
};

}  // namespace hyrise
