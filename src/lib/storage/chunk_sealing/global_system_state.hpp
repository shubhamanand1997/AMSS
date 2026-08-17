#pragma once

namespace hyrise {

/*
 * Global runtime statistics shared across
 * all tables in the system.
 *
 * These values are updated by the runtime
 * and are read by all schedulers.
 */
struct GlobalSystemState {

  // Current CPU utilization (0-100%)
  double cpu_utilization{0.0};

  // Average latency jitter (ms)
  double latency_jitter{0.0};

  // Average system throughput (txn/sec)
  double throughput{0.0};

  // Current memory pressure (0-100%)
  double memory_pressure{0.0};

  // Number of active worker threads
  int active_workers{0};
};

}  // namespace hyrise
