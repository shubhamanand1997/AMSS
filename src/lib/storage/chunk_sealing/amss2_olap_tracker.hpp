#pragma once

#include <atomic>

namespace hyrise {

/*
 * Tracks how many OLAP (TPC-H) queries are currently executing, so the
 * AMSS2 background scheduler can avoid encoding a table's chunks while
 * an OLAP scan may still be touching them.
 *
 * Deliberately NOT named GlobalSystemState — that name is already used
 * by chunk_sealing/global_system_state.hpp for cpu/jitter/throughput
 * stats (read via ActiveChunkSnapshot::global) and must not collide.
 */
struct AMSS2OlapTracker {
  static AMSS2OlapTracker& instance() {
    static AMSS2OlapTracker tracker;
    return tracker;
  }

  std::atomic<int> active_olap_queries{0};

 private:
  AMSS2OlapTracker() = default;
};

}  // namespace hyrise
