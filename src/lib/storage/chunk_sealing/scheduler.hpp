#pragma once

#include "storage/chunk_sealing/active_chunk_snapshot.hpp"

namespace hyrise {

/*
 * Base interface for all chunk sealing schedulers.
 *
 * Every scheduler decides whether the current
 * mutable chunk should be sealed.
 */
class Scheduler {
 public:
  virtual ~Scheduler() = default;

  /*
   * Returns true if the active chunk should be sealed.
   */
  virtual bool should_seal(const ActiveChunkSnapshot& snapshot) const = 0;
};

}  // namespace hyrise
