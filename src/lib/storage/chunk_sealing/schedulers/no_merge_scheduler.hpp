#pragma once

#include "storage/chunk_sealing/scheduler.hpp"

namespace hyrise {

class NoMergeScheduler final : public Scheduler {
 public:
  bool should_seal(const ActiveChunkSnapshot& snapshot) const override;
};

}  // namespace hyrise
