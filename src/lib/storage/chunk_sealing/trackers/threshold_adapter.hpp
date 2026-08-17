#pragma once

#include "storage/chunk_sealing/active_chunk_snapshot.hpp"

namespace hyrise {

class ThresholdAdapter {
 public:
  void update(ActiveChunkSnapshot& snapshot) const;

 private:
  void _update_fill_threshold(ActiveChunkSnapshot& snapshot) const;

  void _update_staleness_threshold(ActiveChunkSnapshot& snapshot) const;

  void _update_jitter_threshold(ActiveChunkSnapshot& snapshot) const;
};

}  // namespace hyrise
