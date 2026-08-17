#pragma once

#include <deque>

#include "storage/chunk_sealing/active_chunk_snapshot.hpp"

namespace hyrise {

class JitterTracker {

 public:

  void update(ActiveChunkSnapshot& snapshot) const;


 private:

  mutable std::deque<double> _window;

};

}  // namespace hyrise
