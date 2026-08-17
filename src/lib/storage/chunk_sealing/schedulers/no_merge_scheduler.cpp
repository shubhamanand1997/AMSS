#include "storage/chunk_sealing/schedulers/no_merge_scheduler.hpp"

namespace hyrise {

bool NoMergeScheduler::should_seal(const ActiveChunkSnapshot& /*snapshot*/) const {
  return false;
}

}  // namespace hyrise
