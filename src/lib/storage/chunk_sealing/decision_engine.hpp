#pragma once


#include "storage/chunk_sealing/active_chunk_snapshot.hpp"

namespace hyrise {

enum class DecisionOutcome {
    Proceed,
    NoRuntimeFallback,
    BlockedJitter,
    BlockedOlapActive,
    BlockedSettledSkip,
    NotTriggeredSealedTable,
    NotTriggeredNormalPath
};

class DecisionEngine {
public:
    bool decide(ActiveChunkSnapshot& snapshot) const;
    DecisionOutcome decide_with_reason(ActiveChunkSnapshot& snapshot) const;  

 private:

  bool _cooldown_expired(const ActiveChunkSnapshot& snapshot) const;

  void _update_statistics(ActiveChunkSnapshot& snapshot,
                          double score,
                          double confidence) const;
};

}  // namespace hyrise
