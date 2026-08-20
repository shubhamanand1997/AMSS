#include "storage/chunk_sealing/trackers/fill_tracker.hpp"

#include <algorithm>

#include "storage/chunk_sealing/amss2_debug.hpp"
#include "storage/chunk_sealing/table_runtime_state.hpp"

namespace hyrise {

void FillTracker::update(
    ActiveChunkSnapshot& snapshot) const {


  if (snapshot.chunk_count == 0) {
    snapshot.fill_ratio = 0.0;
    snapshot.delta_fill = 0.0;
    return;
  }


  // AMSS2 fill pressure:
  // fraction of chunks currently mutable
if (snapshot.target_chunk_size == 0) {
    snapshot.fill_ratio = 0.0;
}
else {

    snapshot.fill_ratio =
        std::clamp(
            static_cast<double>(snapshot.row_count) /
            static_cast<double>(snapshot.target_chunk_size),
            0.0,
            1.0);
}


  if (!snapshot.runtime) {
    snapshot.delta_fill = 0.0;
    return;
  }


  auto& state = *snapshot.runtime;


  if (state.fill_history.empty()) {
    snapshot.delta_fill = 0.0;
  }
  else {

    snapshot.delta_fill =
        snapshot.fill_ratio -
        state.fill_history.back();

    if (snapshot.delta_fill < 0)
        snapshot.delta_fill = 0;
  }


  state.fill_history.push_back(
      snapshot.fill_ratio);


  if (state.fill_history.size() >
      TableRuntimeState::history_window) {

      state.fill_history.pop_front();
  }


if (g_amss2_verbose) {
    std::cout
        << "[FillTracker] mutable_pressure="
        << snapshot.fill_ratio
        << " mutable="
        << snapshot.mutable_chunks
        << " total="
        << snapshot.chunk_count
        << "\n";
}

}
} // namespace hyrise
