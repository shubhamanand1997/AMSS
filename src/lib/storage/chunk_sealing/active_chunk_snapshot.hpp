#pragma once

#include <deque>

#include "storage/chunk.hpp"

namespace hyrise {

class Table;
struct GlobalSystemState;
struct TableRuntimeState;

/*
 * Snapshot of the current mutable chunk.
 *
 * Table::append() creates one snapshot and passes it
 * through the entire chunk sealing framework.
 */
struct ActiveChunkSnapshot {

  //----------------------------
  // Table
  //----------------------------

  const Table* table{nullptr};

  ChunkOffset row_count{0};

  ChunkOffset target_chunk_size{0};

  double fill_ratio{0.0};

  //----------------------------
  // Runtime Signals
  //----------------------------

  double delta_fill{0.0};
  double predicted_fill{0.0};

  double staleness{0.0};

  double latency_jitter{0.0};

  double workload_score{0.0};

  double predicted_growth{0.0};

  //----------------------------
  // Statistics
  //----------------------------

  size_t chunk_count{0};

  size_t immutable_chunks{0};

  size_t mutable_chunks{0};

  
  //----------------------------
  // Runtime State
  //----------------------------

  GlobalSystemState* global{nullptr};

  TableRuntimeState* runtime{nullptr};
};

}  // namespace hyrise
