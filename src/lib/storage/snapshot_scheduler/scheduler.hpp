#pragma once

#include "types.hpp"

namespace hyrise {

class Table;


class Scheduler {

 public:

  virtual ~Scheduler() = default;


  virtual bool should_seal(
      const Table& table,
      ChunkID chunk_id
  ) = 0;


};

}
