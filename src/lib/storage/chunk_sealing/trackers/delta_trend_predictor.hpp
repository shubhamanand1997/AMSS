#pragma once

#include <deque>

namespace hyrise {

class DeltaTrendPredictor {
 public:
  double predict(const std::deque<double>& fill_history,
                 const std::deque<double>& delta_history,
                 double current_fill) const;

 private:
  static constexpr size_t history_window = 10;
};

}  // namespace hyrise
