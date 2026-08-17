#include "storage/chunk_sealing/trackers/delta_trend_predictor.hpp"

#include <algorithm>
#include <numeric>

namespace hyrise {

double DeltaTrendPredictor::predict(
    const std::deque<double>& fill_history,
    const std::deque<double>& delta_history,
    double current_fill) const {

  if (delta_history.empty())
    return current_fill;

  const size_t n =
      std::min(history_window,
               delta_history.size());

  double avg_delta = 0.0;

  for (size_t i = delta_history.size() - n;
       i < delta_history.size();
       ++i) {
    avg_delta += delta_history[i];
  }

  avg_delta /= static_cast<double>(n);

  // Predict only a short distance ahead.
  constexpr double prediction_window = 4.0;

  const double prediction =
      current_fill +
      prediction_window * avg_delta;

  return std::clamp(prediction, 0.0, 1.0);
}

}  // namespace hyrise
