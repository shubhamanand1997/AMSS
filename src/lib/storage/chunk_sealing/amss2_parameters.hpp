
#pragma once

namespace hyrise {

/*
 * Centralized configuration for AMSS2.
 *
 * All algorithm parameters are stored here instead
 * of being hardcoded throughout the scheduler.
 */
class AMSS2Parameters {
 public:
  static AMSS2Parameters& instance();
  bool verbose_logging{false}; 
  // -----------------------------
  // Adaptive thresholds
  // -----------------------------

  double minimum_fill_threshold = 0.08;
  double maximum_fill_threshold = 0.99;

  double minimum_staleness_threshold = 0.05;

  double default_fill_threshold = 0.95;
double target_fill_ratio = 0.70;
double minimum_jitter_threshold = 0.30;
  // -----------------------------
  // Learning
  // -----------------------------

  double threshold_learning_rate = 0.20;

  double feedback_learning_rate = 0.10;

  // -----------------------------
  // Decision
  // -----------------------------

  double decision_threshold = 0.25;

  // -----------------------------
  // Predictor
  // -----------------------------

  size_t predictor_history = 12;

  size_t predictor_horizon = 6;

  // -----------------------------
  // Runtime
  // -----------------------------

  size_t history_window = 100;

  // -----------------------------
  // Score Weights
  // -----------------------------

  double fill_weight = 0.45;

  double staleness_weight = 0.25;

  double workload_weight = 0.15;

  double jitter_weight = 0.15;

 private:
  AMSS2Parameters() = default;
};

}
