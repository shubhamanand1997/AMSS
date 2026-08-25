#include "storage/chunk_sealing/trackers/threshold_adapter.hpp"

#include "storage/chunk_sealing/active_chunk_snapshot.hpp"
#include "storage/chunk_sealing/table_runtime_registry.hpp"
#include "storage/chunk_sealing/amss2_parameters.hpp"

#include <algorithm>
#include <cmath>
#include <vector>


namespace {

double percentile(
    std::vector<double> values,
    double p) {

    if (values.empty())
        return 0.0;

    std::sort(
        values.begin(),
        values.end());

    const auto index =
        static_cast<size_t>(
            p * static_cast<double>(values.size() - 1));
    return values[index];
}

}


namespace hyrise {


void ThresholdAdapter::_update_fill_threshold(
    ActiveChunkSnapshot& snapshot) const {

    auto& state = *snapshot.runtime;
    const auto& params =
        AMSS2Parameters::instance();


    // Compute target BEFORE adding current value

    if (!state.fill_history.empty()) {

        std::vector<double> history(
            state.fill_history.begin(),
            state.fill_history.end());


const double target = percentile(history, 0.30);
        state.theta_fill =
            (1.0 - params.threshold_learning_rate)
                * state.theta_fill
            +
            params.threshold_learning_rate
                * target;


        state.theta_fill =
            std::max(
                params.minimum_fill_threshold,
                state.theta_fill);
    }


    // Insert current observation

    state.fill_history.push_back(
        snapshot.fill_ratio);


    if (state.fill_history.size()
            > params.history_window) {

        state.fill_history.pop_front();
    }
}



void ThresholdAdapter::_update_staleness_threshold(
    ActiveChunkSnapshot& snapshot) const {


    auto& state = *snapshot.runtime;
    const auto& params =
        AMSS2Parameters::instance();


    // Compute threshold from old history

    if (!state.staleness_history.empty()) {

        std::vector<double> history(
            state.staleness_history.begin(),
            state.staleness_history.end());


        const double target =
            percentile(history, 0.30);



        state.theta_staleness =
            (1.0 - params.threshold_learning_rate)
                * state.theta_staleness
            +
            params.threshold_learning_rate
                * target;



        state.theta_staleness =
            std::max(
                params.minimum_staleness_threshold,
                state.theta_staleness);
    }



    // Add current value after update

    state.staleness_history.push_back(
        snapshot.staleness);



    if (state.staleness_history.size()
            > params.history_window) {

        state.staleness_history.pop_front();
    }
}



void ThresholdAdapter::_update_jitter_threshold(
    ActiveChunkSnapshot& snapshot) const {

    auto& state = *snapshot.runtime;
    const auto& params = AMSS2Parameters::instance();

    if (!state.jitter_history.empty()) {

        std::vector<double> history(
            state.jitter_history.begin(),
            state.jitter_history.end());


// Use high percentile + safety margin
const double target =
percentile(history, 0.90) * 1.5;

state.theta_jitter =
(1.0 - params.threshold_learning_rate)
* state.theta_jitter
+
params.threshold_learning_rate
* target;
}

    


    // never allow threshold below current jitter noise floor
state.theta_jitter = std::max(params.minimum_jitter_threshold, state.theta_jitter);

    state.jitter_history.push_back(
        snapshot.latency_jitter);


    if (state.jitter_history.size()
        > params.history_window)

        state.jitter_history.pop_front();
}


void ThresholdAdapter::update(
    ActiveChunkSnapshot& snapshot) const {


    if (!snapshot.runtime)
        return;


    _update_fill_threshold(snapshot);

    _update_staleness_threshold(snapshot);

    _update_jitter_threshold(snapshot);
}


} // namespace hyrise
