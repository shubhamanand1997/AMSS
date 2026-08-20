#include "storage/chunk_sealing/trackers/jitter_tracker.hpp"
#include "storage/chunk_sealing/amss2_debug.hpp"
#include "storage/chunk_sealing/amss2_background_scheduler.hpp"

#include <algorithm>
#include <cmath>
#include <iostream>


namespace hyrise {


void JitterTracker::update(
    ActiveChunkSnapshot& snapshot) const {


    if (!snapshot.runtime) {

        snapshot.latency_jitter = 0.0;

        return;
    }



    const double interval =
        static_cast<double>(
            AMSS2BackgroundScheduler::instance()
                .last_interval_us());



    _window.push_back(interval);



    while (_window.size() > 20)
        _window.pop_front();



    if (_window.size() < 3) {

        snapshot.latency_jitter = 0.0;

        return;
    }



    double mean = 0.0;


    for (const auto value : _window)
        mean += value;



    mean /= static_cast<double>(
        _window.size());



    double variance = 0.0;


    for (const auto value : _window) {

        variance +=
            (value - mean) *
            (value - mean);
    }



    variance /=
        static_cast<double>(
            _window.size());



    snapshot.latency_jitter =
        std::clamp(
            std::sqrt(variance) /
            std::max(mean, 1.0),
            0.0,
            1.0);



if (g_amss2_verbose) {
    std::cout
        << "[Jitter]"
        << " interval_us="
        << interval
        << " cv="
        << snapshot.latency_jitter
        << " window="
        << _window.size()
        << "\n";
}
}


}
