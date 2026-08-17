#pragma once

#include <atomic>
#include <cstddef>
#include <thread>


namespace hyrise {

class CHMetricCollector;


class CHSystemMonitor {

public:

    CHSystemMonitor(
        CHMetricCollector& collector);


    ~CHSystemMonitor();


    void start();


    void stop();


private:

    void _run();


    double _read_cpu();


    size_t _read_memory();


private:

    CHMetricCollector& _collector;


    std::atomic<bool> _running{false};


    std::thread _thread;


    double _last_cpu{0.0};

};

}
