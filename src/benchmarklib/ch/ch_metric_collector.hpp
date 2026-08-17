#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>


namespace hyrise {


struct CHLatencyRecord {

    std::string name;

    double latency_ms;

};


struct CHSystemMetric {

    double cpu_percent;

    size_t memory_mb;

    double scheduler_percent;

};



class CHMetricCollector {

public:


    void start();


    void stop();



    void record_oltp(
        const std::string& transaction,
        double latency_ms);



    void record_olap(
        const std::string& query,
        double latency_ms);



    void record_system(
        double cpu,
        size_t memory,
        double scheduler);



    double oltp_tps() const;



    std::map<std::string,
             std::vector<double>>
    olap_latencies() const;



    std::vector<double>
    oltp_latencies() const;



    size_t transaction_count() const;



private:


    std::chrono::steady_clock::time_point
        _start_time;



    mutable std::mutex
        _mutex;



    std::vector<CHLatencyRecord>
        _oltp_records;



    std::vector<CHLatencyRecord>
        _olap_records;



    std::vector<CHSystemMetric>
        _system_records;



    std::atomic<size_t>
        _transactions{0};



    bool _running=false;

};


}
