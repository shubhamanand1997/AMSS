#include "ch_metric_collector.hpp"


#include <algorithm>
#include <numeric>


namespace hyrise {



void CHMetricCollector::start()
{

    _running=true;

    _start_time =
        std::chrono::steady_clock::now();

}



void CHMetricCollector::stop()
{

    _running=false;

}





void CHMetricCollector::record_oltp(
        const std::string& transaction,
        double latency_ms)
{

    std::lock_guard lock(_mutex);


    _oltp_records.push_back(
        {
            transaction,
            latency_ms
        });


    _transactions++;

}





void CHMetricCollector::record_olap(
        const std::string& query,
        double latency_ms)
{

    std::lock_guard lock(_mutex);


    _olap_records.push_back(
        {
            query,
            latency_ms
        });

}





void CHMetricCollector::record_system(
        double cpu,
        size_t memory,
        double scheduler)
{

    std::lock_guard lock(_mutex);


    _system_records.push_back(
        {
            cpu,
            memory,
            scheduler
        });

}





double CHMetricCollector::oltp_tps() const
{

    auto end =
        std::chrono::steady_clock::now();


    double seconds =
        std::chrono::duration<double>(
            end-_start_time)
            .count();


    if(seconds==0)
        return 0;


    return static_cast<double>(
            _transactions.load())
            /
            seconds;

}





std::vector<double>
CHMetricCollector::oltp_latencies() const
{

    std::lock_guard lock(_mutex);


    std::vector<double> result;


    for(auto& r:_oltp_records)
        result.push_back(
            r.latency_ms);


    return result;

}





std::map<std::string,
         std::vector<double>>
CHMetricCollector::olap_latencies() const
{

    std::lock_guard lock(_mutex);


    std::map<std::string,
             std::vector<double>>
        result;


    for(auto& r:_olap_records)
    {
        result[r.name]
            .push_back(
                r.latency_ms);
    }


    return result;

}



size_t CHMetricCollector::transaction_count() const
{
    return _transactions.load();
}


}
