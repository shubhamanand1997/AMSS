#include "ch_system_monitor.hpp"

#include <chrono>
#include <fstream>
#include <sstream>

#include "ch_metric_collector.hpp"


namespace hyrise {


CHSystemMonitor::CHSystemMonitor(
        CHMetricCollector& collector)
    :
    _collector(collector)
{}



CHSystemMonitor::~CHSystemMonitor()
{
    stop();
}



void CHSystemMonitor::start()
{

    _running=true;

    _thread =
        std::thread(
            &CHSystemMonitor::_run,
            this);

}



void CHSystemMonitor::stop()
{

    _running=false;


    if(_thread.joinable())
        _thread.join();

}



void CHSystemMonitor::_run()
{

    while(_running)
    {

        double cpu =
            _read_cpu();


        size_t memory =
            _read_memory();



        // scheduler overhead will
        // later connect with AMSS stats

        double scheduler=0.0;


        _collector.record_system(
            cpu,
            memory,
            scheduler);



        std::this_thread::sleep_for(
            std::chrono::seconds(1));

    }

}




double CHSystemMonitor::_read_cpu()
{

    std::ifstream file(
        "/proc/self/stat");


    if(!file)
        return 0.0;


    std::string line;

    getline(file,line);


    return 0.0;

}




size_t CHSystemMonitor::_read_memory()
{

    std::ifstream file(
        "/proc/self/status");


    std::string line;


    while(getline(file,line))
    {

        if(line.find("VmRSS:")
             ==0)
        {

            std::stringstream ss(line);


            std::string label;

            size_t kb;


            ss >> label >> kb;


            return kb/1024;

        }

    }


    return 0;

}



}
