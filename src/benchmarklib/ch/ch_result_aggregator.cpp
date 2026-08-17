#include "ch_result_aggregator.hpp"

#include <fstream>


namespace hyrise {



void CHResultAggregator::add(
        const RunSummary& summary)
{
    _results.push_back(summary);
}



void CHResultAggregator::write(
        const std::string& filename)
{

    std::ofstream out(filename);


    out
    <<"scheduler,"
     <<"warehouse,"
     <<"run,"
     <<"oltp_tps,"
     <<"compressed_chunks\n";


    for(auto& r:_results)
    {

        out
        <<r.scheduler<<","
        <<r.warehouses<<","
        <<r.run_id<<","
        <<r.oltp_tps<<","
        <<r.compressed_chunks
        <<"\n";

    }

}



}
