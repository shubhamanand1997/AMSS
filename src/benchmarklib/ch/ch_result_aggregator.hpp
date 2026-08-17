#pragma once

#include <string>
#include <vector>


namespace hyrise {


struct RunSummary;


class CHResultAggregator {

public:


void add(
    const RunSummary& summary);



void write(
    const std::string& filename);



private:


std::vector<RunSummary>
_results;


};


}
