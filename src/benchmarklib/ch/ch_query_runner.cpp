#include "ch_query_runner.hpp"


#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>


#include "hyrise.hpp"

#include "sql/sql_pipeline.hpp"
#include "sql/sql_pipeline_builder.hpp"



namespace hyrise {



CHQueryRunner::CHQueryRunner(
    const std::string& query_directory)
    :
    _query_directory(query_directory)
{}



void CHQueryRunner::load_queries()
{

    namespace fs = std::filesystem;


    if(!fs::exists(_query_directory))
    {
        throw std::runtime_error(
            "CH query directory not found: "
            + _query_directory);
    }


    for(auto& entry :
        fs::directory_iterator(_query_directory))
    {

        if(entry.path().extension()
                != ".sql")
            continue;


        std::ifstream file(
            entry.path());


        std::stringstream buffer;

        buffer << file.rdbuf();



        _queries.push_back(
            {
                entry.path()
                    .stem()
                    .string(),

                buffer.str()
            });


    }


    std::sort(
        _queries.begin(),
        _queries.end(),
        [](auto& a, auto& b)
        {
            return a.first < b.first;
        });


    std::cout
        << "[CHQueryRunner] Loaded "
        << _queries.size()
        << " queries\n";

}





void CHQueryRunner::start()
{

    _running=true;


    while(_running)
    {

        for(auto& [name,sql] :
            _queries)
        {

            if(!_running)
                break;


            _execute_query(
                name,
                sql);

        }

    }

}





void CHQueryRunner::stop()
{

    _running=false;

}





void CHQueryRunner::_execute_query(
        const std::string& query_name,
        const std::string& sql)
{


    auto start =
        std::chrono::high_resolution_clock::now();



    bool success=true;



    try
    {

        auto pipeline =
            SQLPipelineBuilder(sql)
                .create_pipeline();


        auto result =
            pipeline.get_result_table();


        (void)result;

    }

    catch(const std::exception& e)
    {

        success=false;


        std::cerr
            << "[CHQueryRunner] "
            << query_name
            << " failed: "
            << e.what()
            << "\n";

    }



    auto end =
        std::chrono::high_resolution_clock::now();



    double latency =
        std::chrono::duration<double,std::milli>(
            end-start)
            .count();



    std::lock_guard lock(
        _result_mutex);



    _results.push_back(
        {
            query_name,
            latency,
            success
        });


}





const std::vector<CHQueryResult>&
CHQueryRunner::results() const
{

    return _results;

}



}
