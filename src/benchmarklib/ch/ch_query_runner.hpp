#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <mutex>
#include <string>
#include <vector>


namespace hyrise {


struct CHQueryResult {

  std::string query_name;

  double latency_ms;

  bool success;
};



class CHQueryRunner {

 public:

  CHQueryRunner(
      const std::string& query_directory);


  void load_queries();


  void start();


  void stop();


  const std::vector<CHQueryResult>& results() const;


 private:


  void _execute_query(
      const std::string& query_name,
      const std::string& sql);


 private:

  std::string _query_directory;


  std::vector<std::pair<std::string,std::string>>
      _queries;


  std::vector<CHQueryResult>
      _results;


  std::mutex _result_mutex;


  std::atomic<bool> _running{false};

};


}
