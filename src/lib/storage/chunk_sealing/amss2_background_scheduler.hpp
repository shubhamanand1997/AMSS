#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

namespace hyrise {

class Table;
class AMSS2Scheduler;
class Chunk;
bool is_chunk_already_encoded(const Table* table, ChunkID chunk_id);

class AMSS2BackgroundScheduler {

public:

    static AMSS2BackgroundScheduler& instance();

    ~AMSS2BackgroundScheduler();


    void start();

    void stop();


    uint64_t last_interval_us() const {
        return _last_interval_us.load();
    }


    // Metrics
    static uint64_t get_total_checks();

    static uint64_t get_compression_events();

    static uint64_t get_chunks_encoded();

    static uint64_t get_total_compress_ms();

    static double get_overhead_pct(
        double duration_sec);

    static void reset_stats();

    static void print_stats();



private:

    AMSS2BackgroundScheduler() = default;


    void _run();


    void _evaluate_table(
        const std::string& table_name,
        AMSS2Scheduler& scheduler);



    void _compress_table(
        const std::shared_ptr<Table>& table,
        const std::string& table_name,
        ChunkID chunk_count);







private:


    struct TableState {

        size_t last_chunk_count{0};

        size_t last_row_count{0};

    };


    std::unordered_map<std::string, TableState>
        _table_states;



    std::unordered_map<
        std::string,
        std::chrono::steady_clock::time_point>
        _last_compress_time;


    std::mutex _cooldown_mutex;



    std::thread _thread;


    std::atomic<bool> _running{false};


    std::atomic<int64_t>
        _last_interval_us{500000};

};

}
