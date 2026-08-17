// amss2_debug.cpp
#include "amss2_debug.hpp"
#include "storage/chunk_sealing/scheduler_mode.hpp"
namespace hyrise {
bool g_amss2_verbose = false;
SchedulerMode g_scheduler_mode = SchedulerMode::AMSS2;   // NEW, default unchanged behavior
}
