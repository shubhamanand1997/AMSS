#include "gtest/gtest.h"

#include "storage/snapshot_scheduler/scheduler_factory.hpp"
#include "storage/snapshot_scheduler/default_scheduler.hpp"


namespace hyrise {


TEST(SnapshotSchedulerTest, FactoryCreatesScheduler) {

  auto scheduler = SchedulerFactory::create();

  ASSERT_NE(scheduler, nullptr);

}


TEST(SnapshotSchedulerTest, DefaultSchedulerDoesNotSeal) {

  DefaultScheduler scheduler;

  EXPECT_FALSE(scheduler.should_seal());

}


} // namespace hyrise
