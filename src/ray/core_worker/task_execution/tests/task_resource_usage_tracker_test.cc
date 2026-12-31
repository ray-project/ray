// Copyright 2026 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "ray/core_worker/task_execution/task_resource_usage_tracker.h"

#include <atomic>
#include <optional>
#include <thread>

#ifdef __linux__
#include <sys/wait.h>
#include <unistd.h>

#include <csignal>
#include <string>
#endif

#include "absl/time/time.h"
#include "gtest/gtest.h"

namespace ray {
namespace core {

class TaskResourceUsageTrackerTest : public ::testing::Test {
 public:
  /// Let time pass while the worker uses `cores` CPU cores, of which the thread that runs
  /// the task uses `task_thread_cores`, then sample.
  void RunFor(absl::Duration duration,
              double cores,
              int64_t memory_bytes,
              double task_thread_cores = 0) {
    Advance(duration, cores, memory_bytes, task_thread_cores);
    tracker_.Sample();
  }

  void Advance(absl::Duration duration,
               double cores,
               int64_t memory_bytes,
               double task_thread_cores = 0) {
    usage_->time += duration;
    usage_->cpu += duration * cores;
    usage_->thread_cpu += duration * task_thread_cores;
    usage_->memory_bytes = memory_bytes;
  }

  /// A child process starts, uses CPU, exits and is waited for.
  void RunChild(absl::Duration cpu) {
    usage_->exited_children_cpu += cpu;
    usage_->exited_children_page_faults += 100;
  }

  std::optional<ProcessUsage> usage_ = ProcessUsage{
      /*time=*/absl::Seconds(1000),
      /*cpu=*/absl::Seconds(50),
      /*exited_children_cpu=*/absl::Seconds(7),
      /*exited_children_page_faults=*/1234,
      /*disk_read_bytes=*/10'000,
      /*disk_write_bytes=*/20'000,
      /*has_unaccounted_children=*/false,
      /*memory_bytes=*/100,
      /*thread_cpu=*/absl::Seconds(20),
  };
  int64_t num_reads_ = 0;
  TaskResourceUsageTracker tracker_{[this] {
    num_reads_++;
    return usage_;
  }};
};

TEST_F(TaskResourceUsageTrackerTest, ReportsCpuAndMemory) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/2, /*memory_bytes=*/500);
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/300);
  usage_->disk_read_bytes += 512;
  usage_->disk_write_bytes += 1024;
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 1.5);
  // Shorter than the one second window, so the average is the only value.
  EXPECT_DOUBLE_EQ(usage->peak_cpu_cores(), 1.5);
  EXPECT_EQ(usage->start_memory_bytes(), 100);
  EXPECT_EQ(usage->peak_memory_bytes(), 500);
  EXPECT_EQ(usage->disk_read_bytes(), 512);
  EXPECT_EQ(usage->disk_write_bytes(), 1024);
}

TEST_F(TaskResourceUsageTrackerTest, PeakCpuIsTheBusiestSecond) {
  tracker_.StartTask();
  // Blocked for 4 seconds, busy for one that isn't aligned to the start, blocked again.
  for (int i = 0; i < 43; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  }
  for (int i = 0; i < 10; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/3, /*memory_bytes=*/100);
  }
  for (int i = 0; i < 47; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  }
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_NEAR(usage->avg_cpu_cores(), 0.3, 1e-9);
  EXPECT_NEAR(usage->peak_cpu_cores(), 3, 1e-9);
}

TEST_F(TaskResourceUsageTrackerTest, PeakCpuCoversExactlyOneSecond) {
  tracker_.StartTask();
  // Busy at the start and the end, which no window of one second covers both of.
  RunFor(absl::Milliseconds(100), /*cores=*/8, /*memory_bytes=*/100);
  for (int i = 0; i < 9; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  }
  Advance(absl::Milliseconds(100), /*cores=*/8, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_NEAR(usage->avg_cpu_cores(), 1.6 / 1.1, 1e-9);
  // Lower than the average, since the task is longer than a second.
  EXPECT_NEAR(usage->peak_cpu_cores(), 0.8, 1e-9);
}

TEST_F(TaskResourceUsageTrackerTest, PeakCpuWindowCanStartBetweenReadings) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/10, /*memory_bytes=*/100);
  for (int i = 0; i < 8; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  }
  // The only whole window ends with the reading at the end, 1.05 s after the start. It
  // starts halfway through the busy 100 ms, so it counts half of them.
  Advance(absl::Milliseconds(150), /*cores=*/0, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_NEAR(usage->peak_cpu_cores(), 0.5, 1e-9);
}

TEST_F(TaskResourceUsageTrackerTest, PeakCpuAroundOneSecond) {
  for (const double seconds : {0.999, 1.0, 1.001}) {
    tracker_.StartTask();
    RunFor(absl::Milliseconds(100), /*cores=*/3, /*memory_bytes=*/100);
    for (int i = 0; i < 8; i++) {
      RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
    }
    Advance(absl::Seconds(seconds - 0.9), /*cores=*/1, /*memory_bytes=*/100);
    const auto usage = tracker_.FinishTask();
    ASSERT_TRUE(usage.has_value());
    // Durations are in whole nanoseconds.
    EXPECT_NEAR(usage->avg_cpu_cores(), (0.2 + seconds) / seconds, 1e-6);
    if (seconds < 1) {
      EXPECT_DOUBLE_EQ(usage->peak_cpu_cores(), usage->avg_cpu_cores());
    } else {
      // The window starts in the first 100 ms, which used 3 cores.
      EXPECT_NEAR(usage->peak_cpu_cores(), 3.2 - 2 * seconds, 1e-6) << seconds;
    }
  }
}

TEST_F(TaskResourceUsageTrackerTest, OmitsPeakCpuIfReadingsAreFarApart) {
  tracker_.StartTask();
  for (const double cores : {0, 4, 0, 0}) {
    RunFor(absl::Milliseconds(990), cores, /*memory_bytes=*/100);
  }
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_NEAR(usage->avg_cpu_cores(), 1, 1e-9);
  // A window starting between two readings would spread their CPU time evenly.
  EXPECT_FALSE(usage->has_peak_cpu_cores());
  // Close enough together to have seen the memory.
  EXPECT_EQ(usage->peak_memory_bytes(), 100);
}

TEST_F(TaskResourceUsageTrackerTest, OmitsPeakCpuIfReadingsStopBeforeTheEnd) {
  tracker_.StartTask();
  // Sampled every 100 ms for 1.1 s, then not again before the task ends at 2 s. The
  // busiest second, 4 cores from 0.6 s to 1.6 s, ends in the gap, so no window that ends
  // with a reading covers it.
  for (int i = 0; i < 11; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/i >= 6 ? 4 : 0, /*memory_bytes=*/100);
  }
  Advance(absl::Milliseconds(500), /*cores=*/4, /*memory_bytes=*/100);
  Advance(absl::Milliseconds(400), /*cores=*/0, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_NEAR(usage->avg_cpu_cores(), 2, 1e-9);
  EXPECT_FALSE(usage->has_peak_cpu_cores());
  // A gap of less than a second still leaves the memory.
  EXPECT_EQ(usage->peak_memory_bytes(), 100);
}

TEST_F(TaskResourceUsageTrackerTest, IncludesTheReadingAtTheEnd) {
  tracker_.StartTask();
  for (int i = 0; i < 20; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  }
  Advance(absl::Milliseconds(90), /*cores=*/10, /*memory_bytes=*/900);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_EQ(usage->peak_memory_bytes(), 900);
  EXPECT_GT(usage->peak_cpu_cores(), usage->avg_cpu_cores());
}

TEST_F(TaskResourceUsageTrackerTest, ReportsNothingWithoutASample) {
  tracker_.StartTask();
  Advance(absl::Milliseconds(99), /*cores=*/1, /*memory_bytes=*/500);
  EXPECT_FALSE(tracker_.FinishTask().has_value());
}

TEST_F(TaskResourceUsageTrackerTest, ReportsNothingForAShortTaskThatWasSampled) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(50), /*cores=*/1, /*memory_bytes=*/500);
  Advance(absl::Milliseconds(49), /*cores=*/1, /*memory_bytes=*/500);
  EXPECT_FALSE(tracker_.FinishTask().has_value());
}

TEST_F(TaskResourceUsageTrackerTest, SamplesBetweenTasksDoNotCount) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/900);
  ASSERT_TRUE(tracker_.FinishTask().has_value());
  // The worker is idle.
  RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/900);

  tracker_.StartTask();
  Advance(absl::Milliseconds(50), /*cores=*/1, /*memory_bytes=*/200);
  EXPECT_FALSE(tracker_.FinishTask().has_value());

  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/250);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 1);
  EXPECT_DOUBLE_EQ(usage->peak_cpu_cores(), 1);
  EXPECT_EQ(usage->start_memory_bytes(), 200);
  EXPECT_EQ(usage->peak_memory_bytes(), 250);
}

TEST_F(TaskResourceUsageTrackerTest, ReportsNothingForTasksThatOverlap) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  // An actor that runs methods concurrently starts another.
  tracker_.StartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/2, /*memory_bytes=*/100);
  tracker_.SetGpuUsage(/*utilization_percent=*/75,
                       /*start_memory_bytes=*/1000,
                       /*peak_memory_bytes=*/3000);
  EXPECT_FALSE(tracker_.FinishTask().has_value());
  // The other one now runs alone, but ran with the first for part of its time.
  RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_FALSE(tracker_.FinishTask().has_value());

  tracker_.StartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 1);
  EXPECT_FALSE(usage->has_gpu_utilization_percent());
}

TEST_F(TaskResourceUsageTrackerTest, ReportsNothingWhileTheProcessIsBusyBetweenTasks) {
  auto run_task = [this] {
    tracker_.StartTask();
    RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/100);
    return tracker_.FinishTask();
  };
  ASSERT_TRUE(run_task().has_value());
  // A background thread uses the CPU between tasks.
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_FALSE(run_task().has_value());
  // A pause too short to check keeps the last verdict.
  RunFor(absl::Milliseconds(40), /*cores=*/0, /*memory_bytes=*/100);
  EXPECT_FALSE(run_task().has_value());
  // A child process that runs between tasks counts too.
  RunChild(/*cpu=*/absl::Milliseconds(100));
  RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  EXPECT_FALSE(run_task().has_value());
  // The thread stopped.
  RunFor(absl::Milliseconds(100), /*cores=*/0.05, /*memory_bytes=*/100);
  const auto usage = run_task();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 1);
}

TEST_F(TaskResourceUsageTrackerTest,
       ReportsTasksWhoseOtherThreadsStayIdleAfterABusyPause) {
  auto run_task = [this](double other_thread_cores) {
    tracker_.StartTask();
    RunFor(absl::Milliseconds(200),
           /*cores=*/1 + other_thread_cores,
           /*memory_bytes=*/100,
           /*task_thread_cores=*/1);
    return tracker_.FinishTask();
  };
  ASSERT_TRUE(run_task(/*other_thread_cores=*/0).has_value());
  // A background thread uses the CPU between tasks, and then while they run.
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_FALSE(run_task(/*other_thread_cores=*/1).has_value());
  EXPECT_FALSE(run_task(/*other_thread_cores=*/0.2).has_value());
  // It stops. The tasks come back to back, so no pause shows that.
  const auto usage = run_task(/*other_thread_cores=*/0.05);
  ASSERT_TRUE(usage.has_value());
  EXPECT_NEAR(usage->avg_cpu_cores(), 1.05, 1e-9);
  EXPECT_TRUE(run_task(/*other_thread_cores=*/0).has_value());
  // A task that uses threads of its own looks the same as a busy background thread.
  EXPECT_FALSE(run_task(/*other_thread_cores=*/1).has_value());
  // Until a pause shows the process idle.
  RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  EXPECT_TRUE(run_task(/*other_thread_cores=*/1).has_value());
}

TEST_F(TaskResourceUsageTrackerTest, ChecksThePauseAfterATaskTooShortToMeasure) {
  // The task starts a thread that keeps using the CPU.
  tracker_.StartTask();
  Advance(absl::Milliseconds(50), /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_FALSE(tracker_.FinishTask().has_value());
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  tracker_.StartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/2, /*memory_bytes=*/100);
  EXPECT_FALSE(tracker_.FinishTask().has_value());
}

TEST_F(TaskResourceUsageTrackerTest, IgnoresShortPausesBetweenTasks) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/100);
  ASSERT_TRUE(tracker_.FinishTask().has_value());
  // Ray sends the reply and starts the next task.
  RunFor(absl::Milliseconds(40), /*cores=*/1, /*memory_bytes=*/100);
  tracker_.StartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_TRUE(tracker_.FinishTask().has_value());
}

TEST_F(TaskResourceUsageTrackerTest, ReadsBetweenTasksOnlyUntilThePauseIsChecked) {
  // No reads before the first task either.
  RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  EXPECT_EQ(num_reads_, 0);
  tracker_.StartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/100);
  ASSERT_TRUE(tracker_.FinishTask().has_value());
  RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  const int64_t num_reads = num_reads_;
  for (int i = 0; i < 10; i++) {
    RunFor(absl::Milliseconds(100), /*cores=*/0, /*memory_bytes=*/100);
  }
  EXPECT_EQ(num_reads_, num_reads);
}

TEST_F(TaskResourceUsageTrackerTest, RestartLeavesOutWhatTheTaskUsedSoFar) {
  tracker_.StartTask();
  // Loading the function, which imports modules and runs a child process.
  RunFor(absl::Milliseconds(500), /*cores=*/4, /*memory_bytes=*/900);
  RunChild(/*cpu=*/absl::Seconds(1));
  tracker_.RestartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/1000);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 1);
  EXPECT_DOUBLE_EQ(usage->peak_cpu_cores(), 1);
  EXPECT_EQ(usage->start_memory_bytes(), 900);
  EXPECT_EQ(usage->peak_memory_bytes(), 1000);
}

TEST_F(TaskResourceUsageTrackerTest, RestartDoesNothingBetweenTasks) {
  tracker_.RestartTask();
  RunFor(absl::Milliseconds(200), /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_FALSE(tracker_.FinishTask().has_value());
}

TEST_F(TaskResourceUsageTrackerTest, ReportsTheGpuUsageOfTheTaskOnly) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(500), /*cores=*/1, /*memory_bytes=*/100);
  tracker_.SetGpuUsage(/*utilization_percent=*/75,
                       /*start_memory_bytes=*/1000,
                       /*peak_memory_bytes=*/3000);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->gpu_utilization_percent(), 75);
  EXPECT_EQ(usage->start_gpu_memory_bytes(), 1000);
  EXPECT_EQ(usage->peak_gpu_memory_bytes(), 3000);

  // The next task's GPUs weren't measured.
  tracker_.StartTask();
  RunFor(absl::Milliseconds(500), /*cores=*/1, /*memory_bytes=*/100);
  const auto next = tracker_.FinishTask();
  ASSERT_TRUE(next.has_value());
  EXPECT_FALSE(next->has_gpu_utilization_percent());
  EXPECT_FALSE(next->has_start_gpu_memory_bytes());
  EXPECT_FALSE(next->has_peak_gpu_memory_bytes());
}

TEST_F(TaskResourceUsageTrackerTest, IgnoresGpuUsageBetweenTasks) {
  tracker_.SetGpuUsage(/*utilization_percent=*/75,
                       /*start_memory_bytes=*/1000,
                       /*peak_memory_bytes=*/3000);
  tracker_.StartTask();
  RunFor(absl::Milliseconds(500), /*cores=*/1, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_FALSE(usage->has_gpu_utilization_percent());
}

TEST_F(TaskResourceUsageTrackerTest, KeepsGpuUsageOfATaskThatRanChildren) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(500), /*cores=*/0, /*memory_bytes=*/100);
  RunChild(/*cpu=*/absl::Seconds(1));
  Advance(absl::Milliseconds(500), /*cores=*/0, /*memory_bytes=*/100);
  tracker_.SetGpuUsage(/*utilization_percent=*/75,
                       /*start_memory_bytes=*/1000,
                       /*peak_memory_bytes=*/3000);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  // The GPU readings cover the whole devices, so they include the children.
  EXPECT_FALSE(usage->has_peak_memory_bytes());
  EXPECT_EQ(usage->peak_gpu_memory_bytes(), 3000);
}

TEST_F(TaskResourceUsageTrackerTest, CountsTheCpuOfChildrenButNotTheirMemory) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(500), /*cores=*/0, /*memory_bytes=*/100);
  RunChild(/*cpu=*/absl::Seconds(4));
  Advance(absl::Milliseconds(500), /*cores=*/0, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 4);
  EXPECT_FALSE(usage->has_peak_cpu_cores());
  EXPECT_FALSE(usage->has_start_memory_bytes());
  EXPECT_FALSE(usage->has_peak_memory_bytes());
}

TEST_F(TaskResourceUsageTrackerTest, DetectsChildrenTooShortToUseCpu) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  RunChild(/*cpu=*/absl::ZeroDuration());
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_TRUE(usage->has_avg_cpu_cores());
  EXPECT_FALSE(usage->has_peak_memory_bytes());
}

TEST_F(TaskResourceUsageTrackerTest, OmitsPeaksIfASampleSawAChild) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  usage_->has_unaccounted_children = true;
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  // Another thread waits for the child, but its usage doesn't show up by the end.
  usage_->has_unaccounted_children = false;
  Advance(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_FALSE(usage->has_peak_cpu_cores());
  EXPECT_FALSE(usage->has_peak_memory_bytes());
}

TEST_F(TaskResourceUsageTrackerTest, DetectsChildrenByTheirCpuAlone) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  usage_->exited_children_cpu += absl::Milliseconds(50);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 1.5);
  EXPECT_FALSE(usage->has_peak_cpu_cores());
  EXPECT_FALSE(usage->has_peak_memory_bytes());
}

TEST_F(TaskResourceUsageTrackerTest, ReportsNothingIfAChildOutlivesTheTask) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  usage_->has_unaccounted_children = true;
  EXPECT_FALSE(tracker_.FinishTask().has_value());

  // The next task waits for that child, whose CPU time is mostly from before.
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  usage_->has_unaccounted_children = false;
  RunChild(/*cpu=*/absl::Hours(1));
  EXPECT_FALSE(tracker_.FinishTask().has_value());
}

TEST_F(TaskResourceUsageTrackerTest, KeepsOnlyGpuUsageIfAChildOutlivesTheTask) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  usage_->has_unaccounted_children = true;
  tracker_.SetGpuUsage(/*utilization_percent=*/75,
                       /*start_memory_bytes=*/1000,
                       /*peak_memory_bytes=*/3000);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  // The child's usage could be in the CPU and disk values, but not in the GPU ones,
  // which cover the whole devices.
  EXPECT_FALSE(usage->has_avg_cpu_cores());
  EXPECT_FALSE(usage->has_disk_read_bytes());
  EXPECT_FALSE(usage->has_peak_memory_bytes());
  EXPECT_EQ(usage->gpu_utilization_percent(), 75);
  EXPECT_EQ(usage->start_gpu_memory_bytes(), 1000);
  EXPECT_EQ(usage->peak_gpu_memory_bytes(), 3000);
}

TEST_F(TaskResourceUsageTrackerTest, OmitsPeaksIfSamplingPaused) {
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  RunFor(absl::Milliseconds(1100), /*cores=*/1, /*memory_bytes=*/100);
  const auto usage = tracker_.FinishTask();
  ASSERT_TRUE(usage.has_value());
  EXPECT_DOUBLE_EQ(usage->avg_cpu_cores(), 1);
  EXPECT_FALSE(usage->has_peak_cpu_cores());
  EXPECT_FALSE(usage->has_peak_memory_bytes());
}

TEST_F(TaskResourceUsageTrackerTest, ReportsNothingIfUsageIsUnavailable) {
  const auto usage = usage_;
  usage_ = std::nullopt;
  tracker_.StartTask();
  tracker_.Sample();
  EXPECT_FALSE(tracker_.FinishTask().has_value());

  // Unavailable only at the end.
  usage_ = usage;
  tracker_.StartTask();
  RunFor(absl::Milliseconds(100), /*cores=*/1, /*memory_bytes=*/100);
  usage_ = std::nullopt;
  EXPECT_FALSE(tracker_.FinishTask().has_value());
}

// Run with the thread sanitizer, this checks the locking.
TEST(TaskResourceUsageTrackerThreadTest, SamplesWhileTasksStartAndFinish) {
  std::atomic<int64_t> num_readings = 0;
  TaskResourceUsageTracker tracker([&num_readings] {
    ProcessUsage usage;
    usage.time = absl::Milliseconds(100) * ++num_readings;
    usage.memory_bytes = 100;
    return usage;
  });
  std::atomic<bool> stop = false;
  std::thread sampler([&] {
    while (!stop) {
      tracker.Sample();
    }
  });
  // Two threads, like an actor that runs methods concurrently, so tasks overlap.
  auto run_tasks = [&tracker] {
    for (int i = 0; i < 10'000; i++) {
      tracker.StartTask();
      const auto usage = tracker.FinishTask();
      if (usage.has_value()) {
        EXPECT_EQ(usage->avg_cpu_cores(), 0);
        EXPECT_EQ(usage->peak_memory_bytes(), 100);
      }
    }
  };
  std::thread other_tasks(run_tasks);
  run_tasks();
  other_tasks.join();
  stop = true;
  sampler.join();
}

#ifdef __linux__
// The tests below read the usage of the test process.

TEST(ReadProcessUsageTest, SeesMemoryAndCpu) {
  const auto before = ReadProcessUsage();
  ASSERT_TRUE(before.has_value());
  constexpr size_t kSize = 64 * 1024 * 1024;
  std::string data(kSize, 'x');
  volatile uint64_t sum = 0;
  for (int i = 0; i < 200'000'000; i++) {
    sum = sum + data[i % kSize];
  }
  const auto after = ReadProcessUsage();
  ASSERT_TRUE(after.has_value());
  EXPECT_GT(after->time, before->time);
  EXPECT_GT(after->cpu - before->cpu, absl::Milliseconds(10));
  EXPECT_LE(after->cpu - before->cpu, (after->time - before->time) * 1.5);
  const int64_t growth = after->memory_bytes - before->memory_bytes;
  EXPECT_GT(growth, kSize * 0.9);
  // The thread sanitizer uses several bytes of its own for each byte of the program.
  EXPECT_LT(growth, kSize * 10.0);
}

TEST(ReadProcessUsageTest, SeesTheCpuOfTheReadingThread) {
  auto use_cpu = [] {
    volatile uint64_t sum = 0;
    for (int i = 0; i < 100'000'000; i++) {
      sum = sum + i;
    }
  };
  const auto before = ReadProcessUsage();
  ASSERT_TRUE(before.has_value());
  use_cpu();
  const auto middle = ReadProcessUsage();
  ASSERT_TRUE(middle.has_value());
  std::thread other(use_cpu);
  other.join();
  const auto after = ReadProcessUsage();
  ASSERT_TRUE(after.has_value());

  const absl::Duration own_cpu = middle->cpu - before->cpu;
  ASSERT_GT(own_cpu, absl::Milliseconds(10));
  EXPECT_GT(middle->thread_cpu - before->thread_cpu, own_cpu * 0.9);
  EXPECT_LT(middle->thread_cpu - before->thread_cpu, own_cpu * 1.1);
  // The other thread's CPU is in the process's alone.
  EXPECT_GT(after->cpu - middle->cpu, own_cpu * 0.5);
  EXPECT_LT(after->thread_cpu - middle->thread_cpu, own_cpu * 0.1);
}

TEST(ReadProcessUsageTest, SeesChildrenWithoutWaitingForThem) {
  const auto before = ReadProcessUsage();
  ASSERT_TRUE(before.has_value());
  EXPECT_FALSE(before->has_unaccounted_children);

  int fds[2];
  ASSERT_EQ(pipe(fds), 0);
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    // Exit when the parent closes its end.
    close(fds[1]);
    char byte;
    _exit(read(fds[0], &byte, 1) == 0 ? 0 : 1);
  }
  close(fds[0]);
  EXPECT_TRUE(ReadProcessUsage()->has_unaccounted_children);
  close(fds[1]);
  // It has exited, but nobody waited for it yet.
  siginfo_t info;
  ASSERT_EQ(waitid(P_PID, pid, &info, WEXITED | WNOWAIT), 0);
  EXPECT_TRUE(ReadProcessUsage()->has_unaccounted_children);

  int status = 0;
  EXPECT_EQ(waitpid(pid, &status, 0), pid);
  const auto after = ReadProcessUsage();
  EXPECT_FALSE(after->has_unaccounted_children);
  EXPECT_GT(after->exited_children_page_faults, before->exited_children_page_faults);
}

TEST(ReadProcessUsageTest, AssumesChildrenIfTheKernelDiscardsTheirUsage) {
  const auto previous = signal(SIGCHLD, SIG_IGN);
  EXPECT_TRUE(ReadProcessUsage()->has_unaccounted_children);
  signal(SIGCHLD, previous);
  EXPECT_FALSE(ReadProcessUsage()->has_unaccounted_children);
}
#endif

}  // namespace core
}  // namespace ray
