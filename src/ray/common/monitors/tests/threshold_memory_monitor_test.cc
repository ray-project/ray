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

#include "ray/common/monitors/threshold_memory_monitor.h"

#include <atomic>
#include <boost/thread/latch.hpp>
#include <chrono>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "ray/common/cgroup2/cgroup_manager_interface.h"
#include "ray/common/cgroup2/noop_cgroup_manager.h"
#include "ray/common/monitors/memory_monitor_interface.h"
#include "ray/common/monitors/memory_monitor_test_fixture.h"
#include "ray/common/monitors/memory_monitor_utils.h"
#include "ray/common/ray_config.h"
#include "ray/common/status.h"
#include "ray/common/status_or.h"

namespace ray {

// A fake CgroupManagerInterface that reports a configurable upper bound for
// the user-slice memory, so resource-isolation tests can exercise the threshold
// computation without needing real cgroup manager plumbing.
class FakeBoundedCgroupManager : public CgroupManagerInterface {
 public:
  explicit FakeBoundedCgroupManager(int64_t user_upper_bound_bytes)
      : user_upper_bound_value_(std::to_string(user_upper_bound_bytes)) {}

  explicit FakeBoundedCgroupManager(std::string user_upper_bound_value)
      : user_upper_bound_value_(std::move(user_upper_bound_value)) {}

  static std::unique_ptr<FakeBoundedCgroupManager> CreateFailing() {
    std::unique_ptr<FakeBoundedCgroupManager> manager(new FakeBoundedCgroupManager(""));
    manager->fail_user_upper_bound_read_ = true;
    return manager;
  }

  Status AddProcessToWorkersCgroup(const std::string &) override { return Status::OK(); }
  Status AddProcessToSystemCgroup(const std::string &) override { return Status::OK(); }
  std::string GetSystemCgroupPath() const override { return ""; }
  std::string GetUserCgroupPath() const override { return "fake-user-cgroup"; }
  std::string GetWorkersCgroupPath() const override { return ""; }
  StatusOr<std::string> GetSystemCgroupConstraintValue(
      const std::string &) const override {
    return std::string{};
  }
  StatusOr<std::string> GetUserCgroupConstraintValue(const std::string &) const override {
    if (fail_user_upper_bound_read_) {
      return Status::IOError("failed to read memory.high");
    }
    return user_upper_bound_value_;
  }

 private:
  std::string user_upper_bound_value_;
  bool fail_user_upper_bound_read_ = false;
};

class ThresholdMemoryMonitorTest : public MemoryMonitorTestFixture {
 protected:
  // The monitor holds a const-reference to the cgroup manager and polls on a
  // background thread, so the manager must outlive the monitor. TearDown
  // destroys the monitor (joining its poll thread) before clearing
  // owned_cgroup_managers_, so tests don't need to think about ordering even
  // when they construct a manager as a local variable.
  void TearDown() override {
    instance.reset();
    owned_cgroup_managers_.clear();
    // RayConfig is process-global; restore the default for later tests.
    SetCountSwapFlag(false);
  }

  static void SetCountSwapFlag(bool enabled) {
    RayConfig::instance().initialize(std::string(R"({"count_swap_in_memory_monitor": )") +
                                     (enabled ? "true" : "false") + "}");
  }

  ThresholdMemoryMonitor &MakeThresholdMemoryMonitor(
      float usage_threshold,
      uint64_t monitor_interval_ms,
      KillWorkersCallback kill_workers_callback,
      const std::string &root_cgroup_path) {
    instance = std::make_unique<ThresholdMemoryMonitor>(
        std::move(kill_workers_callback),
        usage_threshold,
        /*min_memory_free_bytes=*/MemoryMonitorInterface::kNull,
        monitor_interval_ms,
        /*resource_isolation_enabled=*/false,
        noop_cgroup_manager_,
        root_cgroup_path);
    return *instance;
  }

  ThresholdMemoryMonitor &MakeResourceIsolatedThresholdMemoryMonitor(
      float usage_threshold,
      uint64_t monitor_interval_ms,
      KillWorkersCallback kill_workers_callback,
      const std::string &root_cgroup_path,
      const std::string &user_cgroup_path,
      const std::string &system_cgroup_path,
      std::unique_ptr<CgroupManagerInterface> cgroup_manager) {
    CgroupManagerInterface &cgroup_manager_ref = *cgroup_manager;
    owned_cgroup_managers_.push_back(std::move(cgroup_manager));
    instance = std::make_unique<ThresholdMemoryMonitor>(
        std::move(kill_workers_callback),
        usage_threshold,
        /*min_memory_free_bytes=*/MemoryMonitorInterface::kNull,
        monitor_interval_ms,
        /*resource_isolation_enabled=*/true,
        cgroup_manager_ref,
        root_cgroup_path,
        user_cgroup_path,
        system_cgroup_path);
    return *instance;
  }

  NoopCgroupManager noop_cgroup_manager_;
  // Declared before `instance` so it is destroyed AFTER `instance` (C++ tears
  // down members in reverse declaration order); also cleared explicitly in
  // TearDown for symmetry.
  std::vector<std::unique_ptr<CgroupManagerInterface>> owned_cgroup_managers_;
  std::unique_ptr<ThresholdMemoryMonitor> instance;
};

TEST_F(ThresholdMemoryMonitorTest, TestMonitorTriggerCanDetectMemoryUsage) {
  std::shared_ptr<boost::latch> has_checked_once = std::make_shared<boost::latch>(1);

  MakeThresholdMemoryMonitor(
      0.0f /*usage_threshold*/,
      1 /*refresh_interval_ms*/,
      [has_checked_once](std::string) { has_checked_once->count_down(); },
      "" /*root_cgroup_path*/);
  has_checked_once->wait();
}

TEST_F(ThresholdMemoryMonitorTest,
       TestMonitorDetectsMemoryAboveThresholdCallbackExecuted) {
  int64_t cgroup_total_bytes = 1024 * 1024 * 1024;   // 1 GB
  int64_t cgroup_current_bytes = 850 * 1024 * 1024;  // 850 MB current usage
  int64_t anon_memory_bytes = 200 * 1024 * 1024;     // 200 MB anonymous memory usage
  int64_t shmem_memory_bytes = 100 * 1024 * 1024;    // 100 MB shared memory usage
  int64_t inactive_file_bytes = 30 * 1024 * 1024;    // 30 MB inactive file cache
  int64_t active_file_bytes = 20 * 1024 * 1024;      // 20 MB active file cache
  // Working set = 850 - 30 - 20 = 800 MB (80% of 1GB, above 70% threshold)

  std::string cgroup_dir = MockCgroupv2MemoryUsage(cgroup_total_bytes,
                                                   cgroup_current_bytes,
                                                   anon_memory_bytes,
                                                   shmem_memory_bytes,
                                                   inactive_file_bytes,
                                                   active_file_bytes);

  std::shared_ptr<boost::latch> has_checked_once = std::make_shared<boost::latch>(1);

  MakeThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      1 /*refresh_interval_ms*/,
      [has_checked_once](std::string) { has_checked_once->count_down(); },
      cgroup_dir /*root_cgroup_path*/);

  has_checked_once->wait();
}

TEST_F(ThresholdMemoryMonitorTest,
       TestMonitorDetectsMemoryBelowThresholdCallbackNotExecuted) {
  int64_t cgroup_total_bytes = 1024 * 1024 * 1024;   // 1 GB
  int64_t cgroup_current_bytes = 500 * 1024 * 1024;  // 500 MB current usage
  int64_t anon_memory_bytes = 200 * 1024 * 1024;     // 200 MB anonymous memory usage
  int64_t shmem_memory_bytes = 100 * 1024 * 1024;    // 100 MB shared memory usage
  int64_t inactive_file_bytes = 30 * 1024 * 1024;    // 30 MB inactive file cache
  int64_t active_file_bytes = 20 * 1024 * 1024;      // 20 MB active file cache
  // Working set = 500 - 30 - 20 = 450 MB (45% of 1GB, below 70% threshold)

  std::string cgroup_dir = MockCgroupv2MemoryUsage(cgroup_total_bytes,
                                                   cgroup_current_bytes,
                                                   anon_memory_bytes,
                                                   shmem_memory_bytes,
                                                   inactive_file_bytes,
                                                   active_file_bytes);

  std::shared_ptr<std::atomic<bool>> callback_triggered =
      std::make_shared<std::atomic<bool>>(false);

  MakeThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      1 /*refresh_interval_ms*/,
      [callback_triggered](std::string) { callback_triggered->store(true); },
      cgroup_dir /*root_cgroup_path*/);

  std::this_thread::sleep_for(std::chrono::seconds(5));

  ASSERT_FALSE(callback_triggered->load())
      << "Callback should not have been triggered when memory is below threshold. "
         "Are is the memory monitor correctly reading memory from the system?";
}

TEST_F(ThresholdMemoryMonitorTest,
       TestUserSliceAboveThresholdDuringResourceIsolationCallbackExecuted) {
  int64_t total_memory_bytes = 1024 * 1024 * 1024;  // 1 GB

  // User cgroup: anon=600 MB, shmem=200 MB
  int64_t user_anon_bytes = 600 * 1024 * 1024;
  int64_t user_shmem_bytes = 200 * 1024 * 1024;
  std::string user_cgroup_dir =
      MockCgroupv2MemoryUsage(total_memory_bytes,
                              user_anon_bytes + user_shmem_bytes,
                              user_anon_bytes,
                              user_shmem_bytes,
                              0 /*inactive_file*/,
                              0 /*active_file*/);

  std::string system_cgroup_dir = MockCgroupv2MemoryUsage(
      total_memory_bytes, 0, 0 /*anon*/, 0, 0 /*inactive_file*/, 0 /*active_file*/);

  // Total monitored = user_anon + user_shmem = 600+200 = 800 MB > threshold
  std::shared_ptr<boost::latch> has_checked_once = std::make_shared<boost::latch>(1);

  MakeResourceIsolatedThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      1 /*refresh_interval_ms*/,
      [has_checked_once](std::string) { has_checked_once->count_down(); },
      "" /*root_cgroup_path*/,
      user_cgroup_dir,
      system_cgroup_dir,
      std::make_unique<FakeBoundedCgroupManager>(
          static_cast<int64_t>(total_memory_bytes * 0.7f)));

  has_checked_once->wait();
}

TEST_F(
    ThresholdMemoryMonitorTest,
    TestUserSliceWithObjectStoreAboveThresholdDuringResourceIsolationCallbackExecuted) {
  int64_t total_memory_bytes = 1024 * 1024 * 1024;  // 1 GB

  // User cgroup: anon=400 MB, shmem=200 MB
  int64_t user_anon_bytes = 400 * 1024 * 1024;
  int64_t user_shmem_bytes = 200 * 1024 * 1024;
  std::string user_cgroup_dir =
      MockCgroupv2MemoryUsage(total_memory_bytes,
                              user_anon_bytes + user_shmem_bytes,
                              user_anon_bytes,
                              user_shmem_bytes,
                              0 /*inactive_file*/,
                              0 /*active_file*/);

  // System cgroup: shmem=200 MB (object store)
  int64_t system_shmem_bytes = 200 * 1024 * 1024;
  std::string system_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                          system_shmem_bytes,
                                                          0 /*anon*/,
                                                          system_shmem_bytes,
                                                          0 /*inactive_file*/,
                                                          0 /*active_file*/);

  // Total monitored = user_anon + user_shmem + system_shmem = 400+200+200 = 800 MB >
  // threshold
  std::shared_ptr<boost::latch> has_checked_once = std::make_shared<boost::latch>(1);

  MakeResourceIsolatedThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      1 /*refresh_interval_ms*/,
      [has_checked_once](std::string) { has_checked_once->count_down(); },
      "" /*root_cgroup_path*/,
      user_cgroup_dir,
      system_cgroup_dir,
      std::make_unique<FakeBoundedCgroupManager>(
          static_cast<int64_t>(total_memory_bytes * 0.7f)));

  has_checked_once->wait();
}

// Verify that the threshold tracks the cgroup memory limit at runtime: if the
// cgroup memory.max shrinks (e.g. Kubernetes in-place pod resize downsizes the
// container), the monitor must recompute the threshold against the new limit
// and start triggering, even though the original limit was high enough that
// the same usage was previously safe.
TEST_F(ThresholdMemoryMonitorTest, TestThresholdTracksRuntimeCgroupLimitChanges) {
  const int64_t initial_total_bytes = 2L * 1024 * 1024 * 1024;  // 2 GB
  const int64_t shrunk_total_bytes = 1L * 1024 * 1024 * 1024;   // 1 GB
  const int64_t cgroup_current_bytes = 850 * 1024 * 1024;       // 850 MB
  const int64_t anon_memory_bytes = 800 * 1024 * 1024;
  const int64_t shmem_memory_bytes = 0;
  const int64_t inactive_file_bytes = 30 * 1024 * 1024;
  const int64_t active_file_bytes = 20 * 1024 * 1024;
  // Working set = 850 - 30 - 20 = 800 MB.
  // Initial: 800 MB / 2 GB = 40% < 70% threshold → no trigger.
  // After shrink: 800 MB / 1 GB = 80% > 70% threshold → trigger.

  std::string cgroup_dir = MockCgroupv2MemoryUsage(initial_total_bytes,
                                                   cgroup_current_bytes,
                                                   anon_memory_bytes,
                                                   shmem_memory_bytes,
                                                   inactive_file_bytes,
                                                   active_file_bytes);

  std::shared_ptr<boost::latch> has_triggered = std::make_shared<boost::latch>(1);

  MakeThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      1 /*refresh_interval_ms*/,
      [has_triggered](std::string) { has_triggered->count_down(); },
      cgroup_dir);

  // Confirm no trigger under the original limit.
  ASSERT_EQ(boost::cv_status::timeout,
            has_triggered->wait_for(boost::chrono::milliseconds(500)))
      << "Callback should not fire while cgroup memory.max is large enough that "
         "the working set stays below the threshold.";

  // Simulate an IPPR downsize: rewrite cgroup memory.max in place. The next
  // poll should recompute the threshold against the smaller limit and trigger.
  {
    std::ofstream out(cgroup_dir + "/" + MemoryMonitorUtils::kCgroupsV2MemoryMaxPath,
                      std::ios::trunc);
    ASSERT_TRUE(out.is_open()) << "Failed to open mock memory.max for rewrite.";
    out << shrunk_total_bytes << "\n";
    out.flush();
    ASSERT_TRUE(out.good())
        << "Failed to rewrite mock memory.max -- the runtime-resize half of "
           "this test cannot run.";
  }

  // Bounded wait so a regression that breaks runtime threshold tracking
  // surfaces as a test failure rather than a hung test process.
  ASSERT_EQ(boost::cv_status::no_timeout,
            has_triggered->wait_for(boost::chrono::seconds(15)))
      << "Threshold monitor did not trigger within 15s after the cgroup "
         "memory.max was rewritten to "
      << shrunk_total_bytes << " bytes.";
}

TEST_F(ThresholdMemoryMonitorTest, TestResourceIsolationThresholdReadFailureSkipsPoll) {
  const int64_t total_memory_bytes = 16LL * 1024 * 1024 * 1024;  // Host total.
  const int64_t intended_user_slice_threshold_bytes = 700 * 1024 * 1024;

  // The monitored user-slice usage is 800 MB: above the intended user-slice
  // threshold, but far below 70% of the host total. If cgroup memory.high cannot
  // be read, falling back to host total would silently miss the OOM condition.
  std::string user_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                        800 * 1024 * 1024,
                                                        800 * 1024 * 1024 /*anon*/,
                                                        0 /*shmem*/,
                                                        0 /*inactive_file*/,
                                                        0 /*active_file*/);
  std::string system_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                          0,
                                                          0 /*anon*/,
                                                          0 /*shmem*/,
                                                          0 /*inactive_file*/,
                                                          0 /*active_file*/);

  MakeResourceIsolatedThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      100000 /*refresh_interval_ms*/,
      [](std::string) { FAIL() << "Callback should not run in this test."; },
      "" /*root_cgroup_path*/,
      user_cgroup_dir,
      system_cgroup_dir,
      FakeBoundedCgroupManager::CreateFailing());

  ASSERT_EQ(instance->ComputeMemoryThresholdBytes(total_memory_bytes),
            MemoryMonitorInterface::kNull);
  ASSERT_FALSE(instance->IsResourceIsolationThresholdExceeded().has_value())
      << "Do not fall back to host total when the authoritative user-slice "
         "threshold read fails. The intended user-slice threshold is "
      << intended_user_slice_threshold_bytes << " bytes, while 70% of host total is "
      << static_cast<int64_t>(total_memory_bytes * 0.7f) << " bytes.";
}

TEST_F(ThresholdMemoryMonitorTest, TestResourceIsolationInvalidThresholdSkipsPoll) {
  const int64_t total_memory_bytes = 16LL * 1024 * 1024 * 1024;  // Host total.

  std::string user_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                        800 * 1024 * 1024,
                                                        800 * 1024 * 1024 /*anon*/,
                                                        0 /*shmem*/,
                                                        0 /*inactive_file*/,
                                                        0 /*active_file*/);
  std::string system_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                          0,
                                                          0 /*anon*/,
                                                          0 /*shmem*/,
                                                          0 /*inactive_file*/,
                                                          0 /*active_file*/);

  MakeResourceIsolatedThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      100000 /*refresh_interval_ms*/,
      [](std::string) { FAIL() << "Callback should not run in this test."; },
      "" /*root_cgroup_path*/,
      user_cgroup_dir,
      system_cgroup_dir,
      std::make_unique<FakeBoundedCgroupManager>("not-a-number"));

  ASSERT_EQ(instance->ComputeMemoryThresholdBytes(total_memory_bytes),
            MemoryMonitorInterface::kNull);
  ASSERT_FALSE(instance->IsResourceIsolationThresholdExceeded().has_value())
      << "An invalid memory.high value should skip the poll instead of applying "
         "the host-based threshold to resource-isolated usage.";
}

TEST_F(ThresholdMemoryMonitorTest,
       TestResourceIsolationThresholdIncludesRootSwapWhenCountingSwap) {
  // With count_swap_in_memory_monitor on, user-slice usage includes the slice's
  // swap.current, so the threshold must be memory.high + root swap.max. A
  // memory.high-only threshold would kill workers while they are still within
  // their RAM + swap budget.
  SetCountSwapFlag(true);
  const int64_t total_memory_bytes = 16LL * 1024 * 1024 * 1024;
  const int64_t memory_high_bytes = 900LL * 1024 * 1024;
  const int64_t root_swap_max_bytes = 512LL * 1024 * 1024;
  const int64_t user_anon_bytes = 800LL * 1024 * 1024;
  const int64_t user_swap_current_bytes = 200LL * 1024 * 1024;
  // User-slice usage = 800 MB anon + 200 MB swap = 1000 MB:
  //   above memory.high (900 MB)            -> would trigger without the swap term
  //   below memory.high + swap.max (1412 MB) -> must not trigger

  std::string root_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                        0,
                                                        0 /*anon*/,
                                                        0 /*shmem*/,
                                                        0 /*inactive_file*/,
                                                        0 /*active_file*/);
  MockCgroupv2Swap(root_cgroup_dir, root_swap_max_bytes, /*swap_current_bytes=*/0);
  std::string user_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                        user_anon_bytes,
                                                        user_anon_bytes /*anon*/,
                                                        0 /*shmem*/,
                                                        0 /*inactive_file*/,
                                                        0 /*active_file*/);
  // Numeric leaf swap.max keeps swap.current readable regardless of whether the
  // test host has swap ("max" would resolve to host swap, which may be 0).
  MockCgroupv2Swap(user_cgroup_dir, root_swap_max_bytes, user_swap_current_bytes);
  std::string system_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                          0,
                                                          0 /*anon*/,
                                                          0 /*shmem*/,
                                                          0 /*inactive_file*/,
                                                          0 /*active_file*/);

  MakeResourceIsolatedThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      100000 /*refresh_interval_ms*/,
      [](std::string) { FAIL() << "Callback should not run in this test."; },
      root_cgroup_dir,
      user_cgroup_dir,
      system_cgroup_dir,
      std::make_unique<FakeBoundedCgroupManager>(memory_high_bytes));

  ASSERT_EQ(instance->ComputeMemoryThresholdBytes(total_memory_bytes),
            memory_high_bytes + root_swap_max_bytes);
  ASSERT_FALSE(instance->IsResourceIsolationThresholdExceeded().has_value())
      << "User-slice RAM + swap usage is within memory.high + root swap.max, so "
         "the monitor must not fire.";
}

TEST_F(ThresholdMemoryMonitorTest,
       TestResourceIsolationBelowThresholdCallbackNotExecuted) {
  int64_t total_memory_bytes = 1024 * 1024 * 1024;  // 1 GB

  // User cgroup: anon=200 MB, shmem=100 MB
  int64_t user_anon_bytes = 200 * 1024 * 1024;
  int64_t user_shmem_bytes = 100 * 1024 * 1024;
  std::string user_cgroup_dir =
      MockCgroupv2MemoryUsage(total_memory_bytes,
                              user_anon_bytes + user_shmem_bytes,
                              user_anon_bytes,
                              user_shmem_bytes,
                              0 /*inactive_file*/,
                              0 /*active_file*/);

  // System cgroup: shmem=100 MB
  int64_t system_shmem_bytes = 100 * 1024 * 1024;
  std::string system_cgroup_dir = MockCgroupv2MemoryUsage(total_memory_bytes,
                                                          system_shmem_bytes,
                                                          0 /*anon*/,
                                                          system_shmem_bytes,
                                                          0 /*inactive_file*/,
                                                          0 /*active_file*/);

  // Total monitored = 200+100+100 = 400 MB < threshold
  std::shared_ptr<std::atomic<bool>> callback_triggered =
      std::make_shared<std::atomic<bool>>(false);

  MakeResourceIsolatedThresholdMemoryMonitor(
      0.7f /*usage_threshold*/,
      1 /*refresh_interval_ms*/,
      [callback_triggered](std::string) { callback_triggered->store(true); },
      "" /*root_cgroup_path*/,
      user_cgroup_dir,
      system_cgroup_dir,
      std::make_unique<FakeBoundedCgroupManager>(
          static_cast<int64_t>(total_memory_bytes * 0.7f)));

  std::this_thread::sleep_for(std::chrono::seconds(5));

  ASSERT_FALSE(callback_triggered->load())
      << "Callback should not have been triggered when user slice memory is below "
         "threshold.";
}

}  // namespace ray
