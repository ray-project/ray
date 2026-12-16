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

#include "ray/raylet/deferred_resource_releaser.h"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <signal.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "gtest/gtest.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/asio/periodical_runner.h"
#include "ray/common/bundle_spec.h"
#include "ray/common/ray_config.h"
#include "ray/common/scheduling/placement_group_util.h"
#include "ray/observability/fake_metric.h"
#include "ray/raylet/placement_group_resource_manager.h"
#include "ray/raylet/scheduling/cluster_resource_scheduler.h"
#include "ray/util/clock.h"

namespace ray::raylet {

namespace {

#if defined(__linux__)
// Spawns a lightweight child process blocked in pause() until SignalExit()
// terminates it with SIGKILL (or the guard's destructor kills and reaps it).
// Using signals instead of pipes avoids inherited write-FD leaks when multiple
// ScopedChildProcess instances are alive concurrently.
class ScopedChildProcess {
 public:
  ScopedChildProcess() {
    pid_t child = fork();
    RAY_CHECK_GE(child, 0);
    if (child == 0) {
      while (true) {
        pause();
      }
      _exit(0);
    }
    pid_ = child;
  }

  ~ScopedChildProcess() {
    if (pid_ > 0 && !reaped_) {
      kill(pid_, SIGKILL);
      Reap();
    }
  }

  pid_t Pid() const { return pid_; }

  int OpenPidfd() const {
#if defined(SYS_pidfd_open)
    return static_cast<int>(syscall(SYS_pidfd_open, pid_, 0));
#else
    return -1;
#endif
  }

  void SignalExit() {
    if (pid_ > 0 && !reaped_) {
      kill(pid_, SIGKILL);
    }
  }

  void Reap() {
    if (pid_ > 0 && !reaped_) {
      int status = 0;
      while (waitpid(pid_, &status, 0) == -1 && errno == EINTR) {
      }
      reaped_ = true;
    }
  }

 private:
  pid_t pid_ = -1;
  bool reaped_ = false;
};
#endif

BundleSpecification BuildBundleSpec(
    const PlacementGroupID &pg_id,
    int64_t bundle_index,
    const absl::flat_hash_map<std::string, double> &resources) {
  rpc::Bundle bundle;
  bundle.mutable_bundle_id()->set_placement_group_id(pg_id.Binary());
  bundle.mutable_bundle_id()->set_bundle_index(bundle_index);
  for (const auto &[k, v] : resources) {
    bundle.mutable_unit_resources()->insert({k, v});
  }
  return BundleSpecification(bundle);
}

class DeferredResourceReleaserTest : public ::testing::Test {
 protected:
  void SetUp() override {
    RayConfig::instance().initialize(R"({
      "tpu_worker_exit_release_timeout_ms": 5000
    })");
    node_id_ = NodeID::FromRandom();
  }

  std::unique_ptr<ClusterResourceScheduler> CreateScheduler(
      const absl::flat_hash_map<std::string, double> &node_resources) {
    return std::make_unique<ClusterResourceScheduler>(
        PeriodicalRunner::Create(io_service_),
        scheduling::NodeID(node_id_.Binary()),
        node_resources,
        [](scheduling::NodeID) { return true; },
        fake_resource_usage_gauge_,
        clock_);
  }

  void RunIoUntil(const std::function<bool()> &predicate,
                  std::chrono::milliseconds max_wait = std::chrono::milliseconds(3000)) {
    const auto deadline = std::chrono::steady_clock::now() + max_wait;
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      io_service_.run_for(std::chrono::milliseconds(5));
      if (io_service_.stopped()) {
        io_service_.restart();
      }
    }
  }

  instrumented_io_context io_service_;
  NodeID node_id_;
  Clock clock_;
  ray::observability::FakeGauge fake_resource_usage_gauge_;
};

TEST_F(DeferredResourceReleaserTest, ExtractDeferredTPUResourcesSplitsCleanly) {
  const auto pg_id = PlacementGroupID::Of(JobID::FromInt(1));
  const std::string pg_hex = pg_id.Hex();
  const ResourceID tpu_id("TPU");
  const ResourceID tpu_pg_wc("TPU_group_" + pg_hex);
  const ResourceID tpu_pg_idx("TPU_group_0_" + pg_hex);
  const ResourceID tpu_type("TPU-V6E");
  const ResourceID tpu_head("TPU-v6e-16-head");
  const ResourceID cpu_pg_idx("CPU_group_0_" + pg_hex);

  TaskResourceInstances instances;
  instances.Set(ResourceID::CPU(), {FixedPoint(2.0)});
  instances.Set(ResourceID::GPU(), {FixedPoint(1.0), FixedPoint(0.0)});
  instances.Set(tpu_id, {FixedPoint(0.0), FixedPoint(1.0)});
  instances.Set(tpu_pg_wc, {FixedPoint(1.0), FixedPoint(0.0)});
  instances.Set(tpu_pg_idx, {FixedPoint(1.0), FixedPoint(0.0)});
  instances.Set(tpu_type, {FixedPoint(1.0)});
  instances.Set(tpu_head, {FixedPoint(1.0)});
  instances.Set(cpu_pg_idx, {FixedPoint(1.0)});

  auto deferred = DeferredResourceReleaser::ExtractDeferredTPUResources(instances);
  ASSERT_NE(deferred, nullptr);

  // Only TPU and PG-scoped TPU resources are extracted.
  EXPECT_TRUE(deferred->Has(tpu_id));
  EXPECT_TRUE(deferred->Has(tpu_pg_wc));
  EXPECT_TRUE(deferred->Has(tpu_pg_idx));
  EXPECT_EQ(deferred->Size(), 3u);
  EXPECT_EQ(deferred->Get(tpu_id),
            (std::vector<FixedPoint>{FixedPoint(0.0), FixedPoint(1.0)}));

  // Non-TPU resources (including accelerator-type / head labels) remain for immediate
  // release.
  EXPECT_FALSE(instances.Has(tpu_id));
  EXPECT_FALSE(instances.Has(tpu_pg_wc));
  EXPECT_FALSE(instances.Has(tpu_pg_idx));
  EXPECT_TRUE(instances.Has(ResourceID::CPU()));
  EXPECT_TRUE(instances.Has(ResourceID::GPU()));
  EXPECT_TRUE(instances.Has(tpu_type));
  EXPECT_TRUE(instances.Has(tpu_head));
  EXPECT_TRUE(instances.Has(cpu_pg_idx));
}

#if defined(__linux__)
TEST_F(DeferredResourceReleaserTest, DefersTPUUntilChildProcessExits) {
  auto scheduler = CreateScheduler({{"CPU", 4.0}, {"TPU", 4.0}});
  int release_callbacks = 0;
  DeferredResourceReleaser releaser(
      io_service_, *scheduler, [&]() { release_callbacks++; });

  auto alloc = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"CPU", 2.0}, {"TPU", 1.0}}, alloc));

  auto deferred_tpu = DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc);
  ASSERT_NE(deferred_tpu, nullptr);
  // Release non-TPU immediately.
  scheduler->GetLocalResourceManager().ReleaseWorkerResources(alloc);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager().GetLocalAvailableCpus(), 4.0);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   3.0);

  ScopedChildProcess child;
  releaser.DeferReleaseUntilProcessExit(child.Pid(),
                                        child.OpenPidfd(),
                                        WorkerID::FromRandom(),
                                        std::make_pair(PlacementGroupID::Nil(), -1),
                                        deferred_tpu);
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);

  // While child is alive, TPU remains held.
  io_service_.run_for(std::chrono::milliseconds(30));
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);
  EXPECT_EQ(release_callbacks, 0);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   3.0);

  // Exit child; pidfd wakes io_service and releases TPU.
  child.SignalExit();
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  child.Reap();

  EXPECT_EQ(releaser.NumPendingReleases(), 0u);
  EXPECT_EQ(release_callbacks, 1);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   4.0);
}

TEST_F(DeferredResourceReleaserTest, PerSlotIsolationDualChipletEightSlots) {
  auto scheduler = CreateScheduler({{"CPU", 8.0}, {"TPU", 8.0}});
  int release_callbacks = 0;
  DeferredResourceReleaser releaser(
      io_service_, *scheduler, [&]() { release_callbacks++; });

  // Allocate 4 separate 1-TPU slots (slots 0..3).
  std::vector<std::shared_ptr<TaskResourceInstances>> allocs;
  for (int i = 0; i < 4; ++i) {
    auto a = std::make_shared<TaskResourceInstances>();
    ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
        {{"TPU", 1.0}}, a));
    allocs.push_back(a);
  }
  const auto slot2_vec = allocs[2]->Get(ResourceID("TPU"));
  ASSERT_EQ(slot2_vec.size(), 8u);
  ASSERT_EQ(slot2_vec[2], FixedPoint(1.0));

  // Defer only slot 2 while a child is alive.
  ScopedChildProcess child;
  auto deferred_slot2 = DeferredResourceReleaser::ExtractDeferredTPUResources(*allocs[2]);
  releaser.DeferReleaseUntilProcessExit(child.Pid(),
                                        child.OpenPidfd(),
                                        WorkerID::FromRandom(),
                                        std::make_pair(PlacementGroupID::Nil(), -1),
                                        deferred_slot2);

  // Remaining 4 free slots (4..7) are still immediately allocatable.
  const auto avail = scheduler->GetLocalResourceManager()
                         .GetLocalResources()
                         .GetAvailableResourceInstances()
                         .Get(ResourceID("TPU"));
  EXPECT_EQ(avail[2], FixedPoint(0.0));
  EXPECT_EQ(avail[4], FixedPoint(1.0));
  EXPECT_EQ(avail[5], FixedPoint(1.0));
  EXPECT_EQ(avail[6], FixedPoint(1.0));
  EXPECT_EQ(avail[7], FixedPoint(1.0));

  // Once child exits, only slot 2 returns to available (0,1,3 remain allocated).
  child.SignalExit();
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  child.Reap();

  const auto avail_after = scheduler->GetLocalResourceManager()
                               .GetLocalResources()
                               .GetAvailableResourceInstances()
                               .Get(ResourceID("TPU"));
  EXPECT_EQ(avail_after[0], FixedPoint(0.0));
  EXPECT_EQ(avail_after[1], FixedPoint(0.0));
  EXPECT_EQ(avail_after[2], FixedPoint(1.0));
  EXPECT_EQ(avail_after[3], FixedPoint(0.0));
  EXPECT_EQ(release_callbacks, 1);
}

TEST_F(DeferredResourceReleaserTest, ImmediateReleaseWhenTimeoutZero) {
  RayConfig::instance().initialize(R"({
    "tpu_worker_exit_release_timeout_ms": 0
  })");
  auto scheduler = CreateScheduler({{"TPU", 2.0}});
  DeferredResourceReleaser releaser(io_service_, *scheduler, []() {});

  auto alloc = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU", 1.0}}, alloc));
  auto deferred = DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc);

  ScopedChildProcess child;
  releaser.DeferReleaseUntilProcessExit(child.Pid(),
                                        child.OpenPidfd(),
                                        WorkerID::FromRandom(),
                                        std::make_pair(PlacementGroupID::Nil(), -1),
                                        deferred);

  EXPECT_EQ(releaser.NumPendingReleases(), 0u);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);
}

TEST_F(DeferredResourceReleaserTest, ImmediateReleaseOnAlreadyExitedPid) {
  auto scheduler = CreateScheduler({{"TPU", 2.0}});
  DeferredResourceReleaser releaser(io_service_, *scheduler, []() {});

  ScopedChildProcess child;
  const pid_t exited_pid = child.Pid();
  child.SignalExit();
  child.Reap();

  auto alloc = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU", 1.0}}, alloc));
  auto deferred = DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc);

  releaser.DeferReleaseUntilProcessExit(exited_pid,
                                        /*pidfd=*/-1,
                                        WorkerID::FromRandom(),
                                        std::make_pair(PlacementGroupID::Nil(), -1),
                                        deferred);

  EXPECT_EQ(releaser.NumPendingReleases(), 0u);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);
}

TEST_F(DeferredResourceReleaserTest, BoundedTimeoutReleasesResourcesOnce) {
  RayConfig::instance().initialize(R"({
    "tpu_worker_exit_release_timeout_ms": 80
  })");
  auto scheduler = CreateScheduler({{"TPU", 2.0}});
  int release_callbacks = 0;
  DeferredResourceReleaser releaser(
      io_service_, *scheduler, [&]() { release_callbacks++; });

  auto alloc = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU", 1.0}}, alloc));
  auto deferred = DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc);

  ScopedChildProcess child;
  releaser.DeferReleaseUntilProcessExit(child.Pid(),
                                        child.OpenPidfd(),
                                        WorkerID::FromRandom(),
                                        std::make_pair(PlacementGroupID::Nil(), -1),
                                        deferred);

  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  EXPECT_EQ(release_callbacks, 1);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);

  // Exiting the child afterwards must not double-release or trigger another callback.
  child.SignalExit();
  child.Reap();
  io_service_.run_for(std::chrono::milliseconds(50));
  EXPECT_EQ(release_callbacks, 1);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);
}

TEST_F(DeferredResourceReleaserTest, EnosysFallbackPollingWaitAndExit) {
  auto scheduler = CreateScheduler({{"TPU", 2.0}});
  int release_callbacks = 0;
  std::atomic<bool> fake_alive{true};

  DeferredResourceReleaser releaser(
      io_service_,
      *scheduler,
      [&]() { release_callbacks++; },
      /*pidfd_opener=*/
      [](pid_t) {
        errno = ENOSYS;
        return -1;
      },
      /*is_process_alive=*/[&](pid_t) { return fake_alive.load(); },
      /*poll_interval=*/std::chrono::milliseconds(10));

  auto alloc = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU", 1.0}}, alloc));
  auto deferred = DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc);

  releaser.DeferReleaseUntilProcessExit(/*pid=*/12345,
                                        /*pidfd=*/-1,
                                        WorkerID::FromRandom(),
                                        std::make_pair(PlacementGroupID::Nil(), -1),
                                        deferred);
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);

  io_service_.run_for(std::chrono::milliseconds(35));
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);
  EXPECT_EQ(release_callbacks, 0);

  fake_alive.store(false);
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  EXPECT_EQ(release_callbacks, 1);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);
}

TEST_F(DeferredResourceReleaserTest, DestructorCancelsPendingWatchersSafely) {
  auto scheduler = CreateScheduler({{"TPU", 2.0}});
  int release_callbacks = 0;
  ScopedChildProcess child;

  {
    DeferredResourceReleaser releaser(
        io_service_, *scheduler, [&]() { release_callbacks++; });
    auto alloc = std::make_shared<TaskResourceInstances>();
    ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
        {{"TPU", 1.0}}, alloc));
    auto deferred = DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc);
    releaser.DeferReleaseUntilProcessExit(child.Pid(),
                                          child.OpenPidfd(),
                                          WorkerID::FromRandom(),
                                          std::make_pair(PlacementGroupID::Nil(), -1),
                                          deferred);
    EXPECT_EQ(releaser.NumPendingReleases(), 1u);
  }

  // Exiting child and pumping io_service after releaser destruction must be safe.
  child.SignalExit();
  child.Reap();
  io_service_.run_for(std::chrono::milliseconds(50));
  EXPECT_EQ(release_callbacks, 0);
}

TEST_F(DeferredResourceReleaserTest,
       PlacementGroupReturnBundleFlushesAndTransfersToNodeTPU) {
  auto scheduler = CreateScheduler({{"CPU", 4.0}, {"TPU", 2.0}});
  int release_callbacks = 0;
  DeferredResourceReleaser releaser(
      io_service_, *scheduler, [&]() { release_callbacks++; });

  NewPlacementGroupResourceManager pg_manager(*scheduler);
  pg_manager.SetDeferredResourceReleaser(&releaser);

  const auto pg_id = PlacementGroupID::Of(JobID::FromInt(7));
  auto bundle_spec = std::make_shared<BundleSpecification>(
      BuildBundleSpec(pg_id, /*bundle_index=*/0, {{"CPU", 2.0}, {"TPU", 1.0}}));
  ASSERT_TRUE(pg_manager.PrepareBundles({bundle_spec}));
  pg_manager.CommitBundles({bundle_spec});

  // Allocate worker using wildcard PG resource (bundle_index=-1 on worker) to verify
  // ResolveBundleId still resolves concrete bundle index 0 from TPU_group_0_<pg_id>.
  const std::string pg_hex = pg_id.Hex();
  auto worker_alloc = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"CPU_group_" + pg_hex, 2.0}, {"TPU_group_" + pg_hex, 1.0}}, worker_alloc));

  auto deferred_pg_tpu =
      DeferredResourceReleaser::ExtractDeferredTPUResources(*worker_alloc);
  ASSERT_NE(deferred_pg_tpu, nullptr);
  scheduler->GetLocalResourceManager().ReleaseWorkerResources(worker_alloc);

  ScopedChildProcess child;
  releaser.DeferReleaseUntilProcessExit(child.Pid(),
                                        child.OpenPidfd(),
                                        WorkerID::FromRandom(),
                                        /*worker_bundle_id=*/std::make_pair(pg_id, -1),
                                        deferred_pg_tpu);
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);

  // Removing the bundle while the worker is still exiting must NOT fail with Invalid.
  ASSERT_TRUE(pg_manager.ReturnBundle(*bundle_spec).ok());

  // Non-TPU node resources (CPU: 2) return immediately; node-level TPU: 1 stays held.
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager().GetLocalAvailableCpus(), 4.0);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   1.0);
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);

  // Once child exits, transferred node-level TPU: 1 is released.
  child.SignalExit();
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  child.Reap();

  EXPECT_EQ(release_callbacks, 1);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);
}

TEST_F(DeferredResourceReleaserTest,
       PlacementGroupMultiWorkerBundleWaitsForAllWorkersToExit) {
  auto scheduler = CreateScheduler({{"CPU", 4.0}, {"TPU", 2.0}});
  int release_callbacks = 0;
  DeferredResourceReleaser releaser(
      io_service_, *scheduler, [&]() { release_callbacks++; });

  NewPlacementGroupResourceManager pg_manager(*scheduler);
  pg_manager.SetDeferredResourceReleaser(&releaser);

  const auto pg_id = PlacementGroupID::Of(JobID::FromInt(9));
  auto bundle_spec = std::make_shared<BundleSpecification>(
      BuildBundleSpec(pg_id, /*bundle_index=*/0, {{"TPU", 2.0}}));
  ASSERT_TRUE(pg_manager.PrepareBundles({bundle_spec}));
  pg_manager.CommitBundles({bundle_spec});

  const std::string pg_hex = pg_id.Hex();
  auto alloc1 = std::make_shared<TaskResourceInstances>();
  auto alloc2 = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU_group_" + pg_hex, 1.0}, {"TPU_group_0_" + pg_hex, 1.0}}, alloc1));
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU_group_" + pg_hex, 1.0}, {"TPU_group_0_" + pg_hex, 1.0}}, alloc2));

  ScopedChildProcess child1;
  ScopedChildProcess child2;
  releaser.DeferReleaseUntilProcessExit(
      child1.Pid(),
      child1.OpenPidfd(),
      WorkerID::FromRandom(),
      std::make_pair(pg_id, 0),
      DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc1));
  releaser.DeferReleaseUntilProcessExit(
      child2.Pid(),
      child2.OpenPidfd(),
      WorkerID::FromRandom(),
      std::make_pair(pg_id, 0),
      DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc2));

  ASSERT_TRUE(pg_manager.ReturnBundle(*bundle_spec).ok());
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   0.0);

  // Exiting only child1 must keep node-level TPU held until child2 also exits.
  child1.SignalExit();
  child1.Reap();
  io_service_.run_for(std::chrono::milliseconds(50));
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);
  EXPECT_EQ(release_callbacks, 0);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   0.0);

  // Exiting child2 completes the barrier and releases both TPU instances.
  child2.SignalExit();
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  child2.Reap();

  EXPECT_EQ(release_callbacks, 1);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);
}

TEST_F(DeferredResourceReleaserTest,
       PlacementGroupMultiBundleWildcardIndependentSlotTransfer) {
  auto scheduler = CreateScheduler({{"CPU", 4.0}, {"TPU", 2.0}});
  int release_callbacks = 0;
  DeferredResourceReleaser releaser(
      io_service_, *scheduler, [&]() { release_callbacks++; });

  NewPlacementGroupResourceManager pg_manager(*scheduler);
  pg_manager.SetDeferredResourceReleaser(&releaser);

  const auto pg_id = PlacementGroupID::Of(JobID::FromInt(11));
  auto bundle0 = std::make_shared<BundleSpecification>(
      BuildBundleSpec(pg_id, /*bundle_index=*/0, {{"TPU", 1.0}}));
  auto bundle1 = std::make_shared<BundleSpecification>(
      BuildBundleSpec(pg_id, /*bundle_index=*/1, {{"TPU", 1.0}}));
  ASSERT_TRUE(pg_manager.PrepareBundles({bundle0, bundle1}));
  pg_manager.CommitBundles({bundle0, bundle1});

  const std::string pg_hex = pg_id.Hex();
  auto alloc0 = std::make_shared<TaskResourceInstances>();
  auto alloc1 = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU_group_" + pg_hex, 1.0}}, alloc0));
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU_group_" + pg_hex, 1.0}}, alloc1));

  ScopedChildProcess child0;
  ScopedChildProcess child1;
  releaser.DeferReleaseUntilProcessExit(
      child0.Pid(),
      child0.OpenPidfd(),
      WorkerID::FromRandom(),
      std::make_pair(pg_id, -1),
      DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc0));
  releaser.DeferReleaseUntilProcessExit(
      child1.Pid(),
      child1.OpenPidfd(),
      WorkerID::FromRandom(),
      std::make_pair(pg_id, -1),
      DeferredResourceReleaser::ExtractDeferredTPUResources(*alloc1));

  ASSERT_TRUE(pg_manager.ReturnBundle(*bundle0).ok());
  ASSERT_TRUE(pg_manager.ReturnBundle(*bundle1).ok());
  EXPECT_EQ(releaser.NumPendingReleases(), 2u);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   0.0);

  // Exiting child0 releases only its bundle's TPU slot (1 available); child1's stays
  // held.
  child0.SignalExit();
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 1; });
  child0.Reap();
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   1.0);

  // Exiting child1 releases the remaining TPU slot.
  child1.SignalExit();
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  child1.Reap();
  EXPECT_EQ(release_callbacks, 2);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   2.0);
}

TEST_F(DeferredResourceReleaserTest,
       PlacementGroupReturnBundleRollbackOnRetryPreservesTPUDeferral) {
  auto scheduler = CreateScheduler({{"CPU", 4.0}, {"TPU", 1.0}});
  int release_callbacks = 0;
  DeferredResourceReleaser releaser(
      io_service_, *scheduler, [&]() { release_callbacks++; });

  NewPlacementGroupResourceManager pg_manager(*scheduler);
  pg_manager.SetDeferredResourceReleaser(&releaser);

  const auto pg_id = PlacementGroupID::Of(JobID::FromInt(12));
  auto bundle0 = std::make_shared<BundleSpecification>(
      BuildBundleSpec(pg_id, /*bundle_index=*/0, {{"CPU", 2.0}, {"TPU", 1.0}}));
  ASSERT_TRUE(pg_manager.PrepareBundles({bundle0}));
  pg_manager.CommitBundles({bundle0});

  const std::string pg_hex = pg_id.Hex();
  // Worker 1 holds TPU in bundle 0 and exits; worker 2 still holds CPU in bundle 0.
  auto tpu_alloc = std::make_shared<TaskResourceInstances>();
  auto cpu_alloc = std::make_shared<TaskResourceInstances>();
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"TPU_group_" + pg_hex, 1.0}, {"TPU_group_0_" + pg_hex, 1.0}}, tpu_alloc));
  ASSERT_TRUE(scheduler->GetLocalResourceManager().AllocateLocalTaskResources(
      {{"CPU_group_" + pg_hex, 1.0}, {"CPU_group_0_" + pg_hex, 1.0}}, cpu_alloc));

  ScopedChildProcess child;
  releaser.DeferReleaseUntilProcessExit(
      child.Pid(),
      child.OpenPidfd(),
      WorkerID::FromRandom(),
      std::make_pair(pg_id, 0),
      DeferredResourceReleaser::ExtractDeferredTPUResources(*tpu_alloc));

  // First ReturnBundle fails because cpu_alloc is still held; TPU deferral must
  // be rolled back (not dropped) so the bundle's TPU stays held until retry.
  EXPECT_FALSE(pg_manager.ReturnBundle(*bundle0).ok());
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU_group_0_" + pg_hex))
                       .Double(),
                   0.0);

  // Release CPU worker, then retry ReturnBundle: succeeds and transfers TPU wait.
  scheduler->GetLocalResourceManager().ReleaseWorkerResources(cpu_alloc);
  ASSERT_TRUE(pg_manager.ReturnBundle(*bundle0).ok());
  EXPECT_EQ(releaser.NumPendingReleases(), 1u);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   0.0);

  child.SignalExit();
  RunIoUntil([&]() { return releaser.NumPendingReleases() == 0; });
  child.Reap();
  EXPECT_EQ(release_callbacks, 1);
  EXPECT_DOUBLE_EQ(scheduler->GetLocalResourceManager()
                       .GetLocalResources()
                       .GetAvailableResourceInstances()
                       .Sum(ResourceID("TPU"))
                       .Double(),
                   1.0);
}
#endif

}  // namespace
}  // namespace ray::raylet
