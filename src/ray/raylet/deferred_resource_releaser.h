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

#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "boost/asio/steady_timer.hpp"
#if defined(__linux__)
#include "boost/asio/posix/stream_descriptor.hpp"
#endif
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/id.h"
#include "ray/common/scheduling/cluster_resource_data.h"
#include "ray/raylet/scheduling/cluster_resource_scheduler.h"
#include "ray/util/compat.h"
#include "ray/util/container_util.h"

namespace ray::raylet {

/// Watches a single exiting worker OS process on an io_context and invokes its
/// registered callbacks once the process exits or a bounded timeout expires.
///
/// On Linux, prefers pidfd_open(2) + boost::asio::posix::stream_descriptor for
/// zero-polling, PID-reuse-safe exit notification after kernel do_exit() ->
/// exit_task_work() (including synchronous VFIO group teardown) completes.
/// Falls back to periodic kill(pid, 0) polling if pidfd_open returns ENOSYS or
/// EPERM, or if registering the pidfd with io_service fails. All methods must
/// be called on the io_service thread.
class ProcessExitWatcher : public std::enable_shared_from_this<ProcessExitWatcher> {
 public:
  using CompletionCallback = std::function<void(bool timed_out)>;
  using PidfdOpener = std::function<int(pid_t)>;
  using ProcessAliveChecker = std::function<bool(pid_t)>;

  ProcessExitWatcher(instrumented_io_context &io_service,
                     pid_t pid,
                     WorkerID worker_id,
                     int64_t timeout_ms,
                     std::chrono::milliseconds poll_interval,
                     ProcessAliveChecker is_process_alive);

  ~ProcessExitWatcher();

  ProcessExitWatcher(const ProcessExitWatcher &) = delete;
  ProcessExitWatcher &operator=(const ProcessExitWatcher &) = delete;

  /// Start watching using an existing pidfd (ownership transferred to this
  /// watcher) or by opening one via `pidfd_opener`. Never invokes `on_complete`
  /// synchronously inside Start().
  ///
  /// Returns true if an asynchronous wait was started (callback will be invoked
  /// later unless cancelled), or false if the process has already exited (or
  /// cannot be watched) and the caller should release resources immediately.
  bool Start(int pidfd, const PidfdOpener &pidfd_opener, CompletionCallback on_complete);

  /// Clear all completion callbacks while keeping the active OS wait and
  /// deadline intact.
  void ClearCallbacks();

  /// Append a completion callback to be invoked when this watcher completes.
  void AddCallback(CompletionCallback on_complete);

  /// Cancel all pending async operations and suppress future callbacks.
  void Cancel();

  bool IsCompleted() const { return completed_; }
  pid_t Pid() const { return pid_; }
  const WorkerID &WorkerId() const { return worker_id_; }
  int64_t TimeoutMs() const { return timeout_ms_; }

 private:
#if defined(__linux__)
  bool StartPidfdWait(int pidfd);
#endif
  void StartPollingWait();
  void SchedulePoll(bool allow_immediate_complete);
  void Complete(bool timed_out);
  void CancelHandles();

  instrumented_io_context &io_service_;
  pid_t pid_;
  WorkerID worker_id_;
  int64_t timeout_ms_;
  std::chrono::milliseconds poll_interval_;
  ProcessAliveChecker is_process_alive_;
#if defined(__linux__)
  std::optional<boost::asio::posix::stream_descriptor> pidfd_desc_;
#endif
  boost::asio::steady_timer timer_;
  std::chrono::steady_clock::time_point deadline_;
  std::vector<CompletionCallback> callbacks_;
  bool completed_ = false;
};

/// Defers releasing exclusive TPU unit-instance resources of an exiting worker
/// until its OS process terminates (bounded by a configurable timeout), then
/// returns the resources to LocalResourceManager and triggers rescheduling.
///
/// Also coordinates with PlacementGroupResourceManager::ReturnBundle(): when a
/// placement group bundle is removed while one or more TPU workers from that
/// bundle are still exiting, FlushBundleScopedReleases() synchronously returns
/// the PG-scoped `TPU_group_*` instances so ReturnBundle() can reclaim and
/// delete the bundle keys cleanly. The caller then either commits the transfer
/// via DeferUntilAllExited() (moving the active watchers onto the underlying
/// node-level `TPU` resources) or restores them via
/// RollbackFlushedBundleReleases() if ReturnBundle() must retry later.
///
/// All methods must be called on the Raylet's main io_service thread.
class DeferredResourceReleaser {
 public:
  struct FlushedEntry {
    uint64_t id = 0;
    WorkerID worker_id;
    BundleID bundle_id = std::make_pair(PlacementGroupID::Nil(), -1);
    std::shared_ptr<TaskResourceInstances> resources;
    std::shared_ptr<ProcessExitWatcher> watcher;
  };

  struct FlushedBundleReleases {
    std::vector<FlushedEntry> entries;
    bool empty() const { return entries.empty(); }
  };

  DeferredResourceReleaser(
      instrumented_io_context &io_service,
      ClusterResourceScheduler &cluster_resource_scheduler,
      std::function<void()> on_resources_released,
      ProcessExitWatcher::PidfdOpener pidfd_opener = nullptr,
      ProcessExitWatcher::ProcessAliveChecker is_process_alive = nullptr,
      std::chrono::milliseconds poll_interval = std::chrono::milliseconds(20));

  ~DeferredResourceReleaser();

  DeferredResourceReleaser(const DeferredResourceReleaser &) = delete;
  DeferredResourceReleaser &operator=(const DeferredResourceReleaser &) = delete;

  /// Extract and remove all TPU and PG-scoped TPU (`TPU_group_*`) entries from
  /// `allocated_instances`. Remaining non-TPU resources stay in
  /// `allocated_instances` for immediate release. Returns nullptr if no TPU
  /// resources were present.
  static std::shared_ptr<TaskResourceInstances> ExtractDeferredTPUResources(
      TaskResourceInstances &allocated_instances);

  /// Defer releasing `tpu_instances` until process `pid` exits (or until
  /// `tpu_worker_exit_release_timeout_ms` expires). Takes ownership of `pidfd`
  /// if >= 0. Releases immediately if deferral is disabled (`timeout_ms <= 0`),
  /// on non-Linux, if `pid <= 0`, or if the process has already exited.
  void DeferReleaseUntilProcessExit(pid_t pid,
                                    int pidfd,
                                    const WorkerID &worker_id,
                                    const BundleID &worker_bundle_id,
                                    std::shared_ptr<TaskResourceInstances> tpu_instances);

  /// Synchronously release any pending PG-scoped deferred TPU resources
  /// belonging to `bundle_id` (including wildcard `{pg_id, -1}` entries whose
  /// allocated TPU slots overlap `original_resources`) back to
  /// LocalResourceManager so ReturnBundle() can reclaim and delete the bundle
  /// keys. The caller must follow up with either DeferUntilAllExited() on
  /// success or RollbackFlushedBundleReleases() if ReturnBundle() fails.
  FlushedBundleReleases FlushBundleScopedReleases(
      const BundleID &bundle_id, const TaskResourceInstances *original_resources);

  /// Restore previously flushed PG-scoped deferred entries if
  /// ReturnBundle()'s AllocateLocalTaskResources failed and must be retried.
  void RollbackFlushedBundleReleases(FlushedBundleReleases flushed);

  /// Hold `node_tpu_instances` until every watcher in `flushed` completes (or
  /// times out), then release them to LocalResourceManager and invoke
  /// `on_resources_released_`.
  void DeferUntilAllExited(const BundleID &bundle_id,
                           FlushedBundleReleases flushed,
                           std::shared_ptr<TaskResourceInstances> node_tpu_instances);

  /// Cancel all pending watchers (called on NodeManager::Stop / destruction).
  void CancelAll();

  /// Returns true if any bundle-scoped deferred TPU releases are still pending
  /// for placement group `pg_id`. Used by ReturnBundle() to avoid deleting the
  /// shared wildcard `TPU_group_<pg_id>` resource while another bundle in the
  /// same placement group still has a pending deferred TPU worker.
  bool HasPendingBundleScopedReleasesForPg(const PlacementGroupID &pg_id) const;

  /// Total number of active pending worker and bundle deferred releases.
  size_t NumPendingReleases() const {
    return pending_releases_.size() + pending_bundle_releases_.size();
  }

 private:
  struct PendingRelease {
    uint64_t id = 0;
    WorkerID worker_id;
    BundleID bundle_id = std::make_pair(PlacementGroupID::Nil(), -1);
    std::shared_ptr<TaskResourceInstances> resources;
    std::shared_ptr<ProcessExitWatcher> watcher;
    bool released = false;
  };

  struct PendingBundleRelease {
    uint64_t id = 0;
    BundleID bundle_id = std::make_pair(PlacementGroupID::Nil(), -1);
    std::shared_ptr<TaskResourceInstances> resources;
    std::vector<std::shared_ptr<ProcessExitWatcher>> watchers;
    size_t remaining = 0;
    bool released = false;
  };

  static BundleID ResolveBundleId(const TaskResourceInstances &deferred_tpu,
                                  const BundleID &worker_bundle_id);

  static bool WildcardEntryOverlapsBundle(
      const TaskResourceInstances &entry_resources,
      const TaskResourceInstances *original_resources);

  ProcessExitWatcher::CompletionCallback MakePendingReleaseCallback(uint64_t release_id,
                                                                    pid_t pid,
                                                                    WorkerID worker_id,
                                                                    int64_t timeout_ms);

  void ReleaseImmediately(const std::shared_ptr<TaskResourceInstances> &resources);

  instrumented_io_context &io_service_;
  ClusterResourceScheduler &cluster_resource_scheduler_;
  std::function<void()> on_resources_released_;
  ProcessExitWatcher::PidfdOpener pidfd_opener_;
  ProcessExitWatcher::ProcessAliveChecker is_process_alive_;
  std::chrono::milliseconds poll_interval_;

  uint64_t next_release_id_ = 1;
  absl::flat_hash_map<uint64_t, std::shared_ptr<PendingRelease>> pending_releases_;
  absl::flat_hash_map<BundleID, absl::flat_hash_set<uint64_t>, pair_hash>
      pending_by_bundle_;
  absl::flat_hash_map<uint64_t, std::shared_ptr<PendingBundleRelease>>
      pending_bundle_releases_;
  // Token invalidated in CancelAll() and destructor so late callbacks no-op.
  std::shared_ptr<int> alive_token_ = std::make_shared<int>(0);
};

}  // namespace ray::raylet
