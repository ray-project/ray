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

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <memory>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <signal.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

#include "ray/common/ray_config.h"
#include "ray/common/scheduling/placement_group_util.h"
#include "ray/util/logging.h"

namespace ray::raylet {

namespace {

int DefaultPidfdOpen(pid_t pid) {
#if defined(__linux__) && defined(SYS_pidfd_open)
  return static_cast<int>(syscall(SYS_pidfd_open, pid, 0));
#else
  errno = ENOSYS;
  return -1;
#endif
}

bool DefaultIsProcessAlive(pid_t pid) {
#if defined(__linux__)
  return !(kill(pid, 0) == -1 && errno == ESRCH);
#else
  return false;
#endif
}

void CloseFdIfValid(int fd) {
#if !defined(_WIN32)
  if (fd >= 0) {
    close(fd);
  }
#else
  (void)fd;
#endif
}

}  // namespace

ProcessExitWatcher::ProcessExitWatcher(instrumented_io_context &io_service,
                                       pid_t pid,
                                       WorkerID worker_id,
                                       int64_t timeout_ms,
                                       std::chrono::milliseconds poll_interval,
                                       ProcessAliveChecker is_process_alive)
    : io_service_(io_service),
      pid_(pid),
      worker_id_(std::move(worker_id)),
      timeout_ms_(timeout_ms),
      poll_interval_(poll_interval),
      is_process_alive_(std::move(is_process_alive)),
      timer_(io_service_) {}

ProcessExitWatcher::~ProcessExitWatcher() { CancelHandles(); }

bool ProcessExitWatcher::Start(int pidfd,
                               const PidfdOpener &pidfd_opener,
                               CompletionCallback on_complete) {
  callbacks_.clear();
  if (on_complete) {
    callbacks_.push_back(std::move(on_complete));
  }
  deadline_ = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms_);

#if defined(__linux__)
  int fd = pidfd;
  if (fd < 0) {
    fd = pidfd_opener(pid_);
    if (fd < 0) {
      const int err = errno;
      if (err == ESRCH) {
        // Process already exited.
        completed_ = true;
        callbacks_.clear();
        return false;
      }
      if (err == ENOSYS || err == EPERM) {
        if (!is_process_alive_(pid_)) {
          completed_ = true;
          callbacks_.clear();
          return false;
        }
        StartPollingWait();
        return true;
      }
      RAY_LOG(WARNING).WithField(worker_id_)
          << "pidfd_open(" << pid_ << ") failed with errno=" << err << " ("
          << strerror(err) << "); releasing TPU resources immediately.";
      completed_ = true;
      callbacks_.clear();
      return false;
    }
  }
  return StartPidfdWait(fd);
#else
  CloseFdIfValid(pidfd);
  (void)pidfd_opener;
  completed_ = true;
  callbacks_.clear();
  return false;
#endif
}

void ProcessExitWatcher::ClearCallbacks() { callbacks_.clear(); }

void ProcessExitWatcher::AddCallback(CompletionCallback on_complete) {
  if (on_complete) {
    callbacks_.push_back(std::move(on_complete));
  }
}

void ProcessExitWatcher::Cancel() {
  completed_ = true;
  callbacks_.clear();
  CancelHandles();
}

void ProcessExitWatcher::CancelHandles() {
  boost::system::error_code ec;
  timer_.cancel(ec);
#if defined(__linux__)
  if (pidfd_desc_.has_value()) {
    pidfd_desc_->cancel(ec);
    pidfd_desc_->close(ec);
    pidfd_desc_.reset();
  }
#endif
}

#if defined(__linux__)
bool ProcessExitWatcher::StartPidfdWait(int pidfd) {
  pidfd_desc_.emplace(io_service_);
  boost::system::error_code assign_ec;
  pidfd_desc_->assign(pidfd, assign_ec);
  if (assign_ec) {
    pidfd_desc_.reset();
    CloseFdIfValid(pidfd);
    RAY_LOG(WARNING).WithField(worker_id_) << "Failed to register pidfd for pid=" << pid_
                                           << " with io_service: " << assign_ec.message()
                                           << "; falling back to process polling.";
    if (!is_process_alive_(pid_)) {
      completed_ = true;
      callbacks_.clear();
      return false;
    }
    StartPollingWait();
    return true;
  }

  std::weak_ptr<ProcessExitWatcher> weak_self = shared_from_this();

  pidfd_desc_->async_wait(boost::asio::posix::stream_descriptor::wait_read,
                          [weak_self](const boost::system::error_code &ec) {
                            auto self = weak_self.lock();
                            if (!self || self->completed_) {
                              return;
                            }
                            if (ec == boost::asio::error::operation_aborted) {
                              return;
                            }
                            if (ec) {
                              RAY_LOG(WARNING).WithField(self->worker_id_)
                                  << "pidfd async_wait failed for pid=" << self->pid_
                                  << ": " << ec.message()
                                  << "; releasing deferred TPU resources.";
                            }
                            self->Complete(/*timed_out=*/false);
                          });

  timer_.expires_at(deadline_);
  timer_.async_wait([weak_self](const boost::system::error_code &ec) {
    auto self = weak_self.lock();
    if (!self || self->completed_) {
      return;
    }
    if (ec == boost::asio::error::operation_aborted) {
      return;
    }
    self->Complete(/*timed_out=*/true);
  });
  return true;
}
#endif

void ProcessExitWatcher::StartPollingWait() {
  // Never complete synchronously inside Start(); always defer via timer_.
  SchedulePoll(/*allow_immediate_complete=*/false);
}

void ProcessExitWatcher::SchedulePoll(bool allow_immediate_complete) {
  if (completed_) {
    return;
  }
  const auto now = std::chrono::steady_clock::now();
  if (now >= deadline_) {
    if (allow_immediate_complete) {
      Complete(/*timed_out=*/true);
      return;
    }
    // Schedule an immediate async timer tick so Start() returns cleanly before
    // any completion callback runs.
    std::weak_ptr<ProcessExitWatcher> weak_self = shared_from_this();
    timer_.expires_after(std::chrono::milliseconds(0));
    timer_.async_wait([weak_self](const boost::system::error_code &ec) {
      auto self = weak_self.lock();
      if (!self || self->completed_ || ec == boost::asio::error::operation_aborted) {
        return;
      }
      self->Complete(/*timed_out=*/self->is_process_alive_(self->pid_));
    });
    return;
  }
  const auto remaining =
      std::chrono::duration_cast<std::chrono::milliseconds>(deadline_ - now);
  const auto wait_duration =
      std::min(poll_interval_, std::max(std::chrono::milliseconds(1), remaining));
  std::weak_ptr<ProcessExitWatcher> weak_self = shared_from_this();
  timer_.expires_after(wait_duration);
  timer_.async_wait([weak_self](const boost::system::error_code &ec) {
    auto self = weak_self.lock();
    if (!self || self->completed_) {
      return;
    }
    if (ec == boost::asio::error::operation_aborted) {
      return;
    }
    if (!self->is_process_alive_(self->pid_)) {
      self->Complete(/*timed_out=*/false);
      return;
    }
    self->SchedulePoll(/*allow_immediate_complete=*/true);
  });
}

void ProcessExitWatcher::Complete(bool timed_out) {
  if (completed_) {
    return;
  }
  completed_ = true;
  CancelHandles();
  auto callbacks = std::move(callbacks_);
  callbacks_.clear();
  for (auto &cb : callbacks) {
    if (cb) {
      cb(timed_out);
    }
  }
}

DeferredResourceReleaser::DeferredResourceReleaser(
    instrumented_io_context &io_service,
    ClusterResourceScheduler &cluster_resource_scheduler,
    std::function<void()> on_resources_released,
    ProcessExitWatcher::PidfdOpener pidfd_opener,
    ProcessExitWatcher::ProcessAliveChecker is_process_alive,
    std::chrono::milliseconds poll_interval)
    : io_service_(io_service),
      cluster_resource_scheduler_(cluster_resource_scheduler),
      on_resources_released_(std::move(on_resources_released)),
      pidfd_opener_(pidfd_opener ? std::move(pidfd_opener) : DefaultPidfdOpen),
      is_process_alive_(is_process_alive ? std::move(is_process_alive)
                                         : DefaultIsProcessAlive),
      poll_interval_(poll_interval) {}

DeferredResourceReleaser::~DeferredResourceReleaser() {
  CancelAll();
  alive_token_.reset();
}

std::shared_ptr<TaskResourceInstances>
DeferredResourceReleaser::ExtractDeferredTPUResources(
    TaskResourceInstances &allocated_instances) {
  std::vector<ResourceID> tpu_resource_ids;
  for (const auto &resource_id : allocated_instances.ResourceIds()) {
    if (IsTPUOrPlacementGroupTPUResource(resource_id)) {
      tpu_resource_ids.push_back(resource_id);
    }
  }
  if (tpu_resource_ids.empty()) {
    return nullptr;
  }
  auto deferred = std::make_shared<TaskResourceInstances>();
  for (const auto &resource_id : tpu_resource_ids) {
    deferred->Set(resource_id, allocated_instances.Get(resource_id));
    allocated_instances.Remove(resource_id);
  }
  return deferred;
}

BundleID DeferredResourceReleaser::ResolveBundleId(
    const TaskResourceInstances &deferred_tpu, const BundleID &worker_bundle_id) {
  // Prefer concrete indexed PG resources (TPU_group_<idx>_<pg_id>).
  std::optional<PlacementGroupID> wildcard_pg_id;
  for (const auto &resource_id : deferred_tpu.ResourceIds()) {
    auto indexed = ParsePgFormattedResource(resource_id.Binary(),
                                            /*for_wildcard_resource=*/false,
                                            /*for_indexed_resource=*/true);
    if (indexed.has_value() && indexed->bundle_index >= 0) {
      return std::make_pair(PlacementGroupID::FromHex(indexed->group_id),
                            indexed->bundle_index);
    }
    if (!wildcard_pg_id.has_value()) {
      auto wildcard = ParsePgFormattedResource(resource_id.Binary(),
                                               /*for_wildcard_resource=*/true,
                                               /*for_indexed_resource=*/false);
      if (wildcard.has_value()) {
        wildcard_pg_id = PlacementGroupID::FromHex(wildcard->group_id);
      }
    }
  }
  if (wildcard_pg_id.has_value()) {
    if (worker_bundle_id.first == *wildcard_pg_id && worker_bundle_id.second >= 0) {
      return worker_bundle_id;
    }
    return std::make_pair(*wildcard_pg_id, -1);
  }
  if (!worker_bundle_id.first.IsNil()) {
    return worker_bundle_id;
  }
  return std::make_pair(PlacementGroupID::Nil(), -1);
}

bool DeferredResourceReleaser::WildcardEntryOverlapsBundle(
    const TaskResourceInstances &entry_resources,
    const TaskResourceInstances *original_resources) {
  const ResourceID tpu_id(kTPU_ResourceLabel);
  if (original_resources == nullptr || !original_resources->Has(tpu_id)) {
    return true;
  }
  const auto &orig_slots = original_resources->Get(tpu_id);
  for (const auto &rid : entry_resources.ResourceIds()) {
    const auto &entry_slots = entry_resources.Get(rid);
    const size_t n = std::min(orig_slots.size(), entry_slots.size());
    for (size_t i = 0; i < n; ++i) {
      if (entry_slots[i] > FixedPoint(0) && orig_slots[i] > FixedPoint(0)) {
        return true;
      }
    }
  }
  return false;
}

ProcessExitWatcher::CompletionCallback
DeferredResourceReleaser::MakePendingReleaseCallback(uint64_t release_id,
                                                     pid_t pid,
                                                     WorkerID worker_id,
                                                     int64_t timeout_ms) {
  std::weak_ptr<int> weak_alive = alive_token_;
  return [this, weak_alive, release_id, pid, worker_id, timeout_ms](bool timed_out) {
    if (weak_alive.expired()) {
      return;
    }
    auto it = pending_releases_.find(release_id);
    if (it == pending_releases_.end()) {
      return;
    }
    auto pending = std::move(it->second);
    pending_releases_.erase(it);
    if (!pending->bundle_id.first.IsNil()) {
      auto b_it = pending_by_bundle_.find(pending->bundle_id);
      if (b_it != pending_by_bundle_.end()) {
        b_it->second.erase(release_id);
        if (b_it->second.empty()) {
          pending_by_bundle_.erase(b_it);
        }
      }
    }
    if (pending->released) {
      return;
    }
    pending->released = true;
    if (timed_out) {
      RAY_LOG(WARNING).WithField(worker_id)
          << "Timed out after " << timeout_ms
          << "ms waiting for exiting TPU worker pid=" << pid
          << " to terminate; releasing TPU resources anyway: "
          << pending->resources->DebugString();
    } else {
      RAY_LOG(DEBUG).WithField(worker_id)
          << "Exiting TPU worker pid=" << pid
          << " terminated; releasing deferred TPU resources: "
          << pending->resources->DebugString();
    }
    ReleaseImmediately(pending->resources);
    if (on_resources_released_) {
      on_resources_released_();
    }
  };
}

void DeferredResourceReleaser::ReleaseImmediately(
    const std::shared_ptr<TaskResourceInstances> &resources) {
  if (resources == nullptr || resources->IsEmpty()) {
    return;
  }
  cluster_resource_scheduler_.GetLocalResourceManager().ReleaseWorkerResources(resources);
}

void DeferredResourceReleaser::DeferReleaseUntilProcessExit(
    pid_t pid,
    int pidfd,
    const WorkerID &worker_id,
    const BundleID &worker_bundle_id,
    std::shared_ptr<TaskResourceInstances> tpu_instances) {
  if (tpu_instances == nullptr || tpu_instances->IsEmpty()) {
    CloseFdIfValid(pidfd);
    return;
  }

  const int64_t timeout_ms = RayConfig::instance().tpu_worker_exit_release_timeout_ms();
  if (timeout_ms <= 0 || pid <= 0) {
    CloseFdIfValid(pidfd);
    ReleaseImmediately(tpu_instances);
    return;
  }

  auto watcher = std::make_shared<ProcessExitWatcher>(
      io_service_, pid, worker_id, timeout_ms, poll_interval_, is_process_alive_);

  const uint64_t release_id = next_release_id_++;
  const BundleID resolved_bundle_id = ResolveBundleId(*tpu_instances, worker_bundle_id);
  auto entry = std::make_shared<PendingRelease>();
  entry->id = release_id;
  entry->worker_id = worker_id;
  entry->bundle_id = resolved_bundle_id;
  entry->resources = tpu_instances;
  entry->watcher = watcher;

  // Insert before Start() so any callback fired is guaranteed to observe the entry.
  pending_releases_.emplace(release_id, entry);
  if (!resolved_bundle_id.first.IsNil()) {
    pending_by_bundle_[resolved_bundle_id].insert(release_id);
  }

  const bool started =
      watcher->Start(pidfd,
                     pidfd_opener_,
                     MakePendingReleaseCallback(release_id, pid, worker_id, timeout_ms));

  if (!started) {
    pending_releases_.erase(release_id);
    if (!resolved_bundle_id.first.IsNil()) {
      auto b_it = pending_by_bundle_.find(resolved_bundle_id);
      if (b_it != pending_by_bundle_.end()) {
        b_it->second.erase(release_id);
        if (b_it->second.empty()) {
          pending_by_bundle_.erase(b_it);
        }
      }
    }
    ReleaseImmediately(tpu_instances);
  }
}

DeferredResourceReleaser::FlushedBundleReleases
DeferredResourceReleaser::FlushBundleScopedReleases(
    const BundleID &bundle_id, const TaskResourceInstances *original_resources) {
  FlushedBundleReleases flushed;

  auto flush_bucket = [&](const BundleID &bucket_id, bool check_overlap) {
    auto b_it = pending_by_bundle_.find(bucket_id);
    if (b_it == pending_by_bundle_.end()) {
      return;
    }
    std::vector<uint64_t> matched_ids;
    for (uint64_t release_id : b_it->second) {
      auto it = pending_releases_.find(release_id);
      if (it == pending_releases_.end() || it->second->released) {
        matched_ids.push_back(release_id);
        continue;
      }
      if (!check_overlap ||
          WildcardEntryOverlapsBundle(*it->second->resources, original_resources)) {
        matched_ids.push_back(release_id);
      }
    }
    for (uint64_t release_id : matched_ids) {
      b_it->second.erase(release_id);
      auto it = pending_releases_.find(release_id);
      if (it == pending_releases_.end()) {
        continue;
      }
      auto pending = std::move(it->second);
      pending_releases_.erase(it);
      if (pending->released) {
        continue;
      }
      pending->released = true;
      // Synchronously return the PG-scoped TPU_group_* resources so
      // PlacementGroupResourceManager::ReturnBundle() can reclaim and delete
      // the bundle keys without failing AllocateLocalTaskResources.
      ReleaseImmediately(pending->resources);
      if (pending->watcher != nullptr && !pending->watcher->IsCompleted()) {
        pending->watcher->ClearCallbacks();
        flushed.entries.push_back(FlushedEntry{pending->id,
                                               pending->worker_id,
                                               pending->bundle_id,
                                               std::move(pending->resources),
                                               std::move(pending->watcher)});
      }
    }
    if (b_it->second.empty()) {
      pending_by_bundle_.erase(b_it);
    }
  };

  // Match exact bundle index first, then wildcard ({pg_id, -1}) entries that
  // overlap this bundle's TPU slots.
  flush_bucket(bundle_id, /*check_overlap=*/false);
  if (!bundle_id.first.IsNil() && bundle_id.second >= 0) {
    flush_bucket(std::make_pair(bundle_id.first, -1), /*check_overlap=*/true);
  }

  return flushed;
}

void DeferredResourceReleaser::RollbackFlushedBundleReleases(
    FlushedBundleReleases flushed) {
  auto &local_rm = cluster_resource_scheduler_.GetLocalResourceManager();
  for (auto &entry : flushed.entries) {
    if (entry.watcher == nullptr || entry.watcher->IsCompleted() ||
        entry.resources == nullptr || entry.resources->IsEmpty()) {
      continue;
    }
    // Re-subtract the exact PG-scoped TPU instances we just flushed so the
    // bundle's TPU slots remain held until ReturnBundle() retries or the worker
    // exits.
    for (const auto &rid : entry.resources->ResourceIds()) {
      local_rm.SubtractResourceInstances(
          rid, entry.resources->GetDouble(rid), /*allow_going_negative=*/false);
    }
    auto pending = std::make_shared<PendingRelease>();
    pending->id = entry.id;
    pending->worker_id = entry.worker_id;
    pending->bundle_id = entry.bundle_id;
    pending->resources = std::move(entry.resources);
    pending->watcher = std::move(entry.watcher);
    pending->watcher->AddCallback(
        MakePendingReleaseCallback(pending->id,
                                   pending->watcher->Pid(),
                                   pending->worker_id,
                                   pending->watcher->TimeoutMs()));
    pending_releases_.emplace(pending->id, pending);
    if (!pending->bundle_id.first.IsNil()) {
      pending_by_bundle_[pending->bundle_id].insert(pending->id);
    }
  }
}

void DeferredResourceReleaser::DeferUntilAllExited(
    const BundleID &bundle_id,
    FlushedBundleReleases flushed,
    std::shared_ptr<TaskResourceInstances> node_tpu_instances) {
  if (node_tpu_instances == nullptr || node_tpu_instances->IsEmpty()) {
    for (auto &entry : flushed.entries) {
      if (entry.watcher != nullptr) {
        entry.watcher->Cancel();
      }
    }
    return;
  }

  std::vector<std::shared_ptr<ProcessExitWatcher>> active_watchers;
  active_watchers.reserve(flushed.entries.size());
  for (auto &entry : flushed.entries) {
    if (entry.watcher != nullptr && !entry.watcher->IsCompleted()) {
      active_watchers.push_back(std::move(entry.watcher));
    }
  }
  if (active_watchers.empty()) {
    ReleaseImmediately(node_tpu_instances);
    return;
  }

  const uint64_t release_id = next_release_id_++;
  auto bundle_entry = std::make_shared<PendingBundleRelease>();
  bundle_entry->id = release_id;
  bundle_entry->bundle_id = bundle_id;
  bundle_entry->resources = std::move(node_tpu_instances);
  bundle_entry->watchers = active_watchers;
  bundle_entry->remaining = active_watchers.size();
  pending_bundle_releases_.emplace(release_id, bundle_entry);

  std::weak_ptr<int> weak_alive = alive_token_;
  for (auto &watcher : active_watchers) {
    const pid_t pid = watcher->Pid();
    const WorkerID worker_id = watcher->WorkerId();
    const int64_t timeout_ms = watcher->TimeoutMs();
    watcher->AddCallback(
        [this, weak_alive, release_id, bundle_id, pid, worker_id, timeout_ms](
            bool timed_out) {
          if (weak_alive.expired()) {
            return;
          }
          auto it = pending_bundle_releases_.find(release_id);
          if (it == pending_bundle_releases_.end()) {
            return;
          }
          auto &pending = it->second;
          if (pending->released) {
            return;
          }
          if (timed_out) {
            RAY_LOG(WARNING).WithField(worker_id)
                << "Timed out after " << timeout_ms
                << "ms waiting for exiting placement group TPU worker pid=" << pid
                << " (pg=" << bundle_id.first << ", bundle=" << bundle_id.second << ").";
          }
          RAY_CHECK_GT(pending->remaining, 0u);
          pending->remaining--;
          if (pending->remaining > 0) {
            return;
          }
          pending->released = true;
          auto resources = std::move(pending->resources);
          pending_bundle_releases_.erase(it);
          RAY_LOG(DEBUG)
              << "All exiting TPU workers for removed placement group bundle (pg="
              << bundle_id.first << ", bundle=" << bundle_id.second
              << ") terminated; releasing node-level TPU resources: "
              << resources->DebugString();
          ReleaseImmediately(resources);
          if (on_resources_released_) {
            on_resources_released_();
          }
        });
  }
}

bool DeferredResourceReleaser::HasPendingBundleScopedReleasesForPg(
    const PlacementGroupID &pg_id) const {
  if (pg_id.IsNil()) {
    return false;
  }
  for (const auto &[bundle_id, release_ids] : pending_by_bundle_) {
    if (bundle_id.first == pg_id && !release_ids.empty()) {
      return true;
    }
  }
  return false;
}

void DeferredResourceReleaser::CancelAll() {
  // Invalidate existing weak_ptr tokens so any handlers already posted to
  // io_service_ become no-ops, then recreate a fresh token in case Stop() is
  // called before destruction.
  alive_token_ = std::make_shared<int>(0);

  auto releases = std::move(pending_releases_);
  pending_releases_.clear();
  pending_by_bundle_.clear();
  for (auto &[_, entry] : releases) {
    entry->released = true;
    if (entry->watcher != nullptr) {
      entry->watcher->Cancel();
    }
  }

  auto bundle_releases = std::move(pending_bundle_releases_);
  pending_bundle_releases_.clear();
  for (auto &[_, entry] : bundle_releases) {
    entry->released = true;
    for (auto &w : entry->watchers) {
      if (w != nullptr) {
        w->Cancel();
      }
    }
  }
}

}  // namespace ray::raylet
