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

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "ray/common/status.h"
#include "ray/gcs/leader_election/leader_election_client_interface.h"

namespace ray {
namespace gcs {

struct LeaderElectionConfig {
  // The platform-agnostic lease client.
  std::shared_ptr<LeaderLeaseClientInterface> lease_client;

  // Identity of the candidate (e.g., GCS hostname).
  std::string holder_id;

  // Lease duration in seconds.
  int lease_duration_seconds = 15;

  // Renew deadline in seconds (must be smaller than lease_duration_seconds).
  int renew_deadline_seconds = 10;

  // Interval between retry attempts in seconds.
  int retry_period_seconds = 2;

  // Callbacks
  // NOTE: Callbacks are invoked from background threads (election or watchdog threads).
  // Callbacks MUST NOT synchronously destroy the LeaderElector instance (e.g. by deleting
  // it or resetting its owning unique_ptr directly in the callback), as that would cause
  // a deadlock or use-after-free during thread joining/detaching inside Stop() or the
  // destructor. Any destruction or cleanup of the LeaderElector must be dispatched
  // asynchronously to another thread.
  // on_started_leading gets the epoch of the lease this candidate acquired (see
  // LeaderLeaseClientInterface::TryAcquire): larger than that of every earlier leader.
  std::function<void(int64_t)> on_started_leading;
  std::function<void()> on_stopped_leading;
  std::function<void(const std::string &)> on_new_leader;
};

class LeaderElector {
 public:
  explicit LeaderElector(LeaderElectionConfig config);
  ~LeaderElector();

  // Start the continuous leader election background loop. Non-blocking.
  void Run();

  // Stop the leader election loop and release lease gracefully if held.
  void Stop();

  // The identity this candidate competes for the lease with.
  const std::string &HolderId() const { return config_.holder_id; }

  // Check if the elector currently holds the lease.
  bool IsLeader() const {
    std::scoped_lock lock(mutex_);
    return is_leading_;
  }

 private:
  // The background loop execution function.
  void Loop();

  // Inner loop to acquire the lease.
  void Acquire();

  // Inner loop to continuously renew the lease when we are the leader.
  void Renew();

  // Helper to execute either TryAcquire or Renew based on role. On success,
  // lease_transitions is the epoch of the lease as the operation left it.
  // current_leader is the holder the operation reported, empty if there is none or
  // the operation failed.
  Status TryAcquireOrRenew(
      std::function<Status(const std::string &, int, std::string &, int64_t &)> lease_op,
      const std::string &op_name,
      bool &success,
      int64_t &lease_transitions,
      std::string &current_leader);

  // Watchdog loop to verify leader lease renewal deadline asynchronously.
  void WatchdogLoop();

  LeaderElectionConfig config_;
  // Flashed to true by GCS main thread to request background loops to exit gracefully.
  bool is_stopped_{false};
  // Tracks whether this candidate currently holds the leader election lease successfully.
  bool is_leading_{false};
  std::unique_ptr<std::thread> election_thread_;
  std::unique_ptr<std::thread> watchdog_thread_;
  std::condition_variable watchdog_cv_;
  std::condition_variable election_cv_;
  mutable std::mutex mutex_;
  int64_t last_successful_renew_steady_ns_{0};
  std::string last_observed_leader_;
  // The epoch of the lease this candidate is leading with, as passed to
  // on_started_leading. Only used on the election thread.
  int64_t leading_epoch_{0};
};

}  // namespace gcs
}  // namespace ray
