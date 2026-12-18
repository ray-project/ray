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

#include <cstdint>
#include <string>

#include "ray/common/status.h"

namespace ray {
namespace gcs {

/// Generic, platform-agnostic interface for distributed leader election and lease
/// management.
class LeaderLeaseClientInterface {
 public:
  virtual ~LeaderLeaseClientInterface() = default;

  /// Attempt to acquire the distributed lock/lease.
  /// \param holder_id The identity of the participant attempting to acquire the lease.
  /// \param ttl_seconds The requested lease duration in seconds.
  /// \param[out] current_leader Stored identity of the current lease holder.
  /// \param[out] lease_transitions The epoch of the lease. It goes up every time the
  /// lease changes holder and never goes down. Set only if holder_id holds the lease
  /// after the call.
  /// \return Status::OK() if the API call succeeded (check current_leader == holder_id
  /// for ownership).
  virtual Status TryAcquire(const std::string &holder_id,
                            int ttl_seconds,
                            std::string &current_leader,
                            int64_t &lease_transitions) = 0;

  /// Attempt to renew an existing lease. It only renews: it must not acquire a lease
  /// that holder_id no longer holds.
  /// \param holder_id The identity of the participant attempting to renew the lease.
  /// \param ttl_seconds The requested lease duration in seconds.
  /// \param[out] current_leader Stored identity of the current lease holder.
  /// \param[out] lease_transitions The epoch of the lease, as for TryAcquire(). A
  /// renewal does not change it. Set only if holder_id holds the lease after the call.
  /// \return Status::OK() if the API call succeeded (check current_leader == holder_id
  /// for whether the lease was renewed).
  virtual Status Renew(const std::string &holder_id,
                       int ttl_seconds,
                       std::string &current_leader,
                       int64_t &lease_transitions) = 0;

  /// Release the distributed lock/lease voluntarily.
  virtual void Release(const std::string &holder_id) = 0;
};

}  // namespace gcs
}  // namespace ray
