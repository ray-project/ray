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

#include <functional>
#include <memory>
#include <string>

#include "absl/time/time.h"
#include "nlohmann/json.hpp"
#include "ray/common/status_or.h"
#include "ray/gcs/leader_election/leader_election_client_interface.h"

namespace ray {
namespace gcs {

/// Represents a type-safe, parsed view of the Kubernetes Lease object retrieved from the
/// API Server.
struct LeaseMetadata {
  // True if the Lease object exists in the specified namespace in Kubernetes.
  bool exists = false;
  // The identity (pod hostname) of the GCS instance currently holding the lease.
  std::string holder_id;
  // The lease lock TTL duration in seconds, default to 15 seconds.
  int duration_seconds = 15;
  // The timestamp of the last successful lease renewal. Defaults to
  // absl::InfiniteFuture() so that a missing/unparseable renewTime is treated as
  // "not yet expired" (fail-safe: never fast-preempt a possibly-live leader via the
  // absolute-expiration path; fall back to the local observed countdown instead).
  absl::Time renew_time = absl::InfiniteFuture();
  // The Optimistic Concurrency Control (OCC) version token required by K8s for safe
  // updates.
  std::string resource_version;
  // The epoch of the lease (spec.leaseTransitions), 0 if the Lease does not carry
  // it: the Unix time in seconds at which the Lease was created, plus one for every
  // change of holder since. The API server only stores this number; whoever takes the
  // lease over increments it, in the same resourceVersion-guarded write.
  int64_t lease_transitions = 0;
  // The raw JSON body record of the Lease object returned from the API Server.
  nlohmann::json lease_record;
};

/// Concrete implementation of the LeaderLeaseClientInterface using Kubernetes Leases.
class K8sLeaseClient : public LeaderLeaseClientInterface {
 public:
  K8sLeaseClient(
      std::string lease_namespace,
      std::string lease_key,
      std::function<Status(const std::string &, nlohmann::json &)> get_api,
      std::function<Status(const std::string &, const nlohmann::json &, nlohmann::json &)>
          post_api,
      std::function<Status(const std::string &, const nlohmann::json &, nlohmann::json &)>
          put_api);

  /// Attempt to acquire leadership by taking ownership of the Kubernetes Lease.
  /// It first gets the current Lease state. If it does not exist, it attempts to create
  /// it. If it exists but has no holder or is expired, it updates the lease record.
  /// Taking the lease from another holder, or after a release, increments
  /// spec.leaseTransitions in the same write; a new Lease starts at the current Unix
  /// time in seconds, so that a Lease created again after a deletion outranks the
  /// epoch of the deleted one.
  /// \param[out] lease_transitions The epoch of the lease, which is its
  /// spec.leaseTransitions as written by this call. Set only if holder_id holds the
  /// lease after the call.
  /// \return Status::OK() if the API call succeeded (check current_leader == holder_id
  /// for ownership).
  Status TryAcquire(const std::string &holder_id,
                    int ttl_seconds,
                    std::string &current_leader,
                    int64_t &lease_transitions) override;

  /// Attempt to renew leadership of an already acquired lease.
  /// This optimizes renewal by using a cached resourceVersion to run a Direct-PUT
  /// fast-path. If the direct PUT fails due to network error, timeout, or version
  /// conflict, it invalidates the cached version and falls back to a GET followed by
  /// a PUT, which it only sends if holder_id still holds the lease. It never creates
  /// the Lease, takes it from another holder, or picks it up after a release: then
  /// it returns OK with the current holder (empty if there is none) in
  /// current_leader. A renewal leaves spec.leaseTransitions as it is.
  /// \param[out] lease_transitions The epoch of the lease, which is its
  /// spec.leaseTransitions, unchanged by the renewal. Set only if holder_id holds the
  /// lease after the call.
  /// \return Status::OK() if the API call succeeded (check current_leader == holder_id
  /// for whether the lease was renewed).
  Status Renew(const std::string &holder_id,
               int ttl_seconds,
               std::string &current_leader,
               int64_t &lease_transitions) override;

  /// Voluntarily release the lease by clearing holderIdentity and setting renewTime to
  /// epoch. Called during graceful GCS shutdown to allow standby promotion in sub-2
  /// seconds.
  void Release(const std::string &holder_id) override;

 private:
  StatusOr<LeaseMetadata> GetLeaseMetadata();

  /// \param[out] lease_transitions spec.leaseTransitions of the created Lease.
  Status CreateLease(const std::string &holder_id,
                     int ttl_seconds,
                     absl::Time now,
                     int64_t &lease_transitions);

  /// Refuses to write if `metadata` has no resourceVersion.
  /// \param[out] lease_transitions spec.leaseTransitions as written: one more than
  /// in `metadata` if the holder changes, unchanged otherwise.
  Status UpdateLease(const LeaseMetadata &metadata,
                     const std::string &holder_id,
                     int ttl_seconds,
                     absl::Time now,
                     int64_t &lease_transitions);

  /// The slow path of Renew(): GET the Lease, then PUT a renewal only if holder_id
  /// still holds it. Parameters and return value are those of Renew().
  Status ReadAndRenew(const std::string &holder_id,
                      int ttl_seconds,
                      std::string &current_leader,
                      int64_t &lease_transitions);

  bool CanAcquireLease(const LeaseMetadata &metadata,
                       const std::string &holder_id,
                       absl::Time now);

  std::string lease_namespace_;
  std::string lease_key_;
  std::function<Status(const std::string &, nlohmann::json &)> get_api_;
  std::function<Status(const std::string &, const nlohmann::json &, nlohmann::json &)>
      post_api_;
  std::function<Status(const std::string &, const nlohmann::json &, nlohmann::json &)>
      put_api_;
  // The cached full JSON record of the Lease object, used to execute the Direct-PUT
  // fast-path optimization. When holding leadership, the client uses this cached record
  // to perform renewals in exactly one HTTP PUT call (skipping the initial GET query)
  // while preserving all metadata (labels, annotations, owner references).
  // This cache is cleared on any API errors (such as conflicts or timeouts) to force
  // a fallback to the standard GET-then-PUT flow. Renewals keep its
  // spec.leaseTransitions.
  nlohmann::json cached_lease_record_;
  // Track the last observed lease details to implement client-go's local duration
  // tracking.
  std::string last_observed_holder_id_;
  absl::Time last_observed_renew_time_ = absl::UnixEpoch();
  std::chrono::steady_clock::time_point local_observed_time_steady_;
};

}  // namespace gcs
}  // namespace ray
