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

#include "ray/gcs/leader_election/k8s_lease_client.h"

#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "ray/util/logging.h"

namespace ray {
namespace gcs {

namespace {

/// Helper function to parse a raw JSON Lease response into type-safe LeaseMetadata
/// with complete type validation guards to prevent exceptions/crashes.
LeaseMetadata ParseLeaseMetadata(const nlohmann::json &response) {
  LeaseMetadata metadata;
  if (!response.is_object()) {
    return metadata;
  }
  metadata.exists = true;
  metadata.lease_record = response;

  if (response.contains("spec") && response["spec"].is_object()) {
    const auto &spec = response["spec"];
    if (spec.contains("holderIdentity") && spec["holderIdentity"].is_string()) {
      metadata.holder_id = spec["holderIdentity"].get<std::string>();
    }
    if (spec.contains("leaseDurationSeconds") &&
        spec["leaseDurationSeconds"].is_number_integer()) {
      metadata.duration_seconds = spec["leaseDurationSeconds"].get<int>();
    }
    if (spec.contains("renewTime") && spec["renewTime"].is_string()) {
      std::string renew_str = spec["renewTime"].get<std::string>();
      std::string parse_err;
      if (!absl::ParseTime(
              absl::RFC3339_full, renew_str, &metadata.renew_time, &parse_err)) {
        // Leave renew_time at its default (absl::InfiniteFuture()) so an unparseable
        // timestamp is treated as "unknown / not yet expired" rather than triggering
        // an eager preemption via the absolute-expiration path.
        RAY_LOG(ERROR) << "Failed to parse lease renewTime: " << parse_err;
        metadata.renew_time = absl::InfiniteFuture();
      }
    }
    // Negative or non-integer values are left at 0, like a missing field.
    if (spec.contains("leaseTransitions") &&
        spec["leaseTransitions"].is_number_integer() &&
        spec["leaseTransitions"].get<int64_t>() >= 0) {
      metadata.lease_transitions = spec["leaseTransitions"].get<int64_t>();
    }
  }

  if (response.contains("metadata") && response["metadata"].is_object() &&
      response["metadata"].contains("resourceVersion") &&
      response["metadata"]["resourceVersion"].is_string()) {
    metadata.resource_version =
        response["metadata"]["resourceVersion"].get<std::string>();
  }

  return metadata;
}

}  // namespace

K8sLeaseClient::K8sLeaseClient(
    std::string lease_namespace,
    std::string lease_key,
    std::function<Status(const std::string &, nlohmann::json &)> get_api,
    std::function<Status(const std::string &, const nlohmann::json &, nlohmann::json &)>
        post_api,
    std::function<Status(const std::string &, const nlohmann::json &, nlohmann::json &)>
        put_api)
    : lease_namespace_(std::move(lease_namespace)),
      lease_key_(std::move(lease_key)),
      get_api_(std::move(get_api)),
      post_api_(std::move(post_api)),
      put_api_(std::move(put_api)) {}

StatusOr<LeaseMetadata> K8sLeaseClient::GetLeaseMetadata() {
  std::string get_path = "/apis/coordination.k8s.io/v1/namespaces/" + lease_namespace_ +
                         "/leases/" + lease_key_;
  nlohmann::json response;
  Status status = get_api_(get_path, response);
  if (!status.ok()) {
    return status;
  }

  return ParseLeaseMetadata(response);
}

Status K8sLeaseClient::CreateLease(const std::string &holder_id,
                                   int ttl_seconds,
                                   absl::Time now,
                                   int64_t &lease_transitions) {
  std::string now_str =
      absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", now, absl::UTCTimeZone());
  // A new Lease starts at the current Unix time in seconds, not at 1. If the Lease
  // was deleted and is created again, Redis still records the epoch of the last
  // leader. Counting from 1 would leave every new holder fenced until the count had
  // caught up. The time is already past that record, as long as the heads' clocks
  // roughly agree: the old epoch was the time of an earlier creation plus one per
  // change of holder since. The POST fails if the Lease already exists, so two
  // creators cannot both get this epoch. The field is an int32, which holds the time
  // until 2038.
  const int64_t initial_transitions = absl::ToUnixSeconds(now);
  nlohmann::json create_req = {
      {"apiVersion", "coordination.k8s.io/v1"},
      {"kind", "Lease"},
      {"metadata", {{"name", lease_key_}, {"namespace", lease_namespace_}}},
      {"spec",
       {{"holderIdentity", holder_id},
        {"leaseDurationSeconds", ttl_seconds},
        {"renewTime", now_str},
        {"leaseTransitions", initial_transitions}}}};

  std::string post_path =
      "/apis/coordination.k8s.io/v1/namespaces/" + lease_namespace_ + "/leases";
  nlohmann::json create_resp;
  Status status = post_api_(post_path, create_req, create_resp);
  if (status.ok()) {
    cached_lease_record_ = create_resp;
    lease_transitions = initial_transitions;
  }
  return status;
}

Status K8sLeaseClient::UpdateLease(const LeaseMetadata &metadata,
                                   const std::string &holder_id,
                                   int ttl_seconds,
                                   absl::Time now,
                                   int64_t &lease_transitions) {
  std::string now_str =
      absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", now, absl::UTCTimeZone());
  nlohmann::json update_req = metadata.lease_record;
  if (!update_req.is_object()) {
    return Status::Invalid("Lease record is not a valid JSON object.");
  }
  update_req.erase("__api_server_date__");

  // Split-brain guard: every write of the Lease must go through Kubernetes optimistic
  // concurrency control (OCC), whether the lease is taken from a *different* holder,
  // picked up after a voluntary release, or renewed. If we don't have a
  // resourceVersion to condition the PUT on, an unconditional write could overwrite a
  // concurrent acquirer and let two nodes believe they hold the lease, with the same
  // leaseTransitions; an unconditional renewal could write the holder and the
  // leaseTransitions of a lease that has since been taken over back over its
  // successor's. In that case, refuse and let the caller retry after a fresh GET.
  if (metadata.resource_version.empty()) {
    return Status::Invalid(
        "Refusing to write the lease without a resourceVersion (no optimistic "
        "concurrency guard available).");
  }
  const bool is_transition = metadata.holder_id != holder_id;
  // The API server stores leaseTransitions but does not maintain it: the acquirer
  // increments it, and OCC makes sure only one acquirer's increment lands.
  const int64_t next_transitions =
      is_transition ? metadata.lease_transitions + 1 : metadata.lease_transitions;

  update_req["spec"]["holderIdentity"] = holder_id;
  update_req["spec"]["leaseDurationSeconds"] = ttl_seconds;
  update_req["spec"]["renewTime"] = now_str;
  update_req["spec"]["leaseTransitions"] = next_transitions;
  update_req["metadata"]["resourceVersion"] = metadata.resource_version;

  std::string put_path = "/apis/coordination.k8s.io/v1/namespaces/" + lease_namespace_ +
                         "/leases/" + lease_key_;
  nlohmann::json update_resp;
  Status status = put_api_(put_path, update_req, update_resp);
  if (status.ok()) {
    cached_lease_record_ = update_resp;
    lease_transitions = next_transitions;
  }
  return status;
}

bool K8sLeaseClient::CanAcquireLease(const LeaseMetadata &metadata,
                                     const std::string &holder_id,
                                     absl::Time now) {
  // Scenario A: No one currently holds the lease (it was voluntarily released).
  if (metadata.holder_id.empty()) {
    return true;
  }

  // Scenario B: We currently hold the lease (performing a lease renewal).
  if (metadata.holder_id == holder_id) {
    return true;
  }

  // Scenario C: Another candidate holds the lease. We can preempt if either:
  // 1. The lease has expired relative to the leader's written renew_time (zero startup
  // delay for dead leases).
  // 2. Or our local observed time countdown has elapsed (clock-skew rate/drift
  // immunity).
  absl::Time absolute_expiration =
      metadata.renew_time + absl::Seconds(metadata.duration_seconds);
  if (now > absolute_expiration) {
    return true;
  }

  auto now_steady = std::chrono::steady_clock::now();
  auto elapsed = now_steady - local_observed_time_steady_;
  if (elapsed > std::chrono::seconds(metadata.duration_seconds)) {
    return true;
  }

  return false;
}

Status K8sLeaseClient::TryAcquire(const std::string &holder_id,
                                  int ttl_seconds,
                                  std::string &current_leader,
                                  int64_t &lease_transitions) {
  auto metadata_or = GetLeaseMetadata();
  if (metadata_or.status().IsNotFound()) {
    absl::Time now = absl::Now();
    Status create_status = CreateLease(holder_id, ttl_seconds, now, lease_transitions);
    if (create_status.ok()) {
      RAY_LOG(INFO) << "Successfully created Lease and acquired leadership.";
      last_observed_holder_id_ = holder_id;
      last_observed_renew_time_ = now;
      local_observed_time_steady_ = std::chrono::steady_clock::now();
      current_leader = holder_id;
      return Status::OK();
    }
    current_leader = "";
    return create_status;
  }

  if (!metadata_or.ok()) {
    current_leader = "";
    return metadata_or.status();
  }

  const auto &metadata = metadata_or.value();
  current_leader = metadata.holder_id;

  absl::Time now = absl::Now();

  // Update local_observed_time_steady_ ONLY if the holder_id or renew_time has changed.
  if (metadata.holder_id != last_observed_holder_id_ ||
      metadata.renew_time != last_observed_renew_time_) {
    last_observed_holder_id_ = metadata.holder_id;
    last_observed_renew_time_ = metadata.renew_time;
    local_observed_time_steady_ = std::chrono::steady_clock::now();
  }

  if (CanAcquireLease(metadata, holder_id, now)) {
    Status update_status =
        UpdateLease(metadata, holder_id, ttl_seconds, now, lease_transitions);
    if (update_status.ok()) {
      last_observed_holder_id_ = holder_id;
      last_observed_renew_time_ = now;
      local_observed_time_steady_ = std::chrono::steady_clock::now();
      current_leader = holder_id;
      return Status::OK();
    }
    return update_status;
  }

  return Status::OK();
}

Status K8sLeaseClient::Renew(const std::string &holder_id,
                             int ttl_seconds,
                             std::string &current_leader,
                             int64_t &lease_transitions) {
  absl::Time now = absl::Now();
  // The direct PUT is only safe with a resourceVersion to condition it on; a cached
  // record without one goes through ReadAndRenew() instead.
  const LeaseMetadata cached = ParseLeaseMetadata(cached_lease_record_);
  if (!cached.resource_version.empty()) {
    std::string now_str =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", now, absl::UTCTimeZone());
    nlohmann::json update_req = cached_lease_record_;
    update_req.erase("__api_server_date__");
    update_req["spec"]["holderIdentity"] = holder_id;
    update_req["spec"]["leaseDurationSeconds"] = ttl_seconds;
    update_req["spec"]["renewTime"] = now_str;

    std::string put_path = "/apis/coordination.k8s.io/v1/namespaces/" + lease_namespace_ +
                           "/leases/" + lease_key_;
    nlohmann::json response;
    // A renewal keeps the leaseTransitions of the cached record, which is the Lease
    // as the API server returned it for this holder's last write, and the cached
    // resourceVersion makes the PUT fail if anyone else has written the Lease since.
    Status update_status = put_api_(put_path, update_req, response);
    if (update_status.ok()) {
      cached_lease_record_ = response;
      lease_transitions = cached.lease_transitions;
      last_observed_holder_id_ = holder_id;
      last_observed_renew_time_ = now;
      local_observed_time_steady_ = std::chrono::steady_clock::now();
      current_leader = holder_id;
      return Status::OK();
    }
    // If direct PUT fails (due to resourceVersion mismatch/conflict, network error,
    // or request timeout), fall back to ReadAndRenew() below (which performs a GET to
    // refresh the resource version).
    RAY_LOG(WARNING) << "Failed to renew lease directly with cached resourceVersion: "
                     << update_status.ToString();
  }
  cached_lease_record_ = nlohmann::json();
  return ReadAndRenew(holder_id, ttl_seconds, current_leader, lease_transitions);
}

Status K8sLeaseClient::ReadAndRenew(const std::string &holder_id,
                                    int ttl_seconds,
                                    std::string &current_leader,
                                    int64_t &lease_transitions) {
  // Read the Lease, then renew it only if we still hold it.
  //
  // This must not call TryAcquire(), which would also create a missing Lease or take
  // one that was released or has expired. If the Lease is gone or has another holder,
  // we have lost leadership. Taking the lease back here would be wrong: the GCS is
  // about to step down anyway, and it would exit holding a lease that a standby
  // could otherwise take.
  auto metadata_or = GetLeaseMetadata();
  if (metadata_or.status().IsNotFound()) {
    RAY_LOG(WARNING) << "The lease no longer exists. Not renewing.";
    current_leader = "";
    return Status::OK();
  }
  if (!metadata_or.ok()) {
    current_leader = "";
    return metadata_or.status();
  }
  const auto &metadata = metadata_or.value();
  current_leader = metadata.holder_id;
  if (metadata.holder_id != holder_id) {
    // Someone else holds the lease, or nobody does. Report it and write nothing.
    return Status::OK();
  }
  // Take the time here, after the GET, and not before the direct PUT that Renew()
  // may have tried first. Those requests may have been slow (for example, a request
  // timeout). An old renewTime would make the lease look closer to expiry than it
  // is, and a standby could take it from this leader too early.
  absl::Time now = absl::Now();
  Status update_status =
      UpdateLease(metadata, holder_id, ttl_seconds, now, lease_transitions);
  if (update_status.ok()) {
    last_observed_holder_id_ = holder_id;
    last_observed_renew_time_ = now;
    local_observed_time_steady_ = std::chrono::steady_clock::now();
  }
  return update_status;
}

void K8sLeaseClient::Release(const std::string &holder_id) {
  std::string get_path = "/apis/coordination.k8s.io/v1/namespaces/" + lease_namespace_ +
                         "/leases/" + lease_key_;
  nlohmann::json response;
  if (!get_api_(get_path, response).ok()) {
    return;
  }

  LeaseMetadata metadata = ParseLeaseMetadata(response);

  if (metadata.holder_id == holder_id) {
    nlohmann::json update_req = response;
    update_req.erase("__api_server_date__");
    update_req["spec"]["holderIdentity"] = "";
    update_req["spec"]["renewTime"] = "1970-01-01T00:00:00.000000Z";

    if (!metadata.resource_version.empty()) {
      update_req["metadata"]["resourceVersion"] = metadata.resource_version;
    }

    nlohmann::json update_resp;
    Status status = put_api_(get_path, update_req, update_resp);
    if (!status.ok()) {
      RAY_LOG(WARNING) << "Failed to release lease gracefully: " << status.ToString();
    }
  }

  cached_lease_record_ = nlohmann::json();
  last_observed_holder_id_ = "";
  last_observed_renew_time_ = absl::UnixEpoch();
  local_observed_time_steady_ = std::chrono::steady_clock::time_point();
}

}  // namespace gcs
}  // namespace ray
