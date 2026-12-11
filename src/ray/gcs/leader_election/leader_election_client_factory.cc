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

#include "ray/gcs/leader_election/leader_election_client_factory.h"

#include <cstdlib>
#include <fstream>
#include <iterator>
#include <mutex>
#include <string_view>

#include "absl/strings/ascii.h"
#include "absl/strings/str_split.h"
#include "ray/gcs/leader_election/k8s_lease_client.h"
#include "ray/rpc/authentication/k8s_constants.h"
#include "ray/rpc/authentication/k8s_util.h"
#include "ray/util/logging.h"

namespace ray {
namespace gcs {

namespace {

/**
 * @brief Checks that a value is a valid Kubernetes namespace name (a DNS-1123 label).
 *
 * Rejects a value that is empty, is longer than 63 characters, has any character other
 * than a lowercase letter, a digit or '-', or starts or ends with '-'.
 *
 * @param value The name to check.
 * @return Whether the name is valid.
 */
bool IsValidLabel(std::string_view value) {
  if (value.empty() || value.size() > 63) {
    return false;
  }
  for (char c : value) {
    if (!absl::ascii_islower(static_cast<unsigned char>(c)) &&
        !absl::ascii_isdigit(static_cast<unsigned char>(c)) && c != '-') {
      return false;
    }
  }
  return value.front() != '-' && value.back() != '-';
}

/**
 * @brief Checks that a value is a valid Kubernetes resource name (a DNS-1123
 *        subdomain): labels joined by '.'.
 *
 * Rejects a value that is empty, is longer than 253 characters, or has a part between
 * dots that IsValidLabel() rejects.
 *
 * @param value The name to check.
 * @return Whether the name is valid.
 */
bool IsValidSubdomain(std::string_view value) {
  if (value.empty() || value.size() > 253) {
    return false;
  }
  for (std::string_view label : absl::StrSplit(value, '.')) {
    if (!IsValidLabel(label)) {
      return false;
    }
  }
  return true;
}

}  // namespace

std::string LeaderLeaseClientFactory::ResolveLeaseNamespace(
    const std::string &configured_namespace) {
  std::string lease_namespace(absl::StripAsciiWhitespace(configured_namespace));
  if (!lease_namespace.empty()) {
    return lease_namespace;
  }
  if (const char *cluster_namespace = std::getenv(rpc::k8s::kRayClusterNamespaceEnvVar);
      cluster_namespace != nullptr) {
    lease_namespace = std::string(absl::StripAsciiWhitespace(cluster_namespace));
    if (!lease_namespace.empty()) {
      return lease_namespace;
    }
  }
  std::ifstream namespace_file("/var/run/secrets/kubernetes.io/serviceaccount/namespace");
  std::string file_contents((std::istreambuf_iterator<char>(namespace_file)),
                            std::istreambuf_iterator<char>());
  return std::string(absl::StripAsciiWhitespace(file_contents));
}

std::unique_ptr<LeaderLeaseClientInterface> LeaderLeaseClientFactory::Create(
    const std::string &lease_namespace, const std::string &lease_key) {
  const std::string resolved_key(absl::StripAsciiWhitespace(lease_key));
  RAY_CHECK(!resolved_key.empty())
      << "RAY_gcs_leader_election_lease_name must be set when GCS leader election "
         "is enabled.";
  RAY_CHECK(IsValidSubdomain(resolved_key))
      << "GCS leader lease name '" << resolved_key
      << "' is not a valid Kubernetes resource name (DNS-1123 subdomain).";
  const std::string resolved_namespace = ResolveLeaseNamespace(lease_namespace);
  RAY_CHECK(!resolved_namespace.empty())
      << "Could not determine the namespace of the GCS leader lease. Set "
         "RAY_gcs_leader_election_lease_namespace or RAY_CLUSTER_NAMESPACE.";
  RAY_CHECK(IsValidLabel(resolved_namespace))
      << "GCS leader lease namespace '" << resolved_namespace
      << "' is not a valid Kubernetes namespace (DNS-1123 label).";

  // Ensure the in-cluster Kubernetes client configuration is initialized before any
  // K8sApiGet/Post/Put call. Otherwise those helpers return Status::Invalid until some
  // other subsystem (currently only the auth-token validator) happens to initialize it
  // first. Using the same shared std::once_flag makes this idempotent and independent of
  // call order.
  std::call_once(rpc::k8s::k8s_client_config_flag, rpc::k8s::InitK8sClientConfig);
  RAY_CHECK(rpc::k8s::k8s_client_initialized)
      << "GCS leader election could not configure the in-cluster Kubernetes client. "
         "Check KUBERNETES_SERVICE_HOST, KUBERNETES_SERVICE_PORT and the pod's service "
         "account token and CA certificate.";

  return std::make_unique<K8sLeaseClient>(
      resolved_namespace,
      resolved_key,
      [](const std::string &path, nlohmann::json &resp) {
        return rpc::k8s::K8sApiGet(path, resp);
      },
      [](const std::string &path, const nlohmann::json &body, nlohmann::json &resp) {
        return rpc::k8s::K8sApiPost(path, body, resp);
      },
      [](const std::string &path, const nlohmann::json &body, nlohmann::json &resp) {
        return rpc::k8s::K8sApiPut(path, body, resp);
      });
}

}  // namespace gcs
}  // namespace ray
