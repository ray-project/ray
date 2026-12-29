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
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "ray/util/env.h"

namespace ray {
namespace gcs {

namespace {
constexpr char kServiceAccountNamespaceFile[] =
    "/var/run/secrets/kubernetes.io/serviceaccount/namespace";
}  // namespace

class LeaderLeaseClientFactoryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (const char *value = std::getenv("RAY_CLUSTER_NAMESPACE"); value != nullptr) {
      saved_cluster_namespace_ = value;
    }
    UnsetEnv("RAY_CLUSTER_NAMESPACE");
  }

  void TearDown() override {
    if (saved_cluster_namespace_.has_value()) {
      SetEnv("RAY_CLUSTER_NAMESPACE", *saved_cluster_namespace_);
    } else {
      UnsetEnv("RAY_CLUSTER_NAMESPACE");
    }
  }

  // The fallthrough cases assert that no namespace is found, which a real pod's
  // service account file would contradict.
  static bool HasServiceAccountNamespaceFile() {
    return std::filesystem::exists(kServiceAccountNamespaceFile);
  }

 private:
  std::optional<std::string> saved_cluster_namespace_;
};

// Outside a pod there is no in-cluster Kubernetes config, so a valid lease name and
// namespace pass every other check and fail on that one.
TEST_F(LeaderLeaseClientFactoryTest, ValidNamesNeedKubernetesClientConfig) {
  if (HasServiceAccountNamespaceFile()) {
    GTEST_SKIP() << "Running in a pod with a service account.";
  }
  EXPECT_DEATH(LeaderLeaseClientFactory::Create("ray-system", "gcs-leader-lock"),
               "could not configure the in-cluster Kubernetes client");
  EXPECT_DEATH(LeaderLeaseClientFactory::Create("ray-system", "  gcs.leader-lock.v2\n"),
               "could not configure the in-cluster Kubernetes client");
}

TEST_F(LeaderLeaseClientFactoryTest, InvalidLeaseKeyCrashes) {
  const std::vector<std::string> keys = {"INVALID_UPPERCASE",
                                         "bad/path",
                                         "bad?query=1",
                                         "bad#fragment",
                                         "bad name",
                                         "-leading-dash",
                                         "trailing-dash-",
                                         "empty..label",
                                         std::string(254, 'a')};
  for (const std::string &key : keys) {
    EXPECT_DEATH(LeaderLeaseClientFactory::Create("ray-system", key),
                 "is not a valid Kubernetes resource name")
        << key;
  }
}

TEST_F(LeaderLeaseClientFactoryTest, InvalidNamespaceCrashes) {
  const std::vector<std::string> namespaces = {
      "Ray-System", "bad/path", "bad?query=1", "dotted.name", std::string(64, 'a')};
  for (const std::string &lease_namespace : namespaces) {
    EXPECT_DEATH(LeaderLeaseClientFactory::Create(lease_namespace, "gcs-leader-lock"),
                 "is not a valid Kubernetes namespace")
        << lease_namespace;
  }
}

TEST_F(LeaderLeaseClientFactoryTest, UsesConfiguredNamespace) {
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace("ray-system"), "ray-system");
}

TEST_F(LeaderLeaseClientFactoryTest, ConfiguredNamespaceWinsOverClusterNamespace) {
  SetEnv("RAY_CLUSTER_NAMESPACE", "cluster-ns");
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace("ray-system"), "ray-system");
}

TEST_F(LeaderLeaseClientFactoryTest, ConfiguredNamespaceIsTrimmed) {
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace("  ray-system \n"),
            "ray-system");
}

TEST_F(LeaderLeaseClientFactoryTest, EmptyLeaseKeyCrashes) {
  EXPECT_DEATH(LeaderLeaseClientFactory::Create("ray-system", ""),
               "gcs_leader_election_lease_name must be set");
}

TEST_F(LeaderLeaseClientFactoryTest, WhitespaceLeaseKeyCrashes) {
  EXPECT_DEATH(LeaderLeaseClientFactory::Create("ray-system", " \t\n"),
               "gcs_leader_election_lease_name must be set");
}

TEST_F(LeaderLeaseClientFactoryTest, FallsBackToClusterNamespace) {
  SetEnv("RAY_CLUSTER_NAMESPACE", "cluster-ns");
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace(""), "cluster-ns");
}

TEST_F(LeaderLeaseClientFactoryTest, ClusterNamespaceIsTrimmed) {
  SetEnv("RAY_CLUSTER_NAMESPACE", "  cluster-ns\n");
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace(""), "cluster-ns");
}

TEST_F(LeaderLeaseClientFactoryTest, WhitespaceConfiguredNamespaceFallsThrough) {
  SetEnv("RAY_CLUSTER_NAMESPACE", "cluster-ns");
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace("   "), "cluster-ns");
}

TEST_F(LeaderLeaseClientFactoryTest, NoNamespaceAnywhereCrashes) {
  if (HasServiceAccountNamespaceFile()) {
    GTEST_SKIP() << "Running in a pod with a service account namespace file.";
  }
  EXPECT_DEATH(LeaderLeaseClientFactory::Create("", "gcs-leader-lock"),
               "Could not determine the namespace");
}

TEST_F(LeaderLeaseClientFactoryTest, EmptyClusterNamespaceFallsThrough) {
  if (HasServiceAccountNamespaceFile()) {
    GTEST_SKIP() << "Running in a pod with a service account namespace file.";
  }
  SetEnv("RAY_CLUSTER_NAMESPACE", "");
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace(""), "");
  EXPECT_DEATH(LeaderLeaseClientFactory::Create("", "gcs-leader-lock"),
               "Could not determine the namespace");
}

TEST_F(LeaderLeaseClientFactoryTest, WhitespaceClusterNamespaceFallsThrough) {
  if (HasServiceAccountNamespaceFile()) {
    GTEST_SKIP() << "Running in a pod with a service account namespace file.";
  }
  SetEnv("RAY_CLUSTER_NAMESPACE", " \t\n");
  EXPECT_EQ(LeaderLeaseClientFactory::ResolveLeaseNamespace("   "), "");
  EXPECT_DEATH(LeaderLeaseClientFactory::Create("   ", "gcs-leader-lock"),
               "Could not determine the namespace");
}

}  // namespace gcs
}  // namespace ray
