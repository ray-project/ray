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

#include "ray/raylet/worker_resource_limits.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "ray/common/ray_config.h"
#include "ray/common/scheduling/resource_set.h"

namespace ray::raylet {

class WorkerResourceLimitsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    RayConfig::instance().initialize(R"({"worker_resource_limits_enabled": true})");
  }
};

TEST_F(WorkerResourceLimitsTest, PreservesFractionalCpuAndExactMemory) {
  constexpr uint64_t kMemoryBytes = 256 * 1024 * 1024;
  for (const auto &[cpus, expected_quota] : std::vector<std::pair<double, int64_t>>{
           {0.01, 1000}, {0.1234, 12340}, {0.5, 50000}, {1.0, 100000}, {1.5, 150000}}) {
    const ResourceSet resources(absl::flat_hash_map<std::string, double>{
        {"CPU", cpus}, {"memory", kMemoryBytes}});
    const auto limits =
        BuildWorkerResourceLimits(R"({"image_uri":"podman://ray:latest"})", resources);

    ASSERT_TRUE(limits.ok()) << limits.message();
    EXPECT_EQ(limits->cpu_period_us(), 100000);
    EXPECT_EQ(limits->cpu_quota_us(), expected_quota);
    EXPECT_EQ(limits->memory_bytes(), kMemoryBytes);
  }
}

TEST_F(WorkerResourceLimitsTest, RejectsPositiveCpuBelowMinimum) {
  for (double cpus : {0.0001, 0.001, 0.005, 0.0099}) {
    const ResourceSet resources(absl::flat_hash_map<std::string, double>{{"CPU", cpus}});
    const auto limits =
        BuildWorkerResourceLimits(R"({"image_uri":"podman://ray:latest"})", resources);

    ASSERT_TRUE(limits.IsInvalidArgument());
    EXPECT_NE(limits.message().find("at least 0.01 CPU"), std::string::npos);
  }
}

TEST_F(WorkerResourceLimitsTest, ZeroCpuLeavesMemoryLimitIntact) {
  const ResourceSet resources(
      absl::flat_hash_map<std::string, double>{{"CPU", 0}, {"memory", 1024}});
  const auto limits =
      BuildWorkerResourceLimits(R"({"image_uri":"podman://ray:latest"})", resources);

  ASSERT_TRUE(limits.ok()) << limits.message();
  EXPECT_EQ(limits->cpu_period_us(), 0);
  EXPECT_EQ(limits->cpu_quota_us(), 0);
  EXPECT_EQ(limits->memory_bytes(), 1024);
}

TEST_F(WorkerResourceLimitsTest, DeduplicatesPlacementGroupAliases) {
  constexpr uint64_t kMemoryBytes = 128 * 1024 * 1024;
  const ResourceSet resources(absl::flat_hash_map<std::string, double>{
      {"CPU_group_deadbeef", 1.5},
      {"CPU_group_0_deadbeef", 1.5},
      {"memory_group_deadbeef", kMemoryBytes},
      {"memory_group_0_deadbeef", kMemoryBytes},
  });

  const auto limits =
      BuildWorkerResourceLimits(R"({"image_uri":"podman://ray:latest"})", resources);
  ASSERT_TRUE(limits.ok()) << limits.message();
  EXPECT_EQ(limits->cpu_quota_us(), 150000);
  EXPECT_EQ(limits->memory_bytes(), kMemoryBytes);
}

TEST_F(WorkerResourceLimitsTest, LeavesNonImageRuntimeEnvUnchanged) {
  const ResourceSet resources(
      absl::flat_hash_map<std::string, double>{{"CPU", 1}, {"memory", 1024}});

  for (const char *runtime_env : {
           R"({"env_vars":{"KEY":"value"}})",
           "{}",
           "null",
           "false",
           "42",
           R"("image_uri")",
           R"([{"image_uri":"podman://ray:latest"}])",
           R"({"image_uri":null})",
           R"({"image_uri":42})",
           R"({"image_uri":""})",
           "invalid json",
       }) {
    const auto limits = BuildWorkerResourceLimits(runtime_env, resources);
    ASSERT_TRUE(limits.ok()) << limits.message();
    EXPECT_FALSE(HasWorkerResourceLimits(*limits)) << runtime_env;
  }
}

TEST_F(WorkerResourceLimitsTest, DisabledLeavesImageRuntimeEnvUnchanged) {
  RayConfig::instance().initialize(R"({"worker_resource_limits_enabled": false})");
  const ResourceSet resources(
      absl::flat_hash_map<std::string, double>{{"CPU", 1}, {"memory", 1024}});

  const auto limits =
      BuildWorkerResourceLimits(R"({"image_uri":"podman://ray:latest"})", resources);
  ASSERT_TRUE(limits.ok()) << limits.message();
  EXPECT_FALSE(HasWorkerResourceLimits(*limits));
}

}  // namespace ray::raylet
