// Copyright 2021 The Ray Authors.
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

#include "ray/raylet/scheduling/cluster_resource_manager.h"

#include <memory>

#include "gtest/gtest.h"
#include "ray/asio/periodical_runner.h"

namespace ray {

NodeResources CreateNodeResources(double available_cpu,
                                  double total_cpu,
                                  double available_custom_resource = 0,
                                  double total_custom_resource = 0,
                                  bool object_pulls_queued = false) {
  NodeResources resources;
  resources.SetAvailableResource(ResourceID::CPU(), available_cpu);
  resources.total.Set(ResourceID::CPU(), total_cpu);
  resources.SetAvailableResource(scheduling::ResourceID("CUSTOM"),
                                 available_custom_resource);
  resources.total.Set(scheduling::ResourceID("CUSTOM"), total_custom_resource);
  resources.object_pulls_queued = object_pulls_queued;
  return resources;
}

struct ClusterResourceManagerTest : public ::testing::Test {
  void SetUp() {
    ::testing::Test::SetUp();
    static instrumented_io_context io_context;
    manager =
        std::make_unique<ClusterResourceManager>(PeriodicalRunner::Create(io_context));
    manager->AddOrUpdateNode(node0,
                             CreateNodeResources(/*available_cpu*/ 1, /*total_cpu*/ 1));
    manager->AddOrUpdateNode(node1,
                             CreateNodeResources(/*available_cpu*/ 0,
                                                 /*total_cpu*/ 0,
                                                 /*available_custom*/ 1,
                                                 /*total_custom*/ 1));
    manager->AddOrUpdateNode(node2,
                             CreateNodeResources(/*available_cpu*/ 1,
                                                 /*total_cpu*/ 1,
                                                 /*available_custom*/ 1,
                                                 /*total_custom*/ 1,
                                                 /*object_pulls_queued*/ true));
  }
  scheduling::NodeID node0 = scheduling::NodeID(0);
  scheduling::NodeID node1 = scheduling::NodeID(1);
  scheduling::NodeID node2 = scheduling::NodeID(2);
  scheduling::NodeID node3 = scheduling::NodeID(3);
  std::unique_ptr<ClusterResourceManager> manager;
};

TEST_F(ClusterResourceManagerTest, UpdateNode) {
  // Prepare a sync message with updated totals/available, labels and flags.
  syncer::ResourceViewSyncMessage payload;
  payload.mutable_resources_total()->insert({"CPU", 10.0});
  payload.mutable_resources_available()->insert({"CPU", 5.0});
  payload.mutable_labels()->insert({"zone", "us-east-1a"});
  payload.set_object_pulls_queued(true);
  payload.set_idle_duration_ms(42);
  payload.set_is_draining(true);
  payload.set_draining_deadline_timestamp_ms(123456);

  // Update existing node and validate the local view reflects the payload.
  ASSERT_TRUE(manager->UpdateNode(node0, payload));

  const auto &node_resources = manager->GetNodeResources(node0);
  ASSERT_EQ(node_resources.total.Get(scheduling::ResourceID("CPU")), 10);
  ASSERT_EQ(node_resources.GetAvailableSum(scheduling::ResourceID("CPU")), 5);
  ASSERT_EQ(node_resources.labels.at("zone"), "us-east-1a");
  ASSERT_TRUE(node_resources.object_pulls_queued);
  ASSERT_EQ(node_resources.idle_resource_duration_ms, 42);
  ASSERT_TRUE(node_resources.is_draining);
  ASSERT_EQ(node_resources.draining_deadline_timestamp_ms, 123456);
  ASSERT_TRUE(node_resources.last_resource_update_time.has_value());
}

TEST_F(ClusterResourceManagerTest, DebugStringTest) {
  // Test max_num_nodes_to_include parameter is working.
  ASSERT_EQ(std::vector<std::string>(absl::StrSplit(manager->DebugString(), "node id:"))
                    .size() -
                1,
            3);
  ASSERT_EQ(std::vector<std::string>(
                absl::StrSplit(manager->DebugString(/*max_num_nodes_to_include=*/5),
                               "node id:"))
                    .size() -
                1,
            3);
  ASSERT_EQ(std::vector<std::string>(
                absl::StrSplit(manager->DebugString(/*max_num_nodes_to_include=*/2),
                               "node id:"))
                    .size() -
                1,
            2);
}

TEST_F(ClusterResourceManagerTest, HasFeasibleResourcesTest) {
  ASSERT_FALSE(manager->HasFeasibleResources(node3, {}));
  ASSERT_FALSE(manager->HasFeasibleResources(
      node0,
      ResourceMapToResourceRequest({{"GPU", 1}},
                                   /*requires_object_store_memory=*/false)));
  ASSERT_TRUE(manager->HasFeasibleResources(
      node0,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/false)));
  manager->SubtractNodeAvailableResources(
      node0,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/false));
  // node0 has no available CPU resource but it's still feasible.
  ASSERT_TRUE(manager->HasFeasibleResources(
      node0,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/false)));
}

TEST_F(ClusterResourceManagerTest, HasAvailableResourcesTest) {
  ASSERT_FALSE(manager->HasAvailableResources(
      node3, {}, /*ignore_object_store_memory_requirement*/ false));
  ASSERT_TRUE(manager->HasAvailableResources(
      node0,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/true),
      /*ignore_object_store_memory_requirement*/ false));
  ASSERT_FALSE(manager->HasAvailableResources(
      node0,
      ResourceMapToResourceRequest({{"CUSTOM", 1}},
                                   /*requires_object_store_memory=*/true),
      /*ignore_object_store_memory_requirement*/ false));
  ASSERT_TRUE(manager->HasAvailableResources(
      node1,
      ResourceMapToResourceRequest({{"CUSTOM", 1}},
                                   /*requires_object_store_memory=*/true),
      /*ignore_object_store_memory_requirement*/ false));
  ASSERT_TRUE(manager->HasAvailableResources(
      node2,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/false),
      /*ignore_object_store_memory_requirement*/ false));
  ASSERT_FALSE(manager->HasAvailableResources(
      node2,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/true),
      /*ignore_object_store_memory_requirement*/ false));
  ASSERT_TRUE(manager->HasAvailableResources(
      node2,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/true),
      /*ignore_object_store_memory_requirement*/ true));
}

TEST_F(ClusterResourceManagerTest, SubtractAndAddNodeAvailableResources) {
  const auto &node_resources = manager->GetNodeResources(node0);
  ASSERT_EQ(node_resources.GetAvailableSum(ResourceID::CPU()), 1);

  manager->SubtractNodeAvailableResources(
      node0,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/false));
  ASSERT_EQ(node_resources.GetAvailableSum(ResourceID::CPU()), 0);
  // Subtract again and make sure the available == 0.
  manager->SubtractNodeAvailableResources(
      node0,
      ResourceMapToResourceRequest({{"CPU", 1}},
                                   /*requires_object_store_memory=*/false));
  ASSERT_EQ(node_resources.GetAvailableSum(ResourceID::CPU()), 0);

  // Add resources back.
  manager->AddNodeAvailableResources(node0, ResourceSet({{"CPU", FixedPoint(1)}}));
  ASSERT_EQ(node_resources.GetAvailableSum(ResourceID::CPU()), 1);
  // Add again and make sure the available == 1 (<= total).
  manager->AddNodeAvailableResources(node0, ResourceSet({{"CPU", FixedPoint(1)}}));
  ASSERT_EQ(node_resources.GetAvailableSum(ResourceID::CPU()), 1);
}

TEST_F(ClusterResourceManagerTest, ResourceIndexConsistencyAndLookup) {
  const auto custom_a = scheduling::ResourceID("custom_a");
  const auto custom_b = scheduling::ResourceID("custom_b");
  const auto pg_bundle = scheduling::ResourceID("bundle_group_0_deadbeef");
  const auto implicit_res =
      scheduling::ResourceID(std::string(kImplicitResourcePrefix) + "foo");

  // Predefined resources are never indexed; GetCandidateNodes returns nullptr.
  EXPECT_EQ(manager->GetNodesWithResource(scheduling::ResourceID::CPU()), nullptr);
  EXPECT_EQ(manager->GetNodesWithResource(scheduling::ResourceID::GPU()), nullptr);
  EXPECT_EQ(
      manager->GetCandidateNodes(ResourceMapToResourceRequest({{"CPU", 1.0}}, false)),
      nullptr);

  // Implicit resources have default capacity 1 and must not be indexed.
  EXPECT_EQ(manager->GetCandidateNodes(
                ResourceMapToResourceRequest({{implicit_res.Binary(), 0.5}}, false)),
            nullptr);

  // Missing custom / PG bundle resource returns a non-null empty set.
  const auto *missing = manager->GetCandidateNodes(
      ResourceMapToResourceRequest({{"CPU", 1.0}, {pg_bundle.Binary(), 1.0}}, false));
  ASSERT_NE(missing, nullptr);
  EXPECT_TRUE(missing->empty());

  // UpdateResourceCapacity: 0 -> positive indexes the node and returns true.
  EXPECT_TRUE(manager->UpdateResourceCapacity(node0, custom_a, 2.0));
  EXPECT_FALSE(manager->UpdateResourceCapacity(node0, custom_a, 2.0));
  EXPECT_TRUE(manager->UpdateResourceCapacity(node1, custom_a, 1.0));
  EXPECT_TRUE(manager->UpdateResourceCapacity(node1, custom_b, 1.0));

  const auto *nodes_a = manager->GetNodesWithResource(custom_a);
  ASSERT_NE(nodes_a, nullptr);
  EXPECT_EQ(nodes_a->size(), 2u);
  EXPECT_TRUE(nodes_a->contains(node0));
  EXPECT_TRUE(nodes_a->contains(node1));

  // Multi-resource request selects the smallest candidate set (custom_b -> {node1}).
  const auto *candidates = manager->GetCandidateNodes(ResourceMapToResourceRequest(
      {{"CPU", 1.0}, {"custom_a", 1.0}, {"custom_b", 1.0}}, false));
  ASSERT_NE(candidates, nullptr);
  EXPECT_EQ(candidates->size(), 1u);
  EXPECT_TRUE(candidates->contains(node1));

  // Multi-resource request with one present and one absent indexed resource returns
  // empty.
  const auto *partial_missing = manager->GetCandidateNodes(ResourceMapToResourceRequest(
      {{"custom_a", 1.0}, {pg_bundle.Binary(), 1.0}}, false));
  ASSERT_NE(partial_missing, nullptr);
  EXPECT_TRUE(partial_missing->empty());

  // Overwriting via UpdateNode (which delegates to AddOrUpdateNode) updates the index.
  syncer::ResourceViewSyncMessage overwrite_msg;
  (*overwrite_msg.mutable_resources_total())["CPU"] = 1.0;
  (*overwrite_msg.mutable_resources_total())[pg_bundle.Binary()] = 1.0;
  (*overwrite_msg.mutable_resources_available())["CPU"] = 1.0;
  (*overwrite_msg.mutable_resources_available())[pg_bundle.Binary()] = 1.0;
  ASSERT_TRUE(manager->UpdateNode(node0, overwrite_msg));
  nodes_a = manager->GetNodesWithResource(custom_a);
  ASSERT_NE(nodes_a, nullptr);
  EXPECT_EQ(nodes_a->size(), 1u);
  EXPECT_FALSE(nodes_a->contains(node0));
  EXPECT_TRUE(nodes_a->contains(node1));
  const auto *nodes_pg = manager->GetNodesWithResource(pg_bundle);
  ASSERT_NE(nodes_pg, nullptr);
  EXPECT_EQ(nodes_pg->size(), 1u);
  EXPECT_TRUE(nodes_pg->contains(node0));

  // Setting capacity to 0 via UpdateResourceCapacity removes from index and erases
  // the empty bucket.
  EXPECT_TRUE(manager->UpdateResourceCapacity(node0, pg_bundle, 0.0));
  EXPECT_EQ(manager->GetNodesWithResource(pg_bundle), nullptr);
  EXPECT_TRUE(manager->UpdateResourceCapacity(node1, custom_b, 0.0));
  EXPECT_EQ(manager->GetNodesWithResource(custom_b), nullptr);

  // RemoveNode removes remaining indexed resources for that node.
  ASSERT_TRUE(manager->RemoveNode(node1));
  EXPECT_EQ(manager->GetNodesWithResource(custom_a), nullptr);

  // SetNodeLabels reports whether labels actually changed.
  EXPECT_TRUE(manager->SetNodeLabels(node0, {{"zone", "a"}}));
  EXPECT_FALSE(manager->SetNodeLabels(node0, {{"zone", "a"}}));
  EXPECT_TRUE(manager->SetNodeLabels(node0, {{"zone", "b"}}));
  const auto new_node = scheduling::NodeID(99);
  EXPECT_TRUE(manager->SetNodeLabels(new_node, {}));
  EXPECT_FALSE(manager->SetNodeLabels(new_node, {}));
}

TEST_F(ClusterResourceManagerTest, UpdateResourceCapacityPreservesFixedPointPrecision) {
  // 1.13 converts to 11,299 fixed-point units, while round-tripping through
  // FixedPoint::Double() truncates back to 11,298 (matching 1.1298) and would
  // miss the capacity change.
  const auto frac_res = scheduling::ResourceID("custom_frac");
  const FixedPoint initial_cap(1.1298);
  const FixedPoint updated_cap(1.13);
  ASSERT_NE(initial_cap, updated_cap);
  ASSERT_EQ(FixedPoint(updated_cap.Double()), initial_cap);

  EXPECT_TRUE(manager->UpdateResourceCapacity(node0, frac_res, initial_cap));
  EXPECT_EQ(manager->GetNodeTotalResources(node0, frac_res), initial_cap);
  EXPECT_TRUE(manager->UpdateResourceCapacity(node0, frac_res, updated_cap));
  EXPECT_EQ(manager->GetNodeTotalResources(node0, frac_res), updated_cap);
  EXPECT_FALSE(manager->UpdateResourceCapacity(node0, frac_res, updated_cap));
}

}  // namespace ray
