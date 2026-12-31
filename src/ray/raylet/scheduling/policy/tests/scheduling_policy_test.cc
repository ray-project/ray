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

#include "gtest/gtest.h"
#include "ray/asio/periodical_runner.h"
#include "ray/raylet/scheduling/policy/composite_scheduling_policy.h"

namespace ray {

namespace raylet {

using namespace ray::raylet_scheduling_policy;

NodeResources CreateNodeResources(double available_cpu,
                                  double total_cpu,
                                  double available_memory,
                                  double total_memory,
                                  double available_gpu,
                                  double total_gpu) {
  NodeResources resources;
  resources.SetAvailableResource(ResourceID::CPU(), available_cpu);
  resources.SetAvailableResource(ResourceID::Memory(), available_memory);
  resources.SetAvailableResource(ResourceID::GPU(), available_gpu);
  resources.total.Set(ResourceID::CPU(), total_cpu)
      .Set(ResourceID::Memory(), total_memory)
      .Set(ResourceID::GPU(), total_gpu);
  return resources;
}

// Helper to create resources with labels
NodeResources CreateNodeResourcesWithLabels(
    double available_cpu,
    double total_cpu,
    const absl::flat_hash_map<std::string, std::string> &labels) {
  NodeResources resources = CreateNodeResources(available_cpu, total_cpu, 0, 0, 0, 0);
  resources.labels = labels;
  return resources;
}

class SchedulingPolicyTest : public ::testing::Test {
 public:
  scheduling::NodeID local_node = scheduling::NodeID(0);
  scheduling::NodeID remote_node = scheduling::NodeID(1);
  scheduling::NodeID remote_node_2 = scheduling::NodeID(2);
  scheduling::NodeID remote_node_3 = scheduling::NodeID(3);
  absl::flat_hash_map<scheduling::NodeID, Node> nodes;

  SchedulingOptions HybridOptions(
      float spread,
      bool avoid_local_node,
      bool require_node_available,
      bool avoid_gpu_nodes = RayConfig::instance().scheduler_avoid_gpu_nodes(),
      int schedule_top_k_absolute = 1,
      float scheduler_top_k_fraction = 0) {
    return SchedulingOptions(SchedulingType::HYBRID,
                             RayConfig::instance().scheduler_spread_threshold(),
                             avoid_local_node,
                             require_node_available,
                             avoid_gpu_nodes,
                             /*target_topology_assignment*/ std::nullopt,
                             /*scheduling_context*/ nullptr,
                             /*preferred node*/ "",
                             schedule_top_k_absolute,
                             scheduler_top_k_fraction);
  }

  std::unique_ptr<ClusterResourceManager> MockClusterResourceManager(
      const absl::flat_hash_map<scheduling::NodeID, Node> &nodes_map) {
    static instrumented_io_context io_context;
    auto cluster_resource_manager =
        std::make_unique<ClusterResourceManager>(PeriodicalRunner::Create(io_context));
    for (const auto &[node_id, node] : nodes_map) {
      cluster_resource_manager->AddOrUpdateNode(node_id, node.GetLocalView());
    }
    return cluster_resource_manager;
  }

  absl::flat_hash_set<scheduling::NodeID> GetCandidateNodes(
      const ClusterResourceManager &crm) {
    absl::flat_hash_set<scheduling::NodeID> candidate_nodes;
    for (const auto &[id, node] : crm.GetResourceView()) {
      candidate_nodes.insert(id);
    }
    return candidate_nodes;
  }
};

TEST_F(SchedulingPolicyTest, NodeAffinityPolicyTest) {
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  nodes.emplace(scheduling::NodeID("local"), CreateNodeResources(20, 20, 0, 0, 0, 0));
  // Unavailable node
  nodes.emplace(scheduling::NodeID("unavailable"),
                CreateNodeResources(0, 20, 0, 0, 0, 0));
  // Infeasible node
  nodes.emplace(scheduling::NodeID("infeasible"), CreateNodeResources(0, 0, 0, 0, 0, 0));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  raylet_scheduling_policy::CompositeSchedulingPolicy scheduling_policy(
      scheduling::NodeID("local"), *cluster_resource_manager, [](auto) { return true; });

  auto to_schedule =
      scheduling_policy
          .Schedule(req, SchedulingOptions::NodeAffinity(false, false, "local", false))
          .node_id;
  ASSERT_EQ(to_schedule, scheduling::NodeID("local"));

  to_schedule =
      scheduling_policy
          .Schedule(req,
                    SchedulingOptions::NodeAffinity(false, false, "unavailable", false))
          .node_id;
  // Prefer the specified node even if it's not available right now.
  ASSERT_EQ(to_schedule, scheduling::NodeID("unavailable"));

  to_schedule =
      scheduling_policy
          .Schedule(req,
                    SchedulingOptions::NodeAffinity(false, false, "unavailable", true))
          .node_id;
  // Prefer the specified node even if it's not available right now.
  ASSERT_EQ(to_schedule, scheduling::NodeID("unavailable"));

  auto result = scheduling_policy.Schedule(
      req,
      SchedulingOptions::NodeAffinity(
          false, false, "unavailable", false, false, /*fail_on_unavailable=*/true));
  // The task is unschedulable since soft is false and fail_on_unavailable is true.
  ASSERT_TRUE(result.IsNoNodeAvailable());

  to_schedule = scheduling_policy
                    .Schedule(req,
                              SchedulingOptions::NodeAffinity(
                                  false, false, "unavailable", true, true))
                    .node_id;
  // The task is scheduled somewhere else since soft is true and spill_on_unavailable is
  // also true.
  ASSERT_EQ(to_schedule, scheduling::NodeID("local"));

  result = scheduling_policy.Schedule(
      req, SchedulingOptions::NodeAffinity(false, false, "infeasible", false));
  // The task is unschedulable since soft is false.
  ASSERT_TRUE(result.IsInfeasible());

  to_schedule =
      scheduling_policy
          .Schedule(req,
                    SchedulingOptions::NodeAffinity(false, false, "infeasible", true))
          .node_id;
  // The task is scheduled somewhere else since soft is true.
  ASSERT_EQ(to_schedule, scheduling::NodeID("local"));

  result = scheduling_policy.Schedule(
      req, SchedulingOptions::NodeAffinity(false, false, "not_exist", false));
  // The task is unschedulable since soft is false.
  ASSERT_TRUE(result.IsInfeasible());

  to_schedule =
      scheduling_policy
          .Schedule(req, SchedulingOptions::NodeAffinity(false, false, "not_exist", true))
          .node_id;
  // The task is scheduled somewhere else since soft is true.
  ASSERT_EQ(to_schedule, scheduling::NodeID("local"));
}

TEST_F(SchedulingPolicyTest, NodeLabelSchedulingFiltersAllNonMatchingHardExpressions) {
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  for (int i = 0; i < 8; i++) {
    nodes.emplace(scheduling::NodeID(i),
                  CreateNodeResourcesWithLabels(20, 20, {{"region", "us-east"}}));
  }

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  raylet_scheduling_policy::CompositeSchedulingPolicy scheduling_policy(
      local_node, *cluster_resource_manager, [](auto) { return true; });

  rpc::SchedulingStrategy scheduling_strategy;
  auto *expression = scheduling_strategy.mutable_node_label_scheduling_strategy()
                         ->mutable_hard()
                         ->add_expressions();
  expression->set_key("region");
  expression->mutable_operator_()->mutable_label_in()->add_values("us-west");

  auto to_schedule = scheduling_policy.Schedule(
      req, SchedulingOptions::NodeLabelScheduling(scheduling_strategy));

  ASSERT_TRUE(to_schedule.IsInfeasible());
}

TEST_F(SchedulingPolicyTest, SpreadPolicyTest) {
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  nodes.emplace(local_node, CreateNodeResources(20, 20, 0, 0, 0, 1));
  // Unavailable node
  nodes.emplace(remote_node, CreateNodeResources(0, 20, 0, 0, 0, 1));
  // Infeasible node
  nodes.emplace(remote_node_2, CreateNodeResources(0, 0, 0, 0, 0, 0));
  nodes.emplace(remote_node_3, CreateNodeResources(20, 20, 0, 0, 0, 0));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  raylet_scheduling_policy::CompositeSchedulingPolicy scheduling_policy(
      local_node, *cluster_resource_manager, [](auto) { return true; });

  auto to_schedule =
      scheduling_policy.Schedule(req, SchedulingOptions::Spread(false, false)).node_id;
  ASSERT_EQ(to_schedule, local_node);

  to_schedule =
      scheduling_policy.Schedule(req, SchedulingOptions::Spread(false, false)).node_id;
  ASSERT_EQ(to_schedule, remote_node_3);

  to_schedule =
      scheduling_policy
          .Schedule(req, SchedulingOptions::Spread(/*avoid_local_node=*/true, false))
          .node_id;
  ASSERT_EQ(to_schedule, remote_node_3);

  // Spread across feasible nodes if there is no available nodes
  req = ResourceMapToResourceRequest({{"GPU", 1}}, false);
  to_schedule =
      scheduling_policy.Schedule(req, SchedulingOptions::Spread(false, false)).node_id;
  ASSERT_EQ(to_schedule, local_node);

  to_schedule =
      scheduling_policy.Schedule(req, SchedulingOptions::Spread(false, false)).node_id;
  ASSERT_EQ(to_schedule, remote_node);

  const auto result = scheduling_policy.Schedule(
      req, SchedulingOptions::Spread(false, /*require_node_available=*/true));
  ASSERT_TRUE(result.IsNoNodeAvailable());
  ASSERT_TRUE(result.node_id.IsNil());
  req = ResourceMapToResourceRequest({{"GPU", 5}}, false);
  ASSERT_TRUE(scheduling_policy.Schedule(req, SchedulingOptions::Spread(false, false))
                  .IsInfeasible());
}

TEST_F(SchedulingPolicyTest, RandomPolicyTest) {
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  nodes.emplace(local_node, CreateNodeResources(20, 20, 0, 0, 0, 0));
  nodes.emplace(remote_node, CreateNodeResources(20, 20, 0, 0, 0, 0));
  // Unavailable node
  nodes.emplace(remote_node_2, CreateNodeResources(0, 20, 0, 0, 0, 0));
  // Infeasible node
  nodes.emplace(remote_node_3, CreateNodeResources(0, 0, 0, 0, 0, 0));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  raylet_scheduling_policy::CompositeSchedulingPolicy scheduling_policy(
      local_node, *cluster_resource_manager, [](auto) { return true; });

  std::map<scheduling::NodeID, size_t> decisions;
  size_t num_node_0_picks = 0;
  size_t num_node_1_picks = 0;
  for (int i = 0; i < 1000; i++) {
    auto to_schedule =
        scheduling_policy.Schedule(req, SchedulingOptions::Random()).node_id;
    ASSERT_TRUE(to_schedule.ToInt() >= 0);
    ASSERT_TRUE(to_schedule.ToInt() <= 1);
    if (to_schedule.ToInt() == 0) {
      num_node_0_picks++;
    } else {
      num_node_1_picks++;
    }
  }
  // It's extremely unlikely the only node 0 or node 1 is picked for 1000 runs.
  ASSERT_TRUE(num_node_0_picks > 0);
  ASSERT_TRUE(num_node_1_picks > 0);
}

TEST_F(SchedulingPolicyTest, FeasibleDefinitionTest) {
  auto task_req1 =
      ResourceMapToResourceRequest({{"CPU", 1}, {"object_store_memory", 1}}, false);
  auto task_req2 = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  NodeResources resources;
  resources.total.Set(ResourceID::CPU(), 2.0);
  ASSERT_FALSE(resources.IsFeasible(task_req1));
  ASSERT_TRUE(resources.IsFeasible(task_req2));
}

TEST_F(SchedulingPolicyTest, AvailableDefinitionTest) {
  auto task_req1 =
      ResourceMapToResourceRequest({{"CPU", 1}, {"object_store_memory", 1}}, false);
  auto task_req2 = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  NodeResources resources;
  resources.SetAvailableResource(ResourceID::CPU(), 2.0);
  resources.total.Set(ResourceID::CPU(), 2.0);
  ASSERT_FALSE(resources.IsAvailable(task_req1));
  ASSERT_TRUE(resources.IsAvailable(task_req2));
}

TEST_F(SchedulingPolicyTest, CriticalResourceUtilizationDefinitionTest) {
  {
    NodeResources resources;
    resources.SetAvailableResource(ResourceID::CPU(), 1.0);
    resources.total.Set(ResourceID::CPU(), 2.0);
    ASSERT_EQ(resources.CalculateCriticalResourceUtilization(), 0.5);
  }
  {
    // Basic test of max
    NodeResources resources;
    resources.SetAvailableResource(ResourceID::CPU(), 1.0);
    resources.SetAvailableResource(ResourceID::Memory(), 0.25);
    resources.SetAvailableResource(ResourceID::GPU(), 1);
    resources.SetAvailableResource(ResourceID::ObjectStoreMemory(), 50);
    resources.total.Set(ResourceID::CPU(), 2.0)
        .Set(ResourceID::Memory(), 1)
        .Set(ResourceID::GPU(), 2)
        .Set(ResourceID::ObjectStoreMemory(), 100);
    ASSERT_EQ(resources.CalculateCriticalResourceUtilization(), 0.75);
  }

  {
    // Skip GPU
    NodeResources resources;
    resources.SetAvailableResource(ResourceID::CPU(), 1.0);
    resources.SetAvailableResource(ResourceID::Memory(), 0.25);
    resources.SetAvailableResource(ResourceID::GPU(), 0);
    resources.SetAvailableResource(ResourceID::ObjectStoreMemory(), 50);
    resources.total.Set(ResourceID::CPU(), 2.0)
        .Set(ResourceID::Memory(), 1)
        .Set(ResourceID::GPU(), 2)
        .Set(ResourceID::ObjectStoreMemory(), 100);
    ASSERT_EQ(resources.CalculateCriticalResourceUtilization(), 0.75);
  }
}

TEST_F(SchedulingPolicyTest, AvailableTruncationTest) {
  // In this test, the local node and a remote node are both  available. The remote node
  // has a lower critical resource utilization, but they're both truncated to 0, so we
  // should still pick the local node (due to traversal order).
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  nodes.emplace(local_node, CreateNodeResources(1, 2, 0, 0, 0, 0));
  nodes.emplace(remote_node, CreateNodeResources(0.75, 2, 0, 0, 0, 0));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.51, false, false))
                         .node_id;
  ASSERT_EQ(to_schedule, local_node);
}

TEST_F(SchedulingPolicyTest, AvailableTieBreakTest) {
  // In this test, the local node and a remote node are both available. The remote node
  // has a lower critical resource utilization so we schedule on it.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);

  nodes.emplace(local_node, CreateNodeResources(1, 2, 0, 0, 0, 0));
  nodes.emplace(remote_node, CreateNodeResources(1.5, 2, 0, 0, 0, 0));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.50, false, false))
                         .node_id;
  ASSERT_EQ(to_schedule, remote_node);
}

TEST_F(SchedulingPolicyTest, AvailableOverFeasibleTest) {
  // In this test, the local node is feasible and has a lower critical resource
  // utilization, but the remote node can run the task immediately, so we pick the remote
  // node.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);
  nodes.emplace(local_node, CreateNodeResources(10, 10, 0, 0, 0, 1));
  nodes.emplace(remote_node, CreateNodeResources(1, 10, 0, 0, 1, 1));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.50, false, false))
                         .node_id;
  ASSERT_EQ(to_schedule, remote_node);
}

TEST_F(SchedulingPolicyTest, InfeasibleTest) {
  // All the nodes are infeasible.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);
  nodes.emplace(local_node, CreateNodeResources(10, 10, 0, 0, 0, 0));
  nodes.emplace(remote_node, CreateNodeResources(1, 10, 0, 0, 0, 0));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  const auto result =
      raylet_scheduling_policy::CompositeSchedulingPolicy(
          local_node, *cluster_resource_manager, [](auto) { return true; })
          .Schedule(req, HybridOptions(0.50, false, false));
  ASSERT_TRUE(result.IsInfeasible());
}

TEST_F(SchedulingPolicyTest, BarelyFeasibleTest) {
  // Test the edge case where a task requires all of a node's resources, and the node is
  // fully utilized.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);

  nodes.emplace(local_node, CreateNodeResources(0, 1, 0, 0, 0, 1));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.50, false, false))
                         .node_id;
  ASSERT_EQ(to_schedule, local_node);
}

TEST_F(SchedulingPolicyTest, TruncationAcrossFeasibleNodesTest) {
  // Same as AvailableTruncationTest except now none of the nodes are available, but the
  // tie break logic should apply to feasible nodes too.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);
  nodes.emplace(local_node, CreateNodeResources(1, 2, 0, 0, 0, 1));
  nodes.emplace(remote_node, CreateNodeResources(0.75, 2, 0, 0, 0, 1));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.51, false, false))
                         .node_id;
  ASSERT_EQ(to_schedule, local_node);
}

TEST_F(SchedulingPolicyTest, ForceSpillbackIfAvailableTest) {
  // The local node is better, but we force spillback, so we'll schedule on a non-local
  // node anyways.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);
  nodes.emplace(local_node, CreateNodeResources(2, 2, 0, 0, 1, 1));
  nodes.emplace(remote_node, CreateNodeResources(1, 10, 0, 0, 1, 10));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.51, true, true))
                         .node_id;
  ASSERT_EQ(to_schedule, remote_node);
}

TEST_F(SchedulingPolicyTest, AvoidSchedulingCPURequestsOnGPUNodes) {
  nodes.emplace(local_node, CreateNodeResources(10, 10, 0, 0, 1, 1));
  nodes.emplace(remote_node, CreateNodeResources(1, 2, 0, 0, 0, 0));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  {
    // The local node is better, but it has GPUs, the request is
    // non GPU, and the remote node does not have GPUs, thus
    // we should schedule on remote node.
    const ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);
    const auto to_schedule =
        raylet_scheduling_policy::CompositeSchedulingPolicy(
            local_node, *cluster_resource_manager, [](auto) { return true; })
            .Schedule(ResourceMapToResourceRequest({{"CPU", 1}}, false),
                      HybridOptions(0.51, false, true, true))
            .node_id;
    ASSERT_EQ(to_schedule, remote_node);
  }
  {
    // A GPU request should be scheduled on a GPU node.
    const ResourceRequest req = ResourceMapToResourceRequest({{"GPU", 1}}, false);
    const auto to_schedule =
        raylet_scheduling_policy::CompositeSchedulingPolicy(
            local_node, *cluster_resource_manager, [](auto) { return true; })
            .Schedule(req, HybridOptions(0.51, false, true, true))
            .node_id;
    ASSERT_EQ(to_schedule, local_node);
  }
  {
    // A CPU request can be be scheduled on a CPU node.
    const ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);
    const auto to_schedule =
        raylet_scheduling_policy::CompositeSchedulingPolicy(
            local_node, *cluster_resource_manager, [](auto) { return true; })
            .Schedule(req, HybridOptions(0.51, false, true, true))
            .node_id;
    ASSERT_EQ(to_schedule, remote_node);
  }
  {
    // A mixed CPU/GPU request should be scheduled on a GPU node.
    const ResourceRequest req =
        ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);
    const auto to_schedule =
        raylet_scheduling_policy::CompositeSchedulingPolicy(
            local_node, *cluster_resource_manager, [](auto) { return true; })
            .Schedule(req, HybridOptions(0.51, false, true, true))
            .node_id;
    ASSERT_EQ(to_schedule, local_node);
  }
}

TEST_F(SchedulingPolicyTest, SchedulenCPURequestsOnGPUNodeAsALastResort) {
  // Schedule on remote node, even though the request is CPU only, because
  // we can not schedule on CPU nodes.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  nodes.emplace(local_node, CreateNodeResources(0, 10, 0, 0, 0, 0));
  nodes.emplace(remote_node, CreateNodeResources(1, 1, 0, 0, 1, 1));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  const auto to_schedule =
      raylet_scheduling_policy::CompositeSchedulingPolicy(
          local_node, *cluster_resource_manager, [](auto) { return true; })
          .Schedule(req, HybridOptions(0.51, false, true, true))
          .node_id;
  ASSERT_EQ(to_schedule, remote_node);
}

TEST_F(SchedulingPolicyTest, ForceSpillbackTest) {
  // The local node is available but disqualified.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);

  nodes.emplace(local_node, CreateNodeResources(2, 2, 0, 0, 1, 1));
  nodes.emplace(remote_node, CreateNodeResources(0, 2, 0, 0, 0, 1));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.51, true, false))
                         .node_id;
  ASSERT_EQ(to_schedule, remote_node);
}

TEST_F(SchedulingPolicyTest, ForceSpillbackOnlyFeasibleLocallyTest) {
  // The local node is better, but we force spillback, so we'll schedule on a non-local
  // node anyways.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);

  nodes.emplace(local_node, CreateNodeResources(2, 2, 0, 0, 1, 1));
  nodes.emplace(remote_node, CreateNodeResources(0, 2, 0, 0, 0, 0));

  auto cluster_resource_manager = MockClusterResourceManager(nodes);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req, HybridOptions(0.51, true, false))
                         .node_id;
  ASSERT_TRUE(to_schedule.IsNil());
}

TEST_F(SchedulingPolicyTest, NonGpuNodePreferredSchedulingTest) {
  // Prefer to schedule on CPU nodes first.
  // GPU nodes should be preferred as a last resort.

  // local {CPU:2, GPU:1}
  // Remote {CPU: 2}
  nodes.emplace(local_node, CreateNodeResources(2, 2, 0, 0, 1, 1));
  nodes.emplace(remote_node, CreateNodeResources(2, 2, 0, 0, 0, 0));
  nodes.emplace(remote_node_2, CreateNodeResources(3, 3, 0, 0, 0, 0));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  auto to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                         local_node, *cluster_resource_manager, [](auto) { return true; })
                         .Schedule(req,
                                   HybridOptions(0.51,
                                                 false,
                                                 true,
                                                 /*gpu_avoid_scheduling*/ true))
                         .node_id;
  ASSERT_EQ(to_schedule, remote_node);

  req = ResourceMapToResourceRequest({{"CPU", 3}}, false);
  to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                    local_node, *cluster_resource_manager, [](auto) { return true; })
                    .Schedule(req,
                              HybridOptions(0.51,
                                            false,
                                            true,
                                            /*gpu_avoid_scheduling*/ true))
                    .node_id;
  ASSERT_EQ(to_schedule, remote_node_2);

  req = ResourceMapToResourceRequest({{"CPU", 1}, {"GPU", 1}}, false);
  to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                    local_node, *cluster_resource_manager, [](auto) { return true; })
                    .Schedule(req,
                              HybridOptions(0.51,
                                            false,
                                            true,
                                            /*gpu_avoid_scheduling*/ true))
                    .node_id;
  ASSERT_EQ(to_schedule, local_node);

  req = ResourceMapToResourceRequest({{"CPU", 2}}, false);
  to_schedule = raylet_scheduling_policy::CompositeSchedulingPolicy(
                    local_node, *cluster_resource_manager, [](auto) { return true; })
                    .Schedule(req,
                              HybridOptions(0.51,
                                            false,
                                            true,
                                            /*gpu_avoid_scheduling*/ true))
                    .node_id;
  ASSERT_EQ(to_schedule, remote_node);
}

TEST_F(SchedulingPolicyTest, StrictPackBundleSchedulingTest) {
  /*
   * Test strict pack bundle scheduling policy with soft target node id.
   */
  nodes.emplace(local_node, CreateNodeResources(8, 8, 0, 0, 0, 0));
  nodes.emplace(remote_node, CreateNodeResources(2, 2, 0, 0, 0, 0));
  nodes.emplace(remote_node_2, CreateNodeResources(4, 4, 0, 0, 0, 0));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 2}}, false);
  std::vector<const ResourceRequest *> req_list;
  req_list.push_back(&req);
  req_list.push_back(&req);

  raylet_scheduling_policy::BundleStrictPackSchedulingPolicy policy(
      *cluster_resource_manager);

  // No target node.
  auto strict_pack_op = SchedulingOptions::BundleStrictPack(scheduling::NodeID::Nil());
  SchedulingResult to_schedule = policy.Schedule(
      req_list, strict_pack_op, GetCandidateNodes(*cluster_resource_manager));
  ASSERT_TRUE(to_schedule.status.IsSuccess());
  ASSERT_EQ(to_schedule.selected_nodes[0], local_node);

  // Target node has enough available resources.
  strict_pack_op = SchedulingOptions::BundleStrictPack(remote_node_2);
  to_schedule = policy.Schedule(
      req_list, strict_pack_op, GetCandidateNodes(*cluster_resource_manager));
  ASSERT_TRUE(to_schedule.status.IsSuccess());
  ASSERT_EQ(to_schedule.selected_nodes[0], remote_node_2);

  // Target node doesn't have enough available resources.
  strict_pack_op = SchedulingOptions::BundleStrictPack(remote_node);
  to_schedule = policy.Schedule(
      req_list, strict_pack_op, GetCandidateNodes(*cluster_resource_manager));
  ASSERT_TRUE(to_schedule.status.IsSuccess());
  ASSERT_EQ(to_schedule.selected_nodes[0], local_node);

  // Target node doesn't exist.
  strict_pack_op = SchedulingOptions::BundleStrictPack(scheduling::NodeID(888));
  to_schedule = policy.Schedule(
      req_list, strict_pack_op, GetCandidateNodes(*cluster_resource_manager));
  ASSERT_TRUE(to_schedule.status.IsSuccess());
  ASSERT_EQ(to_schedule.selected_nodes[0], local_node);
}

TEST_F(SchedulingPolicyTest, StrictPackBundleLabelSelectorSuccessTest) {
  nodes.emplace(local_node, CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-east"}}));
  nodes.emplace(remote_node,
                CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-west"}}));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  // Request 2 bundles requiring "zone: us-east", both should succeed on local_node.
  ResourceRequest req_east = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  req_east.SetLabelSelector(
      LabelSelector(absl::flat_hash_map<std::string, std::string>{{"zone", "us-east"}}));

  std::vector<const ResourceRequest *> req_list = {&req_east, &req_east};

  auto strict_pack_op = SchedulingOptions::BundleStrictPack(scheduling::NodeID::Nil());
  auto result =
      raylet_scheduling_policy::BundleStrictPackSchedulingPolicy(
          *cluster_resource_manager)
          .Schedule(
              req_list, strict_pack_op, GetCandidateNodes(*cluster_resource_manager));

  ASSERT_TRUE(result.status.IsSuccess());
  ASSERT_EQ(result.selected_nodes.size(), 2);
  ASSERT_EQ(result.selected_nodes[0], local_node);
  ASSERT_EQ(result.selected_nodes[1], local_node);
}

TEST_F(SchedulingPolicyTest, StrictPackBundleLabelSelectorInfeasibleTest) {
  nodes.emplace(local_node, CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-east"}}));
  nodes.emplace(remote_node,
                CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-west"}}));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  // No node has both labels in the label selector, so this should be infeasible.
  ResourceRequest req_east = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  req_east.SetLabelSelector(
      LabelSelector(absl::flat_hash_map<std::string, std::string>{{"zone", "us-east"}}));

  ResourceRequest req_west = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  req_west.SetLabelSelector(
      LabelSelector(absl::flat_hash_map<std::string, std::string>{{"zone", "us-west"}}));

  std::vector<const ResourceRequest *> req_list = {&req_east, &req_west};

  auto strict_pack_op = SchedulingOptions::BundleStrictPack(scheduling::NodeID::Nil());
  auto result =
      raylet_scheduling_policy::BundleStrictPackSchedulingPolicy(
          *cluster_resource_manager)
          .Schedule(
              req_list, strict_pack_op, GetCandidateNodes(*cluster_resource_manager));

  // Should correctly detect that aggregate constraints cannot be satisfied.
  ASSERT_TRUE(result.status.IsInfeasible());
}

TEST_F(SchedulingPolicyTest, PackBundleLabelSelectorInfeasibleTest) {
  nodes.emplace(local_node, CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-east"}}));
  nodes.emplace(remote_node,
                CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-west"}}));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  // Create an infeasible resource request for zone:eu-central label.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  req.SetLabelSelector(LabelSelector(
      absl::flat_hash_map<std::string, std::string>{{"zone", "eu-central"}}));

  std::vector<const ResourceRequest *> req_list = {&req};

  // The PACK policy should detect the missing label and return Infeasible immediately.
  auto pack_op = SchedulingOptions::BundlePack();
  auto result =
      raylet_scheduling_policy::BundlePackSchedulingPolicy(*cluster_resource_manager)
          .Schedule(req_list, pack_op, GetCandidateNodes(*cluster_resource_manager));

  ASSERT_TRUE(result.status.IsInfeasible());
}

TEST_F(SchedulingPolicyTest, SpreadBundleLabelSelectorInfeasibleTest) {
  nodes.emplace(local_node, CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-east"}}));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  // Create an infeasible resource request.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  req.SetLabelSelector(LabelSelector(
      absl::flat_hash_map<std::string, std::string>{{"zone", "eu-central"}}));

  std::vector<const ResourceRequest *> req_list = {&req};

  // The SPREAD policy should detect request is infeasible due to the label.
  auto spread_op = SchedulingOptions::BundleSpread();
  auto result =
      raylet_scheduling_policy::BundleSpreadSchedulingPolicy(*cluster_resource_manager)
          .Schedule(req_list, spread_op, GetCandidateNodes(*cluster_resource_manager));

  ASSERT_TRUE(result.status.IsInfeasible());
}

TEST_F(SchedulingPolicyTest, StrictSpreadBundleLabelSelectorInfeasibleTest) {
  nodes.emplace(local_node, CreateNodeResourcesWithLabels(10, 10, {{"zone", "us-east"}}));
  auto cluster_resource_manager = MockClusterResourceManager(nodes);

  // Create an infeasible resource request.
  ResourceRequest req = ResourceMapToResourceRequest({{"CPU", 1}}, false);
  req.SetLabelSelector(LabelSelector(
      absl::flat_hash_map<std::string, std::string>{{"zone", "eu-central"}}));

  std::vector<const ResourceRequest *> req_list = {&req};

  // STRICT_SPREAD scheduling policy should correctly determine request is infeasible.
  auto strict_spread_op = SchedulingOptions::BundleStrictSpread();
  auto result =
      raylet_scheduling_policy::BundleStrictSpreadSchedulingPolicy(
          *cluster_resource_manager)
          .Schedule(
              req_list, strict_spread_op, GetCandidateNodes(*cluster_resource_manager));

  ASSERT_TRUE(result.status.IsInfeasible());
}

TEST_F(SchedulingPolicyTest, GpuDomainSchedulingFeasibleTest) {
  // We have two racks, rack-1 has 18 nodes, rack-2 has 2 nodes
  // Each node has 4 GPUs and 2 CPUs.
  // When requesting 15 bundles of {4 GPU, 2 CPU}, the request is only feasible on rack-1.
  // We then request the remaining 3 bundles of {4 GPU, 2 CPU} on rack-1.

  const std::string kDomainLabelKey = "ray.io/gpu-domain";

  absl::flat_hash_map<std::string, std::string> rack1_labels = {
      {kDomainLabelKey, "rack-1"}, {"ray.io/accelerator-type", "GB300"}};
  absl::flat_hash_map<std::string, std::string> rack2_labels = {
      {kDomainLabelKey, "rack-2"}, {"ray.io/accelerator-type", "GB300"}};

  std::vector<scheduling::NodeID> rack1_node_ids;
  for (int i = 0; i < 18; i++) {
    scheduling::NodeID node_id = scheduling::NodeID(i);
    NodeResources resources = CreateNodeResources(2, 2, 0, 0, 4, 4);
    resources.labels = rack1_labels;
    nodes.emplace(node_id, resources);
    rack1_node_ids.push_back(node_id);
  }
  for (int i = 18; i < 20; i++) {
    scheduling::NodeID node_id = scheduling::NodeID(i);
    NodeResources resources = CreateNodeResources(2, 2, 0, 0, 4, 4);
    resources.labels = rack2_labels;
    nodes.emplace(node_id, resources);
  }
  // Add nodes without rack labels to the cluster
  for (int i = 20; i < 40; i++) {
    scheduling::NodeID node_id = scheduling::NodeID(i);
    NodeResources resources = CreateNodeResources(2, 2, 0, 0, 4, 4);
    nodes.emplace(node_id, resources);
  }

  std::unique_ptr<ClusterResourceManager> cluster_resource_manager =
      MockClusterResourceManager(nodes);

  ResourceRequest bundle_req =
      ResourceMapToResourceRequest({{"CPU", 2}, {"GPU", 4}}, false);
  std::vector<const ResourceRequest *> req_list(15, &bundle_req);

  TopologyStrictPackSchedulingPolicy topology_policy(*cluster_resource_manager);
  SchedulingOptions options = SchedulingOptions::BundlePack(
      std::make_pair(kDomainLabelKey, std::optional<std::string>(std::nullopt)));

  BundlePackSchedulingPolicy bundle_pack_policy(*cluster_resource_manager);
  NodeScheduleFn node_schedule_fn = [&bundle_pack_policy](
                                        const std::vector<const ResourceRequest *> &reqs,
                                        SchedulingOptions opts,
                                        absl::flat_hash_set<scheduling::NodeID> nodes) {
    return bundle_pack_policy.Schedule(reqs, opts, std::move(nodes));
  };

  // Schedule should return SUCCESS with 15 nodes all from rack-1
  SchedulingResult result_1 = topology_policy.Schedule(
      req_list, options, GetCandidateNodes(*cluster_resource_manager), node_schedule_fn);

  ASSERT_TRUE(result_1.status.IsSuccess());
  ASSERT_TRUE(result_1.selected_topology_assignment.has_value());
  ASSERT_EQ(result_1.selected_topology_assignment->first, kDomainLabelKey);
  ASSERT_EQ(result_1.selected_topology_assignment->second, "rack-1");
  ASSERT_EQ(result_1.selected_nodes.size(), 15);

  for (const scheduling::NodeID &node_id : result_1.selected_nodes) {
    const NodeResources &node_resources =
        cluster_resource_manager->GetNodeResources(node_id);
    absl::flat_hash_map<std::string, std::string>::const_iterator it =
        node_resources.labels.find(kDomainLabelKey);
    ASSERT_NE(it, node_resources.labels.end());
    ASSERT_EQ(it->second, result_1.selected_topology_assignment->second);
  }

  // Subtract the resources from the selected nodes
  for (size_t i = 0; i < result_1.selected_nodes.size(); i++) {
    ASSERT_TRUE(cluster_resource_manager->SubtractNodeAvailableResources(
        result_1.selected_nodes[i], bundle_req));
  }

  // Schedule the remaining 3 bundles on the remaining nodes in rack-1
  std::vector<const ResourceRequest *> req_list_2(3, &bundle_req);

  SchedulingResult result_2 =
      topology_policy.Schedule(req_list_2,
                               options,
                               GetCandidateNodes(*cluster_resource_manager),
                               node_schedule_fn);

  ASSERT_TRUE(result_2.status.IsSuccess());
  ASSERT_TRUE(result_2.selected_topology_assignment.has_value());
  ASSERT_EQ(result_2.selected_topology_assignment->first, kDomainLabelKey);
  ASSERT_EQ(result_2.selected_topology_assignment->second, "rack-1");
  ASSERT_EQ(result_2.selected_nodes.size(), 3);

  for (const scheduling::NodeID &node_id : result_2.selected_nodes) {
    const NodeResources &node_resources =
        cluster_resource_manager->GetNodeResources(node_id);
    absl::flat_hash_map<std::string, std::string>::const_iterator it =
        node_resources.labels.find(kDomainLabelKey);
    ASSERT_NE(it, node_resources.labels.end());
    ASSERT_EQ(it->second, result_2.selected_topology_assignment->second);
  }

  // Verify the remaining 3 bundles uses nodes that weren't fully consumed by the first 15
  // bundles.
  absl::flat_hash_set<scheduling::NodeID> first_batch_nodes(
      result_1.selected_nodes.begin(), result_1.selected_nodes.end());
  for (const scheduling::NodeID &node_id : result_2.selected_nodes) {
    ASSERT_FALSE(first_batch_nodes.contains(node_id))
        << "Node " << node_id.ToInt()
        << " was already used in the first batch (resources should be exhausted)";
  }
}

TEST_F(SchedulingPolicyTest, GpuDomainSchedulingInfeasibleTest) {
  // We have one rack with 2 nodes, each node has 4 GPUs and 2 CPUs.
  // Since we're requesting 16 bundles of {4 GPU, 2 CPU}, the request is infeasible.

  const std::string kDomainLabelKey = "ray.io/gpu-domain";

  absl::flat_hash_map<std::string, std::string> rack2_labels = {
      {kDomainLabelKey, "rack-2"}, {"ray.io/accelerator-type", "GB300"}};

  for (int i = 0; i < 2; i++) {
    scheduling::NodeID node_id = scheduling::NodeID(i);
    NodeResources resources = CreateNodeResources(2, 2, 0, 0, 4, 4);
    resources.labels = rack2_labels;
    nodes.emplace(node_id, resources);
  }

  std::unique_ptr<ClusterResourceManager> cluster_resource_manager =
      MockClusterResourceManager(nodes);

  ResourceRequest bundle_req =
      ResourceMapToResourceRequest({{"CPU", 2}, {"GPU", 4}}, false);
  std::vector<const ResourceRequest *> req_list(16, &bundle_req);

  TopologyStrictPackSchedulingPolicy topology_policy(*cluster_resource_manager);
  SchedulingOptions options = SchedulingOptions::BundlePack(
      std::make_pair(kDomainLabelKey, std::optional<std::string>(std::nullopt)));

  BundlePackSchedulingPolicy bundle_pack_policy(*cluster_resource_manager);
  NodeScheduleFn node_schedule_fn = [&bundle_pack_policy](
                                        const std::vector<const ResourceRequest *> &reqs,
                                        SchedulingOptions opts,
                                        absl::flat_hash_set<scheduling::NodeID> nodes) {
    return bundle_pack_policy.Schedule(reqs, opts, std::move(nodes));
  };

  SchedulingResult result = topology_policy.Schedule(
      req_list, options, GetCandidateNodes(*cluster_resource_manager), node_schedule_fn);

  ASSERT_TRUE(result.status.IsInfeasible());
  ASSERT_FALSE(result.selected_topology_assignment.has_value());
}

TEST_F(SchedulingPolicyTest, HybridPolicyInvertedIndexAndSemantics) {
  auto make_node = [](double avail_cpu,
                      double total_cpu,
                      double avail_gpu,
                      double total_gpu,
                      const absl::flat_hash_map<std::string, double> &custom) {
    NodeResources res =
        CreateNodeResources(avail_cpu, total_cpu, 0, 0, avail_gpu, total_gpu);
    for (const auto &[k, v] : custom) {
      res.total.Set(scheduling::ResourceID(k), FixedPoint(v));
      res.SetAvailableResource(scheduling::ResourceID(k), FixedPoint(v));
    }
    return res;
  };

  const auto n_local = scheduling::NodeID("idx_local");
  const auto n_unavail = scheduling::NodeID("idx_unavail");
  const auto n_gpu = scheduling::NodeID("idx_gpu");
  const auto n_remote = scheduling::NodeID("idx_remote");

  // Node layout:
  // - n_local: non-GPU, available, has custom_wide + custom_shared
  // - n_unavail: non-GPU, unavailable CPU, has custom_wide + custom_gpu_fallback +
  //              custom_only_unavail
  // - n_gpu: GPU node, available, has custom_wide + custom_narrow + custom_gpu_fallback
  // - n_remote: non-GPU, available, has custom_wide + custom_shared
  nodes.emplace(n_local,
                make_node(10, 10, 0, 0, {{"custom_wide", 1}, {"custom_shared", 1}}));
  nodes.emplace(
      n_unavail,
      make_node(
          0,
          10,
          0,
          0,
          {{"custom_wide", 1}, {"custom_gpu_fallback", 1}, {"custom_only_unavail", 1}}));
  nodes.emplace(
      n_gpu,
      make_node(10,
                10,
                1,
                1,
                {{"custom_wide", 1}, {"custom_narrow", 1}, {"custom_gpu_fallback", 1}}));
  nodes.emplace(n_remote,
                make_node(10, 10, 0, 0, {{"custom_wide", 1}, {"custom_shared", 1}}));

  auto crm = MockClusterResourceManager(nodes);
  int alive_calls = 0;
  CompositeSchedulingPolicy policy(n_local, *crm, [&](scheduling::NodeID) {
    alive_calls++;
    return true;
  });

  // 1) Missing custom/PG resource: O(1) Infeasible with 0 is_node_alive calls even
  // with avoid_gpu_nodes=true (2-pass).
  alive_calls = 0;
  ResourceRequest missing_req =
      ResourceMapToResourceRequest({{"CPU", 1}, {"bundle_group_0_missing", 1}}, false);
  auto missing_res =
      policy.Schedule(missing_req, HybridOptions(0.5, false, false, /*avoid_gpu=*/true));
  EXPECT_TRUE(missing_res.IsInfeasible());
  EXPECT_EQ(missing_res.node_id, scheduling::NodeID::Nil());
  EXPECT_EQ(alive_calls, 0);

  // 2) Multi-resource request picks smallest candidate set (custom_narrow -> {n_gpu}).
  // With avoid_gpu_nodes=true, pass 1 checks n_gpu (filtered out as GPU) and
  // pass 2 checks n_gpu (selected) -> 2 calls total instead of 8.
  alive_calls = 0;
  ResourceRequest narrow_req = ResourceMapToResourceRequest(
      {{"CPU", 1}, {"custom_wide", 1}, {"custom_narrow", 1}}, false);
  auto narrow_res =
      policy.Schedule(narrow_req, HybridOptions(0.5, false, false, /*avoid_gpu=*/true));
  EXPECT_TRUE(narrow_res.IsScheduled());
  EXPECT_EQ(narrow_res.node_id, n_gpu);
  EXPECT_EQ(alive_calls, 2);

  // 3) Indexed resource on a feasible-but-unavailable node returns NoNodeAvailable
  // (not Infeasible) when require_node_available=true.
  alive_calls = 0;
  ResourceRequest unavail_req =
      ResourceMapToResourceRequest({{"CPU", 1}, {"custom_only_unavail", 1}}, false);
  auto unavail_res = policy.Schedule(
      unavail_req,
      HybridOptions(0.5, false, /*require_available=*/true, /*avoid_gpu=*/true));
  EXPECT_TRUE(unavail_res.IsNoNodeAvailable());
  EXPECT_EQ(alive_calls, 2);

  // 4) avoid_gpu_nodes 2-pass fallback: n_unavail (non-GPU) is unavailable, so pass 2
  // selects available GPU node n_gpu.
  ResourceRequest fallback_req =
      ResourceMapToResourceRequest({{"CPU", 1}, {"custom_gpu_fallback", 1}}, false);
  auto fallback_res =
      policy.Schedule(fallback_req, HybridOptions(0.5, false, false, /*avoid_gpu=*/true));
  EXPECT_TRUE(fallback_res.IsScheduled());
  EXPECT_EQ(fallback_res.node_id, n_gpu);

  // 5) preferred_node and force_spillback (avoid_local_node) with indexed resource.
  ResourceRequest shared_req =
      ResourceMapToResourceRequest({{"CPU", 1}, {"custom_shared", 1}}, false);
  // Default preferred_node is n_local -> picks n_local.
  auto local_res =
      policy.Schedule(shared_req, HybridOptions(0.5, /*avoid_local=*/false, false, true));
  EXPECT_TRUE(local_res.IsScheduled());
  EXPECT_EQ(local_res.node_id, n_local);
  // force_spillback=true avoids n_local -> picks n_remote.
  auto spill_res =
      policy.Schedule(shared_req, HybridOptions(0.5, /*avoid_local=*/true, false, true));
  EXPECT_TRUE(spill_res.IsScheduled());
  EXPECT_EQ(spill_res.node_id, n_remote);
  // Explicit preferred_node = n_remote -> picks n_remote.
  auto pref_opts = HybridOptions(0.5, /*avoid_local=*/false, false, true);
  pref_opts.preferred_node_id_ = n_remote.Binary();
  auto pref_res = policy.Schedule(shared_req, pref_opts);
  EXPECT_TRUE(pref_res.IsScheduled());
  EXPECT_EQ(pref_res.node_id, n_remote);

  // 6) Implicit resource (default value 1 on every node) still schedules normally.
  ResourceRequest implicit_req = ResourceMapToResourceRequest(
      {{"CPU", 1}, {std::string(kImplicitResourcePrefix) + "default_one", 0.5}}, false);
  auto implicit_res =
      policy.Schedule(implicit_req, HybridOptions(0.5, false, false, true));
  EXPECT_TRUE(implicit_res.IsScheduled());
  EXPECT_EQ(implicit_res.node_id, n_local);
}

}  // namespace raylet

}  // namespace ray
