// Copyright 2017 The Ray Authors.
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

#include "ray/gcs/gcs_placement_group_scheduler.h"

#include <gtest/gtest.h>

#include <future>
#include <list>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ray/asio/instrumented_io_context.h"
#include "ray/asio/periodical_runner.h"
#include "ray/common/placement_group.h"
#include "ray/common/test_utils.h"
#include "ray/gcs/gcs_node_manager.h"
#include "ray/gcs/gcs_placement_group.h"
#include "ray/gcs/gcs_resource_manager.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/store_client/in_memory_store_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/observability/fake_ray_event_recorder.h"
#include "ray/pubsub/fake_publisher.h"
#include "ray/pubsub/gcs_publisher.h"
#include "ray/raylet/scheduling/cluster_resource_scheduler.h"
#include "ray/raylet_rpc_client/fake_raylet_client.h"
#include "ray/util/clock.h"
#include "ray/util/counter_map.h"

namespace ray {
namespace gcs {

enum class GcsPlacementGroupStatus : int32_t {
  SUCCESS = 0,
  FAILURE = 1,
};

class GcsPlacementGroupSchedulerTest : public ::testing::Test {
 public:
  void SetUp() override {
    thread_io_service_.reset(new std::thread([this] {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_.get_executor());
      io_service_.run();
    }));
    for (int index = 0; index < 3; ++index) {
      raylet_clients_.push_back(std::make_shared<rpc::FakeRayletClient>());
    }
    gcs_table_storage_ =
        std::make_unique<GcsTableStorage>(std::make_unique<InMemoryStoreClient>());
    gcs_publisher_ =
        std::make_shared<pubsub::GcsPublisher>(std::make_unique<pubsub::FakePublisher>());
    observability_publisher_ = std::make_shared<pubsub::ObservabilityPublisher>(
        std::make_unique<pubsub::FakePublisher>());
    auto local_node_id = NodeID::FromRandom();
    cluster_resource_scheduler_ = std::make_shared<ClusterResourceScheduler>(
        PeriodicalRunner::Create(io_service_),
        scheduling::NodeID(local_node_id.Binary()),
        NodeResources(),
        /*is_node_available_fn=*/
        [](auto) { return true; },
        fake_resource_usage_gauge_,
        clock_,
        /*is_local_node_with_raylet=*/false);
    gcs_node_manager_ =
        std::make_shared<GcsNodeManager>(gcs_publisher_.get(),
                                         gcs_table_storage_.get(),
                                         io_service_,
                                         raylet_client_pool_.get(),
                                         ClusterID::Nil(),
                                         /*ray_event_recorder=*/fake_ray_event_recorder_,
                                         /*session_name=*/"",
                                         observability_publisher_.get(),
                                         clock_);
    gcs_resource_manager_ = std::make_shared<GcsResourceManager>(
        io_service_,
        cluster_resource_scheduler_->GetClusterResourceManager(),
        *gcs_node_manager_,
        local_node_id);
    store_client_ = std::make_shared<InMemoryStoreClient>();
    raylet_client_pool_ = std::make_unique<rpc::RayletClientPool>(
        [this](const rpc::Address &addr) { return raylet_clients_[addr.port()]; });
    scheduler_ =
        std::make_unique<GcsPlacementGroupScheduler>(io_service_,
                                                     *gcs_table_storage_,
                                                     *gcs_node_manager_,
                                                     *cluster_resource_scheduler_,
                                                     *raylet_client_pool_);
    counter_.reset(new CounterMap<rpc::PlacementGroupTableData::PlacementGroupState>());
  }

  void TearDown() override {
    io_service_.stop();
    thread_io_service_->join();
  }

  void WaitPlacementGroupPendingDone(int expected_count,
                                     const GcsPlacementGroupStatus status) {
    auto condition = [this, expected_count, status]() {
      absl::MutexLock lock(&placement_group_requests_mutex_);
      return status == GcsPlacementGroupStatus::SUCCESS
                 ? static_cast<int>(success_placement_groups_.size()) == expected_count
                 : static_cast<int>(failure_placement_groups_.size()) == expected_count;
    };
    EXPECT_TRUE(WaitForCondition(condition, timeout_ms_.count()));
  }

  void CheckPlacementGroupSize(int expected_count, const GcsPlacementGroupStatus status) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    if (status == GcsPlacementGroupStatus::SUCCESS) {
      ASSERT_EQ(expected_count, success_placement_groups_.size());
    } else {
      ASSERT_EQ(expected_count, failure_placement_groups_.size());
    }
  }

  void CheckEqWithPlacementGroupFront(std::shared_ptr<GcsPlacementGroup> placement_group,
                                      const GcsPlacementGroupStatus status) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    if (status == GcsPlacementGroupStatus::SUCCESS) {
      ASSERT_EQ(placement_group, success_placement_groups_.front());
    } else {
      ASSERT_EQ(placement_group, failure_placement_groups_.front());
    }
  }

  template <typename Data>
  void WaitPendingDone(const std::list<Data> &data, int expected_count) {
    auto condition = [this, &data, expected_count]() {
      absl::MutexLock lock(&placement_group_requests_mutex_);
      return static_cast<int>(data.size()) == expected_count;
    };
    EXPECT_TRUE(WaitForCondition(condition, timeout_ms_.count()));
  }

  void AddNode(const std::shared_ptr<rpc::GcsNodeInfo> &node, int cpu_num = 10) {
    (*node->mutable_resources_total())["CPU"] = cpu_num;
    gcs_node_manager_->AddNode(node);
    gcs_resource_manager_->OnNodeAdd(*node);
  }

  void RemoveNode(const std::shared_ptr<rpc::GcsNodeInfo> &node) {
    rpc::NodeDeathInfo death_info;
    gcs_node_manager_->RemoveNode(
        NodeID::FromBinary(node->node_id()), death_info, rpc::GcsNodeInfo::DEAD, 1000);
    gcs_resource_manager_->OnNodeDead(NodeID::FromBinary(node->node_id()));
  }

  void ScheduleFailedWithZeroNodeTest(rpc::PlacementStrategy strategy) {
    ASSERT_EQ(0, gcs_node_manager_->GetAllAliveNodes().size());
    auto request = GenCreatePlacementGroupRequest("", strategy);
    auto placement_group =
        std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);

    // Schedule the placement_group with zero node.
    scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
        placement_group,
        [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
          absl::MutexLock lock(&placement_group_requests_mutex_);
          failure_placement_groups_.emplace_back(std::move(placement_group));
        },
        [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
          absl::MutexLock lock(&placement_group_requests_mutex_);
          success_placement_groups_.emplace_back(std::move(placement_group));
        }});

    // The lease request should not be send and the scheduling of placement_group should
    // fail as there are no available nodes.
    ASSERT_EQ(raylet_clients_[0]->num_lease_requested, 0);
    CheckPlacementGroupSize(0, GcsPlacementGroupStatus::SUCCESS);
    CheckPlacementGroupSize(1, GcsPlacementGroupStatus::FAILURE);
    CheckEqWithPlacementGroupFront(placement_group, GcsPlacementGroupStatus::FAILURE);
  }

  void SchedulePlacementGroupSuccessTest(rpc::PlacementStrategy strategy) {
    auto node = GenNodeInfo();
    AddNode(node);
    ASSERT_EQ(1, gcs_node_manager_->GetAllAliveNodes().size());

    auto request = GenCreatePlacementGroupRequest("", strategy);
    auto placement_group =
        std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);

    // Schedule the placement_group with 1 available node, and the lease request should be
    // send to the node.
    scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
        placement_group,
        [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
          absl::MutexLock lock(&placement_group_requests_mutex_);
          failure_placement_groups_.emplace_back(std::move(placement_group));
        },
        [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
          absl::MutexLock lock(&placement_group_requests_mutex_);
          success_placement_groups_.emplace_back(std::move(placement_group));
        }});

    ASSERT_EQ(1, raylet_clients_[0]->num_lease_requested);
    ASSERT_EQ(1, raylet_clients_[0]->lease_callbacks.size());
    ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
    WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
    ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
    WaitPlacementGroupPendingDone(0, GcsPlacementGroupStatus::FAILURE);
    WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
    CheckEqWithPlacementGroupFront(placement_group, GcsPlacementGroupStatus::SUCCESS);
  }

  void ReschedulingWhenNodeAddTest(rpc::PlacementStrategy strategy) {
    AddNode(GenNodeInfo(0), 1);
    auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                  bool is_insfeasble) {
      absl::MutexLock lock(&placement_group_requests_mutex_);
      failure_placement_groups_.emplace_back(std::move(placement_group));
    };
    auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
      absl::MutexLock lock(&placement_group_requests_mutex_);
      success_placement_groups_.emplace_back(std::move(placement_group));
    };

    // Failed to schedule the placement group, because the node resources is not enough.
    auto request = GenCreatePlacementGroupRequest("", strategy);
    auto placement_group =
        std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
    scheduler_->ScheduleUnplacedBundles(
        SchedulePgRequest{placement_group, failure_handler, success_handler});
    WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
    CheckPlacementGroupSize(0, GcsPlacementGroupStatus::SUCCESS);

    // A new node is added, and the rescheduling is successful.
    AddNode(GenNodeInfo(0), 2);
    scheduler_->ScheduleUnplacedBundles(
        SchedulePgRequest{placement_group, failure_handler, success_handler});
    ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
    WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
    ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
    WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
  }

  bool EnsureClusterResourcesAreNotInUse() {
    const auto &cluster_resource_manager =
        cluster_resource_scheduler_->GetClusterResourceManager();
    auto resource_view_before_scheduling = cluster_resource_manager.GetResourceView();
    // Make sure the resources are not used.
    for (const auto &[node_id, node] : resource_view_before_scheduling) {
      if (node.GetLocalView().total != node.GetLocalView().GetAvailable()) {
        return false;
      }
    }
    return true;
  }

  void ScheduleUnplacedBundles(
      const std::shared_ptr<GcsPlacementGroup> &placement_group) {
    scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
        placement_group,
        [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
          absl::MutexLock lock(&placement_group_requests_mutex_);
          failure_placement_groups_.emplace_back(std::move(placement_group));
        },
        [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
          absl::MutexLock lock(&placement_group_requests_mutex_);
          success_placement_groups_.emplace_back(std::move(placement_group));
        }});
  }

  void GrantPrepareBundleResources(const std::pair<bool, Status> &grant0,
                                   const std::pair<bool, Status> &grant1) {
    // node0 grants the schedule request.
    ASSERT_TRUE(
        raylet_clients_[0]->GrantPrepareBundleResources(grant0.first, grant0.second));

    // node1 is dead and the callback of status is Status::IOError
    ASSERT_TRUE(
        raylet_clients_[1]->GrantPrepareBundleResources(grant1.first, grant1.second));
  }

  void GrantCommitBundleResources(const Status &grant0, const Status &grant1) {
    WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
    // node0 grants the schedule request.
    ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources(grant0));

    WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
    // node1 is dead and the callback of status is Status::IOError
    ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources(grant1));
  }

  // Apply a raylet ray-syncer ResourceView broadcast through the same entrypoint
  // ConsumeSyncMessages uses, updating GCS's view of the node to match the
  // raylet's reported state.
  void ApplyRayletResourceView(const NodeID &node_id,
                               double available_cpu,
                               double total_cpu) {
    rpc::syncer::ResourceViewSyncMessage msg;
    (*msg.mutable_resources_available())["CPU"] = available_cpu;
    (*msg.mutable_resources_total())["CPU"] = total_cpu;
    gcs_resource_manager_->UpdateFromResourceView(node_id, msg);
  }

  double GcsAvailableCpu(const NodeID &node_id) {
    return cluster_resource_scheduler_->GetClusterResourceManager()
        .GetNodeResources(scheduling::NodeID(node_id.Binary()))
        .GetAvailableSum(scheduling::ResourceID::CPU())
        .Double();
  }

  std::shared_ptr<GcsPlacementGroup> MakeStrictPackPlacementGroup(int bundles_count,
                                                                  double cpu_per_bundle) {
    auto request = GenCreatePlacementGroupRequest(
        /*name=*/"", rpc::PlacementStrategy::STRICT_PACK, bundles_count, cpu_per_bundle);
    return std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
  }

  // Adds a node whose "zone" label is `zone`. Its fake raylet client is
  // raylet_clients_[port].
  std::shared_ptr<rpc::GcsNodeInfo> AddNodeInZone(uint16_t port,
                                                  const std::string &zone,
                                                  int cpu_num) {
    auto node = GenNodeInfo(port);
    (*node->mutable_labels())["zone"] = zone;
    AddNode(node, cpu_num);
    return node;
  }

  // Returns the node IDs of the bundles of `placement_group`, nil for unplaced ones.
  std::vector<NodeID> BundleNodeIds(const GcsPlacementGroup &placement_group) {
    std::vector<NodeID> node_ids;
    for (const auto &bundle : placement_group.GetPlacementGroupTableData().bundles()) {
      node_ids.push_back(NodeID::FromBinary(bundle.node_id()));
    }
    return node_ids;
  }

  // Makes a placement group whose bundles all carry `label_selector`, with one fallback
  // option for each entry of `fallback_label_selectors`. Every bundle of an option
  // carries that entry.
  std::shared_ptr<GcsPlacementGroup> MakePlacementGroupWithFallback(
      rpc::PlacementStrategy strategy,
      int bundles_count,
      double cpu_per_bundle,
      const std::unordered_map<std::string, std::string> &label_selector,
      const std::vector<std::unordered_map<std::string, std::string>>
          &fallback_label_selectors) {
    std::vector<std::unordered_map<std::string, double>> bundles(
        bundles_count, {{"CPU", cpu_per_bundle}});
    std::vector<std::unordered_map<std::string, std::string>> bundle_label_selector(
        bundles_count, label_selector);
    std::vector<std::vector<std::unordered_map<std::string, std::string>>>
        fallback_strategy;
    for (const auto &fallback_label_selector : fallback_label_selectors) {
      fallback_strategy.emplace_back(bundles_count, fallback_label_selector);
    }
    const auto job_id = JobID::FromInt(1);
    PlacementGroupSpecBuilder builder;
    builder.SetPlacementGroupSpec(PlacementGroupID::Of(job_id),
                                  /*name=*/"",
                                  bundles,
                                  strategy,
                                  /*is_detached=*/false,
                                  /*soft_target_node_id=*/NodeID::Nil(),
                                  job_id,
                                  /*creator_actor_id=*/ActorID::Nil(),
                                  /*is_creator_detached_actor=*/false,
                                  bundle_label_selector,
                                  /*topology_strategy=*/{},
                                  fallback_strategy);
    rpc::CreatePlacementGroupRequest request;
    *request.mutable_placement_group_spec() = builder.Build().GetMessage();
    return std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
  }

 protected:
  const std::chrono::milliseconds timeout_ms_{6000};
  absl::Mutex placement_group_requests_mutex_;
  std::unique_ptr<std::thread> thread_io_service_;
  instrumented_io_context io_service_;
  std::shared_ptr<InMemoryStoreClient> store_client_;

  std::vector<std::shared_ptr<rpc::FakeRayletClient>> raylet_clients_;
  std::shared_ptr<GcsResourceManager> gcs_resource_manager_;
  ray::Clock clock_;
  std::shared_ptr<ClusterResourceScheduler> cluster_resource_scheduler_;
  std::shared_ptr<GcsNodeManager> gcs_node_manager_;
  observability::FakeRayEventRecorder fake_ray_event_recorder_;
  ray::observability::FakeGauge fake_resource_usage_gauge_;
  std::unique_ptr<GcsPlacementGroupScheduler> scheduler_;
  std::vector<std::shared_ptr<GcsPlacementGroup>> success_placement_groups_
      ABSL_GUARDED_BY(placement_group_requests_mutex_);
  std::vector<std::shared_ptr<GcsPlacementGroup>> failure_placement_groups_
      ABSL_GUARDED_BY(placement_group_requests_mutex_);
  std::shared_ptr<pubsub::GcsPublisher> gcs_publisher_;
  std::shared_ptr<pubsub::ObservabilityPublisher> observability_publisher_;
  std::shared_ptr<GcsTableStorage> gcs_table_storage_;
  std::unique_ptr<rpc::RayletClientPool> raylet_client_pool_;
  std::shared_ptr<CounterMap<rpc::PlacementGroupTableData::PlacementGroupState>> counter_;
};

TEST_F(GcsPlacementGroupSchedulerTest, TestSpreadScheduleFailedWithZeroNode) {
  ScheduleFailedWithZeroNodeTest(rpc::PlacementStrategy::SPREAD);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPackScheduleFailedWithZeroNode) {
  ScheduleFailedWithZeroNodeTest(rpc::PlacementStrategy::PACK);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictPackScheduleFailedWithZeroNode) {
  ScheduleFailedWithZeroNodeTest(rpc::PlacementStrategy::STRICT_PACK);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictSpreadScheduleFailedWithZeroNode) {
  ScheduleFailedWithZeroNodeTest(rpc::PlacementStrategy::STRICT_SPREAD);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestSpreadSchedulePlacementGroupSuccess) {
  SchedulePlacementGroupSuccessTest(rpc::PlacementStrategy::SPREAD);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPackSchedulePlacementGroupSuccess) {
  SchedulePlacementGroupSuccessTest(rpc::PlacementStrategy::PACK);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictPackSchedulePlacementGroupSuccess) {
  SchedulePlacementGroupSuccessTest(rpc::PlacementStrategy::STRICT_PACK);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestSchedulePlacementGroupReplyFailure) {
  auto node = GenNodeInfo();
  AddNode(node);
  ASSERT_EQ(1, gcs_node_manager_->GetAllAliveNodes().size());

  auto request = GenCreatePlacementGroupRequest();
  auto placement_group =
      std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);

  // Schedule the placement_group with 1 available node, and the lease request should be
  // send to the node.
  scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
      placement_group,
      [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        failure_placement_groups_.emplace_back(std::move(placement_group));
      },
      [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        success_placement_groups_.emplace_back(std::move(placement_group));
      }});

  ASSERT_EQ(1, raylet_clients_[0]->num_lease_requested);
  ASSERT_EQ(1, raylet_clients_[0]->lease_callbacks.size());

  // Reply failure, so the placement group scheduling failed.
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources(false));

  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
  WaitPlacementGroupPendingDone(0, GcsPlacementGroupStatus::SUCCESS);
  CheckEqWithPlacementGroupFront(placement_group, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestSpreadStrategyResourceCheck) {
  auto node = GenNodeInfo(0);
  AddNode(node, 2);
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto request = GenCreatePlacementGroupRequest("", rpc::PlacementStrategy::SPREAD, 3, 2);
  auto placement_group =
      std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  // The node resource is not enough, scheduling failed.
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  // The node resource is not enough, scheduling failed.
  WaitPlacementGroupPendingDone(2, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestSchedulePlacementGroupReturnResource) {
  auto node = GenNodeInfo();
  AddNode(node);
  ASSERT_EQ(1, gcs_node_manager_->GetAllAliveNodes().size());

  auto request = GenCreatePlacementGroupRequest();
  auto placement_group =
      std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);

  // Schedule the placement_group with 1 available node, and the lease request should be
  // send to the node.
  scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
      placement_group,
      [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        failure_placement_groups_.emplace_back(std::move(placement_group));
      },
      [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        success_placement_groups_.emplace_back(std::move(placement_group));
      }});

  ASSERT_EQ(1, raylet_clients_[0]->num_lease_requested);
  ASSERT_EQ(1, raylet_clients_[0]->lease_callbacks.size());
  // Failed to create these two bundles.
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources(false));
  ASSERT_EQ(0, raylet_clients_[0]->num_remove_pg_bundles_requested);
  // Reply the placement_group creation request, then the placement_group should be
  // scheduled successfully.
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
  WaitPlacementGroupPendingDone(0, GcsPlacementGroupStatus::SUCCESS);
  CheckEqWithPlacementGroupFront(placement_group, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictPackStrategyBalancedScheduling) {
  AddNode(GenNodeInfo(0));
  AddNode(GenNodeInfo(1));
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  // Schedule placement group, it will be evenly distributed over the two nodes.
  int node_select_count[2] = {0, 0};
  int node_commit_count[2] = {0, 0};
  int node_index = 0;
  for (int index = 0; index < 10; ++index) {
    auto request =
        GenCreatePlacementGroupRequest("", rpc::PlacementStrategy::STRICT_PACK);
    auto placement_group =
        std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
    scheduler_->ScheduleUnplacedBundles(
        SchedulePgRequest{placement_group, failure_handler, success_handler});

    node_index = !raylet_clients_[0]->lease_callbacks.empty() ? 0 : 1;
    ++node_select_count[node_index];
    node_commit_count[node_index] += 1;
    ASSERT_TRUE(raylet_clients_[node_index]->GrantPrepareBundleResources());
    WaitPendingDone(raylet_clients_[node_index]->commit_callbacks, 1);
    ASSERT_TRUE(raylet_clients_[node_index]->GrantCommitBundleResources());
    auto condition = [this, node_index, node_commit_count]() {
      return raylet_clients_[node_index]->num_commit_requested ==
             node_commit_count[node_index];
    };
    EXPECT_TRUE(WaitForCondition(condition, timeout_ms_.count()));
  }
  WaitPlacementGroupPendingDone(10, GcsPlacementGroupStatus::SUCCESS);

  ASSERT_EQ(node_select_count[0], 5);
  ASSERT_EQ(node_select_count[1], 5);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictPackStrategyReschedulingWhenNodeAdd) {
  ReschedulingWhenNodeAddTest(rpc::PlacementStrategy::STRICT_PACK);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictPackStrategyResourceCheck) {
  auto node0 = GenNodeInfo(0);
  AddNode(node0);
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto request = GenCreatePlacementGroupRequest("", rpc::PlacementStrategy::STRICT_PACK);
  auto placement_group =
      std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  // Node1 has less number of bundles, but it doesn't satisfy the resource
  // requirement. In this case, the bundles should be scheduled on Node0.
  auto node1 = GenNodeInfo(1);
  AddNode(node1, 1);
  auto create_placement_group_request2 =
      GenCreatePlacementGroupRequest("", rpc::PlacementStrategy::STRICT_PACK);
  auto placement_group2 = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request2, "", counter_, clock_);
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group2, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(2, GcsPlacementGroupStatus::SUCCESS);
}

TEST_F(GcsPlacementGroupSchedulerTest, DestroyPlacementGroup) {
  auto node = GenNodeInfo();
  AddNode(node);
  ASSERT_EQ(1, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement_group with 1 available node, and the lease request should be
  // send to the node.
  scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
      placement_group,
      [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        failure_placement_groups_.emplace_back(std::move(placement_group));
      },
      [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        success_placement_groups_.emplace_back(std::move(placement_group));
      }});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(0, GcsPlacementGroupStatus::FAILURE);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
  const auto &placement_group_id = placement_group->GetPlacementGroupID();
  scheduler_->DestroyPlacementGroupBundleResourcesIfExists(placement_group_id);
  // Both bundles land on the same node, so GCS sends a single batched Cancel
  // RPC carrying both bundle specs.
  ASSERT_TRUE(raylet_clients_[0]->GrantRemovePlacementGroupBundles());
  ASSERT_EQ(raylet_clients_[0]->num_bundles_removed, 2);
  // Subsequent destroy request should not do anything.
  scheduler_->DestroyPlacementGroupBundleResourcesIfExists(placement_group_id);
  ASSERT_FALSE(raylet_clients_[0]->GrantRemovePlacementGroupBundles());
}

TEST_F(GcsPlacementGroupSchedulerTest, DestroyCancelledPlacementGroup) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);
  const auto &placement_group_id = placement_group->GetPlacementGroupID();

  // Schedule the placement_group with 1 available node, and the lease request should be
  // send to the node.
  scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
      placement_group,
      [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        failure_placement_groups_.emplace_back(std::move(placement_group));
      },
      [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        success_placement_groups_.emplace_back(std::move(placement_group));
      }});

  // Now, cancel the schedule request.
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  scheduler_->MarkScheduleCancelled(placement_group_id);
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[0]->GrantRemovePlacementGroupBundles());
  ASSERT_TRUE(raylet_clients_[1]->GrantRemovePlacementGroupBundles());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, PlacementGroupCancelledDuringCommit) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);
  const auto &placement_group_id = placement_group->GetPlacementGroupID();

  // Schedule the placement_group with 1 available node, and the lease request should be
  // send to the node.
  scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
      placement_group,
      [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        failure_placement_groups_.emplace_back(std::move(placement_group));
      },
      [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        success_placement_groups_.emplace_back(std::move(placement_group));
      }});

  // Now, cancel the schedule request.
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  // Here: PG is PREPARED. Grant 1 commit and then cancel.
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  scheduler_->MarkScheduleCancelled(placement_group_id);
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  ASSERT_TRUE(raylet_clients_[0]->GrantRemovePlacementGroupBundles());
  ASSERT_TRUE(raylet_clients_[1]->GrantRemovePlacementGroupBundles());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, PlacementGroupCancelledDuringPreparedPut) {
  // After a PG is prepared by all nodes, GCS writes to Redis then commit-all.
  // If a Cancel is happening during prepare, or during the Redis write, i.e. before the
  // commit-all is called, the PG should be removed and no commits should be sent.
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group successfully.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  scheduler_->MarkScheduleCancelled(placement_group->GetPlacementGroupID());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());

  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);

  // Make sure the commit requests are not sent.
  ASSERT_EQ(raylet_clients_[0]->commit_callbacks.size(), 0);
  ASSERT_EQ(raylet_clients_[1]->commit_callbacks.size(), 0);

  // Raylet receives the cancel request.
  ASSERT_TRUE(raylet_clients_[0]->GrantRemovePlacementGroupBundles());
  ASSERT_TRUE(raylet_clients_[1]->GrantRemovePlacementGroupBundles());

  // Make sure there's no more bundles on nodes.
  auto bundles_on_node0 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node0->node_id()));
  ASSERT_EQ(0, bundles_on_node0.size());
  auto bundles_on_node1 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node1->node_id()));
  ASSERT_EQ(0, bundles_on_node1.size());
}

TEST_F(GcsPlacementGroupSchedulerTest,
       ReschedulingPlacementGroupCancelledDuringPreparedPut) {
  // Tests that a placement group that is cancelled while one of its bundles is being
  // rescheduled, after the bundle is prepared but before the commit starts, releases
  // both that bundle and the bundle that stayed committed.
  AddNode(GenNodeInfo(0));
  AddNode(GenNodeInfo(1));
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      GenCreatePlacementGroupRequest(), "", counter_, clock_);
  ScheduleUnplacedBundles(placement_group);
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  GrantCommitBundleResources(Status::OK(), Status::OK());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  // Reschedule the first bundle, as when its node dies.
  auto bundle = placement_group->GetMutableBundle(0);
  scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(bundle->node_id()));
  bundle->clear_node_id();
  // Block the io context: the commit starts from the callback of a table write, which
  // runs on it.
  std::promise<void> release;
  std::future<void> released = release.get_future();
  io_service_.post([&released]() { released.wait(); }, "BlockIOContextForTest");
  ScheduleUnplacedBundles(placement_group);
  EXPECT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources() ||
              raylet_clients_[1]->GrantPrepareBundleResources());
  scheduler_->MarkScheduleCancelled(placement_group->GetPlacementGroupID());
  release.set_value();

  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
  ASSERT_EQ(
      raylet_clients_[0]->num_bundles_removed + raylet_clients_[1]->num_bundles_removed,
      2);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPackStrategyReschedulingWhenNodeAdd) {
  ReschedulingWhenNodeAddTest(rpc::PlacementStrategy::PACK);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPackStrategyLargeBundlesScheduling) {
  AddNode(GenNodeInfo(0));
  AddNode(GenNodeInfo(1));
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  // Schedule placement group which has large bundles.
  // One node does not have enough resources, so we will divide bundles to two nodes.
  auto request = GenCreatePlacementGroupRequest("", rpc::PlacementStrategy::PACK, 15);
  auto placement_group =
      std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  // Prepared resource is batched!
  ASSERT_EQ(raylet_clients_[0]->num_lease_requested, 1);
  ASSERT_EQ(raylet_clients_[1]->num_lease_requested, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  // Wait until all resources are prepared.
  WaitPendingDone(raylet_clients_[0]->commit_callbacks,
                  raylet_clients_[0]->num_lease_requested);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks,
                  raylet_clients_[1]->num_lease_requested);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictSpreadRescheduleWhenNodeDead) {
  int node_count = 3;
  for (int index = 0; index < node_count; ++index) {
    auto node = GenNodeInfo(index);
    AddNode(node);
  }
  ASSERT_EQ(3, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request =
      GenCreatePlacementGroupRequest("pg1", rpc::PlacementStrategy::STRICT_SPREAD);
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group successfully.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  // Prepare bundle resources.
  for (int index = 0; index < node_count; ++index) {
    raylet_clients_[index]->GrantPrepareBundleResources();
  }
  auto condition = [this]() {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    return static_cast<int>(raylet_clients_[0]->commit_callbacks.size() +
                            raylet_clients_[1]->commit_callbacks.size() +
                            raylet_clients_[2]->commit_callbacks.size()) == 2;
  };
  EXPECT_TRUE(WaitForCondition(condition, timeout_ms_.count()));

  // Filter out the nodes not scheduled by this placement group.
  int node_index_not_scheduled = -1;
  for (int index = 0; index < node_count; ++index) {
    if (raylet_clients_[index]->commit_callbacks.empty()) {
      node_index_not_scheduled = index;
      break;
    }
  }
  RAY_CHECK(node_index_not_scheduled != -1);

  // Commit bundle resources.
  for (int index = 0; index < node_count; ++index) {
    raylet_clients_[index]->GrantCommitBundleResources();
  }
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  // One node is dead, reschedule the placement group.
  auto bundle_on_dead_node = placement_group->GetMutableBundle(0);
  bundle_on_dead_node->clear_node_id();
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  // Prepare bundle resources.
  for (int index = 0; index < node_count; ++index) {
    raylet_clients_[index]->GrantPrepareBundleResources();
  }

  // Check the placement group scheduling results.
  auto commit_ready = [this, node_index_not_scheduled]() {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    return raylet_clients_[node_index_not_scheduled]->commit_callbacks.size() == 1;
  };
  EXPECT_TRUE(WaitForCondition(commit_ready, timeout_ms_.count()));

  // Commit bundle resources.
  for (int index = 0; index < node_count; ++index) {
    raylet_clients_[index]->GrantCommitBundleResources();
  }
  WaitPlacementGroupPendingDone(2, GcsPlacementGroupStatus::SUCCESS);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestStrictSpreadStrategyResourceCheck) {
  auto node0 = GenNodeInfo(0);
  AddNode(node0);
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto request =
      GenCreatePlacementGroupRequest("", rpc::PlacementStrategy::STRICT_SPREAD, 2, 2);
  auto placement_group =
      std::make_shared<GcsPlacementGroup>(request, "", counter_, clock_);
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  // The number of nodes is less than the number of bundles, scheduling failed.
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);

  // Node1 resource is insufficient, scheduling failed.
  auto node1 = GenNodeInfo(1);
  AddNode(node1, 1);
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  WaitPlacementGroupPendingDone(2, GcsPlacementGroupStatus::FAILURE);

  // The node2 resource is enough and the scheduling is successful.
  auto node2 = GenNodeInfo(2);
  AddNode(node2);
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[2]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[2]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  ASSERT_TRUE(raylet_clients_[2]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestBundleLocationIndex) {
  BundleLocationIndex bundle_location_index;
  /// Generate data.
  const auto node1 = NodeID::FromRandom();
  const auto node2 = NodeID::FromRandom();
  rpc::CreatePlacementGroupRequest request_pg1 = GenCreatePlacementGroupRequest("pg1");
  const auto pg1_id = PlacementGroupID::FromBinary(
      request_pg1.placement_group_spec().placement_group_id());
  const std::shared_ptr<BundleSpecification> bundle_node1_pg1 =
      std::make_shared<BundleSpecification>(
          BundleSpecification(request_pg1.placement_group_spec().bundles(0)));
  const std::shared_ptr<BundleSpecification> bundle_node2_pg1 =
      std::make_shared<BundleSpecification>(
          BundleSpecification(request_pg1.placement_group_spec().bundles(1)));
  std::shared_ptr<BundleLocations> bundle_locations_pg1 =
      std::make_shared<BundleLocations>();
  (*bundle_locations_pg1)
      .emplace(bundle_node1_pg1->BundleId(), std::make_pair(node1, bundle_node1_pg1));
  (*bundle_locations_pg1)
      .emplace(bundle_node2_pg1->BundleId(), std::make_pair(node2, bundle_node2_pg1));

  rpc::CreatePlacementGroupRequest request_pg2 = GenCreatePlacementGroupRequest("pg2");
  const auto pg2_id = PlacementGroupID::FromBinary(
      request_pg2.placement_group_spec().placement_group_id());
  const std::shared_ptr<BundleSpecification> bundle_node1_pg2 =
      std::make_shared<BundleSpecification>(
          BundleSpecification(request_pg2.placement_group_spec().bundles(0)));
  const std::shared_ptr<BundleSpecification> bundle_node2_pg2 =
      std::make_shared<BundleSpecification>(
          BundleSpecification(request_pg2.placement_group_spec().bundles(1)));
  std::shared_ptr<BundleLocations> bundle_locations_pg2 =
      std::make_shared<BundleLocations>();
  (*bundle_locations_pg2)[bundle_node1_pg2->BundleId()] =
      std::make_pair(node1, bundle_node1_pg2);
  (*bundle_locations_pg2)[bundle_node2_pg2->BundleId()] =
      std::make_pair(node2, bundle_node2_pg2);

  // Test Addition.
  bundle_location_index.AddBundleLocations(pg1_id, bundle_locations_pg1);
  bundle_location_index.AddBundleLocations(pg2_id, bundle_locations_pg2);

  /// Test Get works
  auto bundle_locations = bundle_location_index.GetBundleLocations(pg1_id).value();
  ASSERT_EQ((*bundle_locations).size(), 2);
  ASSERT_TRUE((*bundle_locations).contains(bundle_node1_pg1->BundleId()));
  ASSERT_TRUE((*bundle_locations).contains(bundle_node2_pg1->BundleId()));
  // Make sure pg2 is not in the bundle locations
  ASSERT_FALSE((*bundle_locations).contains(bundle_node2_pg2->BundleId()));

  auto bundle_locations2 = bundle_location_index.GetBundleLocations(pg2_id).value();
  ASSERT_EQ((*bundle_locations2).size(), 2);
  ASSERT_TRUE((*bundle_locations2).contains(bundle_node1_pg2->BundleId()));
  ASSERT_TRUE((*bundle_locations2).contains(bundle_node2_pg2->BundleId()));

  auto bundle_on_node1 = bundle_location_index.GetBundleLocationsOnNode(node1).value();
  ASSERT_EQ((*bundle_on_node1).size(), 2);
  ASSERT_TRUE((*bundle_on_node1).contains(bundle_node1_pg1->BundleId()));
  ASSERT_TRUE((*bundle_on_node1).contains(bundle_node1_pg2->BundleId()));

  auto bundle_on_node2 = bundle_location_index.GetBundleLocationsOnNode(node2).value();
  ASSERT_EQ((*bundle_on_node2).size(), 2);
  ASSERT_TRUE((*bundle_on_node2).contains(bundle_node2_pg1->BundleId()));
  ASSERT_TRUE((*bundle_on_node2).contains(bundle_node2_pg2->BundleId()));

  /// Test Erase works
  bundle_location_index.Erase(pg1_id);
  ASSERT_FALSE(bundle_location_index.GetBundleLocations(pg1_id).has_value());
  ASSERT_EQ(bundle_location_index.GetBundleLocations(pg2_id).value()->size(), 2);
  bundle_location_index.Erase(node1);
  ASSERT_FALSE(bundle_location_index.GetBundleLocationsOnNode(node1).has_value());
  ASSERT_EQ(bundle_location_index.GetBundleLocations(pg2_id).value()->size(), 1);
  ASSERT_EQ(bundle_location_index.GetBundleLocationsOnNode(node2).value()->size(), 1);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestNodeDeadDuringPreparingResources) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group.
  // One node is dead, so one bundle failed to schedule.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    ASSERT_EQ(placement_group->GetUnplacedBundles().size(), 2);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  RemoveNode(node1);
  // This should fail because the node is dead.
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources(false));
  ASSERT_EQ(raylet_clients_[0]->commit_callbacks.size(), 0);
  ASSERT_EQ(raylet_clients_[1]->commit_callbacks.size(), 0);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest,
       TestNodeDeadDuringPreparingResourcesRaceCondition) {
  // This covers the scnario where the node is dead right after raylet sends a success
  // response.
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group.
  // One node is dead, so one bundle failed to schedule.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    ASSERT_EQ(placement_group->GetUnplacedBundles().size(), 1);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  RemoveNode(node1);
  // If node is dead right after raylet succeds to create a bundle, it will reply that
  // the request has been succeed. In this case, we should just treating like a committed
  // bundle that is just removed.
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  // This won't send a commit request because a node is dead.
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 0);
  ASSERT_FALSE(raylet_clients_[1]->GrantCommitBundleResources());
  // In this case, we treated the placement group creation successful. Instead,
  // we will reschedule them.
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestNodeDeadBeforeCommittingResources) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group.
  // One node is dead, so one bundle failed to schedule.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    ASSERT_EQ(placement_group->GetUnplacedBundles().size(), 1);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  // node1 dead right after prepare succeeded. To simulate gcs_placement_group_scheduler
  // finding the node dead before it tries to commit all nodes, we remove node *before*
  // the prepare requests are done.
  RemoveNode(node1);
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());

  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);

  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestNodeErrorDuringCommittingResources) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group.
  // One node is dead, so one bundle failed to schedule.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    ASSERT_EQ(placement_group->GetUnplacedBundles().size(), 1);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  // node1 is experiencing transient connection failure.
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources(
      ray::Status::RpcError("unavailable", grpc::StatusCode::UNAVAILABLE)));
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestNodeDeadBeforeSuccessfulCommitReply) {
  auto node = GenNodeInfo(0);
  const auto node_id = NodeID::FromBinary(node->node_id());
  AddNode(node);

  auto placement_group =
      MakeStrictPackPlacementGroup(/*bundles_count=*/2, /*cpu_per_bundle=*/1);
  ScheduleUnplacedBundles(placement_group);
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);

  // The node is removed while the commit RPC is in flight.
  // GcsPlacementGroupManager::OnNodeDead only reschedules bundles returned by
  // GetAndRemoveBundlesOnNode, and none are committed yet.
  RemoveNode(node);
  ASSERT_TRUE(scheduler_->GetAndRemoveBundlesOnNode(node_id).empty());

  // The raylet replied OK before shutting down.
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources(Status::OK()));

  CheckPlacementGroupSize(0, GcsPlacementGroupStatus::SUCCESS);
  CheckPlacementGroupSize(1, GcsPlacementGroupStatus::FAILURE);
  ASSERT_EQ(placement_group->GetUnplacedBundles().size(), 2);

  // The bundles are rescheduled onto a new node, so removing the placement group must
  // release them there instead of on the dead node.
  auto node1 = GenNodeInfo(1);
  const auto node1_id = NodeID::FromBinary(node1->node_id());
  AddNode(node1);
  ScheduleUnplacedBundles(placement_group);
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  CheckPlacementGroupSize(1, GcsPlacementGroupStatus::SUCCESS);
  ASSERT_TRUE(scheduler_->GetBundlesOnNode(node_id).empty());
  auto bundles_on_node1 = scheduler_->GetBundlesOnNode(node1_id);
  ASSERT_EQ(bundles_on_node1[placement_group->GetPlacementGroupID()].size(), 2);

  scheduler_->DestroyPlacementGroupBundleResourcesIfExists(
      placement_group->GetPlacementGroupID());
  ASSERT_TRUE(raylet_clients_[1]->GrantRemovePlacementGroupBundles());
  ASSERT_EQ(raylet_clients_[1]->num_bundles_removed, 2);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestNodeDeadBeforeOtherCommitRepliesReturn) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  const auto node0_id = NodeID::FromBinary(node0->node_id());
  const auto node1_id = NodeID::FromBinary(node1->node_id());
  AddNode(node0);
  AddNode(node1);

  auto placement_group = std::make_shared<GcsPlacementGroup>(
      GenCreatePlacementGroupRequest("", rpc::PlacementStrategy::STRICT_SPREAD),
      "",
      counter_,
      clock_);
  ScheduleUnplacedBundles(placement_group);
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);

  // node0 commits successfully, then dies while node1's commit is still in flight.
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources(Status::OK()));
  RemoveNode(node0);
  ASSERT_TRUE(scheduler_->GetAndRemoveBundlesOnNode(node0_id).empty());

  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources(Status::OK()));

  CheckPlacementGroupSize(0, GcsPlacementGroupStatus::SUCCESS);
  CheckPlacementGroupSize(1, GcsPlacementGroupStatus::FAILURE);
  ASSERT_EQ(placement_group->GetUnplacedBundles().size(), 1);
  ASSERT_TRUE(scheduler_->GetBundlesOnNode(node0_id).empty());
  auto bundles_on_node1 = scheduler_->GetBundlesOnNode(node1_id);
  ASSERT_EQ(bundles_on_node1[placement_group->GetPlacementGroupID()].size(), 1);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestNodeDeadDuringRescheduling) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group successfully.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  auto bundles_on_node0 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node0->node_id()));
  ASSERT_EQ(1, bundles_on_node0.size());
  auto bundles_on_node1 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node1->node_id()));
  ASSERT_EQ(1, bundles_on_node1.size());
  // All nodes are dead, reschedule the placement group.
  placement_group->GetMutableBundle(0)->clear_node_id();
  placement_group->GetMutableBundle(1)->clear_node_id();
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  // Before prepare requests are done, suppose a node is dead.
  RemoveNode(node1);
  // This should fail since the node is dead.
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources(false));
  // Make sure the commit requests are not sent.
  ASSERT_EQ(raylet_clients_[0]->commit_callbacks.size(), 0);
  ASSERT_EQ(raylet_clients_[1]->commit_callbacks.size(), 0);

  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPGCancelledDuringReschedulingCommit) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group successfully.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  auto bundles_on_node0 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node0->node_id()));
  ASSERT_EQ(1, bundles_on_node0.size());
  auto bundles_on_node1 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node1->node_id()));
  ASSERT_EQ(1, bundles_on_node1.size());
  // All nodes are dead, reschedule the placement group.
  placement_group->GetMutableBundle(0)->clear_node_id();
  placement_group->GetMutableBundle(1)->clear_node_id();
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  // Rescheduling happening.
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  // Make sure the commit requests are not sent.
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  // Cancel the placement group scheduling before commit requests are granted.
  scheduler_->MarkScheduleCancelled(placement_group->GetPlacementGroupID());
  // After commits are granted the placement group will be removed.
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPGCancelledDuringReschedulingCommitPrepare) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement group successfully.
  auto failure_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group,
                                bool is_insfeasble) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  auto bundles_on_node0 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node0->node_id()));
  ASSERT_EQ(1, bundles_on_node0.size());
  auto bundles_on_node1 =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node1->node_id()));
  ASSERT_EQ(1, bundles_on_node1.size());
  // All nodes are dead, reschedule the placement group.
  placement_group->GetMutableBundle(0)->clear_node_id();
  placement_group->GetMutableBundle(1)->clear_node_id();
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{placement_group, failure_handler, success_handler});

  // Rescheduling happening.
  // Cancel the placement group scheduling before prepare requests are granted.
  scheduler_->MarkScheduleCancelled(placement_group->GetPlacementGroupID());
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  // Make sure the commit requests are not sent.
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 0);
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 0);
  // Make sure the placement group creation has failed.
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestReleaseUnusedBundles) {
  SchedulePlacementGroupSuccessTest(rpc::PlacementStrategy::SPREAD);
  absl::flat_hash_map<NodeID, std::vector<rpc::Bundle>> node_to_bundle;
  scheduler_->ReleaseUnusedBundles(node_to_bundle);
  ASSERT_EQ(1, raylet_clients_[0]->num_release_unused_bundles_requested);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestInitialize) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  ASSERT_EQ(2, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);
  placement_group->GetMutableBundle(0)->set_node_id(node0->node_id());
  placement_group->GetMutableBundle(1)->set_node_id(node1->node_id());

  absl::flat_hash_map<PlacementGroupID, std::vector<std::shared_ptr<BundleSpecification>>>
      group_to_bundles;
  group_to_bundles[placement_group->GetPlacementGroupID()].emplace_back(
      std::make_shared<BundleSpecification>(*placement_group->GetMutableBundle(0)));
  group_to_bundles[placement_group->GetPlacementGroupID()].emplace_back(
      std::make_shared<BundleSpecification>(*placement_group->GetMutableBundle(1)));
  scheduler_->Initialize(group_to_bundles, /*prepared_pgs=*/{});

  auto bundles =
      scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node0->node_id()));
  ASSERT_EQ(1, bundles.size());
  ASSERT_EQ(1, bundles[placement_group->GetPlacementGroupID()].size());
  ASSERT_EQ(0, bundles[placement_group->GetPlacementGroupID()][0]);

  bundles = scheduler_->GetAndRemoveBundlesOnNode(NodeID::FromBinary(node1->node_id()));
  ASSERT_EQ(1, bundles.size());
  ASSERT_EQ(1, bundles[placement_group->GetPlacementGroupID()].size());
  ASSERT_EQ(1, bundles[placement_group->GetPlacementGroupID()][0]);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPrepareFromDeadNodes) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);

  // Make sure the cluster resources are not in use.
  ASSERT_TRUE(EnsureClusterResourcesAreNotInUse());

  // Create a placement group.
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      GenCreatePlacementGroupRequest(), "", counter_, clock_);

  // Schedule the unplaced bundles of the placement_group.
  ScheduleUnplacedBundles(placement_group);

  // Make sure the cluster resources are acquired at the GCS side.
  ASSERT_FALSE(EnsureClusterResourcesAreNotInUse());

  // Grant the prepare of bundle resources.
  // node0 grants the schedule request with success=true and status=Status::OK()
  // node1 grants the schedule request with success=false and status=Status::IOError("")
  GrantPrepareBundleResources(/*grant0=*/{true, Status::OK()},
                              /*grant1=*/{false, Status::IOError("")});

  // Mark the IO-error node dead and verify the placement group is failed.
  RemoveNode(node1);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestCommitToDeadNodes) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);

  // Make sure the cluster resources are not in use.
  ASSERT_TRUE(EnsureClusterResourcesAreNotInUse());

  // Create a placement group.
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      GenCreatePlacementGroupRequest(), "", counter_, clock_);

  // Schedule the unplaced bundles of the placement_group.
  ScheduleUnplacedBundles(placement_group);

  // Make sure the cluster resources are acquired at the GCS side.
  ASSERT_FALSE(EnsureClusterResourcesAreNotInUse());

  // Grant the prepare of bundle resources.
  // node0 grants the schedule request with success=true and status=Status::OK()
  // node1 grants the schedule request with success=true and status=Status::OK()
  GrantPrepareBundleResources(/*grant0=*/{true, Status::OK()},
                              /*grant1=*/{true, Status::OK()});

  // Grant the prepare of bundle resources.
  // node0 grants the schedule request status=Status::IOError("")
  // node1 grants the schedule request status=Status::IOError("")
  GrantCommitBundleResources(Status::IOError(""), Status::IOError(""));

  // Mark both IO-error nodes dead and verify the placement group is failed.
  RemoveNode(node0);
  RemoveNode(node1);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestBundlesRemovedWhenNodeDead) {
  auto node = GenNodeInfo();
  AddNode(node);
  ASSERT_EQ(1, gcs_node_manager_->GetAllAliveNodes().size());

  auto create_placement_group_request = GenCreatePlacementGroupRequest();
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      create_placement_group_request, "", counter_, clock_);

  // Schedule the placement_group with 1 available node, and the lease request should be
  // send to the node.
  scheduler_->ScheduleUnplacedBundles(SchedulePgRequest{
      placement_group,
      [this](std::shared_ptr<GcsPlacementGroup> placement_group, bool is_insfeasble) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        failure_placement_groups_.emplace_back(std::move(placement_group));
      },
      [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
        absl::MutexLock lock(&placement_group_requests_mutex_);
        success_placement_groups_.emplace_back(std::move(placement_group));
      }});
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(0, GcsPlacementGroupStatus::FAILURE);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  // Remove the node.
  RemoveNode(node);

  // Remove the placement group. With the node already dead, the Cancel RPCs are
  // no-ops (CancelResourceReserve short-circuits when the node isn't alive).
  const auto &placement_group_id = placement_group->GetPlacementGroupID();
  scheduler_->DestroyPlacementGroupBundleResourcesIfExists(placement_group_id);
  ASSERT_EQ(raylet_clients_[0]->num_remove_pg_bundles_requested, 0);
}

// When a placement group's Prepare RPC fails, GCS leaves the optimistic
// subtraction it applied during scheduling in place. The view stays divergent
// from the raylets' actual state until each raylet's next ResourceView sync
// reconciles it.
TEST_F(GcsPlacementGroupSchedulerTest, FailedPrepareDueToStaleResourceViewTest) {
  auto node0 = GenNodeInfo(0);
  auto node1 = GenNodeInfo(1);
  AddNode(node0);
  AddNode(node1);
  const NodeID node0_id = NodeID::FromBinary(node0->node_id());
  const NodeID node1_id = NodeID::FromBinary(node1->node_id());

  ASSERT_TRUE(EnsureClusterResourcesAreNotInUse());

  // 1. Schedule a placement group across both nodes.
  auto placement_group = std::make_shared<GcsPlacementGroup>(
      GenCreatePlacementGroupRequest(), "", counter_, clock_);
  ScheduleUnplacedBundles(placement_group);

  // 2. GCS subtracts the bundle resources locally before sending Prepare.
  ASSERT_FALSE(EnsureClusterResourcesAreNotInUse());

  // 3. Prepare RPC fails on node1.
  GrantPrepareBundleResources(/*grant0=*/{true, Status::OK()},
                              /*grant1=*/{false, Status::OK()});
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);

  // 4. GCS keeps the optimistic subtraction; the view is still divergent from
  //    the raylets' actual state.
  ASSERT_FALSE(EnsureClusterResourcesAreNotInUse());

  // 5. Each raylet's next ResourceView sync reports the actual state (no
  //    bundles were committed on either node).
  ApplyRayletResourceView(node0_id, /*available_cpu=*/10, /*total_cpu=*/10);
  ApplyRayletResourceView(node1_id, /*available_cpu=*/10, /*total_cpu=*/10);

  // 6. GCS's view now matches the raylets' reported state.
  ASSERT_TRUE(EnsureClusterResourcesAreNotInUse());
}

// Upon removing a committed placement group, the GCS should receive an updated
// ResourceView sync from the Raylet and then be able to reschedule to that node.
TEST_F(GcsPlacementGroupSchedulerTest,
       PendingPlacementGroupScheduledAfterRemovalAndResourceViewUpdate) {
  auto node_a = GenNodeInfo(0);
  AddNode(node_a, /*cpu_num=*/8);
  const NodeID node_a_id = NodeID::FromBinary(node_a->node_id());

  // 1. PG_1 commits on A.
  auto pg_1 = MakeStrictPackPlacementGroup(/*bundles_count=*/1, /*cpu_per_bundle=*/8);
  ScheduleUnplacedBundles(pg_1);
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
  ASSERT_EQ(GcsAvailableCpu(node_a_id), 0);

  // 2. PG_2 (same shape) is submitted while A is fully occupied -> infeasible.
  auto pg_2 = MakeStrictPackPlacementGroup(1, 8);
  ScheduleUnplacedBundles(pg_2);
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::FAILURE);

  // 3. Remove PG_1.
  scheduler_->DestroyPlacementGroupBundleResourcesIfExists(pg_1->GetPlacementGroupID());
  ASSERT_TRUE(raylet_clients_[0]->GrantRemovePlacementGroupBundles());
  ASSERT_EQ(GcsAvailableCpu(node_a_id), 0);

  // 4. Retry PG_2 before any syncer message arrives -> still infeasible.
  ScheduleUnplacedBundles(pg_2);
  WaitPlacementGroupPendingDone(2, GcsPlacementGroupStatus::FAILURE);
  ASSERT_EQ(GcsAvailableCpu(node_a_id), 0);

  // 5. Raylet broadcasts the post-removal view: available = 8.
  ApplyRayletResourceView(node_a_id, /*available_cpu=*/8, /*total_cpu=*/8);
  ASSERT_EQ(GcsAvailableCpu(node_a_id), 8);

  // 6. Retry PG_2 -> now schedules onto A successfully.
  ScheduleUnplacedBundles(pg_2);
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(2, GcsPlacementGroupStatus::SUCCESS);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestFallbackStrategyIsKeptWithPlacementGroup) {
  auto placement_group =
      MakePlacementGroupWithFallback(rpc::PlacementStrategy::PACK,
                                     /*bundles_count=*/2,
                                     /*cpu_per_bundle=*/1,
                                     /*label_selector=*/{{"zone", "a"}},
                                     /*fallback_label_selectors=*/{{{"zone", "b"}}, {}});

  const auto &fallback_strategy =
      placement_group->GetPlacementGroupTableData().fallback_strategy();
  ASSERT_EQ(fallback_strategy.size(), 2);
  for (const auto &option : fallback_strategy) {
    ASSERT_EQ(option.bundle_label_selector_size(), 2);
  }
  EXPECT_EQ(fallback_strategy[0].bundle_label_selector(1).label_selector().at("zone"),
            "b");
  EXPECT_TRUE(fallback_strategy[1].bundle_label_selector(0).label_selector().empty());
}

TEST_F(GcsPlacementGroupSchedulerTest, TestOwnLabelSelectorsWinWhenTheyFit) {
  auto node_a = AddNodeInZone(/*port=*/0, "a", /*cpu_num=*/10);
  AddNodeInZone(/*port=*/1, "b", /*cpu_num=*/10);
  auto placement_group = MakePlacementGroupWithFallback(rpc::PlacementStrategy::PACK,
                                                        /*bundles_count=*/2,
                                                        /*cpu_per_bundle=*/1,
                                                        {{"zone", "a"}},
                                                        {{{"zone", "b"}}});

  ScheduleUnplacedBundles(placement_group);
  ASSERT_EQ(raylet_clients_[1]->num_lease_requested, 0);
  ASSERT_TRUE(raylet_clients_[0]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[0]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[0]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  const auto node_a_id = NodeID::FromBinary(node_a->node_id());
  EXPECT_EQ(BundleNodeIds(*placement_group), std::vector<NodeID>({node_a_id, node_a_id}));
  EXPECT_EQ(placement_group->GetSelectedFallbackIndex(), 0);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestFallbackOptionsAreTriedInOrder) {
  // Zone a can't take both bundles, no node is in zone c, and zone b has room.
  AddNodeInZone(/*port=*/0, "a", /*cpu_num=*/1);
  auto node_b = AddNodeInZone(/*port=*/1, "b", /*cpu_num=*/10);
  auto placement_group =
      MakePlacementGroupWithFallback(rpc::PlacementStrategy::PACK,
                                     /*bundles_count=*/2,
                                     /*cpu_per_bundle=*/1,
                                     {{"zone", "a"}},
                                     {{{"zone", "c"}}, {{"zone", "b"}}});

  ScheduleUnplacedBundles(placement_group);
  ASSERT_EQ(raylet_clients_[0]->num_lease_requested, 0);
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);

  // Both bundles use the second fallback option, so neither lands in zone a.
  const auto node_b_id = NodeID::FromBinary(node_b->node_id());
  EXPECT_EQ(BundleNodeIds(*placement_group), std::vector<NodeID>({node_b_id, node_b_id}));
  EXPECT_EQ(placement_group->GetSelectedFallbackIndex(), 2);
}

TEST_F(GcsPlacementGroupSchedulerTest, TestInfeasibleOnlyWhenEveryOptionIsInfeasible) {
  AddNodeInZone(/*port=*/0, "a", /*cpu_num=*/1);
  std::vector<bool> is_feasible_results;
  auto failure_handler = [this, &is_feasible_results](
                             std::shared_ptr<GcsPlacementGroup> placement_group,
                             bool is_feasible) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    failure_placement_groups_.emplace_back(std::move(placement_group));
    is_feasible_results.push_back(is_feasible);
  };
  auto success_handler = [this](std::shared_ptr<GcsPlacementGroup> placement_group) {
    absl::MutexLock lock(&placement_group_requests_mutex_);
    success_placement_groups_.emplace_back(std::move(placement_group));
  };

  // No node is in zone c or zone d.
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{MakePlacementGroupWithFallback(rpc::PlacementStrategy::PACK,
                                                       /*bundles_count=*/2,
                                                       /*cpu_per_bundle=*/1,
                                                       {{"zone", "c"}},
                                                       {{{"zone", "d"}}}),
                        failure_handler,
                        success_handler});
  // Zone a is feasible but has room for only one bundle now.
  scheduler_->ScheduleUnplacedBundles(
      SchedulePgRequest{MakePlacementGroupWithFallback(rpc::PlacementStrategy::PACK,
                                                       /*bundles_count=*/2,
                                                       /*cpu_per_bundle=*/1,
                                                       {{"zone", "c"}},
                                                       {{{"zone", "a"}}}),
                        failure_handler,
                        success_handler});

  CheckPlacementGroupSize(2, GcsPlacementGroupStatus::FAILURE);
  EXPECT_EQ(is_feasible_results, std::vector<bool>({false, true}));
}

TEST_F(GcsPlacementGroupSchedulerTest, TestPartlyPlacedGroupKeepsItsFallbackOption) {
  AddNodeInZone(/*port=*/0, "a", /*cpu_num=*/1);
  auto node_b = AddNodeInZone(/*port=*/1, "b", /*cpu_num=*/10);
  auto placement_group = MakePlacementGroupWithFallback(rpc::PlacementStrategy::PACK,
                                                        /*bundles_count=*/2,
                                                        /*cpu_per_bundle=*/1,
                                                        {{"zone", "a"}},
                                                        {{{"zone", "b"}}});
  ScheduleUnplacedBundles(placement_group);
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(1, GcsPlacementGroupStatus::SUCCESS);
  ASSERT_EQ(placement_group->GetSelectedFallbackIndex(), 1);

  // Zone a now has room, but a lost bundle rejoins the other one in zone b.
  auto node_a2 = AddNodeInZone(/*port=*/2, "a", /*cpu_num=*/10);
  placement_group->GetMutableBundle(0)->clear_node_id();
  ScheduleUnplacedBundles(placement_group);
  ASSERT_EQ(raylet_clients_[2]->num_lease_requested, 0);
  ASSERT_TRUE(raylet_clients_[1]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[1]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[1]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(2, GcsPlacementGroupStatus::SUCCESS);
  const auto node_b_id = NodeID::FromBinary(node_b->node_id());
  EXPECT_EQ(BundleNodeIds(*placement_group), std::vector<NodeID>({node_b_id, node_b_id}));
  EXPECT_EQ(placement_group->GetSelectedFallbackIndex(), 1);

  // Once every bundle is lost, the bundles' own label selectors are tried first again.
  placement_group->GetMutableBundle(0)->clear_node_id();
  placement_group->GetMutableBundle(1)->clear_node_id();
  ScheduleUnplacedBundles(placement_group);
  ASSERT_TRUE(raylet_clients_[2]->GrantPrepareBundleResources());
  WaitPendingDone(raylet_clients_[2]->commit_callbacks, 1);
  ASSERT_TRUE(raylet_clients_[2]->GrantCommitBundleResources());
  WaitPlacementGroupPendingDone(3, GcsPlacementGroupStatus::SUCCESS);
  const auto node_a2_id = NodeID::FromBinary(node_a2->node_id());
  EXPECT_EQ(BundleNodeIds(*placement_group),
            std::vector<NodeID>({node_a2_id, node_a2_id}));
  EXPECT_EQ(placement_group->GetSelectedFallbackIndex(), 0);
}

}  // namespace gcs
}  // namespace ray
