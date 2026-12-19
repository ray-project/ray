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

#include "ray/gcs/gcs_placement_group_manager.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "ray/asio/instrumented_io_context.h"
#include "ray/asio/periodical_runner.h"
#include "ray/common/test_utils.h"
#include "ray/gcs/fake_gcs_node_manager.h"
#include "ray/gcs/store_client/in_memory_store_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/pubsub/fake_publisher.h"
#include "ray/raylet/scheduling/cluster_resource_manager.h"
#include "ray/util/clock.h"
#include "ray/util/counter_map.h"

namespace ray {
namespace gcs {

using ::testing::ElementsAre;

// Hand-written fake scheduler. Records calls in public vectors so tests can
// assert on them.
class FakePlacementGroupScheduler : public gcs::GcsPlacementGroupSchedulerInterface {
 public:
  FakePlacementGroupScheduler() = default;

  void ScheduleUnplacedBundles(const SchedulePgRequest &request) override {
    placement_groups_.push_back(request.placement_group);
    // Count from the table data rather than `GetUnplacedBundles()`, which would fill
    // the bundle cache that `TestPlacementGroupBundleCache` expects to be empty.
    const auto &bundles = request.placement_group->GetPlacementGroupTableData().bundles();
    unplaced_bundle_counts_.push_back(
        std::count_if(bundles.begin(), bundles.end(), [](const rpc::Bundle &bundle) {
          return NodeID::FromBinary(bundle.node_id()).IsNil();
        }));
  }

  void DestroyPlacementGroupBundleResourcesIfExists(
      const PlacementGroupID &placement_group_id) override {
    destroy_bundle_resources_calls_.push_back(placement_group_id);
  }

  void MarkScheduleCancelled(const PlacementGroupID &placement_group_id) override {
    mark_schedule_cancelled_calls_.push_back(placement_group_id);
  }

  void ReleaseUnusedBundles(const absl::flat_hash_map<NodeID, std::vector<rpc::Bundle>>
                                &node_to_bundles) override {
    ++release_unused_bundles_calls_;
  }

  void Initialize(
      const absl::flat_hash_map<PlacementGroupID,
                                std::vector<std::shared_ptr<BundleSpecification>>>
          &group_to_bundles,
      const std::vector<SchedulePgRequest> &prepared_pgs) override {
    initialize_group_to_bundles_calls_.push_back(group_to_bundles);
    initialize_prepared_pgs_calls_.push_back(prepared_pgs);
  }

  absl::flat_hash_map<PlacementGroupID, std::vector<int64_t>> GetBundlesOnNode(
      const NodeID &node_id) const override {
    return {};
  }

  absl::flat_hash_map<PlacementGroupID, std::vector<int64_t>> GetAndRemoveBundlesOnNode(
      const NodeID &node_id) override {
    absl::flat_hash_map<PlacementGroupID, std::vector<int64_t>> bundles;
    bundles[group_on_dead_node_] = bundles_on_dead_node_;
    return bundles;
  }

  int GetPlacementGroupCount() { return placement_groups_.size(); }

  PlacementGroupID group_on_dead_node_;
  std::vector<int64_t> bundles_on_dead_node_;
  std::vector<std::shared_ptr<gcs::GcsPlacementGroup>> placement_groups_;

  // The number of unplaced bundles at each `ScheduleUnplacedBundles` call. The real
  // bundle scheduling policies `RAY_CHECK` that this is non-zero.
  std::vector<size_t> unplaced_bundle_counts_;

  // Recorded calls for tests to assert on.
  std::vector<PlacementGroupID> destroy_bundle_resources_calls_;
  std::vector<PlacementGroupID> mark_schedule_cancelled_calls_;
  int release_unused_bundles_calls_ = 0;
  std::vector<absl::flat_hash_map<PlacementGroupID,
                                  std::vector<std::shared_ptr<BundleSpecification>>>>
      initialize_group_to_bundles_calls_;
  std::vector<std::vector<SchedulePgRequest>> initialize_prepared_pgs_calls_;
};

class GcsPlacementGroupManagerTest : public ::testing::Test {
 public:
  GcsPlacementGroupManagerTest()
      : fake_placement_group_scheduler_(new FakePlacementGroupScheduler()),
        cluster_resource_manager_(PeriodicalRunner::Create(io_service_)) {
    gcs_publisher_ = std::make_shared<pubsub::GcsPublisher>(
        std::make_unique<ray::pubsub::FakePublisher>());
    gcs_table_storage_ =
        std::make_unique<gcs::GcsTableStorage>(std::make_unique<InMemoryStoreClient>());
    gcs_node_manager_ = std::make_shared<gcs::FakeGcsNodeManager>();
    gcs_resource_manager_ = std::make_shared<gcs::GcsResourceManager>(
        io_service_, cluster_resource_manager_, *gcs_node_manager_, NodeID::FromRandom());
    gcs_placement_group_manager_.reset(new gcs::GcsPlacementGroupManager(
        io_service_,
        fake_placement_group_scheduler_.get(),
        gcs_table_storage_.get(),
        *gcs_resource_manager_,
        [this](const JobID &job_id) -> std::optional<std::string> {
          if (evicted_jobs_.contains(job_id)) {
            return std::nullopt;
          }
          return job_namespace_table_[job_id];
        },
        fake_placement_group_gauge_,
        fake_placement_group_creation_latency_in_ms_histogram_,
        fake_placement_group_scheduling_latency_in_ms_histogram_,
        fake_placement_group_count_gauge_,
        clock_));
    counter_.reset(new CounterMap<rpc::PlacementGroupTableData::PlacementGroupState>());
    for (int i = 1; i <= 10; i++) {
      auto job_id = JobID::FromInt(i);
      job_namespace_table_[job_id] = "";
    }
  }

  void SetUp() override { io_service_.restart(); }

  void TearDown() override { io_service_.stop(); }

  // Make placement group registration sync.
  void RegisterPlacementGroup(const ray::rpc::CreatePlacementGroupRequest &request,
                              rpc::StatusCallback callback) {
    std::promise<void> promise;
    JobID job_id = JobID::FromBinary(request.placement_group_spec().creator_job_id());
    std::string ray_namespace = job_namespace_table_[job_id];
    gcs_placement_group_manager_->RegisterPlacementGroup(
        std::make_shared<gcs::GcsPlacementGroup>(
            request, ray_namespace, counter_, clock_),
        [&callback, &promise](Status status) {
          RAY_CHECK_OK(status);
          callback(status);
          promise.set_value();
        });
    RunIOService();
    promise.get_future().get();
  }

  // Mock receiving prepare request for a placement group and update the committed
  // resources for each bundle
  void FakeReceivePrepareRequest(
      const std::shared_ptr<gcs::GcsPlacementGroup> &placement_group) {
    int bundles_size = placement_group->GetPlacementGroupTableData().bundles_size();
    for (int bundle_index = 0; bundle_index < bundles_size; bundle_index++) {
      placement_group->GetMutableBundle(bundle_index)
          ->set_node_id(NodeID::FromRandom().Binary());
    }
  }

  // Mock receiving prepare request for specific bundle in a placement group
  // and update the committed resources for the specific bundles
  void FakeReceivePrepareRequestWithBundleIndexes(
      const std::shared_ptr<gcs::GcsPlacementGroup> &placement_group,
      const std::vector<int> &bundle_indices) {
    for (const auto &bundle_index : bundle_indices) {
      placement_group->GetMutableBundle(bundle_index)
          ->set_node_id(NodeID::FromRandom().Binary());
    }
  }

  // Mock prepare resource bundles for a placement group
  void PrepareBundleResources(
      const std::shared_ptr<gcs::GcsPlacementGroup> &placement_group) {
    // mock all bundles of pg have prepared and committed resource.
    FakeReceivePrepareRequest(placement_group);

    // A placement group must first become PREPARED then it can become CREATED.
    // Normally transition to PREPARED is performed by
    // GcsPlacementGroupScheduler::OnAllBundlePrepareRequestReturned.
    placement_group->UpdateState(rpc::PlacementGroupTableData::PREPARED);
  }

  // Mock prepare resource bundles for a placement group with specific bundle indexes
  void PrepareBundleResourcesWithIndex(
      const std::shared_ptr<gcs::GcsPlacementGroup> &placement_group,
      const std::vector<int> &bundle_indices) {
    // mock prepare resource bundles with committed resource for specific bundle indexes
    FakeReceivePrepareRequestWithBundleIndexes(placement_group, bundle_indices);

    // A placement group must first become PREPARED then it can become CREATED.
    // Normally transition to PREPARED is performed by
    // GcsPlacementGroupScheduler::OnAllBundlePrepareRequestReturned.
    placement_group->UpdateState(rpc::PlacementGroupTableData::PREPARED);
  }

  // Mock committing resource bundles for a placement group
  void CommitBundleResources(
      const std::shared_ptr<gcs::GcsPlacementGroup> &placement_group) {
    gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);
    RunIOService();
  }

  // We need this to ensure that `MarkSchedulingDone` and `SchedulePendingPlacementGroups`
  // was already invoked when we have invoked `OnPlacementGroupCreationSuccess`.
  // Mock creating a placement group
  void OnPlacementGroupCreationSuccess(
      const std::shared_ptr<gcs::GcsPlacementGroup> &placement_group) {
    std::promise<void> promise;
    gcs_placement_group_manager_->WaitPlacementGroup(
        placement_group->GetPlacementGroupID(), [&promise](Status status) {
          RAY_CHECK_OK(status);
          promise.set_value();
        });

    PrepareBundleResources(placement_group);
    CommitBundleResources(placement_group);
    promise.get_future().get();
  }

  std::shared_ptr<GcsInitData> LoadDataFromDataStorage() {
    auto gcs_init_data = std::make_shared<GcsInitData>(*gcs_table_storage_);
    std::promise<void> promise;
    gcs_init_data->AsyncLoad({[&promise] { promise.set_value(); }, io_service_});
    RunIOService();
    promise.get_future().get();
    return gcs_init_data;
  }

  void RunIOService() { io_service_.poll(); }

  ExponentialBackoff GetExpBackOff() { return ExponentialBackoff(0, 1); }

  std::shared_ptr<FakePlacementGroupScheduler> fake_placement_group_scheduler_;
  std::unique_ptr<gcs::GcsPlacementGroupManager> gcs_placement_group_manager_;
  absl::flat_hash_map<JobID, std::string> job_namespace_table_;
  absl::flat_hash_set<JobID> evicted_jobs_;
  std::shared_ptr<CounterMap<rpc::PlacementGroupTableData::PlacementGroupState>> counter_;

 protected:
  std::unique_ptr<gcs::GcsTableStorage> gcs_table_storage_;
  instrumented_io_context io_service_;
  ray::observability::FakeGauge fake_placement_group_gauge_;
  ray::observability::FakeHistogram
      fake_placement_group_creation_latency_in_ms_histogram_;
  ray::observability::FakeHistogram
      fake_placement_group_scheduling_latency_in_ms_histogram_;
  ray::observability::FakeGauge fake_placement_group_count_gauge_;
  FakeClock clock_;

 private:
  ClusterResourceManager cluster_resource_manager_;
  std::shared_ptr<gcs::GcsNodeManager> gcs_node_manager_;
  std::shared_ptr<gcs::GcsResourceManager> gcs_resource_manager_;
  std::shared_ptr<pubsub::GcsPublisher> gcs_publisher_;
};

TEST_F(GcsPlacementGroupManagerTest, TestPlacementGroupBundleCache) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request,
                         [&registered_placement_group_count](const Status &status) {
                           ++registered_placement_group_count;
                         });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  ASSERT_TRUE(placement_group->cached_bundle_specs_.empty());
  // Fill the cache and verify it.
  const auto &bundle_specs = placement_group->GetBundles();
  ASSERT_EQ(placement_group->cached_bundle_specs_, bundle_specs);
  ASSERT_FALSE(placement_group->cached_bundle_specs_.empty());
  // Invalidate the cache and verify it.
  RAY_UNUSED(placement_group->GetMutableBundle(0));
  ASSERT_TRUE(placement_group->cached_bundle_specs_.empty());
}

TEST_F(GcsPlacementGroupManagerTest, TestBasic) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request,
                         [&registered_placement_group_count](const Status &status) {
                           ++registered_placement_group_count;
                         });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 1);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 0);
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 1);

  gcs_placement_group_manager_->SetUsageStatsClient(nullptr);
  gcs_placement_group_manager_->RecordMetrics();
  auto counter_tag_to_value = fake_placement_group_count_gauge_.GetTagToValue();
  // 3 states: PENDING, REGISTERED, INFEASIBLE
  ASSERT_EQ(counter_tag_to_value.size(), 3);
  for (auto &[key, value] : counter_tag_to_value) {
    if (key.at("State") == "Registered") {
      ASSERT_EQ(value, 1);
    } else if (key.at("State") == "Infeasible") {
      ASSERT_EQ(value, 0);
    } else if (key.at("State") == "Pending") {
      ASSERT_EQ(value, 0);
    }
  }
  auto creation_latency_tag_to_value =
      fake_placement_group_creation_latency_in_ms_histogram_.GetTagToValue();
  ASSERT_EQ(creation_latency_tag_to_value.size(), 1);
  auto scheduling_latency_tag_to_value =
      fake_placement_group_scheduling_latency_in_ms_histogram_.GetTagToValue();
  ASSERT_EQ(scheduling_latency_tag_to_value.size(), 1);
}

// A placement-group state must stay visible in the `placement_groups` gauge on every
// RecordMetrics() tick (not just on transitions), and be retracted to 0 once no PG is
// in that state. The metrics backend clears gauge observations after each export
// (#56405).
TEST_F(GcsPlacementGroupManagerTest, TestPlacementGroupStateGaugeReEmitsAndRetracts) {
  gcs_placement_group_manager_->SetUsageStatsClient(nullptr);
  // Returns the placement_groups gauge value for the given State tag, or -1 if absent.
  auto value_for_state = [this](const std::string &state) -> double {
    for (const auto &[tags, value] : fake_placement_group_gauge_.GetTagToValue()) {
      if (tags.at("State") == state) {
        return value;
      }
    }
    return -1;
  };

  // Create through the production entry point so the manager builds the placement
  // group with its own state counter (the one RecordMetrics() reads), rather than
  // the fixture's separate counter_.
  auto request = GenCreatePlacementGroupRequest();
  rpc::CreatePlacementGroupReply reply;
  std::promise<void> promise;
  auto callback = [&promise](Status, std::function<void()>, std::function<void()>) {
    promise.set_value();
  };
  gcs_placement_group_manager_->HandleCreatePlacementGroup(request, &reply, callback);
  RunIOService();
  promise.get_future().get();
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();

  gcs_placement_group_manager_->RecordMetrics();
  ASSERT_EQ(value_for_state("PENDING"), 1);

  // Re-emit across a tick with no transition.
  fake_placement_group_gauge_.Clear();
  gcs_placement_group_manager_->RecordMetrics();
  ASSERT_EQ(value_for_state("PENDING"), 1)
      << "pending placement group must persist without a transition";

  // The PG is created: PENDING drops to 0, CREATED becomes 1.
  OnPlacementGroupCreationSuccess(placement_group);
  gcs_placement_group_manager_->RecordMetrics();
  ASSERT_EQ(value_for_state("CREATED"), 1);
  ASSERT_EQ(value_for_state("PENDING"), 0)
      << "PENDING gauge must be retracted to 0 after creation";
}

TEST_F(GcsPlacementGroupManagerTest, TestRejectsPlacementGroupOfEvictedJob) {
  // A request that reaches the GCS after its finished job was evicted: the job's
  // namespace is gone, so the request fails instead of taking down the GCS.
  const auto job_id = JobID::FromInt(2);
  evicted_jobs_.insert(job_id);
  auto request = GenCreatePlacementGroupRequest(
      "", rpc::PlacementStrategy::SPREAD, /*bundles_count=*/2, /*cpu_num=*/1.0, job_id);
  rpc::CreatePlacementGroupReply reply;
  std::promise<void> promise;
  auto callback = [&promise](Status, std::function<void()>, std::function<void()>) {
    promise.set_value();
  };

  gcs_placement_group_manager_->HandleCreatePlacementGroup(request, &reply, callback);
  RunIOService();
  promise.get_future().get();

  ASSERT_EQ(reply.status().code(), static_cast<int>(StatusCode::NotFound));
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 0);
}

TEST_F(GcsPlacementGroupManagerTest, TestSchedulingFailed) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request,
                         [&registered_placement_group_count](const Status &status) {
                           ++registered_placement_group_count;
                         });

  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.clear();

  ASSERT_EQ(placement_group->GetStats().scheduling_attempt(), 1);
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), true);
  RunIOService();
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 1);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 0);

  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 1);
  ASSERT_EQ(placement_group->GetStats().scheduling_attempt(), 2);
  fake_placement_group_scheduler_->placement_groups_.clear();

  // Check that the placement_group is in state `CREATED`.
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 1);
}

TEST_F(GcsPlacementGroupManagerTest, TestGetPlacementGroupIDByName) {
  auto request = GenCreatePlacementGroupRequest("test_name");
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });

  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();

  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  ASSERT_EQ(
      gcs_placement_group_manager_->GetPlacementGroupIDByName("test_name", ""),
      PlacementGroupID::FromBinary(request.placement_group_spec().placement_group_id()));
}

TEST_F(GcsPlacementGroupManagerTest, TestRemoveNamedPlacementGroup) {
  auto request = GenCreatePlacementGroupRequest("test_name");
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request,
                         [&registered_placement_group_count](const Status &status) {
                           ++registered_placement_group_count;
                         });

  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();

  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  // Remove the named placement group.
  gcs_placement_group_manager_->RemovePlacementGroup(
      placement_group->GetPlacementGroupID(),
      [](const Status &status) { ASSERT_TRUE(status.ok()); });
  RunIOService();
  ASSERT_EQ(gcs_placement_group_manager_->GetPlacementGroupIDByName("test_name", ""),
            PlacementGroupID::Nil());
}

TEST_F(GcsPlacementGroupManagerTest, TestRemovedPlacementGroupNotReportedAsLoad) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.clear();
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PENDING);

  // Placement group is in leasing state.
  const auto &placement_group_id = placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->mark_schedule_cancelled_calls_.clear();
  gcs_placement_group_manager_->RemovePlacementGroup(placement_group_id,
                                                     [](const Status &status) {});
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->mark_schedule_cancelled_calls_.size(), 1);
  ASSERT_EQ(fake_placement_group_scheduler_->mark_schedule_cancelled_calls_[0],
            placement_group_id);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::REMOVED);
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), true);
  RunIOService();

  auto load = gcs_placement_group_manager_->GetPlacementGroupLoad();
  ASSERT_EQ(load->placement_group_data_size(), 0);
}

TEST_F(GcsPlacementGroupManagerTest, TestRescheduleWhenNodeAdd) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();

  // If the creation of placement group fails, it will be rescheduled after a short time.
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), true);
  ASSERT_TRUE(WaitForCondition(
      [this]() {
        RunIOService();
        return fake_placement_group_scheduler_->GetPlacementGroupCount() == 1;
      },
      10 * 1000));
}

TEST_F(GcsPlacementGroupManagerTest, TestRemovingPendingPlacementGroup) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.clear();

  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), true);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PENDING);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 1);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::REMOVED), 0);
  const auto &placement_group_id = placement_group->GetPlacementGroupID();
  gcs_placement_group_manager_->RemovePlacementGroup(placement_group_id,
                                                     [](const Status &status) {});
  RunIOService();
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::REMOVED);
  ASSERT_EQ(placement_group->GetStats().scheduling_state(),
            rpc::PlacementGroupStats::REMOVED);

  // Make sure it is not rescheduled
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 0);
  fake_placement_group_scheduler_->placement_groups_.clear();

  // Make sure we can re-remove again.
  gcs_placement_group_manager_->RemovePlacementGroup(
      placement_group_id, [](const Status &status) { ASSERT_TRUE(status.ok()); });
  RunIOService();
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::REMOVED), 1);
}

TEST_F(GcsPlacementGroupManagerTest, TestRemovingLeasingPlacementGroup) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.clear();
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PENDING);

  // Placement group is in leasing state.
  const auto &placement_group_id = placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->mark_schedule_cancelled_calls_.clear();
  gcs_placement_group_manager_->RemovePlacementGroup(placement_group_id,
                                                     [](const Status &status) {});
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->mark_schedule_cancelled_calls_.size(), 1);
  ASSERT_EQ(fake_placement_group_scheduler_->mark_schedule_cancelled_calls_[0],
            placement_group_id);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::REMOVED);
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), true);

  // Make sure it is not rescheduled
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 0);
  fake_placement_group_scheduler_->placement_groups_.clear();

  // Make sure we can re-remove again.
  gcs_placement_group_manager_->RemovePlacementGroup(
      placement_group_id, [](const Status &status) { ASSERT_TRUE(status.ok()); });
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::REMOVED), 1);
}

TEST_F(GcsPlacementGroupManagerTest, TestRemovingCreatedPlacementGroup) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();

  // We have ensured that this operation is synchronized.
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);

  const auto &placement_group_id = placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->destroy_bundle_resources_calls_.clear();
  fake_placement_group_scheduler_->mark_schedule_cancelled_calls_.clear();
  // The listener is called once the removal is stored, before the bundles are released.
  std::vector<PlacementGroupID> removed_placement_groups;
  gcs_placement_group_manager_->AddPlacementGroupRemovedListener(
      [&](const PlacementGroupID &removed_placement_group_id) {
        ASSERT_TRUE(
            fake_placement_group_scheduler_->destroy_bundle_resources_calls_.empty());
        removed_placement_groups.push_back(removed_placement_group_id);
      });
  gcs_placement_group_manager_->RemovePlacementGroup(placement_group_id,
                                                     [](const Status &status) {});
  ASSERT_TRUE(removed_placement_groups.empty());
  RunIOService();
  ASSERT_EQ(removed_placement_groups, std::vector<PlacementGroupID>{placement_group_id});
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_.size(), 1);
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_[0],
            placement_group_id);
  ASSERT_EQ(fake_placement_group_scheduler_->mark_schedule_cancelled_calls_.size(), 0);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::REMOVED);

  // Make sure it is not rescheduled
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 0);
  fake_placement_group_scheduler_->placement_groups_.clear();

  // Make sure we can re-remove again.
  gcs_placement_group_manager_->RemovePlacementGroup(
      placement_group_id, [](const Status &status) { ASSERT_TRUE(status.ok()); });
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::PENDING), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::CREATED), 0);
  ASSERT_EQ(counter_->Get(rpc::PlacementGroupTableData::REMOVED), 1);
}

TEST_F(GcsPlacementGroupManagerTest, TestReschedulingRetry) {
  ///
  /// Test when the rescheduling is failed, the scheduling is retried.
  /// pg scheduled -> pg created -> node dead ->
  /// pg rescheduled -> rescheduling failed -> retry.
  ///
  auto request1 = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request1, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  OnPlacementGroupCreationSuccess(placement_group);

  // Placement group is now rescheduled because bundles are killed.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(0);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  const auto &bundles =
      fake_placement_group_scheduler_->placement_groups_[0]->GetBundles();
  EXPECT_TRUE(NodeID::FromBinary(bundles[0]->GetMessage().node_id()).IsNil());
  EXPECT_FALSE(NodeID::FromBinary(bundles[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Rescheduling failed. It should be retried.
  placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), true);
  // The failure doesn't trigger another attempt by itself.
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 0);
  // It's retried on the next scheduling trigger, e.g. Tick.
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_TRUE(WaitForCondition(
      [this]() {
        RunIOService();
        return fake_placement_group_scheduler_->GetPlacementGroupCount() == 1;
      },
      10 * 1000));
  // Verify the pg scheduling is retried when its state is RESCHEDULING.
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
}

TEST_F(GcsPlacementGroupManagerTest, TestRescheduleWhenNodeDead) {
  ///
  /// Test the basic case.
  /// pg scheduled -> pg created -> node dead -> pg rescheduled.
  ///
  auto request1 = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request1, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  OnPlacementGroupCreationSuccess(placement_group);

  // If a node dies, we will set the bundles above it to be unplaced and reschedule the
  // placement group. The placement group state is set to `RESCHEDULING`
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(0);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
  const auto &bundles = placement_group->GetBundles();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  EXPECT_TRUE(NodeID::FromBinary(bundles[0]->GetMessage().node_id()).IsNil());
  EXPECT_FALSE(NodeID::FromBinary(bundles[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Test placement group rescheduling success.
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
}

TEST_F(GcsPlacementGroupManagerTest, TestNodeDeadBeforePlacementGroupCreated) {
  ///
  /// Test the case where a node dies before the placement group is created.
  /// pg scheduled -> node dead -> pg created -> pg rescheduled.
  ///
  auto request1 = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request1, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  PrepareBundleResources(placement_group);

  // Node dies before the placement group is created.
  // Expect the placement group state continues to be PREPARED.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(0);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  const auto &bundles = placement_group->GetBundles();
  EXPECT_TRUE(NodeID::FromBinary(bundles[0]->GetMessage().node_id()).IsNil());
  EXPECT_FALSE(NodeID::FromBinary(bundles[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PREPARED);

  // Test placement group rescheduling success.
  CommitBundleResources(placement_group);
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
}

TEST_F(GcsPlacementGroupManagerTest, TestTwoNodesWithBundlesFromSamePlacementGroupDie1) {
  ///
  /// Test the first scenario of the case where two nodes with bundles from the same
  /// placement group die consecutively.
  /// pg scheduled -> pg created -> node1 dead -> pg rescheduled
  /// -> bundles on node1 prepared -> node2 dead -> pg still in prepared state ->
  /// -> bundles on node1 created -> pg rescheduled (for bundles on node2) -> pg created
  ///

  auto request1 = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request1, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  OnPlacementGroupCreationSuccess(placement_group);

  // Node 1 dies. Assuming Node 1 has bundle 0. Node 2 has bundle 1.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(0);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  const auto &bundles1 = placement_group->GetBundles();
  EXPECT_TRUE(NodeID::FromBinary(bundles1[0]->GetMessage().node_id()).IsNil());
  EXPECT_FALSE(NodeID::FromBinary(bundles1[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Bundles on node1 are prepared.
  PrepareBundleResourcesWithIndex(placement_group, {0});
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PREPARED);

  // Node 2 dies.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.pop_back();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(1);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  const auto &bundles2 = placement_group->GetBundles();
  EXPECT_FALSE(NodeID::FromBinary(bundles2[0]->GetMessage().node_id()).IsNil());
  EXPECT_TRUE(NodeID::FromBinary(bundles2[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PREPARED);

  // Complete the placement group creation for bundles in node1
  // Placement group state should be set to RESCHEDULING to reschedule bundles on node2
  CommitBundleResources(placement_group);
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Complete the placement group creation for bundles in node2
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
}

TEST_F(GcsPlacementGroupManagerTest, TestTwoNodesWithBundlesFromSamePlacementGroupDie2) {
  ///
  /// Test the second scenario of the case where two nodes with bundles from the same
  /// placement group die consecutively.
  /// pg scheduled -> pg created -> node1 dead -> pg rescheduled
  /// -> all prepare requests returned -> node2 dead -> pg still in rescheduled state
  /// -> pg prepared -> bundles on node1 created -> pg rescheduled (for bundles on node2)
  /// -> pg created
  ///
  auto request1 = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request1, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  OnPlacementGroupCreationSuccess(placement_group);

  // Node 1 dies. Assuming Node 1 has bundle 0. Node 2 has bundle 1.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(0);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  const auto &bundles1 = placement_group->GetBundles();
  EXPECT_TRUE(NodeID::FromBinary(bundles1[0]->GetMessage().node_id()).IsNil());
  EXPECT_FALSE(NodeID::FromBinary(bundles1[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // All prepare requests returned.
  FakeReceivePrepareRequestWithBundleIndexes(placement_group, {0});

  // Node 2 dies.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.pop_back();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(1);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 0);
  const auto &bundles2 = placement_group->GetBundles();
  EXPECT_FALSE(NodeID::FromBinary(bundles2[0]->GetMessage().node_id()).IsNil());
  EXPECT_TRUE(NodeID::FromBinary(bundles2[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Complete the placement group creation for bundles in Node 1
  placement_group->UpdateState(rpc::PlacementGroupTableData::PREPARED);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PREPARED);
  CommitBundleResources(placement_group);
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Complete the placement group creation for bundles in Node 2
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
}

TEST_F(GcsPlacementGroupManagerTest, TestTwoNodesWithBundlesFromSamePlacementGroupDie3) {
  ///
  /// Test the third scenario of the case where two nodes with bundles from the same
  /// placement group die consecutively.
  /// pg scheduled -> pg created -> node1 dead -> pg rescheduled -> node2 dead
  /// -> pg still in rescheduled state -> pg prepared -> pg created
  ///
  auto request1 = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request1, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  OnPlacementGroupCreationSuccess(placement_group);

  // Node 1 dies. Assuming Node 1 has bundle 0. Node 2 has bundle 1.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(0);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_[0]->GetPlacementGroupID(),
            placement_group->GetPlacementGroupID());
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  const auto &bundles1 = placement_group->GetBundles();
  EXPECT_TRUE(NodeID::FromBinary(bundles1[0]->GetMessage().node_id()).IsNil());
  EXPECT_FALSE(NodeID::FromBinary(bundles1[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Node 2 dies.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_.pop_back();
  fake_placement_group_scheduler_->bundles_on_dead_node_.push_back(1);
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 0);
  const auto &bundles2 = placement_group->GetBundles();
  EXPECT_TRUE(NodeID::FromBinary(bundles2[0]->GetMessage().node_id()).IsNil());
  EXPECT_TRUE(NodeID::FromBinary(bundles2[1]->GetMessage().node_id()).IsNil());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Complete the placement group creation for both bundles
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
}

TEST_F(GcsPlacementGroupManagerTest,
       TestDelayedCreationCallbackDoesNotScheduleEmptyGroup) {
  ///
  /// A creation success persists the group to storage and checks for unplaced
  /// bundles only in the storage callback, which runs later. If a node dies and the
  /// next attempt has started before that callback runs, the group must not be
  /// queued a second time. Otherwise the extra queue entry runs after every bundle
  /// is placed and asks the scheduler to place zero bundles, which fails a
  /// `RAY_CHECK` in the real bundle scheduling policies and kills the GCS.
  ///
  /// pg scheduled (attempt A) -> A succeeds, storage callback delayed -> node 1 dead
  /// -> attempt B starts -> A's storage callback runs -> B succeeds -> node 2 dead
  /// -> attempt C -> C succeeds -> no further scheduling.
  ///
  auto request = GenCreatePlacementGroupRequest(
      "", rpc::PlacementStrategy::STRICT_SPREAD, /*bundles_count=*/3);
  RegisterPlacementGroup(request, [](Status status) {});
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  const auto placement_group_id = placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->group_on_dead_node_ = placement_group_id;

  // Attempt A succeeds. The io service is not run, so its storage callback waits.
  PrepareBundleResources(placement_group);
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);

  // Node 1, holding bundle 0, dies. Attempt B starts before A's storage callback.
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {0};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 2);
  int wait_callback_count = 0;
  gcs_placement_group_manager_->WaitPlacementGroup(placement_group_id,
                                                   [&wait_callback_count](Status status) {
                                                     RAY_CHECK_OK(status);
                                                     ++wait_callback_count;
                                                   });

  // A's storage callback runs while B is in flight.
  RunIOService();

  // B succeeds, then node 2, holding bundle 1, dies. Attempt C starts.
  PrepareBundleResourcesWithIndex(placement_group, {0});
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {1};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 3);

  // C succeeds. Nothing is left to place, so nothing else may be scheduled.
  PrepareBundleResourcesWithIndex(placement_group, {1});
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);
  RunIOService();

  EXPECT_THAT(fake_placement_group_scheduler_->unplaced_bundle_counts_,
              ElementsAre(3, 1, 1));
  EXPECT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  EXPECT_EQ(wait_callback_count, 1);
}

TEST_F(GcsPlacementGroupManagerTest,
       TestDelayedCreationCallbackDoesNotAnswerWaitersDuringNewerAttempt) {
  ///
  /// A creation success's storage callback can run while a newer attempt for the
  /// same group is in flight. The group still has unplaced bundles then, so the
  /// callback must not answer `WaitPlacementGroup` callers. The newer attempt's
  /// success answers them.
  ///
  /// pg scheduled (attempt A) -> A succeeds, storage callback delayed -> node dead
  /// -> attempt B starts -> A's storage callback runs -> B succeeds.
  ///
  auto request = GenCreatePlacementGroupRequest(
      "", rpc::PlacementStrategy::STRICT_SPREAD, /*bundles_count=*/2);
  RegisterPlacementGroup(request, [](Status status) {});
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  const auto placement_group_id = placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->group_on_dead_node_ = placement_group_id;

  // Attempt A succeeds. The io service is not run, so its storage callback waits.
  PrepareBundleResources(placement_group);
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);

  // The node holding bundle 0 dies, and attempt B starts.
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {0};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 2);
  int wait_callback_count = 0;
  gcs_placement_group_manager_->WaitPlacementGroup(placement_group_id,
                                                   [&wait_callback_count](Status status) {
                                                     RAY_CHECK_OK(status);
                                                     ++wait_callback_count;
                                                   });

  // A's storage callback runs while B is in flight. Bundle 0 is still unplaced.
  RunIOService();
  EXPECT_EQ(wait_callback_count, 0);

  // B succeeds and places bundle 0, which answers the waiter.
  PrepareBundleResourcesWithIndex(placement_group, {0});
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);
  RunIOService();
  EXPECT_EQ(wait_callback_count, 1);
  EXPECT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  EXPECT_THAT(fake_placement_group_scheduler_->unplaced_bundle_counts_,
              ElementsAre(2, 1));
}

TEST_F(GcsPlacementGroupManagerTest,
       TestDelayedCreationCallbackDoesNotAnswerWaitersDuringNewerCommit) {
  ///
  /// A newer attempt gives every bundle a node when its prepare phase succeeds, before
  /// it commits. A creation success's storage callback that runs during that commit
  /// must still not answer `WaitPlacementGroup` callers, because the commit can fail
  /// and send the group back to the queue.
  ///
  /// pg scheduled (attempt A) -> A succeeds, storage callback delayed -> node dead
  /// -> attempt B starts -> B prepared -> A's storage callback runs -> B's commit
  /// fails -> attempt C -> C succeeds.
  ///
  auto request = GenCreatePlacementGroupRequest(
      "", rpc::PlacementStrategy::STRICT_SPREAD, /*bundles_count=*/2);
  RegisterPlacementGroup(request, [](Status status) {});
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  const auto placement_group_id = placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->group_on_dead_node_ = placement_group_id;

  // Attempt A succeeds. The io service is not run, so its storage callback waits.
  PrepareBundleResources(placement_group);
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);

  // The node holding bundle 0 dies, and attempt B starts.
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {0};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 2);
  int wait_callback_count = 0;
  gcs_placement_group_manager_->WaitPlacementGroup(placement_group_id,
                                                   [&wait_callback_count](Status status) {
                                                     RAY_CHECK_OK(status);
                                                     ++wait_callback_count;
                                                   });

  // B prepares bundle 0, so every bundle has a node. A's callback runs while B
  // commits.
  PrepareBundleResourcesWithIndex(placement_group, {0});
  RunIOService();
  EXPECT_EQ(wait_callback_count, 0);

  // B's commit fails. The scheduler takes the node back and reports a failure,
  // which queues the group for attempt C.
  placement_group->GetMutableBundle(0)->clear_node_id();
  placement_group->UpdateState(rpc::PlacementGroupTableData::RESCHEDULING);
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), /*is_feasible=*/true);
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 3);
  EXPECT_EQ(wait_callback_count, 0);

  // C succeeds, which answers the waiter.
  PrepareBundleResourcesWithIndex(placement_group, {0});
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);
  RunIOService();
  EXPECT_EQ(wait_callback_count, 1);
  EXPECT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  EXPECT_THAT(fake_placement_group_scheduler_->unplaced_bundle_counts_,
              ElementsAre(2, 1, 1));
}

TEST_F(GcsPlacementGroupManagerTest,
       TestDelayedCreationCallbackKeepsPreparedStateOfNewerAttempt) {
  ///
  /// A creation success's storage callback can run after a newer attempt for the
  /// same group has reached PREPARED. If another node died in the meantime, the
  /// group has unplaced bundles again. The callback must not move the group to
  /// RESCHEDULING, because the newer attempt's commit needs it to be PREPARED.
  ///
  /// pg scheduled (attempt A) -> A succeeds, storage callback delayed -> node 1 dead
  /// -> attempt B starts -> B prepared -> node 2 dead -> A's storage callback runs
  /// -> B succeeds -> attempt C places the rest.
  ///
  auto request = GenCreatePlacementGroupRequest(
      "", rpc::PlacementStrategy::STRICT_SPREAD, /*bundles_count=*/2);
  RegisterPlacementGroup(request, [](Status status) {});
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  const auto placement_group_id = placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->group_on_dead_node_ = placement_group_id;

  // Attempt A succeeds. The io service is not run, so its storage callback waits.
  PrepareBundleResources(placement_group);
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);

  // Node 1, holding bundle 0, dies, and attempt B starts and prepares bundle 0.
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {0};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 2);
  PrepareBundleResourcesWithIndex(placement_group, {0});

  // Node 2, holding bundle 1, dies while B is PREPARED. Then A's callback runs.
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {1};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  RunIOService();
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::PREPARED);

  // B commits. Its success path queues bundle 1 for attempt C.
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);
  RunIOService();
  EXPECT_THAT(fake_placement_group_scheduler_->unplaced_bundle_counts_,
              ElementsAre(2, 1, 1));
  EXPECT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);
}

TEST_F(GcsPlacementGroupManagerTest, TestQueuedGroupWithNoUnplacedBundlesIsNotScheduled) {
  ///
  /// A queued group whose bundles all got placed before its queue entry ran must not
  /// be handed to the scheduler, which cannot schedule zero bundles. It must end up
  /// CREATED, its waiters must be answered, and later groups must still schedule.
  ///
  auto request = GenCreatePlacementGroupRequest(
      "", rpc::PlacementStrategy::STRICT_SPREAD, /*bundles_count=*/2);
  RegisterPlacementGroup(request, [](Status status) {});
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  OnPlacementGroupCreationSuccess(placement_group);

  // The node holding bundle 0 dies. The group is RESCHEDULING and queued.
  fake_placement_group_scheduler_->group_on_dead_node_ =
      placement_group->GetPlacementGroupID();
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {0};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);
  int wait_callback_count = 0;
  gcs_placement_group_manager_->WaitPlacementGroup(placement_group->GetPlacementGroupID(),
                                                   [&wait_callback_count](Status status) {
                                                     RAY_CHECK_OK(status);
                                                     ++wait_callback_count;
                                                   });

  // Bundle 0 is placed before the queue entry runs.
  FakeReceivePrepareRequestWithBundleIndexes(placement_group, {0});
  RunIOService();

  EXPECT_THAT(fake_placement_group_scheduler_->unplaced_bundle_counts_, ElementsAre(2));
  EXPECT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  EXPECT_EQ(wait_callback_count, 1);

  RegisterPlacementGroup(GenCreatePlacementGroupRequest(), [](Status status) {});
  EXPECT_THAT(fake_placement_group_scheduler_->unplaced_bundle_counts_,
              ElementsAre(2, 2));
}

TEST_F(GcsPlacementGroupManagerTest,
       TestDelayedCreationCallbackDoesNotAnswerWaitersWhileQueued) {
  ///
  /// A creation success's storage callback can run while the same group sits in the
  /// pending queue with unplaced bundles: a node died after the success, and the
  /// queue entry has not run yet because another group is being scheduled. The
  /// callback must not answer `WaitPlacementGroup` callers then. The queue entry's
  /// success answers them.
  ///
  /// pg 1 scheduled (attempt A), pg 2 queued -> A succeeds, storage callback delayed
  /// -> pg 2 scheduled -> node dead, pg 1 queued -> A's storage callback runs -> pg 2
  /// succeeds -> pg 1 scheduled (attempt B) -> B succeeds.
  ///
  auto request = GenCreatePlacementGroupRequest(
      "", rpc::PlacementStrategy::STRICT_SPREAD, /*bundles_count=*/2);
  RegisterPlacementGroup(request, [](Status status) {});
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  const auto placement_group_id = placement_group->GetPlacementGroupID();
  RegisterPlacementGroup(GenCreatePlacementGroupRequest(), [](Status status) {});
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);

  // Attempt A succeeds. The io service is not run, so its storage callback waits.
  PrepareBundleResources(placement_group);
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);

  // Pg 2 starts scheduling, so pg 1's queue entry cannot run while it is in flight.
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 2);
  auto other_placement_group = fake_placement_group_scheduler_->placement_groups_.back();

  // The node holding bundle 0 of pg 1 dies, which queues pg 1.
  fake_placement_group_scheduler_->group_on_dead_node_ = placement_group_id;
  fake_placement_group_scheduler_->bundles_on_dead_node_ = {0};
  gcs_placement_group_manager_->OnNodeDead(NodeID::FromRandom());
  int wait_callback_count = 0;
  gcs_placement_group_manager_->WaitPlacementGroup(placement_group_id,
                                                   [&wait_callback_count](Status status) {
                                                     RAY_CHECK_OK(status);
                                                     ++wait_callback_count;
                                                   });

  // A's storage callback runs while pg 1 is queued. Bundle 0 is still unplaced.
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 2);
  EXPECT_EQ(wait_callback_count, 0);
  EXPECT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::RESCHEDULING);

  // Pg 2 succeeds, so pg 1's queue entry runs as attempt B.
  PrepareBundleResources(other_placement_group);
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(other_placement_group);
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 3);
  EXPECT_EQ(wait_callback_count, 0);

  // B succeeds and places bundle 0, which answers the waiter.
  PrepareBundleResourcesWithIndex(placement_group, {0});
  gcs_placement_group_manager_->OnPlacementGroupCreationSuccess(placement_group);
  RunIOService();
  EXPECT_EQ(wait_callback_count, 1);
  EXPECT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  EXPECT_THAT(fake_placement_group_scheduler_->unplaced_bundle_counts_,
              ElementsAre(2, 2, 1));
}

/// TODO(sang): Currently code is badly structured that it is difficult to test
/// the following scenarios. We should rewrite some APIs and handle them.
/// 1. Node is dead before finishing to create a pg
/// (in this case, we should cancel the in-flight scheduling
/// and prioritze rescheduling to avoid partially allocated pg,
/// 2. While doing rescheduling, an additional node is dead.
/// relevant: https://github.com/ray-project/ray/pull/24875

TEST_F(GcsPlacementGroupManagerTest, TestSchedulerReinitializeAfterGcsRestart) {
  // Create a placement group and make sure it has been created successfully.
  auto job_id = JobID::FromInt(1);
  auto request = GenCreatePlacementGroupRequest(
      /* name */ "",
      rpc::PlacementStrategy::SPREAD,
      /* bundles_count */ 2,
      /* cpu_num */ 1.0,
      /* job_id */ job_id);
  auto job_table_data = GenJobTableData(job_id);
  gcs_table_storage_->JobTable().Put(job_id, *job_table_data, {[](auto) {}, io_service_});
  std::atomic<int> registered_placement_group_count{0};
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);

  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  placement_group->GetMutableBundle(0)->set_node_id(NodeID::FromRandom().Binary());
  placement_group->GetMutableBundle(1)->set_node_id(NodeID::FromRandom().Binary());
  fake_placement_group_scheduler_->placement_groups_.pop_back();
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  // Reinitialize the placement group manager and test the node dead case.
  auto gcs_init_data = LoadDataFromDataStorage();
  ASSERT_EQ(1, gcs_init_data->PlacementGroups().size());
  EXPECT_TRUE(
      gcs_init_data->PlacementGroups().find(placement_group->GetPlacementGroupID()) !=
      gcs_init_data->PlacementGroups().end());
  fake_placement_group_scheduler_->release_unused_bundles_calls_ = 0;
  fake_placement_group_scheduler_->initialize_group_to_bundles_calls_.clear();
  fake_placement_group_scheduler_->initialize_prepared_pgs_calls_.clear();
  gcs_placement_group_manager_->Initialize(*gcs_init_data);
  ASSERT_EQ(fake_placement_group_scheduler_->release_unused_bundles_calls_, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->initialize_group_to_bundles_calls_.size(),
            1);
  ASSERT_TRUE(
      fake_placement_group_scheduler_->initialize_group_to_bundles_calls_[0].contains(
          placement_group->GetPlacementGroupID()));
  ASSERT_EQ(fake_placement_group_scheduler_->initialize_prepared_pgs_calls_.size(), 1);
  ASSERT_TRUE(fake_placement_group_scheduler_->initialize_prepared_pgs_calls_[0].empty());
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
}

TEST_F(GcsPlacementGroupManagerTest, TestAutomaticCleanupWhenActorDeadAndJobDead) {
  // Test the scenario where actor dead -> job dead.
  const auto job_id = JobID::FromInt(1);
  const auto actor_id = ActorID::Of(job_id, TaskID::Nil(), 0);
  auto request = GenCreatePlacementGroupRequest(
      /* name */ "",
      rpc::PlacementStrategy::SPREAD,
      /* bundles_count */ 2,
      /* cpu_num */ 1.0,
      /* job_id */ job_id,
      /* actor_id */ actor_id);
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  auto placement_group_id = placement_group->GetPlacementGroupID();
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  // Placement group shouldn't be cleaned when only an actor is killed.
  fake_placement_group_scheduler_->destroy_bundle_resources_calls_.clear();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenActorDead(actor_id);
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_.size(), 0);
  // When both job and actor is dead, placement group should be destroyed.
  fake_placement_group_scheduler_->destroy_bundle_resources_calls_.clear();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(job_id);
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_.size(), 1);
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_[0],
            placement_group_id);
}

TEST_F(GcsPlacementGroupManagerTest, TestAutomaticCleanupWhenActorAndJobDead) {
  // Test the scenario where job dead -> actor dead.
  const auto job_id = JobID::FromInt(1);
  const auto actor_id = ActorID::Of(job_id, TaskID::Nil(), 0);
  auto request = GenCreatePlacementGroupRequest(
      /* name */ "",
      rpc::PlacementStrategy::SPREAD,
      /* bundles_count */ 2,
      /* cpu_num */ 1.0,
      /* job_id */ job_id,
      /* actor_id */ actor_id);
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  auto placement_group_id = placement_group->GetPlacementGroupID();
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  fake_placement_group_scheduler_->destroy_bundle_resources_calls_.clear();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(job_id);
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_.size(), 0);
  // Placement group shouldn't be cleaned when only an actor is killed.
  fake_placement_group_scheduler_->destroy_bundle_resources_calls_.clear();
  // This method should ensure idempotency.
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenActorDead(actor_id);
  RunIOService();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenActorDead(actor_id);
  RunIOService();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenActorDead(actor_id);
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_.size(), 1);
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_[0],
            placement_group_id);
}

TEST_F(GcsPlacementGroupManagerTest, TestAutomaticCleanupWhenOnlyJobDead) {
  // Test placement group is cleaned when both actor & job are dead.
  const auto job_id = JobID::FromInt(1);
  auto request = GenCreatePlacementGroupRequest(
      /* name */ "",
      rpc::PlacementStrategy::SPREAD,
      /* bundles_count */ 2,
      /* cpu_num */ 1.0,
      /* job_id */ job_id,
      /* actor_id */ ActorID::Nil());
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  auto placement_group_id = placement_group->GetPlacementGroupID();
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  fake_placement_group_scheduler_->destroy_bundle_resources_calls_.clear();
  // This method should ensure idempotency.
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(job_id);
  RunIOService();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(job_id);
  RunIOService();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(job_id);
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_.size(), 1);
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_[0],
            placement_group_id);
}

TEST_F(GcsPlacementGroupManagerTest,
       TestAutomaticCleanupDoNothingWhenDifferentJobIsDead) {
  // Test placement group is cleaned when both actor & job are dead.
  const auto job_id = JobID::FromInt(1);
  const auto different_job_id = JobID::FromInt(3);
  auto request = GenCreatePlacementGroupRequest(
      /* name */ "",
      rpc::PlacementStrategy::SPREAD,
      /* bundles_count */ 2,
      /* cpu_num */ 1.0,
      /* job_id */ job_id,
      /* actor_id */ ActorID::Nil());
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  // This shouldn't have been called.
  fake_placement_group_scheduler_->destroy_bundle_resources_calls_.clear();
  // This method should ensure idempotency.
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(different_job_id);
  RunIOService();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(different_job_id);
  RunIOService();
  gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(different_job_id);
  RunIOService();
  ASSERT_EQ(fake_placement_group_scheduler_->destroy_bundle_resources_calls_.size(), 0);
}

TEST_F(GcsPlacementGroupManagerTest, TestSchedulingCanceledWhenPgIsInfeasible) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request,
                         [&registered_placement_group_count](const Status &status) {
                           ++registered_placement_group_count;
                         });

  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.clear();

  // Mark it non-retryable.
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), false);
  ASSERT_EQ(placement_group->GetStats().scheduling_state(),
            rpc::PlacementGroupStats::INFEASIBLE);

  // Schedule twice to make sure it will not be scheduled afterward.
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 0);
  gcs_placement_group_manager_->SchedulePendingPlacementGroups();
  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 0);

  // Add a node and make sure it will reschedule the infeasible placement group.
  const auto &node_id = NodeID::FromRandom();
  gcs_placement_group_manager_->OnNodeAdd(node_id);
  RunIOService();

  ASSERT_EQ(fake_placement_group_scheduler_->placement_groups_.size(), 1);
  fake_placement_group_scheduler_->placement_groups_.clear();

  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  ASSERT_EQ(placement_group->GetStats().scheduling_state(),
            rpc::PlacementGroupStats::FINISHED);
}

TEST_F(GcsPlacementGroupManagerTest, TestRayNamespace) {
  auto request1 = GenCreatePlacementGroupRequest("test_name");
  job_namespace_table_[JobID::FromInt(11)] = "another_namespace";
  auto request2 = GenCreatePlacementGroupRequest(
      "test_name", rpc::PlacementStrategy::SPREAD, 2, 1.0, JobID::FromInt(11));
  auto request3 = GenCreatePlacementGroupRequest("test_name");
  {  // Create a placement group in the empty namespace.
    std::atomic<int> registered_placement_group_count(0);
    RegisterPlacementGroup(request1, [&registered_placement_group_count](Status status) {
      ++registered_placement_group_count;
    });

    ASSERT_EQ(registered_placement_group_count, 1);
    ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
    auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
    fake_placement_group_scheduler_->placement_groups_.pop_back();

    OnPlacementGroupCreationSuccess(placement_group);
    ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
    ASSERT_EQ(gcs_placement_group_manager_->GetPlacementGroupIDByName("test_name", ""),
              PlacementGroupID::FromBinary(
                  request1.placement_group_spec().placement_group_id()));
  }
  {  // Create a placement group in the empty namespace.
    job_namespace_table_[JobID::FromInt(11)] = "another_namespace";
    std::atomic<int> registered_placement_group_count(0);
    RegisterPlacementGroup(request2, [&registered_placement_group_count](Status status) {
      ++registered_placement_group_count;
    });

    ASSERT_EQ(registered_placement_group_count, 1);
    ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
    auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
    fake_placement_group_scheduler_->placement_groups_.pop_back();

    OnPlacementGroupCreationSuccess(placement_group);
    ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
    ASSERT_EQ(gcs_placement_group_manager_->GetPlacementGroupIDByName(
                  "test_name", "another_namespace"),
              PlacementGroupID::FromBinary(
                  request2.placement_group_spec().placement_group_id()));
    ASSERT_NE(gcs_placement_group_manager_->GetPlacementGroupIDByName(
                  "test_name", "another_namespace"),
              PlacementGroupID::FromBinary(
                  request1.placement_group_spec().placement_group_id()));
  }
  {  // Placement groups with the same namespace, different jobs should still collide.
    std::promise<void> promise;
    gcs_placement_group_manager_->RegisterPlacementGroup(
        std::make_shared<gcs::GcsPlacementGroup>(request3, "", counter_, clock_),
        [&promise](Status status) {
          ASSERT_FALSE(status.ok());
          promise.set_value();
        });
    RunIOService();
    promise.get_future().get();

    ASSERT_EQ(gcs_placement_group_manager_->GetPlacementGroupIDByName("test_name", ""),
              PlacementGroupID::FromBinary(
                  request1.placement_group_spec().placement_group_id()));
  }
}

TEST_F(GcsPlacementGroupManagerTest, TestStats) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  RegisterPlacementGroup(request,
                         [&registered_placement_group_count](const Status &status) {
                           ++registered_placement_group_count;
                         });

  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.clear();

  /// Feasible, but still failing.
  {
    ASSERT_EQ(placement_group->GetStats().scheduling_attempt(), 1);
    ASSERT_EQ(placement_group->GetStats().scheduling_state(),
              rpc::PlacementGroupStats::QUEUED);
    gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
        placement_group, GetExpBackOff(), /*is_feasible*/ true);
    ASSERT_TRUE(WaitForCondition(
        [this]() {
          RunIOService();
          return fake_placement_group_scheduler_->GetPlacementGroupCount() == 1;
        },
        10 * 1000));
    auto last_placement_group = fake_placement_group_scheduler_->placement_groups_.back();
    fake_placement_group_scheduler_->placement_groups_.clear();
    ASSERT_EQ(last_placement_group->GetStats().scheduling_state(),
              rpc::PlacementGroupStats::NO_RESOURCES);
    ASSERT_EQ(last_placement_group->GetStats().scheduling_attempt(), 2);
  }

  /// Feasible, but failed to commit resources.
  {
    placement_group->UpdateState(rpc::PlacementGroupTableData::RESCHEDULING);
    gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
        placement_group, GetExpBackOff(), /*is_feasible*/ true);
    // A failed RESCHEDULING placement group is retried on the next scheduling trigger.
    gcs_placement_group_manager_->SchedulePendingPlacementGroups();
    ASSERT_TRUE(WaitForCondition(
        [this]() {
          RunIOService();
          return fake_placement_group_scheduler_->GetPlacementGroupCount() == 1;
        },
        10 * 1000));
    auto last_placement_group = fake_placement_group_scheduler_->placement_groups_.back();
    fake_placement_group_scheduler_->placement_groups_.clear();
    ASSERT_EQ(last_placement_group->GetStats().scheduling_state(),
              rpc::PlacementGroupStats::FAILED_TO_COMMIT_RESOURCES);
    ASSERT_EQ(last_placement_group->GetStats().scheduling_attempt(), 3);
  }

  // Check that the placement_group scheduling state is `FINISHED`.
  {
    OnPlacementGroupCreationSuccess(placement_group);
    ASSERT_EQ(placement_group->GetStats().scheduling_state(),
              rpc::PlacementGroupStats::FINISHED);
    ASSERT_EQ(placement_group->GetStats().scheduling_attempt(), 3);
  }
}

TEST_F(GcsPlacementGroupManagerTest, TestStatsCreationTime) {
  auto request = GenCreatePlacementGroupRequest();
  std::atomic<int> registered_placement_group_count(0);
  auto request_received_ns = clock_.NowUnixNanos();
  RegisterPlacementGroup(request,
                         [&registered_placement_group_count](const Status &status) {
                           ++registered_placement_group_count;
                         });
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);
  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  fake_placement_group_scheduler_->placement_groups_.clear();

  // Advance time to simulate delay before scheduling retry.
  clock_.AdvanceTime(absl::Milliseconds(100));

  /// Failed to create a pg.
  gcs_placement_group_manager_->OnPlacementGroupCreationFailed(
      placement_group, GetExpBackOff(), /*is_feasible*/ true);
  auto scheduling_started_ns = clock_.NowUnixNanos();
  ASSERT_TRUE(WaitForCondition(
      [this]() {
        RunIOService();
        return fake_placement_group_scheduler_->GetPlacementGroupCount() == 1;
      },
      10 * 1000));

  // Advance time to simulate scheduling duration.
  clock_.AdvanceTime(absl::Milliseconds(50));

  OnPlacementGroupCreationSuccess(placement_group);
  auto scheduling_done_ns = clock_.NowUnixNanos();

  /// Make sure the creation time is correctly recorded.
  ASSERT_NE(placement_group->GetStats().scheduling_latency_us(), 0);
  ASSERT_NE(placement_group->GetStats().end_to_end_creation_latency_us(), 0);
  // With FakeClock, we have precise control over time, so we can make exact assertions.
  auto scheduling_latency_us =
      absl::Nanoseconds(scheduling_done_ns - scheduling_started_ns) /
      absl::Microseconds(1);
  auto end_to_end_creation_latency_us =
      absl::Nanoseconds(scheduling_done_ns - request_received_ns) / absl::Microseconds(1);
  ASSERT_EQ(placement_group->GetStats().scheduling_latency_us(), scheduling_latency_us);
  ASSERT_EQ(placement_group->GetStats().end_to_end_creation_latency_us(),
            end_to_end_creation_latency_us);
}

TEST_F(GcsPlacementGroupManagerTest, TestGetAllPlacementGroupInfoLimit) {
  auto num_pgs = 3;
  std::atomic<int> registered_placement_group_count(0);
  for (int i = 0; i < num_pgs; i++) {
    auto request = GenCreatePlacementGroupRequest();
    RegisterPlacementGroup(request,
                           [&registered_placement_group_count](const Status &status) {
                             ++registered_placement_group_count;
                           });
  }
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);

  {
    rpc::GetAllPlacementGroupRequest request;
    rpc::GetAllPlacementGroupReply reply;
    std::promise<void> promise;
    auto callback = [&promise](Status status,
                               std::function<void()> success,
                               std::function<void()> failure) { promise.set_value(); };
    gcs_placement_group_manager_->HandleGetAllPlacementGroup(request, &reply, callback);
    RunIOService();
    promise.get_future().get();
    ASSERT_EQ(reply.placement_group_table_data().size(), 3);
    ASSERT_EQ(reply.total(), 3);
  }
  {
    rpc::GetAllPlacementGroupRequest request;
    rpc::GetAllPlacementGroupReply reply;
    request.set_limit(2);
    std::promise<void> promise;
    auto callback = [&promise](Status status,
                               std::function<void()> success,
                               std::function<void()> failure) { promise.set_value(); };
    gcs_placement_group_manager_->HandleGetAllPlacementGroup(request, &reply, callback);
    RunIOService();
    promise.get_future().get();
    ASSERT_EQ(reply.placement_group_table_data().size(), 2);
    ASSERT_EQ(reply.total(), 3);
  }
}

TEST_F(GcsPlacementGroupManagerTest, TestCheckCreatorJobIsDeadWhenGcsRestart) {
  auto job_id = JobID::FromInt(1);
  auto request = GenCreatePlacementGroupRequest(
      /* name */ "",
      rpc::PlacementStrategy::SPREAD,
      /* bundles_count */ 2,
      /* cpu_num */ 1.0,
      /* job_id */ job_id);
  auto job_table_data = GenJobTableData(job_id);
  job_table_data->set_is_dead(true);
  gcs_table_storage_->JobTable().Put(job_id, *job_table_data, {[](auto) {}, io_service_});
  std::atomic<int> registered_placement_group_count{0};
  RegisterPlacementGroup(request, [&registered_placement_group_count](Status status) {
    ++registered_placement_group_count;
  });
  ASSERT_EQ(registered_placement_group_count, 1);
  ASSERT_EQ(fake_placement_group_scheduler_->GetPlacementGroupCount(), 1);

  auto placement_group = fake_placement_group_scheduler_->placement_groups_.back();
  OnPlacementGroupCreationSuccess(placement_group);
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::CREATED);
  // Reinitialize the placement group manager and the job is dead.
  auto gcs_init_data = LoadDataFromDataStorage();
  ASSERT_EQ(1, gcs_init_data->PlacementGroups().size());
  EXPECT_TRUE(
      gcs_init_data->PlacementGroups().find(placement_group->GetPlacementGroupID()) !=
      gcs_init_data->PlacementGroups().end());
  fake_placement_group_scheduler_->initialize_group_to_bundles_calls_.clear();
  fake_placement_group_scheduler_->initialize_prepared_pgs_calls_.clear();
  gcs_placement_group_manager_->Initialize(*gcs_init_data);
  ASSERT_EQ(fake_placement_group_scheduler_->initialize_group_to_bundles_calls_.size(),
            1);
  ASSERT_TRUE(
      fake_placement_group_scheduler_->initialize_group_to_bundles_calls_[0].contains(
          placement_group->GetPlacementGroupID()));
  ASSERT_EQ(fake_placement_group_scheduler_->initialize_prepared_pgs_calls_.size(), 1);
  ASSERT_TRUE(fake_placement_group_scheduler_->initialize_prepared_pgs_calls_[0].empty());
  // Make sure placement group is removed after gcs restart for the creator job is dead
  ASSERT_EQ(placement_group->GetState(), rpc::PlacementGroupTableData::REMOVED);
}

}  // namespace gcs
}  // namespace ray
