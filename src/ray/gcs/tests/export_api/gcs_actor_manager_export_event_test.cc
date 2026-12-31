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
#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <list>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ray/asio/instrumented_io_context.h"
#include "ray/asio/periodical_runner.h"
#include "ray/common/runtime_env_manager.h"
#include "ray/common/test_utils.h"
#include "ray/core_worker_rpc_client/core_worker_client_pool.h"
#include "ray/core_worker_rpc_client/fake_core_worker_client.h"
#include "ray/gcs/actor/gcs_actor.h"
#include "ray/gcs/actor/gcs_actor_manager.h"
#include "ray/gcs/fake_gcs_kv_manager.h"
#include "ray/gcs/gcs_function_manager.h"
#include "ray/gcs/store_client/in_memory_store_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/observability/fake_ray_event_recorder.h"
#include "ray/pubsub/fake_publisher.h"
#include "ray/pubsub/publisher.h"
#include "ray/raylet_rpc_client/fake_raylet_client.h"
#include "ray/util/clock.h"
#include "ray/util/event.h"

namespace ray {
namespace gcs {

using json = nlohmann::json;

// Hand-written fake actor scheduler with plain overrides.
class FakeActorScheduler : public gcs::GcsActorSchedulerInterface {
 public:
  FakeActorScheduler() = default;

  void Schedule(std::shared_ptr<gcs::GcsActor> actor) override {
    actors.push_back(actor);
  }
  void Reschedule(std::shared_ptr<gcs::GcsActor> actor) override {}
  void ReleaseUnusedActorWorkers(const absl::flat_hash_map<NodeID, std::vector<WorkerID>>
                                     &node_to_workers) override {}
  void OnActorDestruction(std::shared_ptr<gcs::GcsActor> actor) override {
    const auto &actor_id = actor->GetActorID();
    auto pending_it =
        std::find_if(actors.begin(),
                     actors.end(),
                     [actor_id](const std::shared_ptr<gcs::GcsActor> &current_actor) {
                       return current_actor->GetActorID() == actor_id;
                     });
    if (pending_it != actors.end()) {
      actors.erase(pending_it);
    }
  }

  std::string DebugString() const override { return ""; }
  std::vector<ActorID> CancelOnNode(const NodeID &node_id) override { return {}; }
  ActorID CancelOnWorker(const NodeID &node_id, const WorkerID &worker_id) override {
    return ActorID::Nil();
  }
  void CancelOnLeasing(const NodeID &node_id,
                       const ActorID &actor_id,
                       const LeaseID &lease_id) override {}

  std::vector<std::shared_ptr<gcs::GcsActor>> actors;
};

class FakeWorkerClient : public rpc::FakeCoreWorkerClient {
 public:
  explicit FakeWorkerClient(instrumented_io_context &io_service)
      : io_service_(io_service) {}

  void WaitForActorRefDeleted(
      rpc::WaitForActorRefDeletedRequest &&request,
      const rpc::ClientCallback<rpc::WaitForActorRefDeletedReply> &callback) override {
    callbacks_.push_back(callback);
  }

  void KillActor(const rpc::KillActorRequest &request,
                 const rpc::ClientCallback<rpc::KillActorReply> &callback) override {
    killed_actors_.push_back(ActorID::FromBinary(request.intended_actor_id()));
  }

  bool Reply(Status status = Status::OK()) {
    if (callbacks_.size() == 0) {
      return false;
    }

    // The created_actors_ of gcs actor manager will be modified in io_service thread.
    // In order to avoid multithreading reading and writing created_actors_, we also
    // send the `WaitForActorRefDeleted` callback operation to io_service thread.
    std::promise<bool> promise;
    io_service_.post(
        [this, status, &promise]() {
          auto callback = callbacks_.front();
          auto reply = rpc::WaitForActorRefDeletedReply();
          callback(status, std::move(reply));
          promise.set_value(false);
        },
        "test");
    (void)promise.get_future().get();

    callbacks_.pop_front();
    return true;
  }

  std::list<rpc::ClientCallback<rpc::WaitForActorRefDeletedReply>> callbacks_;
  std::vector<ActorID> killed_actors_;
  instrumented_io_context &io_service_;
};

class GcsActorManagerTest : public ::testing::Test {
 public:
  GcsActorManagerTest() : periodical_runner_(PeriodicalRunner::Create(io_service_)) {
    // Pin ray events off so WriteActorExportEvent exercises the export-API (file) path
    // instead of short-circuiting to the RayEventRecorder.
    RayConfig::instance().initialize(
        R"(
{
  "maximum_gcs_destroyed_actor_cached_count": 10,
  "enable_export_api_write": true,
  "enable_ray_event": false
}
  )");
    std::promise<bool> promise;
    thread_io_service_.reset(new std::thread([this, &promise] {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_.get_executor());
      promise.set_value(true);
      io_service_.run();
    }));
    (void)promise.get_future().get();
    worker_client_ = std::make_shared<FakeWorkerClient>(io_service_);
    runtime_env_mgr_ =
        std::make_unique<ray::RuntimeEnvManager>([](auto, auto f) { f(true); });
    std::vector<rpc::ChannelType> channels = {rpc::ChannelType::GCS_ACTOR_CHANNEL};
    auto publisher = std::make_unique<ray::pubsub::Publisher>(
        std::vector<rpc::ChannelType>{
            rpc::ChannelType::GCS_ACTOR_CHANNEL,
        },
        /*periodical_runner=*/*periodical_runner_,
        /*clock=*/clock_,
        /*subscriber_timeout_ms=*/absl::ToInt64Milliseconds(absl::Seconds(30)),
        /*batch_size=*/100);

    gcs_publisher_ = std::make_unique<pubsub::GcsPublisher>(std::move(publisher));
    observability_publisher_ = std::make_shared<pubsub::ObservabilityPublisher>(
        std::make_unique<pubsub::FakePublisher>());
    gcs_table_storage_ =
        std::make_unique<gcs::GcsTableStorage>(std::make_unique<InMemoryStoreClient>());
    kv_ = std::make_unique<gcs::FakeInternalKV>();
    function_manager_ = std::make_unique<gcs::GCSFunctionManager>(*kv_, io_service_);
    auto actor_scheduler = std::make_unique<FakeActorScheduler>();
    fake_actor_scheduler_ = actor_scheduler.get();
    raylet_client_pool_ =
        std::make_unique<rpc::RayletClientPool>([](const rpc::Address &address) {
          return std::make_shared<rpc::FakeRayletClient>();
        });
    worker_client_pool_ = std::make_unique<rpc::CoreWorkerClientPool>(
        [this](const rpc::Address &address) { return worker_client_; });
    gcs_actor_manager_ = std::make_unique<gcs::GcsActorManager>(
        std::move(actor_scheduler),
        gcs_table_storage_.get(),
        io_service_,
        gcs_publisher_.get(),
        *runtime_env_mgr_,
        *function_manager_,
        [](const ActorID &actor_id) {},
        [](const PlacementGroupID &) { return true; },
        [](const JobID &) { return true; },
        *raylet_client_pool_,
        *worker_client_pool_,
        /*ray_event_recorder=*/fake_ray_event_recorder_,
        /*session_name=*/"",
        actor_by_state_gauge_,
        gcs_actor_by_state_gauge_,
        observability_publisher_.get(),
        clock_);

    for (int i = 1; i <= 10; i++) {
      auto job_id = JobID::FromInt(i);
      job_namespace_table_[job_id] = "";
    }
    log_dir_ = "event_123";
  }

  virtual ~GcsActorManagerTest() {
    io_service_.stop();
    thread_io_service_->join();
    std::filesystem::remove_all(log_dir_.c_str());
  }

  void WaitActorCreated(const ActorID &actor_id) {
    auto condition = [this, actor_id]() {
      // The created_actors_ of gcs actor manager will be modified in io_service thread.
      // In order to avoid multithreading reading and writing created_actors_, we also
      // send the read operation to io_service thread.
      std::promise<bool> promise;
      io_service_.post(
          [this, actor_id, &promise]() {
            const auto &created_actors = gcs_actor_manager_->GetCreatedActors();
            for (auto &node_iter : created_actors) {
              for (auto &actor_iter : node_iter.second) {
                if (actor_iter.second == actor_id) {
                  promise.set_value(true);
                  return;
                }
              }
            }
            promise.set_value(false);
          },
          "test");
      return promise.get_future().get();
    };
    EXPECT_TRUE(WaitForCondition(condition, timeout_ms_.count()));
  }

  rpc::Address RandomAddress() const {
    rpc::Address address;
    auto node_id = NodeID::FromRandom();
    auto worker_id = WorkerID::FromRandom();
    address.set_node_id(node_id.Binary());
    address.set_worker_id(worker_id.Binary());
    return address;
  }

  std::shared_ptr<gcs::GcsActor> RegisterActor(
      const JobID &job_id,
      int max_restarts = 0,
      bool detached = false,
      const std::string &name = "",
      const std::string &ray_namespace = "test") {
    std::promise<std::shared_ptr<gcs::GcsActor>> promise;
    auto request =
        GenRegisterActorRequest(job_id, max_restarts, detached, name, ray_namespace);
    // `DestroyActor` triggers some asynchronous operations.
    // If we register an actor after destroying an actor, it may result in multithreading
    // reading and writing the same variable. In order to avoid the problem of
    // multithreading, we put `RegisterActor` to io_service thread.
    io_service_.post(
        [this, request, &promise]() {
          auto status = gcs_actor_manager_->RegisterActor(
              request, [this, request, &promise](const Status &) {
                auto actor_id = ActorID::FromBinary(
                    request.task_spec().actor_creation_task_spec().actor_id());
                promise.set_value(
                    gcs_actor_manager_->registered_actors_.contains(actor_id)
                        ? gcs_actor_manager_->registered_actors_[actor_id]
                        : nullptr);
              });
          if (!status.ok()) {
            promise.set_value(nullptr);
          }
        },
        "test");
    return promise.get_future().get();
  }

  FakeClock clock_;
  instrumented_io_context io_service_;
  std::unique_ptr<std::thread> thread_io_service_;
  std::shared_ptr<gcs::GcsTableStorage> gcs_table_storage_;
  // Actor scheduler's ownership lies in actor manager.
  FakeActorScheduler *fake_actor_scheduler_ = nullptr;
  std::shared_ptr<FakeWorkerClient> worker_client_;
  std::unique_ptr<rpc::RayletClientPool> raylet_client_pool_;
  std::unique_ptr<rpc::CoreWorkerClientPool> worker_client_pool_;
  absl::flat_hash_map<JobID, std::string> job_namespace_table_;
  std::unique_ptr<gcs::GcsActorManager> gcs_actor_manager_;
  std::shared_ptr<pubsub::GcsPublisher> gcs_publisher_;
  std::shared_ptr<pubsub::ObservabilityPublisher> observability_publisher_;
  std::unique_ptr<ray::RuntimeEnvManager> runtime_env_mgr_;
  const std::chrono::milliseconds timeout_ms_{2000};
  absl::Mutex mutex_;
  std::unique_ptr<gcs::GCSFunctionManager> function_manager_;
  std::unique_ptr<gcs::FakeInternalKV> kv_;
  std::shared_ptr<PeriodicalRunner> periodical_runner_;
  std::string log_dir_;
  observability::FakeRayEventRecorder fake_ray_event_recorder_;
  ray::observability::FakeGauge actor_by_state_gauge_;
  ray::observability::FakeGauge gcs_actor_by_state_gauge_;
};

TEST_F(GcsActorManagerTest, TestBasic) {
  std::vector<SourceTypeVariant> source_types = {
      rpc::ExportEvent_SourceType::ExportEvent_SourceType_EXPORT_ACTOR};
  RayEventInit(source_types, absl::flat_hash_map<std::string, std::string>(), log_dir_);
  auto job_id = JobID::FromInt(1);
  auto registered_actor = RegisterActor(job_id);
  rpc::CreateActorRequest create_actor_request;
  create_actor_request.mutable_task_spec()->CopyFrom(
      registered_actor->GetCreationTaskSpecification().GetMessage());
  create_actor_request.mutable_task_spec()->mutable_labels()->insert({"w00t", "hi"});
  RAY_CHECK_EQ(
      gcs_actor_manager_->CountFor(rpc::ActorTableData::DEPENDENCIES_UNREADY, ""), 1);

  std::vector<std::shared_ptr<gcs::GcsActor>> finished_actors;
  Status status = gcs_actor_manager_->CreateActor(
      create_actor_request,
      [&finished_actors](const std::shared_ptr<gcs::GcsActor> &result_actor,
                         const rpc::PushTaskReply &,
                         const Status &) { finished_actors.emplace_back(result_actor); });
  RAY_CHECK_OK(status);
  RAY_CHECK_EQ(gcs_actor_manager_->CountFor(rpc::ActorTableData::PENDING_CREATION, ""),
               1);

  ASSERT_EQ(finished_actors.size(), 0);
  ASSERT_EQ(fake_actor_scheduler_->actors.size(), 1);
  auto actor = fake_actor_scheduler_->actors.back();
  fake_actor_scheduler_->actors.pop_back();

  // Check that the actor is in state `ALIVE`.
  actor->UpdateAddress(RandomAddress());
  gcs_actor_manager_->OnActorCreationSuccess(actor, rpc::PushTaskReply());
  WaitActorCreated(actor->GetActorID());
  ASSERT_EQ(finished_actors.size(), 1);
  RAY_CHECK_EQ(gcs_actor_manager_->CountFor(rpc::ActorTableData::ALIVE, ""), 1);

  ASSERT_TRUE(worker_client_->Reply());
  ASSERT_EQ(actor->GetState(), rpc::ActorTableData::DEAD);
  RAY_CHECK_EQ(gcs_actor_manager_->CountFor(rpc::ActorTableData::ALIVE, ""), 0);
  RAY_CHECK_EQ(gcs_actor_manager_->CountFor(rpc::ActorTableData::DEAD, ""), 1);

  // Check correct export events are written for each of the 4 state transitions
  int num_retry = 5;
  int num_export_events = 4;
  std::vector<std::string> expected_states = {
      "DEPENDENCIES_UNREADY", "PENDING_CREATION", "ALIVE", "DEAD"};
  std::vector<std::string> vc;
  for (int i = 0; i < num_retry; i++) {
    ReadContentFromFile(vc, log_dir_ + "/export_events/event_EXPORT_ACTOR.log");
    if (static_cast<int>(vc.size()) == num_export_events) {
      for (int event_idx = 0; event_idx < num_export_events; event_idx++) {
        json export_event_as_json = json::parse(vc[event_idx]);
        json event_data = export_event_as_json["event_data"].get<json>();
        ASSERT_EQ(event_data["state"], expected_states[event_idx]);
        if (event_idx == num_export_events - 1) {
          // Verify death cause for last actor DEAD event
          ASSERT_EQ(
              event_data["death_cause"]["actor_died_error_context"]["error_message"],
              "The actor is dead because all references to the actor were removed "
              "including lineage ref count.");
        }
        if (expected_states[event_idx] == "ALIVE") {
          ASSERT_EQ(event_data["labels"]["w00t"], "hi");
        }
      }
      return;
    } else {
      // Sleep and retry
      std::this_thread::sleep_for(std::chrono::seconds(1));
      vc.clear();
    }
  }
  ReadContentFromFile(vc, log_dir_ + "/export_events/event_EXPORT_ACTOR.log");
  std::ostringstream lines;
  for (auto line : vc) {
    lines << line << "\n";
  }
  ASSERT_TRUE(false) << "Export API wrote " << static_cast<int>(vc.size())
                     << " lines, but expecting " << num_export_events << ".\nLines:\n"
                     << lines.str();
}

}  // namespace gcs
}  // namespace ray
