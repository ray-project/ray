// Copyright 2025 The Ray Authors.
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

#include "ray/core_worker/core_worker.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <deque>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/clock.h"
#include "ray/asio/fake_periodical_runner.h"
#include "ray/common/buffer.h"
#include "ray/common/ray_config.h"
#include "ray/common/ray_object.h"
#include "ray/common/test_utils.h"
#include "ray/core_worker/actor_management/actor_creator.h"
#include "ray/core_worker/actor_management/actor_manager.h"
#include "ray/core_worker/context.h"
#include "ray/core_worker/core_worker_rpc_proxy.h"
#include "ray/core_worker/future_resolver.h"
#include "ray/core_worker/generator_waiter.h"
#include "ray/core_worker/grpc_service.h"
#include "ray/core_worker/object_recovery_manager.h"
#include "ray/core_worker/reference_counter.h"
#include "ray/core_worker/reference_counter_interface.h"
#include "ray/core_worker/store_provider/memory_store/memory_store.h"
#include "ray/core_worker/store_provider/plasma_store_provider.h"
#include "ray/core_worker/task_submission/actor_task_submitter.h"
#include "ray/core_worker/task_submission/normal_task_submitter.h"
#include "ray/core_worker_rpc_client/core_worker_client_pool.h"
#include "ray/core_worker_rpc_client/fake_core_worker_client.h"
#include "ray/gcs_rpc_client/fake_gcs_client.h"
#include "ray/object_manager/plasma/fake_plasma_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/observability/fake_ray_event_recorder.h"
#include "ray/pubsub/fake_subscriber.h"
#include "ray/pubsub/publisher.h"
#include "ray/raylet_ipc_client/fake_raylet_ipc_client.h"
#include "ray/raylet_rpc_client/fake_raylet_client.h"
#include "ray/util/clock.h"

namespace ray {
namespace core {

/// FakeRayletClient that captures PinObjectIDs callbacks for test control.
class TestRayletClient : public rpc::FakeRayletClient {
 public:
  void PinObjectIDs(
      const rpc::Address &caller_address,
      const std::vector<ObjectID> &object_ids,
      const ObjectID &generator_id,
      const WorkerID &producer_worker_id,
      const rpc::ClientCallback<rpc::PinObjectIDsReply> &callback) override {
    rpc::FakeRayletClient::PinObjectIDs(
        caller_address, object_ids, generator_id, producer_worker_id, callback);
    pin_callbacks_.push_back(callback);
  }

  size_t FlushPinCallbacks(bool success = true) {
    auto callbacks = std::move(pin_callbacks_);
    pin_callbacks_.clear();
    for (const auto &callback : callbacks) {
      rpc::PinObjectIDsReply reply;
      reply.add_successes(success);
      callback(Status::OK(), std::move(reply));
    }
    return callbacks.size();
  }

  std::vector<rpc::ClientCallback<rpc::PinObjectIDsReply>> pin_callbacks_;
};

/// Local raylet client whose PinObjectIDs replies the test controls. By default it
/// never replies, like FakeRayletClient. Thread-safe, since a pin can be requested
/// from a thread other than the test's.
class LocalPinRayletClient : public rpc::FakeRayletClient {
 public:
  void PinObjectIDs(
      const rpc::Address &caller_address,
      const std::vector<ObjectID> &object_ids,
      const ObjectID &generator_id,
      const WorkerID &producer_worker_id,
      const rpc::ClientCallback<rpc::PinObjectIDsReply> &callback) override {
    std::optional<std::pair<Status, bool>> auto_reply;
    {
      absl::MutexLock lock(&mu_);
      rpc::FakeRayletClient::PinObjectIDs(
          caller_address, object_ids, generator_id, producer_worker_id, callback);
      if (!auto_reply_.has_value()) {
        pending_callbacks_.push_back(callback);
        return;
      }
      auto_reply = auto_reply_;
    }
    // Reply outside the lock, so the callback may call back into this client.
    rpc::PinObjectIDsReply reply;
    reply.add_successes(auto_reply->second);
    callback(auto_reply->first, std::move(reply));
  }

  /// Reply to every later pin right away with the given status and result.
  void AutoReply(const Status &status, bool success) {
    absl::MutexLock lock(&mu_);
    auto_reply_.emplace(status, success);
  }

  size_t NumPendingPins() {
    absl::MutexLock lock(&mu_);
    return pending_callbacks_.size();
  }

  /// Reply to the oldest pending pin. Returns false if there is none.
  bool ReplyPin(bool success) {
    rpc::ClientCallback<rpc::PinObjectIDsReply> callback;
    {
      absl::MutexLock lock(&mu_);
      if (pending_callbacks_.empty()) {
        return false;
      }
      callback = std::move(pending_callbacks_.front());
      pending_callbacks_.pop_front();
    }
    rpc::PinObjectIDsReply reply;
    reply.add_successes(success);
    callback(Status::OK(), std::move(reply));
    return true;
  }

 private:
  absl::Mutex mu_;
  std::optional<std::pair<Status, bool>> auto_reply_ ABSL_GUARDED_BY(mu_);
  std::deque<rpc::ClientCallback<rpc::PinObjectIDsReply>> pending_callbacks_
      ABSL_GUARDED_BY(mu_);
};

/// One UpdateGeneratorBackpressureConsumed request: executor, generator, consumed count.
using ConsumedUpdate = std::tuple<WorkerID, ObjectID, int64_t>;

/// FakeCoreWorkerClient that records the consumed-count updates sent to its worker.
class ConsumedUpdateRecordingClient : public rpc::FakeCoreWorkerClient {
 public:
  ConsumedUpdateRecordingClient(WorkerID worker_id, std::vector<ConsumedUpdate> *log)
      : worker_id_(worker_id), log_(log) {}

  void UpdateGeneratorBackpressureConsumed(
      rpc::UpdateGeneratorBackpressureConsumedRequest &&request,
      const rpc::ClientCallback<rpc::UpdateGeneratorBackpressureConsumedReply> &callback)
      override {
    log_->emplace_back(worker_id_,
                       ObjectID::FromBinary(request.generator_id()),
                       request.total_num_object_consumed());
  }

 private:
  WorkerID worker_id_;
  std::vector<ConsumedUpdate> *log_;
};

class CoreWorkerTest : public ::testing::Test {
 public:
  explicit CoreWorkerTest(bool lineage_pinning_enabled = false)
      : io_work_(io_service_.get_executor()),
        task_execution_service_work_(task_execution_service_.get_executor()),
        object_freed_callback_service_work_(
            object_freed_callback_service_.get_executor()) {
    CoreWorkerOptions options;
    options.worker_type = WorkerType::WORKER;
    options.language = Language::PYTHON;
    options.node_ip_address = "127.0.0.1";
    options.on_object_freed_callback = [this](const ObjectID &object_id) {
      hook_calls_.push_back(object_id);
    };
    options.task_execution_callback =
        [](const rpc::Address &caller_address,
           TaskType task_type,
           const std::string task_name,
           const RayFunction &ray_function,
           const std::unordered_map<std::string, double> &required_resources,
           const std::vector<std::shared_ptr<RayObject>> &args,
           const std::vector<rpc::ObjectReference> &arg_refs,
           const std::string &debugger_breakpoint,
           const std::string &serialized_retry_exception_allowlist,
           std::vector<std::pair<ObjectID, std::shared_ptr<RayObject>>> *returns,
           std::vector<std::pair<ObjectID, std::shared_ptr<RayObject>>> *dynamic_returns,
           std::vector<std::pair<ObjectID, bool>> *streaming_generator_returns,
           std::shared_ptr<RayObject> *streaming_generator_completion_error,
           std::shared_ptr<LocalMemoryBuffer> &creation_task_exception_pb_bytes,
           bool *is_retryable_error,
           std::string *actor_repr_name,
           std::string *application_error,
           const std::vector<ConcurrencyGroup> &defined_concurrency_groups,
           const std::string name_of_concurrency_group_to_execute,
           bool is_reattempt,
           bool is_streaming_generator,
           bool retry_exception,
           int64_t generator_backpressure_num_objects,
           int64_t num_objects_per_yield,
           const std::optional<std::string> &tensor_transport) -> Status {
      return Status::OK();
    };

    client_call_manager_ = std::make_unique<rpc::ClientCallManager>(
        io_service_, /*record_stats=*/false, /*local_address=*/"");

    auto core_worker_client_pool =
        std::make_shared<rpc::CoreWorkerClientPool>([this](const rpc::Address &addr) {
          return std::make_shared<ConsumedUpdateRecordingClient>(
              WorkerID::FromBinary(addr.worker_id()), &consumed_updates_);
        });

    test_raylet_client_ = std::make_shared<TestRayletClient>();
    auto raylet_client_pool = std::make_shared<rpc::RayletClientPool>(
        [this](const rpc::Address &) { return test_raylet_client_; });

    fake_gcs_client_ = std::make_shared<gcs::FakeGcsClient>();

    local_pin_raylet_client_ = std::make_shared<LocalPinRayletClient>();
    std::shared_ptr<rpc::FakeRayletClient> fake_local_raylet_rpc_client =
        local_pin_raylet_client_;
    local_raylet_client_ = fake_local_raylet_rpc_client;

    auto fake_raylet_ipc_client = std::make_shared<ipc::FakeRayletIpcClient>();
    fake_plasma_client_ = std::make_shared<plasma::FakePlasmaClient>();
    auto plasma_store_provider = std::make_shared<CoreWorkerPlasmaStoreProvider>(
        /*store_socket=*/"",
        fake_raylet_ipc_client,
        /*check_signals=*/[] { return Status::OK(); },
        /*warmup=*/false,
        /*store_client=*/fake_plasma_client_,
        /*fetch_batch_size=*/1,
        /*clock=*/clock_,
        /*get_current_call_site=*/nullptr);

    auto service_handler = std::make_unique<CoreWorkerServiceHandlerProxy>();
    auto worker_context = std::make_unique<WorkerContext>(
        WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(1));
    auto core_worker_server =
        std::make_unique<rpc::GrpcServer>(WorkerTypeString(options.worker_type), 0, true);
    core_worker_server->RegisterService(
        std::make_unique<rpc::CoreWorkerGrpcService>(
            io_service_, *service_handler, /*max_active_rpcs_per_handler_=*/-1),
        false /* token_auth */);
    core_worker_server->Run();

    rpc_address_.set_ip_address(options.node_ip_address);
    rpc_address_.set_port(core_worker_server->GetPort());
    rpc_address_.set_node_id(NodeID::FromRandom().Binary());
    rpc_address_.set_worker_id(worker_context->GetWorkerID().Binary());

    fake_periodical_runner_ = std::make_unique<FakePeriodicalRunner>();

    auto object_info_publisher = std::make_unique<pubsub::Publisher>(
        /*channels=*/
        std::vector<rpc::ChannelType>{rpc::ChannelType::WORKER_REF_REMOVED_CHANNEL,
                                      rpc::ChannelType::WORKER_OBJECT_LOCATIONS_CHANNEL},
        /*periodical_runner=*/*fake_periodical_runner_,
        /*clock=*/clock_,
        /*subscriber_timeout_ms=*/RayConfig::instance().subscriber_timeout_ms(),
        /*publish_batch_size_=*/RayConfig::instance().publish_batch_size(),
        worker_context->GetWorkerID());

    object_info_publisher_ = object_info_publisher.get();

    auto fake_object_info_subscriber = std::make_unique<pubsub::FakeSubscriber>();

    reference_counter_ = std::make_shared<ReferenceCounter>(
        rpc_address_,
        object_info_publisher.get(),
        fake_object_info_subscriber.get(),
        [this](const NodeID &node_id) { return dead_nodes_.contains(node_id); },
        [this](const ObjectID &object_id, const absl::flat_hash_set<NodeID> &locations) {
          core_worker_->FreeObjectOnNodesAsync(object_id, locations);
        },
        fake_owned_object_count_gauge_,
        fake_owned_object_size_gauge_,
        lineage_pinning_enabled);

    // Mock reference counter as enabled
    memory_store_ = std::make_shared<CoreWorkerMemoryStore>(
        io_service_, clock_, reference_counter_ != nullptr, nullptr);

    auto future_resolver = std::make_unique<FutureResolver>(
        memory_store_,
        reference_counter_,
        [](const ObjectID &object_id,
           const absl::flat_hash_set<NodeID> &locations,
           uint64_t object_size) {},
        core_worker_client_pool,
        rpc_address_);

    auto task_event_buffer = std::make_unique<worker::TaskEventBufferImpl>(
        std::make_unique<gcs::FakeGcsClient>(),
        std::make_unique<rpc::EventAggregatorClientImpl>(0, *client_call_manager_),
        "test_session",
        NodeID::Nil(),
        clock_);

    task_manager_ = std::make_shared<TaskManager>(
        *memory_store_,
        *reference_counter_,
        [](const RayObject &object, const ObjectID &object_id) { return Status::OK(); },
        [](TaskSpecification &spec, uint32_t delay_ms) {},
        [](const TaskSpecification &spec) { return false; },
        [](const JobID &job_id,
           const std::string &type,
           const std::string &error_message,
           double timestamp) { return Status::OK(); },
        RayConfig::instance().max_lineage_bytes(),
        *task_event_buffer,
        fake_ray_event_recorder_,
        [](const ActorID &actor_id) {
          return std::make_shared<rpc::FakeCoreWorkerClient>();
        },
        fake_gcs_client_,
        fake_task_by_state_gauge_,
        fake_total_lineage_bytes_gauge_,
        fake_task_retry_submissions_counter_,
        /*free_actor_object_callback=*/[](const ObjectID &object_id) {},
        /*set_direct_transport_metadata=*/[](const ObjectID &, const std::string &) {},
        /*free_stale_unconsumed_generator_objects_async=*/
        [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
        /*clock=*/clock_);

    auto object_recovery_manager = std::make_unique<ObjectRecoveryManager>(
        rpc_address_,
        raylet_client_pool,
        [this](const ObjectID &object_id, const ObjectLookupCallback &callback) {
          object_lookup_callbacks_.push_back({object_id, callback});
          return Status::OK();
        },
        *task_manager_,
        *reference_counter_,
        *memory_store_,
        [this](const ObjectID &object_id, rpc::ErrorType reason, bool pin_object) {
          failed_recoveries_[object_id] = reason;
        },
        fake_object_recovery_attempts_counter_);

    auto lease_policy = std::unique_ptr<LeasePolicyInterface>(
        std::make_unique<LocalLeasePolicy>(rpc_address_));

    auto lease_request_rate_limiter = std::make_shared<StaticLeaseRequestRateLimiter>(10);

    actor_creator_ = std::make_shared<ActorCreator>(fake_gcs_client_->Actors());

    auto normal_task_submitter = std::make_unique<NormalTaskSubmitter>(
        rpc_address_,
        fake_local_raylet_rpc_client,
        core_worker_client_pool,
        raylet_client_pool,
        fake_gcs_client_,
        std::move(lease_policy),
        memory_store_,
        *task_manager_,
        NodeID::Nil(),
        WorkerType::WORKER,
        10000,
        actor_creator_,
        JobID::Nil(),
        lease_request_rate_limiter,
        [](const ObjectID &object_id) { return std::nullopt; },
        io_service_,
        fake_scheduler_placement_time_ms_histogram_,
        /*clock=*/clock_);

    auto actor_task_submitter = std::make_unique<ActorTaskSubmitter>(
        *core_worker_client_pool,
        *raylet_client_pool,
        fake_gcs_client_,
        *memory_store_,
        *task_manager_,
        *actor_creator_,
        /*tensor_transport_getter=*/
        [](const ObjectID &object_id) { return std::nullopt; },
        [](const ActorID &actor_id, const std::string &, uint64_t num_queued) {},
        io_service_,
        reference_counter_,
        /*clock=*/clock_);
    actor_task_submitter_ = actor_task_submitter.get();

    auto actor_manager = std::make_unique<ActorManager>(
        fake_gcs_client_, *actor_task_submitter, *reference_counter_);

    auto periodical_runner = std::make_unique<FakePeriodicalRunner>();
    periodical_runner_ = periodical_runner.get();

    // TODO(joshlee): Dependency inject socket into mutable_object_provider_ so we can
    // create a real mutable_object_provider_
    core_worker_ = std::make_shared<CoreWorker>(
        std::move(options),
        std::move(worker_context),
        io_service_,
        object_freed_callback_service_,
        std::move(core_worker_client_pool),
        std::move(raylet_client_pool),
        std::move(periodical_runner),
        std::move(core_worker_server),
        std::move(rpc_address_),
        fake_gcs_client_,
        std::move(fake_raylet_ipc_client),
        std::move(fake_local_raylet_rpc_client),
        io_thread_,
        object_freed_callback_thread_,
        reference_counter_,
        memory_store_,
        std::move(plasma_store_provider),
        nullptr,  // mutable_object_provider_
        std::move(future_resolver),
        task_manager_,
        actor_creator_,
        std::move(actor_task_submitter),
        std::move(object_info_publisher),
        std::move(fake_object_info_subscriber),
        std::move(lease_request_rate_limiter),
        std::move(normal_task_submitter),
        std::move(object_recovery_manager),
        std::move(actor_manager),
        task_execution_service_,
        std::move(task_event_buffer),
        std::make_unique<observability::FakeRayEventRecorder>(),
        getpid(),
        fake_task_by_state_gauge_,
        fake_actor_by_state_gauge_,
        clock_);
  }

 protected:
  FakeClock clock_;
  instrumented_io_context io_service_;
  instrumented_io_context task_execution_service_;
  instrumented_io_context object_freed_callback_service_;
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type> io_work_;
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
      task_execution_service_work_;
  boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
      object_freed_callback_service_work_;

  boost::thread io_thread_;
  boost::thread object_freed_callback_thread_;

  /// Flush all pending object-freed callbacks. Call this in tests after an action
  /// that should trigger a user-registered out-of-scope callback.
  void FlushObjectFreedCallbacks() { object_freed_callback_service_.poll(); }

  /// Objects the `on_object_freed_callback` option was called with.
  std::vector<ObjectID> hook_calls_;

  rpc::Address rpc_address_;
  std::unique_ptr<rpc::ClientCallManager> client_call_manager_;
  std::shared_ptr<ReferenceCounterInterface> reference_counter_;
  std::shared_ptr<CoreWorkerMemoryStore> memory_store_;
  ActorTaskSubmitter *actor_task_submitter_;
  std::shared_ptr<rpc::FakeRayletClient> local_raylet_client_;
  std::shared_ptr<LocalPinRayletClient> local_pin_raylet_client_;
  std::shared_ptr<plasma::FakePlasmaClient> fake_plasma_client_;
  pubsub::Publisher *object_info_publisher_;
  std::shared_ptr<TaskManager> task_manager_;
  std::shared_ptr<gcs::FakeGcsClient> fake_gcs_client_;
  std::shared_ptr<ActorCreator> actor_creator_;
  std::shared_ptr<CoreWorker> core_worker_;
  ray::observability::FakeRayEventRecorder fake_ray_event_recorder_;
  ray::observability::FakeGauge fake_task_by_state_gauge_;
  ray::observability::FakeGauge fake_actor_by_state_gauge_;
  ray::observability::FakeCounter fake_task_retry_submissions_counter_;
  ray::observability::FakeCounter fake_object_recovery_attempts_counter_;
  ray::observability::FakeGauge fake_total_lineage_bytes_gauge_;
  ray::observability::FakeHistogram fake_scheduler_placement_time_ms_histogram_;
  ray::observability::FakeGauge fake_owned_object_count_gauge_;
  ray::observability::FakeGauge fake_owned_object_size_gauge_;
  std::unique_ptr<FakePeriodicalRunner> fake_periodical_runner_;

  // Recovery test infrastructure.
  FakePeriodicalRunner *periodical_runner_ = nullptr;
  std::shared_ptr<TestRayletClient> test_raylet_client_;
  absl::flat_hash_set<NodeID> dead_nodes_;
  std::vector<std::pair<ObjectID, ObjectLookupCallback>> object_lookup_callbacks_;
  absl::flat_hash_map<ObjectID, rpc::ErrorType> failed_recoveries_;

  /// UpdateGeneratorBackpressureConsumed requests sent by core_worker_, in order.
  std::vector<ConsumedUpdate> consumed_updates_;

  /// Simulates GCS responding to object location lookups. Delivers the given
  /// locations to all pending object_lookup_ callbacks, triggering
  /// PinOrReconstructObject inside the recovery manager.
  size_t FlushObjectLookups(
      const absl::flat_hash_map<ObjectID, std::vector<rpc::Address>> &locations) {
    auto callbacks = std::move(object_lookup_callbacks_);
    object_lookup_callbacks_.clear();
    for (const auto &[object_id, callback] : callbacks) {
      auto it = locations.find(object_id);
      if (it != locations.end()) {
        callback(object_id, it->second);
      } else {
        callback(object_id, {});
      }
    }
    return callbacks.size();
  }
};

std::shared_ptr<RayObject> MakeRayObject(const std::string &data_str,
                                         const std::string &metadata_str) {
  auto data = std::make_shared<LocalMemoryBuffer>(
      reinterpret_cast<uint8_t *>(const_cast<char *>(data_str.data())),
      data_str.size(),
      true);
  auto metadata = std::make_shared<LocalMemoryBuffer>(
      reinterpret_cast<uint8_t *>(const_cast<char *>(metadata_str.data())),
      metadata_str.size(),
      true);
  return std::make_shared<RayObject>(data, metadata, std::vector<rpc::ObjectReference>());
}

TaskSpecification CreateStreamingGeneratorTaskSpec(
    int64_t generator_backpressure_num_objects = -1) {
  TaskSpecification task;
  task.GetMutableMessage().set_task_id(TaskID::FromRandom(JobID::FromInt(1)).Binary());
  task.GetMutableMessage().set_num_returns(1);
  task.GetMutableMessage().set_returns_dynamic(true);
  task.GetMutableMessage().set_streaming_generator(true);
  task.GetMutableMessage().set_generator_backpressure_num_objects(
      generator_backpressure_num_objects);
  return task;
}

/// Seals an object in the fake plasma store, as an earlier attempt of a task would
/// have stored its return.
ObjectID SealExistingReturn(plasma::FakePlasmaClient &plasma_client,
                            const rpc::Address &owner_address) {
  const ObjectID object_id = ObjectID::FromRandom();
  RAY_CHECK_OK(
      plasma_client.TryCreateImmediately(object_id,
                                         owner_address,
                                         /*data_size=*/8,
                                         /*metadata=*/nullptr,
                                         /*metadata_size=*/0,
                                         /*data=*/nullptr,
                                         plasma::flatbuf::ObjectSource::CreatedByWorker,
                                         /*device_num=*/0));
  RAY_CHECK_OK(plasma_client.Seal(object_id));
  return object_id;
}

// The raylet refuses the pin when the copy is being freed (#68241). The executor
// must report the failure so the caller stores the return again, and must clear
// the fetched copy: a non-null return_object on the next attempt would be taken for
// a freshly allocated buffer and written into the sealed object.
TEST_F(CoreWorkerTest, PinExistingReturnObjectFailsWhenRayletRefusesPin) {
  const ObjectID object_id = SealExistingReturn(*fake_plasma_client_, rpc_address_);
  local_pin_raylet_client_->AutoReply(Status::OK(), /*success=*/false);

  std::shared_ptr<RayObject> return_object;
  EXPECT_FALSE(core_worker_->PinExistingReturnObject(
      object_id, &return_object, ObjectID::Nil(), rpc_address_));
  EXPECT_EQ(return_object, nullptr);
}

TEST_F(CoreWorkerTest, PinExistingReturnObjectFailsWhenPinRpcFails) {
  const ObjectID object_id = SealExistingReturn(*fake_plasma_client_, rpc_address_);
  local_pin_raylet_client_->AutoReply(Status::IOError("raylet gone"),
                                      /*success=*/false);

  std::shared_ptr<RayObject> return_object;
  EXPECT_FALSE(core_worker_->PinExistingReturnObject(
      object_id, &return_object, ObjectID::Nil(), rpc_address_));
  EXPECT_EQ(return_object, nullptr);
}

TEST_F(CoreWorkerTest, PinExistingReturnObjectSucceedsWhenRayletConfirmsPin) {
  const ObjectID object_id = SealExistingReturn(*fake_plasma_client_, rpc_address_);
  local_pin_raylet_client_->AutoReply(Status::OK(), /*success=*/true);

  std::shared_ptr<RayObject> return_object;
  EXPECT_TRUE(core_worker_->PinExistingReturnObject(
      object_id, &return_object, ObjectID::Nil(), rpc_address_));
  EXPECT_NE(return_object, nullptr);
}

// The executor reports success only once the raylet replies, not when the pin is
// sent.
TEST_F(CoreWorkerTest, PinExistingReturnObjectWaitsForPinReply) {
  const ObjectID object_id = SealExistingReturn(*fake_plasma_client_, rpc_address_);
  std::shared_ptr<RayObject> return_object;
  std::future<bool> pinned = std::async(std::launch::async, [&] {
    return core_worker_->PinExistingReturnObject(
        object_id, &return_object, ObjectID::Nil(), rpc_address_);
  });
  ASSERT_TRUE(WaitForCondition(
      [&] { return local_pin_raylet_client_->NumPendingPins() == 1; }, 10000));
  EXPECT_EQ(pinned.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);

  ASSERT_TRUE(local_pin_raylet_client_->ReplyPin(/*success=*/true));
  EXPECT_TRUE(pinned.get());
  EXPECT_NE(return_object, nullptr);
}

TEST_F(CoreWorkerTest, PeekObjectRefStreamNReturnsExpectedRefs) {
  auto spec = CreateStreamingGeneratorTaskSpec();
  auto generator_id = spec.ReturnId(0);
  task_manager_->AddPendingTask(rpc_address_, spec, "call_site");

  auto refs = core_worker_->PeekObjectRefStreamN(generator_id, 2);
  ASSERT_EQ(refs.size(), 2);
  ASSERT_EQ(ObjectID::FromBinary(refs[0].first.object_id()),
            ObjectID::FromIndex(spec.TaskId(), 2));
  ASSERT_FALSE(refs[0].second);
  ASSERT_EQ(ObjectID::FromBinary(refs[1].first.object_id()),
            ObjectID::FromIndex(spec.TaskId(), 3));
  ASSERT_FALSE(refs[1].second);
  ASSERT_EQ(WorkerID::FromBinary(refs[0].first.owner_address().worker_id()),
            core_worker_->GetWorkerID());
  ASSERT_EQ(WorkerID::FromBinary(refs[1].first.owner_address().worker_id()),
            core_worker_->GetWorkerID());
}

TEST_F(CoreWorkerTest, RecordMetrics) {
  std::vector<std::shared_ptr<RayObject>> results;
  auto status = core_worker_->Get({}, -1, results);
  ASSERT_TRUE(status.ok());
  // disconnect to trigger metric recording
  core_worker_->Disconnect(rpc::WorkerExitType::SYSTEM_ERROR, "test", nullptr);
  auto tag_to_value = fake_task_by_state_gauge_.GetTagToValue();
  // 5 states: RUNNING, SUBMITTED_TO_WORKER, RUNNING_IN_RAY_GET, RUNNING_IN_RAY_WAIT, and
  // GETTING_AND_PINNING_ARGS
  ASSERT_EQ(tag_to_value.size(), 5);
  for (auto &[key, value] : tag_to_value) {
    ASSERT_EQ(key.at("Name"), "Unknown task");
    ASSERT_EQ(key.at("Source"), "executor");
    ASSERT_EQ(key.at("IsRetry"), "0");
  }
}

// A running task must stay visible in the gauge on every RecordMetrics() tick,
// not only on state transitions, so it does not vanish between scrapes when the
// metrics backend clears gauge observations after each export (#56405).
TEST(TaskCounterTest, RecordMetricsReEmitsRunningGaugeAcrossTicksWithoutTransitions) {
  ray::observability::FakeGauge task_by_state_gauge;
  ray::observability::FakeGauge actor_by_state_gauge;
  TaskCounter task_counter(task_by_state_gauge, actor_by_state_gauge);

  // A task starts running and then stays running with no further transitions.
  const std::string func_name = "long_running_task";
  task_counter.IncPending(func_name, /*is_retry=*/false);
  task_counter.MovePendingToRunning(func_name, /*is_retry=*/false);

  // First tick emits the RUNNING-state breakdown: RUNNING, the SUBMITTED_TO_WORKER
  // negation, and the three RUNNING_IN_* sub-states.
  task_counter.RecordMetrics();
  auto first_tick = task_by_state_gauge.GetTagToValue();
  ASSERT_EQ(first_tick.size(), 5) << "expected RUNNING + negation + 3 sub-states";

  // Clear observations to detect re-emission on the next tick.
  task_by_state_gauge.Clear();
  ASSERT_TRUE(task_by_state_gauge.GetTagToValue().empty());

  // With no transitions since the last tick, the gauge must still be re-asserted.
  task_counter.RecordMetrics();
  auto second_tick = task_by_state_gauge.GetTagToValue();
  ASSERT_EQ(second_tick.size(), 5) << "running task must persist without a transition";
  ASSERT_EQ(second_tick, first_tick);

  // Re-emission is sustained across further ticks, not a one-time flush.
  task_by_state_gauge.Clear();
  task_counter.RecordMetrics();
  auto third_tick = task_by_state_gauge.GetTagToValue();
  ASSERT_EQ(third_tick.size(), 5);
  ASSERT_EQ(third_tick, first_tick);
}

// When a running task finishes, its RUNNING-state gauge must be retracted to 0 on
// the next RecordMetrics() tick (the on-change callback fires for the now-zero key),
// rather than remaining at its last non-zero value.
TEST(TaskCounterTest, RecordMetricsRetractsRunningGaugeWhenTaskFinishes) {
  ray::observability::FakeGauge task_by_state_gauge;
  ray::observability::FakeGauge actor_by_state_gauge;
  TaskCounter task_counter(task_by_state_gauge, actor_by_state_gauge);

  // Returns the gauge value recorded for the given State tag, or -1 if absent.
  auto value_for_state = [&task_by_state_gauge](const std::string &state) -> double {
    for (const auto &[tags, value] : task_by_state_gauge.GetTagToValue()) {
      if (tags.at("State") == state) {
        return value;
      }
    }
    return -1;
  };

  const std::string func_name = "finishing_task";
  task_counter.IncPending(func_name, /*is_retry=*/false);
  task_counter.MovePendingToRunning(func_name, /*is_retry=*/false);
  task_counter.RecordMetrics();
  ASSERT_EQ(value_for_state("RUNNING"), 1) << "task should be counted as RUNNING";

  // The task finishes; the RUNNING count drops to zero.
  task_counter.MoveRunningToFinished(func_name, /*is_retry=*/false);
  task_counter.RecordMetrics();
  ASSERT_EQ(value_for_state("RUNNING"), 0)
      << "RUNNING gauge must be retracted to 0, not left at its last value";
}

// Free callback used to exercise the async-generator unblock notify registry.
// Increments the int pointed to by `ctx` (the registry treats ctx opaquely).
static void IncrementUnblockCounter(void *ctx) { ++(*static_cast<int *>(ctx)); }

TEST_F(CoreWorkerTest, AsyncGeneratorUnblockNotifyFiresOnConsumptionUpdate) {
  const auto generator_id = ObjectID::FromRandom();
  auto waiter = std::make_shared<TaskGeneratorBackpressureWaiter>(
      /*generator_backpressure_num_objects=*/1, []() { return Status::OK(); });

  // Register a backpressure state so the consumption handler finds a waiter,
  // plus an async unblock notify for this generator.
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  core_worker_->RegisterGeneratorBackpressureState(
      generator_id, waiter, /*actor_metadata=*/nullptr, owner_address);

  int count = 0;
  core_worker_->SetAsyncGeneratorBackpressureUnblockNotify(
      generator_id, &IncrementUnblockCounter, &count);

  auto send_consumed = [&](int64_t total) {
    rpc::UpdateGeneratorBackpressureConsumedRequest request;
    request.set_generator_id(generator_id.Binary());
    request.set_total_num_object_consumed(total);
    rpc::UpdateGeneratorBackpressureConsumedReply reply;
    core_worker_->HandleUpdateGeneratorBackpressureConsumed(
        std::move(request),
        &reply,
        [](Status, std::function<void()>, std::function<void()>) {});
  };

  // A consumption update through the public RPC handler wakes the async
  // generator by firing the registered notify.
  send_consumed(1);
  ASSERT_EQ(count, 1);

  // After clearing, a further consumption update does not fire it.
  core_worker_->ClearAsyncGeneratorBackpressureUnblockNotify(generator_id);
  send_consumed(2);
  ASSERT_EQ(count, 1);

  // Defense-in-depth: a null callback must not crash when the handler fires it.
  core_worker_->SetAsyncGeneratorBackpressureUnblockNotify(
      generator_id, nullptr, nullptr);
  send_consumed(3);
  ASSERT_EQ(count, 1);
}

// High enough that these tests never block the executor.
constexpr int64_t kBackpressureNumObjects = 100;

/// Address of a fake executor, standing in for the worker_addr an executor puts in
/// its reports. Only the worker id is read on this path.
rpc::Address MakeExecutorAddress(const WorkerID &worker_id) {
  rpc::Address address;
  address.set_worker_id(worker_id.Binary());
  return address;
}

/// Used in place of an executor sending ReportGeneratorItemReturns for yielded item
/// `item_index` (CoreWorker::ReportGeneratorItemReturns). Builds that request and
/// passes it to the owner's HandleReportGeneratorItemReturns.
void ReportGeneratorItem(CoreWorker &core_worker,
                         const TaskSpecification &spec,
                         const rpc::Address &executor_address,
                         int64_t item_index) {
  rpc::ReportGeneratorItemReturnsRequest request;
  request.mutable_worker_addr()->CopyFrom(executor_address);
  request.set_generator_id(spec.ReturnId(0).Binary());
  request.set_item_index(item_index);
  request.set_attempt_number(0);
  auto *returned_object = request.add_returned_objects();
  // Stream items start at return index 2; index 1 is the generator itself.
  returned_object->set_object_id(
      ObjectID::FromIndex(spec.TaskId(), item_index + 2).Binary());
  // Inline, so the owner keeps it in memory and needs no plasma or node id.
  returned_object->set_data("x");
  rpc::ReportGeneratorItemReturnsReply reply;
  core_worker.HandleReportGeneratorItemReturns(
      std::move(request),
      &reply,
      [](Status, std::function<void()>, std::function<void()>) {});
}

TEST_F(CoreWorkerTest, GeneratorConsumedUpdatesMergeWhileSendIsQueued) {
  auto spec = CreateStreamingGeneratorTaskSpec(kBackpressureNumObjects);
  const auto generator_id = spec.ReturnId(0);
  task_manager_->AddPendingTask(rpc_address_, spec, "call_site");
  const auto executor_id = WorkerID::FromRandom();
  const auto executor = MakeExecutorAddress(executor_id);
  for (int64_t i = 0; i < 3; i++) {
    ReportGeneratorItem(*core_worker_, spec, executor, i);
  }

  ObjectID object_id;
  for (int64_t i = 0; i < 3; i++) {
    ASSERT_TRUE(task_manager_->TryReadObjectRefStream(generator_id, &object_id).ok());
    ASSERT_FALSE(object_id.IsNil());
  }
  // The send is queued on io_service_, which has not run yet.
  ASSERT_TRUE(consumed_updates_.empty());

  io_service_.poll();
  // The three reads produce a single update carrying the latest count.
  ASSERT_EQ(consumed_updates_,
            (std::vector<ConsumedUpdate>{{executor_id, generator_id, 3}}));
}

TEST_F(CoreWorkerTest, GeneratorConsumedUpdateAfterQueuedSendRunsIsSentSeparately) {
  auto spec = CreateStreamingGeneratorTaskSpec(kBackpressureNumObjects);
  const auto generator_id = spec.ReturnId(0);
  task_manager_->AddPendingTask(rpc_address_, spec, "call_site");
  const auto executor_id = WorkerID::FromRandom();
  const auto executor = MakeExecutorAddress(executor_id);
  ReportGeneratorItem(*core_worker_, spec, executor, 0);
  ReportGeneratorItem(*core_worker_, spec, executor, 1);

  ObjectID object_id;
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(generator_id, &object_id).ok());
  io_service_.poll();
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(generator_id, &object_id).ok());
  io_service_.poll();

  ASSERT_EQ(consumed_updates_,
            (std::vector<ConsumedUpdate>{{executor_id, generator_id, 1},
                                         {executor_id, generator_id, 2}}));
}

TEST_F(CoreWorkerTest, GeneratorStreamDeletionSendsTeardownAfterQueuedCount) {
  auto spec = CreateStreamingGeneratorTaskSpec(kBackpressureNumObjects);
  const auto generator_id = spec.ReturnId(0);
  task_manager_->AddPendingTask(rpc_address_, spec, "call_site");
  const auto executor_id = WorkerID::FromRandom();
  const auto executor = MakeExecutorAddress(executor_id);
  ReportGeneratorItem(*core_worker_, spec, executor, 0);
  ReportGeneratorItem(*core_worker_, spec, executor, 1);

  ObjectID object_id;
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(generator_id, &object_id).ok());
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(generator_id, &object_id).ok());
  task_manager_->TryDelObjectRefStream(generator_id);

  io_service_.poll();
  // The teardown is not merged into the queued count and is sent after it.
  ASSERT_EQ(consumed_updates_,
            (std::vector<ConsumedUpdate>{{executor_id, generator_id, 2},
                                         {executor_id, generator_id, -1}}));
}

TEST_F(CoreWorkerTest, GeneratorConsumedUpdatesForDifferentExecutorsAreNotMerged) {
  auto spec = CreateStreamingGeneratorTaskSpec(kBackpressureNumObjects);
  const auto generator_id = spec.ReturnId(0);
  task_manager_->AddPendingTask(rpc_address_, spec, "call_site");
  const auto first_executor_id = WorkerID::FromRandom();
  const auto second_executor_id = WorkerID::FromRandom();

  ReportGeneratorItem(*core_worker_, spec, MakeExecutorAddress(first_executor_id), 0);
  ObjectID object_id;
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(generator_id, &object_id).ok());

  // The generator now reports from another worker. A send to the first worker
  // is still queued, but this update must reach the new one.
  ReportGeneratorItem(*core_worker_, spec, MakeExecutorAddress(second_executor_id), 1);
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(generator_id, &object_id).ok());

  io_service_.poll();
  ASSERT_EQ(consumed_updates_,
            (std::vector<ConsumedUpdate>{{first_executor_id, generator_id, 1},
                                         {second_executor_id, generator_id, 2}}));
}

TEST_F(CoreWorkerTest, GeneratorConsumedUpdatesForGeneratorsOnSameExecutorAreNotMerged) {
  // Generator tasks running concurrently on one actor share an executor and may
  // share its actor-wide budget, so each needs its own consumed count.
  auto first_spec = CreateStreamingGeneratorTaskSpec(kBackpressureNumObjects);
  auto second_spec = CreateStreamingGeneratorTaskSpec(kBackpressureNumObjects);
  const auto first_generator_id = first_spec.ReturnId(0);
  const auto second_generator_id = second_spec.ReturnId(0);
  task_manager_->AddPendingTask(rpc_address_, first_spec, "call_site");
  task_manager_->AddPendingTask(rpc_address_, second_spec, "call_site");
  const auto executor_id = WorkerID::FromRandom();
  const auto executor = MakeExecutorAddress(executor_id);
  ReportGeneratorItem(*core_worker_, first_spec, executor, 0);
  ReportGeneratorItem(*core_worker_, first_spec, executor, 1);
  ReportGeneratorItem(*core_worker_, second_spec, executor, 0);

  ObjectID object_id;
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(first_generator_id, &object_id).ok());
  ASSERT_TRUE(
      task_manager_->TryReadObjectRefStream(second_generator_id, &object_id).ok());
  ASSERT_TRUE(task_manager_->TryReadObjectRefStream(first_generator_id, &object_id).ok());

  io_service_.poll();
  ASSERT_EQ(consumed_updates_,
            (std::vector<ConsumedUpdate>{{executor_id, first_generator_id, 2},
                                         {executor_id, second_generator_id, 1}}));
}

TEST_F(CoreWorkerTest, GeneratorBackpressureSubscribesToOwnerFailureOnly) {
  const auto owner_worker_id = WorkerID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(owner_worker_id.Binary());

  auto *worker_accessor = fake_gcs_client_->fake_worker_accessor;

  auto waiter = std::make_shared<TaskGeneratorBackpressureWaiter>(
      /*generator_backpressure_num_objects=*/1, []() { return Status::OK(); });
  core_worker_->RegisterGeneratorBackpressureState(
      ObjectID::FromRandom(), waiter, /*actor_metadata=*/nullptr, owner_address);
  // A second generator task from the same owner reuses the subscription.
  core_worker_->RegisterGeneratorBackpressureState(
      ObjectID::FromRandom(), waiter, /*actor_metadata=*/nullptr, owner_address);

  // Backpressure registration must never install the all-workers failure
  // subscription; it establishes exactly one keyed subscription per owner no
  // matter how many generator tasks it submits.
  EXPECT_EQ(worker_accessor->async_subscribe_to_worker_failures_call_count, 0);
  EXPECT_EQ(std::count(worker_accessor->async_subscribe_to_worker_failure_calls.begin(),
                       worker_accessor->async_subscribe_to_worker_failure_calls.end(),
                       owner_worker_id),
            1);

  // Once the owner dies its keyed subscription can never fire again, so the
  // sweep drops it.
  worker_accessor->async_unsubscribe_from_worker_failure_calls.clear();
  core_worker_->HandleOwnerDied(owner_worker_id);
  EXPECT_EQ(
      std::count(worker_accessor->async_unsubscribe_from_worker_failure_calls.begin(),
                 worker_accessor->async_unsubscribe_from_worker_failure_calls.end(),
                 owner_worker_id),
      1);

  // With the owner gone, a fresh registration for it re-subscribes (the
  // liveness fetch after subscribing re-detects the death in production).
  worker_accessor->async_subscribe_to_worker_failure_calls.clear();
  core_worker_->RegisterGeneratorBackpressureState(
      ObjectID::FromRandom(), waiter, /*actor_metadata=*/nullptr, owner_address);
  EXPECT_EQ(std::count(worker_accessor->async_subscribe_to_worker_failure_calls.begin(),
                       worker_accessor->async_subscribe_to_worker_failure_calls.end(),
                       owner_worker_id),
            1);
}

TEST_F(CoreWorkerTest, GeneratorBackpressureLivenessFetchTreatsMissingOwnerAsDead) {
  const auto owner_worker_id = WorkerID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(owner_worker_id.Binary());

  auto *worker_accessor = fake_gcs_client_->fake_worker_accessor;
  // Alive workers are always in the worker table, so a missing row after a
  // successful subscribe means dead-and-trimmed.
  worker_accessor->async_get_hook =
      [](const WorkerID &,
         const rpc::OptionalItemCallback<rpc::WorkerTableData> &callback) {
        callback(Status::OK(), std::nullopt);
      };

  auto waiter = std::make_shared<TaskGeneratorBackpressureWaiter>(
      /*generator_backpressure_num_objects=*/1, []() { return Status::OK(); });
  core_worker_->RegisterGeneratorBackpressureState(
      ObjectID::FromRandom(), waiter, /*actor_metadata=*/nullptr, owner_address);
  rpc::StatusCallback subscribe_done =
      worker_accessor->async_subscribe_to_worker_failure_done;
  ASSERT_TRUE(subscribe_done);
  worker_accessor->async_unsubscribe_from_worker_failure_calls.clear();
  subscribe_done(Status::OK());
  EXPECT_EQ(
      std::count(worker_accessor->async_unsubscribe_from_worker_failure_calls.begin(),
                 worker_accessor->async_unsubscribe_from_worker_failure_calls.end(),
                 owner_worker_id),
      1);
}

TEST_F(CoreWorkerTest, GeneratorBackpressureSubscribeFailureKeepsClaimForResubscribe) {
  const auto owner_worker_id = WorkerID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(owner_worker_id.Binary());

  auto *worker_accessor = fake_gcs_client_->fake_worker_accessor;

  auto waiter = std::make_shared<TaskGeneratorBackpressureWaiter>(
      /*generator_backpressure_num_objects=*/1, []() { return Status::OK(); });
  core_worker_->RegisterGeneratorBackpressureState(
      ObjectID::FromRandom(), waiter, /*actor_metadata=*/nullptr, owner_address);
  EXPECT_EQ(std::count(worker_accessor->async_subscribe_to_worker_failure_calls.begin(),
                       worker_accessor->async_subscribe_to_worker_failure_calls.end(),
                       owner_worker_id),
            1);
  rpc::StatusCallback subscribe_done =
      worker_accessor->async_subscribe_to_worker_failure_done;
  ASSERT_TRUE(subscribe_done);

  // Subscribe failed but the owner is alive: keep the bookkeeping so
  // AsyncResubscribe can replay the stored operation. Do not unsubscribe.
  worker_accessor->async_get_hook =
      [](const WorkerID &,
         const rpc::OptionalItemCallback<rpc::WorkerTableData> &callback) {
        rpc::WorkerTableData alive;
        alive.set_is_alive(true);
        callback(Status::OK(), alive);
      };
  worker_accessor->async_unsubscribe_from_worker_failure_calls.clear();
  subscribe_done(Status::IOError("subscribe failed"));
  EXPECT_EQ(
      std::count(worker_accessor->async_unsubscribe_from_worker_failure_calls.begin(),
                 worker_accessor->async_unsubscribe_from_worker_failure_calls.end(),
                 owner_worker_id),
      0);

  // Still subscribed: another registration must not start a duplicate
  // subscribe.
  worker_accessor->async_subscribe_to_worker_failure_calls.clear();
  core_worker_->RegisterGeneratorBackpressureState(
      ObjectID::FromRandom(), waiter, /*actor_metadata=*/nullptr, owner_address);
  EXPECT_EQ(std::count(worker_accessor->async_subscribe_to_worker_failure_calls.begin(),
                       worker_accessor->async_subscribe_to_worker_failure_calls.end(),
                       owner_worker_id),
            0);
}

TEST_F(CoreWorkerTest, GeneratorBackpressureFailedSubscribeMissingOwnerDoesNotSweep) {
  const auto owner_worker_id = WorkerID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(owner_worker_id.Binary());

  auto *worker_accessor = fake_gcs_client_->fake_worker_accessor;
  // Ambiguous: the subscribe failed and the row is missing, so there is no
  // evidence the owner is dead. Do not sweep.
  worker_accessor->async_get_hook =
      [](const WorkerID &,
         const rpc::OptionalItemCallback<rpc::WorkerTableData> &callback) {
        callback(Status::OK(), std::nullopt);
      };

  auto waiter = std::make_shared<TaskGeneratorBackpressureWaiter>(
      /*generator_backpressure_num_objects=*/1, []() { return Status::OK(); });
  core_worker_->RegisterGeneratorBackpressureState(
      ObjectID::FromRandom(), waiter, /*actor_metadata=*/nullptr, owner_address);
  rpc::StatusCallback subscribe_done =
      worker_accessor->async_subscribe_to_worker_failure_done;
  ASSERT_TRUE(subscribe_done);
  worker_accessor->async_unsubscribe_from_worker_failure_calls.clear();
  subscribe_done(Status::IOError("subscribe failed"));
  EXPECT_EQ(
      std::count(worker_accessor->async_unsubscribe_from_worker_failure_calls.begin(),
                 worker_accessor->async_unsubscribe_from_worker_failure_calls.end(),
                 owner_worker_id),
      0);
}

TEST_F(CoreWorkerTest, HandleGetObjectStatusIdempotency) {
  auto object_id = ObjectID::FromRandom();
  auto ray_object = MakeRayObject("test_data", "meta");

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);

  memory_store_->Put(*ray_object, object_id, reference_counter_->HasReference(object_id));

  rpc::GetObjectStatusRequest request;
  request.set_object_id(object_id.Binary());
  request.set_owner_worker_id(core_worker_->GetWorkerID().Binary());

  std::promise<Status> promise1;
  auto future1 = promise1.get_future();
  rpc::GetObjectStatusReply reply1;

  std::promise<Status> promise2;
  auto future2 = promise2.get_future();
  rpc::GetObjectStatusReply reply2;

  // Make both requests with the same parameters to test idempotency
  core_worker_->HandleGetObjectStatus(
      request,
      &reply1,
      [&promise1](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise1.set_value(s); });

  core_worker_->HandleGetObjectStatus(
      request,
      &reply2,
      [&promise2](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise2.set_value(s); });

  io_service_.run_one();
  io_service_.run_one();

  ASSERT_TRUE(future1.get().ok());
  ASSERT_TRUE(future2.get().ok());
  EXPECT_EQ(reply1.status(), rpc::GetObjectStatusReply::CREATED);
  EXPECT_EQ(reply2.status(), rpc::GetObjectStatusReply::CREATED);
  EXPECT_EQ("test_data", reply1.object().data());
  EXPECT_EQ("test_data", reply2.object().data());
  EXPECT_EQ("meta", reply1.object().metadata());
  EXPECT_EQ("meta", reply2.object().metadata());
}

TEST_F(CoreWorkerTest, HandleGetObjectStatusObjectPutAfterFirstRequest) {
  auto object_id = ObjectID::FromRandom();
  auto ray_object = MakeRayObject("test_data", "meta");

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);

  rpc::GetObjectStatusRequest request;
  request.set_object_id(object_id.Binary());
  request.set_owner_worker_id(core_worker_->GetWorkerID().Binary());

  std::promise<Status> promise1;
  auto future1 = promise1.get_future();
  rpc::GetObjectStatusReply reply1;

  core_worker_->HandleGetObjectStatus(
      request,
      &reply1,
      [&promise1](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise1.set_value(s); });

  // Verify that the callback hasn't been called yet since the object doesn't exist
  ASSERT_FALSE(io_service_.poll_one());

  memory_store_->Put(*ray_object, object_id, reference_counter_->HasReference(object_id));

  io_service_.run_one();

  ASSERT_TRUE(future1.get().ok());
  EXPECT_EQ(reply1.status(), rpc::GetObjectStatusReply::CREATED);
  EXPECT_EQ("test_data", reply1.object().data());
  EXPECT_EQ("meta", reply1.object().metadata());

  std::promise<Status> promise2;
  auto future2 = promise2.get_future();
  rpc::GetObjectStatusReply reply2;

  // Make second request after object is already available
  core_worker_->HandleGetObjectStatus(
      request,
      &reply2,
      [&promise2](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise2.set_value(s); });

  io_service_.run_one();

  ASSERT_TRUE(future2.get().ok());
  EXPECT_EQ(reply2.status(), rpc::GetObjectStatusReply::CREATED);
  EXPECT_EQ("test_data", reply2.object().data());
  EXPECT_EQ("meta", reply2.object().metadata());
}

TEST_F(CoreWorkerTest, HandleGetObjectStatusObjectFreedBetweenRequests) {
  auto object_id = ObjectID::FromRandom();
  auto ray_object = MakeRayObject("test_data", "meta");

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);

  memory_store_->Put(*ray_object, object_id, reference_counter_->HasReference(object_id));

  rpc::GetObjectStatusRequest request;
  request.set_object_id(object_id.Binary());
  request.set_owner_worker_id(core_worker_->GetWorkerID().Binary());

  std::promise<Status> promise1;
  auto future1 = promise1.get_future();
  rpc::GetObjectStatusReply reply1;

  core_worker_->HandleGetObjectStatus(
      request,
      &reply1,
      [&promise1](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise1.set_value(s); });

  io_service_.run_one();

  ASSERT_TRUE(future1.get().ok());
  EXPECT_EQ(reply1.status(), rpc::GetObjectStatusReply::CREATED);
  EXPECT_EQ("test_data", reply1.object().data());
  EXPECT_EQ("meta", reply1.object().metadata());

  std::vector<ObjectID> objects_to_free = {object_id};
  memory_store_->Delete(objects_to_free);

  std::promise<Status> promise2;
  auto future2 = promise2.get_future();
  rpc::GetObjectStatusReply reply2;

  core_worker_->HandleGetObjectStatus(
      request,
      &reply2,
      [&promise2](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise2.set_value(s); });

  // Object is freed, so the callback is stored until the object is put back in the store
  ASSERT_FALSE(io_service_.poll_one());
}

TEST_F(CoreWorkerTest, HandleGetObjectStatusObjectOutOfScope) {
  auto object_id = ObjectID::FromRandom();
  auto ray_object = MakeRayObject("test_data", "meta");

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);

  memory_store_->Put(*ray_object, object_id, reference_counter_->HasReference(object_id));

  rpc::GetObjectStatusRequest request;
  request.set_object_id(object_id.Binary());
  request.set_owner_worker_id(core_worker_->GetWorkerID().Binary());

  std::promise<Status> promise1;
  auto future1 = promise1.get_future();
  rpc::GetObjectStatusReply reply1;

  core_worker_->HandleGetObjectStatus(
      request,
      &reply1,
      [&promise1](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise1.set_value(s); });

  io_service_.run_one();

  ASSERT_TRUE(future1.get().ok());
  EXPECT_EQ(reply1.status(), rpc::GetObjectStatusReply::CREATED);
  EXPECT_EQ("test_data", reply1.object().data());
  EXPECT_EQ("meta", reply1.object().metadata());

  // Simulate object going out of scope by removing the local reference
  reference_counter_->RemoveLocalReference(object_id, nullptr);

  std::promise<Status> promise2;
  auto future2 = promise2.get_future();
  rpc::GetObjectStatusReply reply2;

  core_worker_->HandleGetObjectStatus(
      request,
      &reply2,
      [&promise2](Status s,
                  std::function<void()> success,
                  std::function<void()> failure) { promise2.set_value(s); });

  // Not calling io_service_.run_one() because the callback is called on the main thread
  ASSERT_TRUE(future2.get().ok());
  EXPECT_EQ(reply2.status(), rpc::GetObjectStatusReply::OUT_OF_SCOPE);
}

// Lineage pinning is off in the fixture above, and with it off an object that goes out of
// scope always takes its Reference with it, so the state the next test needs cannot be
// built there.
class CoreWorkerLineagePinningTest : public CoreWorkerTest {
 public:
  CoreWorkerLineagePinningTest() : CoreWorkerTest(/*lineage_pinning_enabled=*/true) {}
};

// A borrower asking about an object that is out of scope with its Reference still alive
// has to get an answer. Here the value is gone, the borrower has no deadline, and only a
// retry of a task that depends on the object would put a value back.
TEST_F(CoreWorkerLineagePinningTest, HandleGetObjectStatusOutOfScopeObject) {
  auto object_id = ObjectID::FromRandom();
  auto consumer_return_id = ObjectID::FromRandom();
  auto ray_object = MakeRayObject("test_data", "meta");

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::ELIGIBLE,
                                     /*add_local_ref=*/true);
  memory_store_->Put(*ray_object, object_id, reference_counter_->HasReference(object_id));

  // A task took the object by reference and finished without releasing its lineage, which
  // is what a retryable consumer leaves behind.
  reference_counter_->UpdateSubmittedTaskReferences({consumer_return_id}, {object_id});
  std::vector<ObjectID> deleted;
  reference_counter_->UpdateFinishedTaskReferences({consumer_return_id},
                                                   {object_id},
                                                   /*release_lineage=*/false,
                                                   rpc::Address(),
                                                   {},
                                                   &deleted);

  // The last in-scope reference goes away. This is CoreWorker::RemoveLocalReference: the
  // object is out of scope, so its value is deleted, but the Reference stays.
  reference_counter_->RemoveLocalReference(object_id, &deleted);
  memory_store_->Delete(deleted);
  bool in_plasma = false;
  ASSERT_FALSE(memory_store_->Contains(object_id, &in_plasma));
  ASSERT_TRUE(reference_counter_->HasReference(object_id));
  ASSERT_TRUE(reference_counter_->IsObjectOutOfScope(object_id));

  rpc::GetObjectStatusRequest request;
  request.set_object_id(object_id.Binary());
  request.set_owner_worker_id(core_worker_->GetWorkerID().Binary());

  std::optional<Status> reply_status;
  rpc::GetObjectStatusReply reply;

  core_worker_->HandleGetObjectStatus(
      request,
      &reply,
      [&reply_status](Status s, std::function<void()>, std::function<void()>) {
        reply_status = s;
      });

  // The reply is sent before the handler returns. Without the IsObjectOutOfScope check in
  // the handler, it leaves the callback in the store and never replies.
  ASSERT_TRUE(reply_status.has_value());
  ASSERT_TRUE(reply_status->ok());
  EXPECT_EQ(reply.status(), rpc::GetObjectStatusReply::OUT_OF_SCOPE);
}

namespace {

ObjectID CreateInlineObjectInMemoryStoreAndRefCounter(
    CoreWorkerMemoryStore &memory_store,
    ReferenceCounterInterface &reference_counter,
    rpc::Address &rpc_address) {
  auto inlined_dependency_id = ObjectID::FromRandom();
  std::string data = "hello";
  auto data_ptr = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(data.data()));
  auto data_buffer =
      std::make_shared<ray::LocalMemoryBuffer>(data_ptr, data.size(), /*copy_data=*/true);
  RayObject memory_store_object(data_buffer,
                                /*metadata=*/nullptr,
                                std::vector<rpc::ObjectReference>(),
                                /*copy_data=*/true);
  reference_counter.AddOwnedObject(
      inlined_dependency_id,
      /*contained_ids=*/{},
      rpc_address,
      "call_site",
      /*object_size=*/100,
      /*lineage_eligibility=*/LineageReconstructionEligibility::INELIGIBLE_PUT,
      /*add_local_ref=*/true);
  memory_store.Put(memory_store_object,
                   inlined_dependency_id,
                   reference_counter.HasReference(inlined_dependency_id));
  return inlined_dependency_id;
}
}  // namespace
TEST_F(CoreWorkerTest, ActorTaskCancelDuringDepResolution) {
  /*
  See https://github.com/ray-project/ray/pull/56123 for context.
  1. Put an inline object in the memory store + ref counter.
  2. Create an actor (just creating an actor queue in the submitter).
  3. Submit an actor task with the inline objects as dependencies.
  4. Cancel the actor task.
  5. Run the io context to completion to run the actual submission + dependency
     resolution logic.
  */

  auto inlined_dependency_id = CreateInlineObjectInMemoryStoreAndRefCounter(
      *memory_store_, *reference_counter_, rpc_address_);

  auto actor_id = ActorID::Of(JobID::FromInt(0), TaskID::Nil(), 0);
  actor_task_submitter_->AddActorQueueIfNotExists(actor_id,
                                                  /*max_pending_calls=*/-1,
                                                  /*allow_out_of_order_execution=*/false,
                                                  /*fail_if_actor_unreachable=*/true,
                                                  /*owned=*/false);

  TaskSpecification task;
  auto &task_message = task.GetMutableMessage();
  task_message.set_task_id(TaskID::FromRandom(actor_id.JobId()).Binary());
  task_message.set_type(TaskType::ACTOR_TASK);
  task_message.mutable_actor_task_spec()->set_actor_id(actor_id.Binary());
  task_message.add_args()->mutable_object_ref()->set_object_id(
      inlined_dependency_id.Binary());
  task_manager_->AddPendingTask(rpc_address_, task, "call_site");
  actor_task_submitter_->SubmitTask(task);

  actor_task_submitter_->CancelTask(task, /*recursive=*/false);

  while (io_service_.poll_one() > 0) {
  }
}

TEST(BatchingPassesTwoTwoOneIntoPlasmaGet, CallsPlasmaGetInCorrectBatches) {
  auto fake_raylet = std::make_shared<ipc::FakeRayletIpcClient>();
  // Build a ReferenceCounter with minimal dependencies.
  rpc::Address addr;
  addr.set_ip_address("127.0.0.1");
  auto is_node_dead = [](const NodeID &) { return false; };
  auto free_object_on_nodes_async = [](const ObjectID &,
                                       const absl::flat_hash_set<NodeID> &) {};
  ReferenceCounter ref_counter(addr,
                               /*object_info_publisher=*/nullptr,
                               /*object_info_subscriber=*/nullptr,
                               is_node_dead,
                               free_object_on_nodes_async,
                               *std::make_shared<ray::observability::FakeGauge>(),
                               *std::make_shared<ray::observability::FakeGauge>());

  // Fake plasma client that records Get calls.
  std::vector<std::vector<ObjectID>> observed_batches;
  class RecordingPlasmaGetClient : public plasma::FakePlasmaClient {
   public:
    explicit RecordingPlasmaGetClient(std::vector<std::vector<ObjectID>> *observed)
        : observed_(observed) {}
    Status Get(const std::vector<ObjectID> &object_ids,
               int64_t timeout_ms,
               std::vector<plasma::ObjectBuffer> *object_buffers) override {
      if (observed_ != nullptr) {
        observed_->push_back(object_ids);
      }
      object_buffers->resize(object_ids.size());
      for (size_t i = 0; i < object_ids.size(); i++) {
        uint8_t byte = 0;
        auto parent = std::make_shared<LocalMemoryBuffer>(&byte, 1, /*copy_data=*/true);
        (*object_buffers)[i].data = SharedMemoryBuffer::Slice(parent, 0, 1);
        (*object_buffers)[i].metadata = SharedMemoryBuffer::Slice(parent, 0, 1);
      }
      return Status::OK();
    }

   private:
    std::vector<std::vector<ObjectID>> *observed_;
  };

  auto fake_plasma = std::make_shared<RecordingPlasmaGetClient>(&observed_batches);

  Clock clock;
  CoreWorkerPlasmaStoreProvider provider(
      /*store_socket=*/"",
      fake_raylet,
      /*check_signals=*/[] { return Status::OK(); },
      /*warmup=*/false,
      /*store_client=*/fake_plasma,
      /*fetch_batch_size=*/2,
      /*clock=*/clock,
      /*get_current_call_site=*/nullptr);

  // Build a set of 5 object ids.
  std::vector<ObjectID> ids;
  for (int i = 0; i < 5; i++) ids.push_back(ObjectID::FromRandom());
  const auto owner_addresses = ref_counter.GetOwnerAddresses(ids);

  absl::flat_hash_map<ObjectID, std::shared_ptr<RayObject>> results;

  ASSERT_TRUE(provider.Get(ids, owner_addresses, /*timeout_ms=*/-1, &results).ok());

  // Assert: batches seen by plasma Get are [2,2,1].
  ASSERT_EQ(observed_batches.size(), 3U);
  EXPECT_EQ(observed_batches[0].size(), 2U);
  EXPECT_EQ(observed_batches[1].size(), 2U);
  EXPECT_EQ(observed_batches[2].size(), 1U);
}

// Given 5 ids with 3 already local in plasma, Get() should send only the 2
// remote ids to the raylet to pull from remote node.
TEST(CoreWorkerPlasmaStoreProviderFastPath, SendsOnlyRemoteIdsToRayletOnMixed) {
  std::vector<ObjectID> ids;
  for (int i = 0; i < 5; i++) ids.push_back(ObjectID::FromRandom());

  auto fake_plasma = std::make_shared<plasma::FakePlasmaClient>();
  fake_plasma->MarkLocal({ids[0], ids[2], ids[4]});

  auto fake_raylet = std::make_shared<ipc::FakeRayletIpcClient>();

  Clock clock;
  CoreWorkerPlasmaStoreProvider provider(
      /*store_socket=*/"",
      fake_raylet,
      /*check_signals=*/[] { return Status::OK(); },
      /*warmup=*/false,
      /*store_client=*/fake_plasma,
      /*fetch_batch_size=*/10,
      /*clock=*/clock,
      /*get_current_call_site=*/nullptr);

  std::vector<rpc::Address> owner_addresses(ids.size());
  absl::flat_hash_map<ObjectID, std::shared_ptr<RayObject>> results;
  // timeout=0 since this test verifies only what's sent to the raylet, not
  // whether polling resolves the remote objects.
  auto status = provider.Get(ids, owner_addresses, /*timeout_ms=*/0, &results);
  EXPECT_TRUE(status.IsTimedOut());
  EXPECT_EQ(results.size(), 3U);

  ASSERT_EQ(fake_raylet->async_get_object_calls.size(), 1U);
  absl::flat_hash_set<ObjectID> pulled(fake_raylet->async_get_object_calls[0].begin(),
                                       fake_raylet->async_get_object_calls[0].end());
  EXPECT_EQ(pulled, (absl::flat_hash_set<ObjectID>{ids[1], ids[3]}));
}

TEST_F(CoreWorkerTest, NamedActorRegisterFailureReleasesHandleReference) {
  // Named actors register synchronously. If the registration times out, the
  // handle reference must still drop to zero so the GCS later learns there
  // are no references and deletes the actor.
  auto function = RayFunction(
      Language::PYTHON,
      FunctionDescriptorBuilder::BuildPython("module", "class", "actor_fn", ""));
  std::string ray_namespace = "test_ns";
  rpc::SchedulingStrategy scheduling_strategy;
  scheduling_strategy.mutable_default_scheduling_strategy();
  auto named_options = [&](std::string name) {
    return ActorCreationOptions(
        /*max_restarts=*/0,
        /*max_task_retries=*/0,
        /*max_concurrency=*/1,
        /*resources=*/{},
        /*placement_resources=*/{},
        /*dynamic_worker_options=*/{},
        /*is_detached=*/false,
        std::move(name),
        ray_namespace,
        /*is_asyncio=*/false,
        scheduling_strategy,
        // With an empty runtime env, CreateActor falls back to the current
        // task's env. This test worker has no task, so give a fake one here.
        R"({"serialized_runtime_env": "{\"env_vars\": {\"T\": \"1\"}}"})");
  };

  fake_gcs_client_->fake_actor_accessor->sync_register_actor_status_ =
      Status::TimedOut("injected registration timeout");
  ActorID actor_id;
  auto status = core_worker_->CreateActor(function,
                                          {},
                                          named_options("register_timeout_squatter"),
                                          /*extension_data=*/"",
                                          /*call_site=*/"",
                                          &actor_id);
  ASSERT_TRUE(status.IsTimedOut()) << status;
  EXPECT_FALSE(reference_counter_->HasReference(ObjectID::ForActorHandle(actor_id)));
  EXPECT_EQ(task_manager_->NumPendingTasks(), 0);

  fake_gcs_client_->fake_actor_accessor->sync_register_actor_status_ = Status::OK();
  ActorID ok_actor_id;
  status = core_worker_->CreateActor(function,
                                     {},
                                     named_options("register_ok"),
                                     /*extension_data=*/"",
                                     /*call_site=*/"",
                                     &ok_actor_id);
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_TRUE(reference_counter_->HasReference(ObjectID::ForActorHandle(ok_actor_id)));
  EXPECT_EQ(task_manager_->NumPendingTasks(), 1);
}

TEST_F(CoreWorkerTest, HandlePubsubCommandBatchInvalidChannelType) {
  // Test that HandlePubsubCommandBatch returns InvalidArgument for an invalid channel
  // type. The publisher was created with only:
  // - WORKER_REF_REMOVED_CHANNEL
  // - WORKER_OBJECT_LOCATIONS_CHANNEL
  // Using a channel type that was not registered should return InvalidArgument.
  auto subscriber_id = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();

  rpc::PubsubCommandBatchRequest command_batch_request;
  command_batch_request.set_subscriber_id(subscriber_id.Binary());
  auto *command = command_batch_request.add_commands();
  // Use GCS_ACTOR_CHANNEL which is not registered with the core worker's publisher.
  command->set_channel_type(rpc::ChannelType::GCS_ACTOR_CHANNEL);
  command->set_key_id(object_id.Binary());
  command->mutable_subscribe_message();

  rpc::PubsubCommandBatchReply command_reply;
  bool callback_invoked = false;
  Status received_status;

  core_worker_->HandlePubsubCommandBatch(
      command_batch_request,
      &command_reply,
      [&callback_invoked, &received_status](
          const Status &status, std::function<void()>, std::function<void()>) {
        callback_invoked = true;
        received_status = status;
      });

  ASSERT_TRUE(callback_invoked);
  ASSERT_FALSE(received_status.ok());
  ASSERT_TRUE(received_status.IsInvalidArgument());
  EXPECT_TRUE(received_status.message().find("Invalid channel type") !=
              std::string::npos);
}

TEST_F(CoreWorkerTest,
       HandlePubsubCommandBatchMissingSubscribeOrUnsubscribeReturnsInvalidArgument) {
  auto subscriber_id = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();

  rpc::PubsubCommandBatchRequest command_batch_request;
  command_batch_request.set_subscriber_id(subscriber_id.Binary());
  auto *command = command_batch_request.add_commands();
  command->set_channel_type(rpc::ChannelType::WORKER_REF_REMOVED_CHANNEL);
  command->set_key_id(object_id.Binary());

  rpc::PubsubCommandBatchReply command_reply;
  Status received_status;

  core_worker_->HandlePubsubCommandBatch(
      command_batch_request,
      &command_reply,
      [&received_status](const Status &status,
                         std::function<void()>,
                         std::function<void()>) { received_status = status; });

  ASSERT_TRUE(received_status.IsInvalidArgument());
}

TEST_F(CoreWorkerTest,
       HandlePubsubCommandBatchInvalidSubscribeMessageTypeReturnsInvalidArgument) {
  auto subscriber_id = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();

  rpc::PubsubCommandBatchRequest command_batch_request;
  command_batch_request.set_subscriber_id(subscriber_id.Binary());
  auto *command = command_batch_request.add_commands();
  command->set_channel_type(rpc::ChannelType::WORKER_REF_REMOVED_CHANNEL);
  command->set_key_id(object_id.Binary());
  command->mutable_subscribe_message();

  rpc::PubsubCommandBatchReply command_reply;
  Status received_status;

  core_worker_->HandlePubsubCommandBatch(
      command_batch_request,
      &command_reply,
      [&received_status](const Status &status,
                         std::function<void()>,
                         std::function<void()>) { received_status = status; });

  ASSERT_TRUE(received_status.IsInvalidArgument());
}

class CoreWorkerPubsubWorkerRefRemovedChannelTest
    : public CoreWorkerTest,
      public ::testing::WithParamInterface<bool> {};

TEST_P(CoreWorkerPubsubWorkerRefRemovedChannelTest, HandlePubsubCommandBatchRetries) {
  // should_remove_ref: determines whether the object ref is removed from the reference
  // counter. This is used to trigger RemoveLocalReference in HandlePubsubCommandBatch
  // which flips the publish_ref_removed flag to true. Once the ref is removed via
  // RemoveLocalReference, the message to the WORKER_REF_REMOVED channel is published
  // should_remove_ref == true: the object ref is removed from the reference counter and
  // we expect the message to the WORKER_REF_REMOVED channel to be published.
  // should_remove_ref == false: the object ref is not removed from the reference counter
  // and we expect the message to the WORKER_REF_REMOVED channel to not be published.
  bool should_remove_ref = GetParam();

  auto subscriber_id = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);

  rpc::PubsubCommandBatchRequest command_batch_request;
  command_batch_request.set_subscriber_id(subscriber_id.Binary());
  auto *command = command_batch_request.add_commands();
  command->set_channel_type(rpc::ChannelType::WORKER_REF_REMOVED_CHANNEL);
  command->set_key_id(object_id.Binary());
  auto *sub_message = command->mutable_subscribe_message();
  auto *real_sub_message = sub_message->mutable_worker_ref_removed_message();
  real_sub_message->set_intended_worker_id(core_worker_->GetWorkerID().Binary());
  real_sub_message->mutable_reference()->set_object_id(object_id.Binary());
  real_sub_message->set_contained_in_id(ObjectID::FromRandom().Binary());
  real_sub_message->set_subscriber_worker_id(core_worker_->GetWorkerID().Binary());

  rpc::PubsubCommandBatchReply command_reply1;
  rpc::PubsubCommandBatchReply command_reply2;
  core_worker_->HandlePubsubCommandBatch(
      command_batch_request,
      &command_reply1,
      [](const Status &status, std::function<void()>, std::function<void()>) {
        ASSERT_TRUE(status.ok());
      });
  // NOTE: unlike in the worker object eviction channel test, the second call to
  // HandlePubsubComandBatch does not store a unique callback and just turns on
  // publish_ref_removed which is already true
  core_worker_->HandlePubsubCommandBatch(
      command_batch_request,
      &command_reply2,
      [](const Status &status, std::function<void()>, std::function<void()>) {
        ASSERT_TRUE(status.ok());
      });

  if (should_remove_ref) {
    // This will check the publish_ref_removed flag and publish one
    // message to the WORKER_REF_REMOVED channel
    reference_counter_->RemoveLocalReference(object_id, nullptr);
  }

  rpc::PubsubLongPollingRequest request;
  request.set_subscriber_id(subscriber_id.Binary());
  request.set_max_processed_sequence_id(0);
  request.set_publisher_id("");

  rpc::PubsubLongPollingReply reply;

  // should_remove_ref == true: each call to HandlePubsubCommandBatch modifies the
  // publish_ref_removed flag and RemoveLocalReference triggers one single publish
  // should_remove_ref == false: since RemoveLocalReference is not called, the ref remains
  // in scope and no publish is triggered
  core_worker_->HandlePubsubLongPolling(
      request,
      &reply,
      [](Status s, std::function<void()> success, std::function<void()> failure) {
        ASSERT_TRUE(s.ok());
      });

  int expected_messages = should_remove_ref ? 1 : 0;
  EXPECT_EQ(reply.pub_messages_size(), expected_messages);

  if (should_remove_ref) {
    const auto &msg1 = reply.pub_messages(0);
    EXPECT_EQ(msg1.channel_type(), rpc::ChannelType::WORKER_REF_REMOVED_CHANNEL);
    EXPECT_EQ(msg1.key_id(), object_id.Binary());
    EXPECT_EQ(msg1.sequence_id(), 1);
    EXPECT_EQ(msg1.worker_ref_removed_message().borrowed_refs_size(), 0);
  }
  if (!should_remove_ref) {
    // See the above comment in the worker object eviction channel test
    clock_.AdvanceTime(absl::Milliseconds(RayConfig::instance().subscriber_timeout_ms()));
    object_info_publisher_->CheckDeadSubscribers();
  }
}

INSTANTIATE_TEST_SUITE_P(WorkerRefRemovedChannel,
                         CoreWorkerPubsubWorkerRefRemovedChannelTest,
                         ::testing::Values(true, false));

TEST_F(CoreWorkerTest, HandlePubsubWorkerObjectLocationsChannelRetries) {
  // Unlike the other pubsub channel tests, this test starts off with a LongPollingRequest
  // to test what happens when a HandlePubsubCommandBatch encounters an open long poll
  // connection
  auto subscriber_id = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();
  auto node_id = NodeID::FromRandom();
  const uint64_t object_size = 1024;

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     object_size,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);
  // No raylet has subscribed to this object yet, so this update is skipped and
  // consumes no sequence id.
  reference_counter_->AddObjectLocation(object_id, node_id);

  rpc::PubsubLongPollingRequest request;
  request.set_subscriber_id(subscriber_id.Binary());
  request.set_max_processed_sequence_id(0);
  request.set_publisher_id("");

  rpc::PubsubLongPollingReply long_polling_reply1;
  core_worker_->HandlePubsubLongPolling(
      request,
      &long_polling_reply1,
      [](Status s, std::function<void()> success, std::function<void()> failure) {
        ASSERT_TRUE(s.ok());
      });

  rpc::PubsubCommandBatchRequest command_batch_request;
  command_batch_request.set_subscriber_id(subscriber_id.Binary());
  auto *command = command_batch_request.add_commands();
  command->set_channel_type(rpc::ChannelType::WORKER_OBJECT_LOCATIONS_CHANNEL);
  command->set_key_id(object_id.Binary());
  auto *sub_message = command->mutable_subscribe_message();
  auto *real_sub_message = sub_message->mutable_worker_object_locations_message();
  real_sub_message->set_intended_worker_id(core_worker_->GetWorkerID().Binary());
  real_sub_message->set_object_id(object_id.Binary());

  // The first call to HandlePubsubCommandBatch publishes the object location. The
  // publisher stores the first snapshot in the mailbox, sends it to the subscriber, and
  // closes the long poll connection.
  rpc::PubsubCommandBatchReply command_reply1;
  core_worker_->HandlePubsubCommandBatch(
      command_batch_request,
      &command_reply1,
      [](const Status &status, std::function<void()>, std::function<void()>) {
        ASSERT_TRUE(status.ok());
      });

  // Second publish is coalesced: object-location messages are snapshots.
  rpc::PubsubCommandBatchReply command_reply2;
  core_worker_->HandlePubsubCommandBatch(
      command_batch_request,
      &command_reply2,
      [](const Status &status, std::function<void()>, std::function<void()>) {
        ASSERT_TRUE(status.ok());
      });

  // max_processed_sequence_id is still 0; only the latest snapshot is resent.
  rpc::PubsubLongPollingReply long_polling_reply2;
  core_worker_->HandlePubsubLongPolling(
      request,
      &long_polling_reply2,
      [](Status s, std::function<void()> success, std::function<void()> failure) {
        ASSERT_TRUE(s.ok());
      });

  EXPECT_EQ(long_polling_reply1.pub_messages_size(), 1);
  EXPECT_EQ(long_polling_reply2.pub_messages_size(), 1);

  auto CheckMessage = [&](const rpc::PubMessage &msg, int64_t expected_sequence_id) {
    EXPECT_EQ(msg.channel_type(), rpc::ChannelType::WORKER_OBJECT_LOCATIONS_CHANNEL);
    EXPECT_EQ(msg.key_id(), object_id.Binary());
    EXPECT_EQ(msg.worker_object_locations_message().node_ids_size(), 1);
    EXPECT_EQ(msg.worker_object_locations_message().object_size(), object_size);
    EXPECT_EQ(msg.worker_object_locations_message().node_ids(0), node_id.Binary());
    // Subscribe snapshot is seq 1; coalesced retry snapshot is seq 2.
    EXPECT_EQ(msg.sequence_id(), expected_sequence_id);
  };
  CheckMessage(long_polling_reply1.pub_messages(0), /*expected_sequence_id=*/1);
  CheckMessage(long_polling_reply2.pub_messages(0), /*expected_sequence_id=*/2);
}

class HandleWaitForActorRefDeletedRetriesTest
    : public CoreWorkerTest,
      public ::testing::WithParamInterface<bool> {};

TEST_P(HandleWaitForActorRefDeletedRetriesTest, ActorRefDeletedForRegisteredActor) {
  // delete_actor_handle: determines whether the actor handle is removed from the
  // reference counter. This is used to trigger the send_reply_callback which is stored in
  // the reference counter via delete_actor_handle == true: the actor handle is removed
  // from the reference counter and we expect the send_reply_callback to be triggered.
  // delete_actor_handle == false: the actor handle is not removed from the reference
  // counter and we expect the send_reply_callback to not be triggered.
  bool delete_actor_handle = GetParam();

  auto actor_id = ActorID::Of(JobID::FromInt(0), TaskID::Nil(), 0);
  auto actor_creation_return_id = ObjectID::ForActorHandle(actor_id);

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(actor_creation_return_id,
                                     {},
                                     owner_address,
                                     "test",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);

  rpc::WaitForActorRefDeletedRequest request;
  request.set_actor_id(actor_id.Binary());
  request.set_intended_worker_id(core_worker_->GetWorkerID().Binary());

  size_t callback_count = 0;
  rpc::WaitForActorRefDeletedReply reply1;
  rpc::WaitForActorRefDeletedReply reply2;

  core_worker_->HandleWaitForActorRefDeleted(
      request,
      &reply1,
      [&callback_count](
          Status s, std::function<void()> success, std::function<void()> failure) {
        ASSERT_TRUE(s.ok());
        callback_count++;
      });

  if (delete_actor_handle) {
    std::vector<ObjectID> deleted;
    // Triggers the send_reply_callback which is stored in the reference counter
    reference_counter_->RemoveLocalReference(actor_creation_return_id, &deleted);
    ASSERT_EQ(deleted.size(), 1u);
    ASSERT_EQ(callback_count, 1);
  } else {
    ASSERT_EQ(callback_count, 0);
  }

  // The send_reply_callback is immediately triggered since the object has gone out of
  // scope if delete_actor_handle is true. Otherwise, it is not triggered.
  core_worker_->HandleWaitForActorRefDeleted(
      request,
      &reply2,
      [&callback_count](
          Status s, std::function<void()> success, std::function<void()> failure) {
        ASSERT_TRUE(s.ok());
        callback_count++;
      });

  if (delete_actor_handle) {
    ASSERT_EQ(callback_count, 2);
  } else {
    ASSERT_EQ(callback_count, 0);
  }
}

INSTANTIATE_TEST_SUITE_P(ActorRefDeletedForRegisteredActor,
                         HandleWaitForActorRefDeletedRetriesTest,
                         ::testing::Values(true, false));

class HandleWaitForActorRefDeletedWhileRegisteringRetriesTest
    : public CoreWorkerTest,
      public ::testing::WithParamInterface<bool> {};

TEST_P(HandleWaitForActorRefDeletedWhileRegisteringRetriesTest,
       ActorRefDeletedForRegisteringActor) {
  // delete_actor_handle: determines whether the actor handle is removed from the
  // reference counter. This is used to trigger the send_reply_callback which is stored in
  // the reference counter via delete_actor_handle == true: the actor handle is removed
  // from the reference counter and we expect the send_reply_callback to be triggered.
  // delete_actor_handle == false: the actor handle is not removed from the reference
  // counter and we expect the send_reply_callback to not be triggered.
  bool delete_actor_handle = GetParam();

  auto actor_id = ActorID::Of(JobID::FromInt(0), TaskID::Nil(), 1);
  auto actor_creation_return_id = ObjectID::ForActorHandle(actor_id);

  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());

  reference_counter_->AddOwnedObject(actor_creation_return_id,
                                     {},
                                     owner_address,
                                     "test",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     true);

  rpc::TaskSpec task_spec_msg;
  task_spec_msg.set_type(rpc::TaskType::ACTOR_CREATION_TASK);
  auto *actor_creation_spec = task_spec_msg.mutable_actor_creation_task_spec();
  actor_creation_spec->set_actor_id(actor_id.Binary());
  actor_creation_spec->set_max_actor_restarts(0);
  actor_creation_spec->set_max_task_retries(0);
  TaskSpecification task_spec(task_spec_msg);

  actor_creator_->AsyncRegisterActor(task_spec, nullptr);

  ASSERT_TRUE(actor_creator_->IsActorInRegistering(actor_id));

  rpc::WaitForActorRefDeletedRequest request;
  request.set_actor_id(actor_id.Binary());
  request.set_intended_worker_id(core_worker_->GetWorkerID().Binary());

  size_t callback_count = 0;
  rpc::WaitForActorRefDeletedReply reply1;
  rpc::WaitForActorRefDeletedReply reply2;

  // Since the actor is in the registering state, we store the callbacks and trigger them
  // when the the actor is done registering.
  core_worker_->HandleWaitForActorRefDeleted(
      request,
      &reply1,
      [&callback_count](
          Status s, std::function<void()> success, std::function<void()> failure) {
        ASSERT_TRUE(s.ok());
        callback_count++;
      });

  core_worker_->HandleWaitForActorRefDeleted(
      request,
      &reply2,
      [&callback_count](
          Status s, std::function<void()> success, std::function<void()> failure) {
        ASSERT_TRUE(s.ok());
        callback_count++;
      });

  ASSERT_EQ(callback_count, 0);
  fake_gcs_client_->fake_actor_accessor->async_register_actor_callback_(Status::OK());
  // Triggers the callbacks passed to AsyncWaitForActorRegisterFinish
  ASSERT_FALSE(actor_creator_->IsActorInRegistering(actor_id));

  if (delete_actor_handle) {
    std::vector<ObjectID> deleted;
    // Triggers the send_reply_callback which is stored in the reference counter
    reference_counter_->RemoveLocalReference(actor_creation_return_id, &deleted);
    ASSERT_EQ(deleted.size(), 1u);
    ASSERT_EQ(callback_count, 2);
  } else {
    ASSERT_EQ(callback_count, 0);
  }
}

INSTANTIATE_TEST_SUITE_P(ActorRefDeletedForRegisteringActor,
                         HandleWaitForActorRefDeletedWhileRegisteringRetriesTest,
                         ::testing::Values(true, false));

// Callback fires after the last local reference is dropped, and
// FlushObjectFreedCallbacks drains the pending work.
TEST_F(CoreWorkerTest, AddObjectOutOfScopeCallback_FiresAfterRefDrop) {
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true);

  bool fired = false;
  ObjectID received_id;
  bool registered = core_worker_->AddObjectOutOfScopeOrFreedCallback(
      object_id, [&fired, &received_id](const ObjectID &id) {
        fired = true;
        received_id = id;
      });
  ASSERT_TRUE(registered);
  ASSERT_FALSE(fired);

  reference_counter_->RemoveLocalReference(object_id, nullptr);
  // Callback is posted to the dedicated service; flush it synchronously.
  FlushObjectFreedCallbacks();
  ASSERT_TRUE(fired);
  EXPECT_EQ(received_id, object_id);
}

// Returns false when the object is already out of scope; callback never fires.
TEST_F(CoreWorkerTest, AddObjectOutOfScopeCallback_ReturnsFalseWhenAlreadyOutOfScope) {
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  // Add and immediately remove the reference so it goes out of scope.
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true);
  reference_counter_->RemoveLocalReference(object_id, nullptr);

  bool fired = false;
  bool registered = core_worker_->AddObjectOutOfScopeOrFreedCallback(
      object_id, [&fired](const ObjectID &) { fired = true; });
  ASSERT_FALSE(registered);
  FlushObjectFreedCallbacks();
  ASSERT_FALSE(fired);
}

// The callback must run on the dedicated object_freed_callback_service_ thread,
// not on the IO thread or the test thread.
TEST_F(CoreWorkerTest, AddObjectOutOfScopeCallback_RunsOnDedicatedThread) {
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true);

  std::promise<boost::thread::id> thread_id_promise;
  bool registered = core_worker_->AddObjectOutOfScopeOrFreedCallback(
      object_id, [&thread_id_promise](const ObjectID &) {
        thread_id_promise.set_value(boost::this_thread::get_id());
      });
  ASSERT_TRUE(registered);

  // RemoveLocalReference fires OnObjectOutOfScopeOrFreed inline (test thread), which
  // calls the wrapped lambda that posts the real callback to
  // object_freed_callback_service_.
  reference_counter_->RemoveLocalReference(object_id, nullptr);

  // Start the dedicated thread so the posted work can run.
  object_freed_callback_thread_ =
      boost::thread([this]() { object_freed_callback_service_.run(); });

  auto tid = thread_id_promise.get_future().get();
  auto expected_tid = object_freed_callback_thread_.get_id();

  object_freed_callback_service_.stop();
  if (object_freed_callback_thread_.joinable()) {
    object_freed_callback_thread_.join();
  }

  EXPECT_EQ(tid, expected_tid) << "Callback must run on object_freed_callback_thread_";
  EXPECT_NE(tid, boost::this_thread::get_id())
      << "Callback must not run on the test thread";
}

// The C function-pointer overload (used by Cython) routes through the same
// dedicated thread and delivers the correct object_id + user_data.
TEST_F(CoreWorkerTest, AddObjectOutOfScopeCallback_CFunctionPointerOverload) {
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true);

  struct Result {
    ObjectID id;
    bool fired = false;
  } result;

  auto c_callback = [](const ObjectID &id, void *data) {
    auto *r = static_cast<Result *>(data);
    r->id = id;
    r->fired = true;
  };

  bool registered =
      core_worker_->AddObjectOutOfScopeOrFreedCallback(object_id, c_callback, &result);
  ASSERT_TRUE(registered);

  reference_counter_->RemoveLocalReference(object_id, nullptr);
  FlushObjectFreedCallbacks();

  ASSERT_TRUE(result.fired);
  EXPECT_EQ(result.id, object_id);
}

TEST_F(CoreWorkerTest, AddObjectOutOfScopeCallback_MultipleCallbacksAllFire) {
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true);

  int fire_count = 0;
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(core_worker_->AddObjectOutOfScopeOrFreedCallback(
        object_id, [&fire_count](const ObjectID &) { ++fire_count; }));
  }

  reference_counter_->RemoveLocalReference(object_id, nullptr);
  FlushObjectFreedCallbacks();

  EXPECT_EQ(fire_count, 3);
}

TEST_F(CoreWorkerTest, AddObjectOutOfScopeCallback_FiresExactlyOnce) {
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true);

  int fire_count = 0;
  ASSERT_TRUE(core_worker_->AddObjectOutOfScopeOrFreedCallback(
      object_id, [&fire_count](const ObjectID &) { ++fire_count; }));

  reference_counter_->RemoveLocalReference(object_id, nullptr);
  FlushObjectFreedCallbacks();
  FlushObjectFreedCallbacks();  // second flush must not re-fire

  EXPECT_EQ(fire_count, 1);
}

TEST_F(CoreWorkerTest, RecoveryRequeuesWhenNodeDiesBetweenPinAndCallback) {
  // Integration test for the race where a node dies after the pin reply
  // arrives but before the GetAsync callback runs.

  ObjectID object_id = ObjectID::FromRandom();
  NodeID node_b = NodeID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());

  // Object is owned and pinned at NodeB.
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::ELIGIBLE,
                                     /*add_local_ref=*/true);
  reference_counter_->UpdateObjectPinnedAtRaylet(object_id, node_b);

  // NodeB dies
  dead_nodes_.insert(node_b);
  reference_counter_->ResetObjectsOnRemovedNode(node_b);

  // Timer #1: starts recovery
  periodical_runner_->Trigger("CoreWorker.RecoverObjects");
  // RecoverObject posts GetAsync (object not in store) and object_lookup.
  ASSERT_EQ(object_lookup_callbacks_.size(), 1);

  // object_lookup returns NodeC as the new location.
  NodeID node_c = NodeID::FromRandom();
  rpc::Address node_c_address;
  node_c_address.set_node_id(node_c.Binary());
  ASSERT_EQ(FlushObjectLookups({{object_id, {node_c_address}}}), 1);

  // PinObjectIDs RPC is sent to NodeC.
  ASSERT_EQ(test_raylet_client_->pin_callbacks_.size(), 1);

  // Pin succeeds, this calls Put(OBJECT_IN_PLASMA) which posts GetAsync callback.
  ASSERT_EQ(test_raylet_client_->FlushPinCallbacks(/*success=*/true), 1);

  // NodeC dies before the GetAsync callback runs
  dead_nodes_.insert(node_c);
  reference_counter_->ResetObjectsOnRemovedNode(node_c);

  // Timer #2: recovery suppressed (still in objects_pending_recovery_)
  periodical_runner_->Trigger("CoreWorker.RecoverObjects");
  // No new object_lookup should be registered.
  ASSERT_EQ(object_lookup_callbacks_.size(), 0);

  // GetAsync callback fires
  io_service_.poll();

  // Timer #3: fresh recovery starts
  // The callback should have requeued the object. The timer should now
  // start a new recovery cycle.
  periodical_runner_->Trigger("CoreWorker.RecoverObjects");
  ASSERT_EQ(object_lookup_callbacks_.size(), 1);
  EXPECT_EQ(object_lookup_callbacks_[0].first, object_id);
}

namespace {

struct WaitAsyncCallbackResult {
  Status status = Status::OK();
  int calls = 0;
};

void OnWaitAsyncDone(Status status, void *callback_arg) {
  WaitAsyncCallbackResult *result = static_cast<WaitAsyncCallbackResult *>(callback_arg);
  result->status = std::move(status);
  result->calls += 1;
}

void AddOwnedObjectForWaitAsync(
    const std::shared_ptr<CoreWorker> &core_worker,
    const std::shared_ptr<ReferenceCounterInterface> &reference_counter,
    const ObjectID &object_id) {
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker->GetWorkerID().Binary());
  reference_counter->AddOwnedObject(object_id,
                                    {},
                                    owner_address,
                                    "",
                                    0,
                                    LineageReconstructionEligibility::INELIGIBLE_PUT,
                                    true);
}

void DrainIoUntilWaitAsyncDone(instrumented_io_context &io_service,
                               WaitAsyncCallbackResult &result) {
  while (result.calls == 0) {
    ASSERT_GT(io_service.run_one(), 0);
  }
}

}  // namespace

TEST_F(CoreWorkerTest, WaitAsyncUnknownOwner) {
  ObjectID object_id = ObjectID::FromRandom();

  WaitAsyncCallbackResult result;
  core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.IsObjectUnknownOwner());
}

TEST_F(CoreWorkerTest, WaitAsyncReadyInMemoryStore) {
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);
  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));

  WaitAsyncCallbackResult result;
  // Already-present objects still complete asynchronously: GetAsync posts the
  // callback to the io context rather than running it on the calling thread.
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  ASSERT_EQ(result.calls, 0);
  DrainIoUntilWaitAsyncDone(io_service_, result);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncBecomesReadyLater) {
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);

  WaitAsyncCallbackResult result;
  core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_EQ(result.calls, 0);
  ASSERT_FALSE(io_service_.poll_one());

  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));
  DrainIoUntilWaitAsyncDone(io_service_, result);

  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncPlasmaMarkerReady) {
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);
  memory_store_->Put(RayObject(rpc::ErrorType::OBJECT_IN_PLASMA),
                     object_id,
                     reference_counter_->HasReference(object_id));

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  DrainIoUntilWaitAsyncDone(io_service_, result);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncInlinedObjectReady) {
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  ObjectID object_id = CreateInlineObjectInMemoryStoreAndRefCounter(
      *memory_store_, *reference_counter_, owner_address);

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  DrainIoUntilWaitAsyncDone(io_service_, result);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncBorrowedObjectReady) {
  ObjectID object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(WorkerID::FromRandom().Binary());
  owner_address.set_ip_address("127.0.0.1");
  owner_address.set_port(1);
  reference_counter_->AddLocalReference(object_id, "");
  ASSERT_TRUE(
      reference_counter_->AddBorrowedObject(object_id, ObjectID::Nil(), owner_address));
  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  DrainIoUntilWaitAsyncDone(io_service_, result);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncLastRefDroppedLeavesCallbackPending) {
  // Same as GetAsync: dropping the last ref does not complete the wait.
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  ASSERT_EQ(result.calls, 0);

  core_worker_->RemoveLocalReference(object_id);
  ASSERT_EQ(result.calls, 0);
  {
    absl::MutexLock lock(&memory_store_->mu_);
    ASSERT_EQ(memory_store_->object_async_get_requests_.at(object_id).size(), 1u);
  }

  memory_store_->Put(*MakeRayObject("data", "meta"), object_id, /*has_reference=*/false);
  DrainIoUntilWaitAsyncDone(io_service_, result);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncRemainingRefKeepsWait) {
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);
  reference_counter_->AddLocalReference(object_id, "");

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);

  // One local ref remains.
  core_worker_->RemoveLocalReference(object_id);
  ASSERT_EQ(result.calls, 0);

  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));
  DrainIoUntilWaitAsyncDone(io_service_, result);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncCancel) {
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  ASSERT_EQ(result.calls, 0);

  core_worker_->CancelWaitAsync(handle);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.IsInvalid());

  // Second cancel is a no-op.
  core_worker_->CancelWaitAsync(handle);
  ASSERT_EQ(result.calls, 1);

  // After cancel, a new wait on the same ref can still complete.
  WaitAsyncCallbackResult result2;
  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));
  uint64_t handle2 = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result2);
  ASSERT_NE(handle2, 0u);
  DrainIoUntilWaitAsyncDone(io_service_, result2);
  ASSERT_EQ(result2.calls, 1);
  ASSERT_TRUE(result2.status.ok());
}

TEST_F(CoreWorkerTest, WaitAsyncShutdownInvokesCallback) {
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  ASSERT_EQ(result.calls, 0);

  core_worker_->CancelAllWaitAsync();
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.IsInvalid());

  // Second shutdown is a no-op (callback already ran; map is empty).
  core_worker_->CancelAllWaitAsync();
  ASSERT_EQ(result.calls, 1);
}

TEST_F(CoreWorkerTest, WaitAsyncAfterShutdownFailsFast) {
  // Once CancelAllWaitAsync has latched, io_service_ is about to stop. A new
  // wait must report shutdown synchronously instead of registering a callback
  // that would never be posted -- otherwise the caller hangs forever.
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);
  core_worker_->CancelAllWaitAsync();

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_EQ(handle, 0u);
  ASSERT_EQ(result.calls, 1);
  ASSERT_TRUE(result.status.IsInvalid());

  // Nothing was registered with the memory store, so the object arriving
  // afterwards must not invoke the callback a second time.
  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));
  while (io_service_.poll_one() > 0) {
  }
  ASSERT_EQ(result.calls, 1);
}

TEST_F(CoreWorkerTest, WaitAsyncCancelRemovesMemoryCallback) {
  // Completing a wait must deregister its memory-store GetAsync callback.
  // Otherwise the registration survives until an object that may never
  // arrive shows up.
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  {
    absl::MutexLock lock(&memory_store_->mu_);
    ASSERT_EQ(memory_store_->object_async_get_requests_.at(object_id).size(), 1u);
  }

  core_worker_->CancelWaitAsync(handle);
  ASSERT_EQ(result.calls, 1);
  {
    absl::MutexLock lock(&memory_store_->mu_);
    EXPECT_FALSE(memory_store_->object_async_get_requests_.contains(object_id));
  }

  // The object arriving afterwards must not resurrect anything.
  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));
  while (io_service_.poll_one() > 0) {
  }
  ASSERT_EQ(result.calls, 1);
}

TEST_F(CoreWorkerTest, WaitAsyncPostedCompletionAfterWorkerDestroyed) {
  // GetAsync posts to io_service_, which outlives CoreWorker in this fixture.
  // The completion holds the wait table, not ``this``; after destroy it misses.
  ObjectID object_id = ObjectID::FromRandom();
  AddOwnedObjectForWaitAsync(core_worker_, reference_counter_, object_id);
  memory_store_->Put(*MakeRayObject("data", "meta"),
                     object_id,
                     reference_counter_->HasReference(object_id));

  WaitAsyncCallbackResult result;
  uint64_t handle = core_worker_->WaitAsync(object_id, OnWaitAsyncDone, &result);
  ASSERT_NE(handle, 0u);
  ASSERT_EQ(result.calls, 0);

  core_worker_.reset();

  while (io_service_.poll_one() > 0) {
  }
  ASSERT_EQ(result.calls, 0);
}

TEST_F(CoreWorkerTest, FreeLocalObjectsCoalescesWhileInFlight) {
  const NodeID node_id = core_worker_->GetCurrentNodeId();

  // First free goes out alone; the next two ride the batch the reply triggers.
  core_worker_->FreeObjectOnNodesAsync(ObjectID::FromRandom(), {node_id});
  core_worker_->FreeObjectOnNodesAsync(ObjectID::FromRandom(), {node_id});
  core_worker_->FreeObjectOnNodesAsync(ObjectID::FromRandom(), {node_id});
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches, (std::vector<int>{1}));

  ASSERT_TRUE(local_raylet_client_->ReplyFreeLocalObjects());
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches, (std::vector<int>{1, 2}));

  // Draining the second batch leaves nothing to send.
  ASSERT_TRUE(local_raylet_client_->ReplyFreeLocalObjects());
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches, (std::vector<int>{1, 2}));
  EXPECT_FALSE(local_raylet_client_->ReplyFreeLocalObjects());
}

TEST_F(CoreWorkerTest, FreeLocalObjectsFailureDropsNodeQueue) {
  const NodeID node_id = core_worker_->GetCurrentNodeId();

  core_worker_->FreeObjectOnNodesAsync(ObjectID::FromRandom(), {node_id});
  core_worker_->FreeObjectOnNodesAsync(ObjectID::FromRandom(), {node_id});
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches.size(), 1u);

  // A failed reply drops the queued id instead of resending it.
  ASSERT_TRUE(local_raylet_client_->ReplyFreeLocalObjects(Status::IOError("dead")));
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches.size(), 1u);
  EXPECT_FALSE(local_raylet_client_->ReplyFreeLocalObjects());

  // The node is not wedged: a later free starts a fresh RPC.
  core_worker_->FreeObjectOnNodesAsync(ObjectID::FromRandom(), {node_id});
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches.size(), 2u);
}

TEST_F(CoreWorkerTest, FreeLocalObjectsKeepsBufferingPastWarnThreshold) {
  auto &warn_objects =
      RayConfig::instance().free_local_objects_backlog_warn_objects_per_node();
  const int64_t prev = warn_objects;
  warn_objects = 2;  // warn at 2 objects.
  const NodeID node_id = core_worker_->GetCurrentNodeId();

  const int kNumObjects = 5;
  for (int i = 0; i < kNumObjects; i++) {
    core_worker_->FreeObjectOnNodesAsync(ObjectID::FromRandom(), {node_id});
  }
  while (local_raylet_client_->ReplyFreeLocalObjects()) {
  }

  int total = 0;
  for (int batch : local_raylet_client_->free_local_objects_batches) {
    total += batch;
  }
  EXPECT_EQ(total, kNumObjects);  // Nothing dropped past the warn threshold.
  warn_objects = prev;
}

// Tests that if a raylet location report to the owner arrives after the ref was dropped,
// we still free that copy.
TEST_F(CoreWorkerTest, LateLocationReportForFreedObjectFreesThatCopy) {
  const NodeID node_id = core_worker_->GetCurrentNodeId();
  auto report_location = [&](const ObjectID &object_id) {
    rpc::UpdateObjectLocationBatchRequest request;
    request.set_intended_worker_id(core_worker_->GetWorkerID().Binary());
    request.set_node_id(node_id.Binary());
    auto *update = request.add_object_location_updates();
    update->set_object_id(object_id.Binary());
    update->set_plasma_location_update(rpc::ObjectPlasmaLocationUpdate::ADDED);
    rpc::UpdateObjectLocationBatchReply reply;
    core_worker_->HandleUpdateObjectLocationBatch(
        request, &reply, [](Status, std::function<void()>, std::function<void()>) {});
  };

  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true);
  reference_counter_->RemoveLocalReference(object_id, nullptr);
  EXPECT_TRUE(local_raylet_client_->free_local_objects_batches.empty());

  report_location(object_id);
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches, (std::vector<int>{1}));
}

// Tests that a primary-moved report makes the consumer's node the primary copy, so
// losing the producer's node neither unpins the object nor starts its recovery.
TEST_F(CoreWorkerTest, PrimaryMovedReportMovesThePrimaryCopy) {
  const NodeID producer_node_id = NodeID::FromRandom();
  const NodeID consumer_node_id = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                                     /*add_local_ref=*/true,
                                     /*pinned_at_node_id=*/producer_node_id);

  rpc::UpdateObjectLocationBatchRequest request;
  request.set_intended_worker_id(core_worker_->GetWorkerID().Binary());
  request.set_node_id(consumer_node_id.Binary());
  auto *update = request.add_object_location_updates();
  update->set_object_id(object_id.Binary());
  update->set_plasma_location_update(rpc::ObjectPlasmaLocationUpdate::ADDED);
  update->set_primary_moved_to_node_id(consumer_node_id.Binary());
  rpc::UpdateObjectLocationBatchReply reply;
  core_worker_->HandleUpdateObjectLocationBatch(
      request, &reply, [](Status, std::function<void()>, std::function<void()>) {});

  bool owned_by_us = false;
  bool spilled = false;
  NodeID pinned_at;
  ASSERT_TRUE(reference_counter_->IsPlasmaObjectPinnedOrSpilled(
      object_id, &owned_by_us, &pinned_at, &spilled));
  EXPECT_EQ(pinned_at, consumer_node_id);

  reference_counter_->ResetObjectsOnRemovedNode(producer_node_id);
  ASSERT_TRUE(reference_counter_->IsPlasmaObjectPinnedOrSpilled(
      object_id, &owned_by_us, &pinned_at, &spilled));
  EXPECT_EQ(pinned_at, consumer_node_id);
  EXPECT_TRUE(reference_counter_->FlushObjectsToRecover().empty());

  reference_counter_->RemoveLocalReference(object_id, nullptr);
}

// Tests that when the primary copy moves to the consumer's node, the owner frees
// the copy on the previous primary's node once, and a repeated update frees
// nothing.
TEST_F(CoreWorkerTest, PrimaryMovedFreesPreviousPrimaryCopy) {
  const NodeID producer = core_worker_->GetCurrentNodeId();
  const NodeID consumer = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::ELIGIBLE,
                                     /*add_local_ref=*/true,
                                     std::optional<NodeID>(producer));
  auto report_primary_moved = [&]() {
    rpc::UpdateObjectLocationBatchRequest request;
    request.set_intended_worker_id(core_worker_->GetWorkerID().Binary());
    request.set_node_id(consumer.Binary());
    auto *update = request.add_object_location_updates();
    update->set_object_id(object_id.Binary());
    update->set_plasma_location_update(rpc::ObjectPlasmaLocationUpdate::ADDED);
    update->set_primary_moved_to_node_id(consumer.Binary());
    rpc::UpdateObjectLocationBatchReply reply;
    core_worker_->HandleUpdateObjectLocationBatch(
        request, &reply, [](Status, std::function<void()>, std::function<void()>) {});
  };

  report_primary_moved();
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches, (std::vector<int>{1}));
  ASSERT_TRUE(local_raylet_client_->ReplyFreeLocalObjects());

  report_primary_moved();
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches, (std::vector<int>{1}));
  EXPECT_FALSE(local_raylet_client_->ReplyFreeLocalObjects());

  reference_counter_->RemoveLocalReference(object_id, nullptr);
}

// Tests that when the consumer's node spills a moved object before its
// primary-moved update leaves, so both arrive in one update, the owner keeps the
// consumer's spill and frees the producer's copy.
TEST_F(CoreWorkerTest, PrimaryMovedWithConsumerSpillKeepsConsumerSpill) {
  const NodeID producer = core_worker_->GetCurrentNodeId();
  const NodeID consumer = NodeID::FromRandom();
  auto object_id = ObjectID::FromRandom();
  rpc::Address owner_address;
  owner_address.set_worker_id(core_worker_->GetWorkerID().Binary());
  reference_counter_->AddOwnedObject(object_id,
                                     {},
                                     owner_address,
                                     "",
                                     0,
                                     LineageReconstructionEligibility::ELIGIBLE,
                                     /*add_local_ref=*/true,
                                     std::optional<NodeID>(producer),
                                     /*tensor_transport=*/std::nullopt,
                                     MoveState::MOVABLE);
  ASSERT_TRUE(reference_counter_->TryCommitMoves({object_id}).ok());

  rpc::UpdateObjectLocationBatchRequest request;
  request.set_intended_worker_id(core_worker_->GetWorkerID().Binary());
  request.set_node_id(consumer.Binary());
  auto *update = request.add_object_location_updates();
  update->set_object_id(object_id.Binary());
  update->mutable_spilled_location_update()->set_spilled_url("s3://consumer");
  update->mutable_spilled_location_update()->set_spilled_to_local_storage(false);
  update->set_primary_moved_to_node_id(consumer.Binary());
  rpc::UpdateObjectLocationBatchReply reply;
  core_worker_->HandleUpdateObjectLocationBatch(
      request, &reply, [](Status, std::function<void()>, std::function<void()>) {});

  rpc::WorkerObjectLocationsPubMessage object_info;
  reference_counter_->FillObjectInformation(object_id, &object_info);
  EXPECT_EQ(object_info.spilled_url(), "s3://consumer");
  EXPECT_EQ(local_raylet_client_->free_local_objects_batches, (std::vector<int>{1}));

  reference_counter_->RemoveLocalReference(object_id, nullptr);
}

TEST_F(CoreWorkerTest, OnObjectFreedForAnotherWorkerIsRejected) {
  rpc::OnObjectFreedRequest request;
  request.set_intended_worker_id(WorkerID::FromRandom().Binary());
  request.set_object_id(ObjectID::FromRandom().Binary());
  Status reply_status;
  core_worker_->HandleOnObjectFreed(
      request,
      nullptr,
      [&reply_status](Status status, std::function<void()>, std::function<void()>) {
        reply_status = status;
      });
  ASSERT_TRUE(reply_status.IsInvalid());
  task_execution_service_.poll();
  ASSERT_TRUE(hook_calls_.empty());
}

TEST_F(CoreWorkerTest, OnObjectFreedRunsNothingWithoutHook) {
  rpc::OnObjectFreedRequest request;
  request.set_intended_worker_id(core_worker_->GetWorkerID().Binary());
  request.set_object_id(ObjectID::FromRandom().Binary());
  Status reply_status = Status::Invalid("not replied");
  core_worker_->HandleOnObjectFreed(
      request,
      nullptr,
      [&reply_status](Status status, std::function<void()>, std::function<void()>) {
        reply_status = status;
      });
  ASSERT_TRUE(reply_status.ok());
  task_execution_service_.poll();
  ASSERT_TRUE(hook_calls_.empty());
}

class CoreWorkerProducerIdTest : public CoreWorkerTest {
 protected:
  /// Creates and pins an object the way Python's `ray.put` does.
  ObjectID PutLikePython() {
    ObjectID object_id;
    std::shared_ptr<Buffer> data;
    RAY_CHECK_OK(core_worker_->CreateOwnedAndIncrementLocalRef(
        /*is_experimental_mutable_object=*/false,
        metadata_,
        /*data_size=*/8,
        /*contained_object_ids=*/{},
        &object_id,
        &data));
    RAY_CHECK_OK(core_worker_->SealOwned(object_id, /*pin_object=*/true));
    return object_id;
  }

  /// Creates and pins an object the way a task return is stored.
  ObjectID StoreTaskReturn() {
    const ObjectID object_id = ObjectID::FromRandom();
    std::shared_ptr<Buffer> data;
    RAY_CHECK_OK(core_worker_->CreateExisting(metadata_,
                                              /*data_size=*/8,
                                              object_id,
                                              owner_address_,
                                              &data,
                                              /*created_by_worker=*/true));
    RAY_CHECK_OK(
        core_worker_->SealExisting(object_id,
                                   /*pin_object=*/true,
                                   /*generator_id=*/ObjectID::Nil(),
                                   std::make_unique<rpc::Address>(owner_address_)));
    return object_id;
  }

  WorkerID CreatedProducer(const ObjectID &object_id) {
    return fake_plasma_client_->producer_worker_ids.at(object_id);
  }

  WorkerID PinnedProducer(const ObjectID &object_id) {
    return local_raylet_client_->pinned_producer_worker_ids.at(object_id);
  }

  std::shared_ptr<Buffer> metadata_ =
      std::make_shared<LocalMemoryBuffer>(std::vector<uint8_t>{1}.data(), 1, true);
  rpc::Address owner_address_ = [] {
    rpc::Address address;
    address.set_node_id(NodeID::FromRandom().Binary());
    address.set_worker_id(WorkerID::FromRandom().Binary());
    return address;
  }();
};

TEST_F(CoreWorkerProducerIdTest, ObjectsRecordNoProducerWithoutHook) {
  const ObjectID put_id = PutLikePython();
  const ObjectID return_id = StoreTaskReturn();

  for (const ObjectID &object_id : {put_id, return_id}) {
    ASSERT_TRUE(CreatedProducer(object_id).IsNil());
    ASSERT_TRUE(PinnedProducer(object_id).IsNil());
  }
}

TEST_F(CoreWorkerProducerIdTest, HookActorRecordsItselfOnPutsAndTaskReturns) {
  core_worker_->SetProducerFreedCallback(/*enabled=*/true, /*concurrency_group=*/"");
  const ObjectID put_id = PutLikePython();
  const ObjectID return_id = StoreTaskReturn();

  for (const ObjectID &object_id : {put_id, return_id}) {
    ASSERT_EQ(CreatedProducer(object_id), core_worker_->GetWorkerID());
    ASSERT_EQ(PinnedProducer(object_id), core_worker_->GetWorkerID());
  }
}

TEST_F(CoreWorkerProducerIdTest, HookActorRecordsNoProducerOnObjectsItDidNotCreate) {
  core_worker_->SetProducerFreedCallback(/*enabled=*/true, /*concurrency_group=*/"");

  // A copy restored from a spilled file.
  const ObjectID restored_id = ObjectID::FromRandom();
  std::shared_ptr<Buffer> data;
  ASSERT_TRUE(core_worker_
                  ->CreateExisting(metadata_,
                                   /*data_size=*/8,
                                   restored_id,
                                   owner_address_,
                                   &data,
                                   /*created_by_worker=*/false)
                  .ok());
  ASSERT_TRUE(CreatedProducer(restored_id).IsNil());

  // An object stored through PutInLocalPlasmaStore, as the owner does for errors and
  // re-executed tasks' returns.
  ObjectID stored_id;
  ASSERT_TRUE(core_worker_
                  ->Put(RayObject(std::make_shared<LocalMemoryBuffer>(8), nullptr, {}),
                        /*contained_object_ids=*/{},
                        &stored_id)
                  .ok());
  ASSERT_TRUE(CreatedProducer(stored_id).IsNil());
  ASSERT_TRUE(PinnedProducer(stored_id).IsNil());

  // A task return that an earlier execution already stored.
  const ObjectID existing_return_id = ObjectID::FromRandom();
  fake_plasma_client_->MarkLocal({existing_return_id});
  local_pin_raylet_client_->AutoReply(Status::OK(), true);
  std::shared_ptr<RayObject> return_object;
  ASSERT_TRUE(core_worker_->PinExistingReturnObject(existing_return_id,
                                                    &return_object,
                                                    /*generator_id=*/ObjectID::Nil(),
                                                    owner_address_));
  ASSERT_TRUE(PinnedProducer(existing_return_id).IsNil());
}

}  // namespace core
}  // namespace ray
