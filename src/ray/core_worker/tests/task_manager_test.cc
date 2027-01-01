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

#include "ray/core_worker/task_manager.h"

#include <algorithm>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "absl/strings/str_format.h"
#include "gtest/gtest.h"
#include "ray/common/task/task_spec.h"
#include "ray/common/task/task_util.h"
#include "ray/common/test_utils.h"
#include "ray/core_worker/reference_counter.h"
#include "ray/core_worker/reference_counter_interface.h"
#include "ray/core_worker/store_provider/memory_store/memory_store.h"
#include "ray/core_worker/task_event_buffer.h"
#include "ray/gcs_rpc_client/fake_gcs_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/observability/fake_ray_event_recorder.h"
#include "ray/pubsub/fake_publisher.h"
#include "ray/pubsub/fake_subscriber.h"
#include "ray/util/clock.h"

namespace ray {
namespace core {

constexpr char kTestActorIdHex[] = "e4ce02420592ca68c1738a0d01000000";

TaskSpecification CreateTaskHelper(uint64_t num_returns,
                                   std::vector<ObjectID> dependencies,
                                   bool dynamic_returns = false,
                                   bool streaming_generator = false,
                                   int64_t generator_backpressure_num_objects = -1,
                                   bool enable_tensor_transport = false) {
  TaskSpecification task;
  task.GetMutableMessage().set_task_id(TaskID::FromRandom(JobID::FromInt(1)).Binary());
  task.GetMutableMessage().set_num_returns(num_returns);
  for (const ObjectID &dep : dependencies) {
    task.GetMutableMessage().add_args()->mutable_object_ref()->set_object_id(
        dep.Binary());
  }

  if (dynamic_returns) {
    task.GetMutableMessage().set_returns_dynamic(true);
  }
  if (streaming_generator) {
    task.GetMutableMessage().set_streaming_generator(true);
    task.GetMutableMessage().set_generator_backpressure_num_objects(
        generator_backpressure_num_objects);
  }

  if (enable_tensor_transport) {
    // Currently, only actors support transferring tensors out-of-band.
    task.GetMutableMessage().set_type(TaskType::ACTOR_TASK);
    task.GetMutableMessage().set_tensor_transport("some direct transport");
  }

  return task;
}

TaskSpecification CreateActorStreamingGeneratorTaskHelper(
    int64_t generator_backpressure_num_objects,
    int64_t actor_generator_backpressure_num_objects) {
  RAY_CHECK_GT(actor_generator_backpressure_num_objects, 0);
  TaskSpecification task;
  const JobID job_id = JobID::FromInt(1);
  const ActorID actor_id = ActorID::FromHex(kTestActorIdHex);
  const TaskID actor_creation_task_id = TaskID::ForActorCreationTask(actor_id);
  const ObjectID actor_creation_dummy_object_id =
      ObjectID::FromIndex(actor_creation_task_id, /*index=*/1);
  task.GetMutableMessage().set_task_id(
      TaskID::ForActorTask(job_id, TaskID::Nil(), /*parent_counter=*/0, actor_id)
          .Binary());
  task.GetMutableMessage().set_job_id(job_id.Binary());
  task.GetMutableMessage().set_num_returns(1);
  task.GetMutableMessage().set_returns_dynamic(true);
  task.GetMutableMessage().set_streaming_generator(true);
  task.GetMutableMessage().set_generator_backpressure_num_objects(
      generator_backpressure_num_objects);
  task.GetMutableMessage().set_type(TaskType::ACTOR_TASK);
  auto *actor_spec = task.GetMutableMessage().mutable_actor_task_spec();
  actor_spec->set_actor_id(actor_id.Binary());
  actor_spec->set_actor_creation_dummy_object_id(actor_creation_dummy_object_id.Binary());
  actor_spec->set_actor_generator_backpressure_num_objects(
      actor_generator_backpressure_num_objects);
  return task;
}

TaskSpecification CreateActorTaskHelper(uint64_t num_returns) {
  TaskSpecification task;
  const JobID job_id = JobID::FromInt(1);
  const ActorID actor_id = ActorID::FromHex(kTestActorIdHex);
  const TaskID actor_creation_task_id = TaskID::ForActorCreationTask(actor_id);
  task.GetMutableMessage().set_task_id(
      TaskID::ForActorTask(job_id, TaskID::Nil(), /*parent_counter=*/0, actor_id)
          .Binary());
  task.GetMutableMessage().set_job_id(job_id.Binary());
  task.GetMutableMessage().set_num_returns(num_returns);
  task.GetMutableMessage().set_type(TaskType::ACTOR_TASK);
  auto *actor_spec = task.GetMutableMessage().mutable_actor_task_spec();
  actor_spec->set_actor_id(actor_id.Binary());
  actor_spec->set_actor_creation_dummy_object_id(
      ObjectID::FromIndex(actor_creation_task_id, /*index=*/1).Binary());
  return task;
}

rpc::Address GetRandomWorkerAddr() {
  rpc::Address addr;
  addr.set_worker_id(WorkerID::FromRandom().Binary());
  return addr;
}

rpc::ReportGeneratorItemReturnsRequest GetIntermediateTaskReturn(
    int64_t idx,
    bool finished,
    const ObjectID &generator_id,
    const ObjectID &dynamic_return_id,
    std::shared_ptr<Buffer> data,
    bool set_in_plasma,
    NodeID node_id = NodeID::FromRandom()) {
  rpc::ReportGeneratorItemReturnsRequest request;
  rpc::Address addr;
  addr.set_node_id(node_id.Binary());
  request.mutable_worker_addr()->CopyFrom(addr);
  request.set_item_index(idx);
  request.set_generator_id(generator_id.Binary());
  rpc::ReturnObject *returned_object = request.add_returned_objects();
  returned_object->set_object_id(dynamic_return_id.Binary());
  returned_object->set_data(data->Data(), data->Size());
  returned_object->set_in_plasma(set_in_plasma);
  return request;
}

rpc::ReportGeneratorItemReturnsRequest GetEoFTaskReturn(int64_t idx,
                                                        const ObjectID &generator_id) {
  rpc::ReportGeneratorItemReturnsRequest request;
  rpc::Address addr;
  request.mutable_worker_addr()->CopyFrom(addr);
  request.set_item_index(idx);
  request.set_generator_id(generator_id.Binary());
  return request;
}

// Hand-written fake for TaskEventBuffer. Methods are no-ops with
// trivial returns; RecordTaskStatusEventIfNeeded forwards to an optional hook so
// tests can record the statuses passed to it.
class FakeTaskEventBuffer : public worker::TaskEventBuffer {
 public:
  void AddTaskEvent(std::unique_ptr<worker::TaskEvent> task_event) override {}

  void FlushEvents(bool forced) override {}

  Status Start(bool manual_flush) override { return Status::OK(); }

  void Stop() override {}

  bool Enabled() const override { return false; }

  std::string DebugString() override { return "FakeTaskEventBuffer"; }

  bool RecordTaskStatusEventIfNeeded(
      const TaskID &task_id,
      const JobID &job_id,
      int32_t attempt_number,
      const TaskSpecification &spec,
      rpc::TaskStatus status,
      bool include_task_info,
      std::optional<const worker::TaskStatusEvent::TaskStateUpdate> state_update)
      override {
    if (state_update.has_value()) {
      state_updates.emplace_back(status, *state_update);
    }
    if (record_task_status_event_hook) {
      return record_task_status_event_hook(status);
    }
    return false;
  }

  std::string GetSessionName() const override { return "FakeTaskEventBuffer"; }

  NodeID GetNodeID() const override { return NodeID::Nil(); }

  int64_t GetCurrentTimestampNanos() const override { return 0; }

  // Optional hook to observe status events.
  std::function<bool(rpc::TaskStatus)> record_task_status_event_hook;
  /// Every status change that came with a state update.
  std::vector<std::pair<rpc::TaskStatus, worker::TaskStatusEvent::TaskStateUpdate>>
      state_updates;
};

class TaskManagerTest : public ::testing::Test {
 public:
  explicit TaskManagerTest(bool lineage_pinning_enabled = false,
                           int64_t max_lineage_bytes = 1024 * 1024 * 1024,
                           bool record_resource_usage = true)
      : lineage_pinning_enabled_(lineage_pinning_enabled),
        addr_(GetRandomWorkerAddr()),
        publisher_(std::make_shared<pubsub::FakePublisher>()),
        subscriber_(std::make_shared<pubsub::FakeSubscriber>()),
        task_event_buffer_fake_(std::make_unique<FakeTaskEventBuffer>()),
        fake_gcs_client_(std::make_shared<gcs::FakeGcsClient>()),
        reference_counter_(std::make_shared<ReferenceCounter>(
            addr_,
            publisher_.get(),
            subscriber_.get(),
            /*is_node_dead=*/[this](const NodeID &) { return node_died_; },
            /*free_object_on_nodes_async=*/
            [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
            *std::make_shared<ray::observability::FakeGauge>(),
            *std::make_shared<ray::observability::FakeGauge>(),
            lineage_pinning_enabled)),
        io_context_("TaskManagerTest"),
        store_(
            std::make_shared<CoreWorkerMemoryStore>(io_context_.GetIoService(), clock_)),
        manager_(
            *store_,
            *reference_counter_,
            [this](const RayObject &object, const ObjectID &object_id) {
              stored_in_plasma.insert(object_id);
              rpc::ErrorType error_type;
              if (object.IsException(&error_type)) {
                plasma_put_error_types_[object_id] = error_type;
                const auto data = object.GetData();
                plasma_put_error_data_[object_id] =
                    data ? std::string(reinterpret_cast<const char *>(data->Data()),
                                       data->Size())
                         : "";
              } else {
                plasma_put_error_types_.erase(object_id);
                plasma_put_error_data_.erase(object_id);
              }
              return Status::OK();
            },
            [this](TaskSpecification &spec, uint32_t delay_ms) {
              num_retries_++;
              last_delay_ms_ = delay_ms;
            },
            [this](const TaskSpecification &spec) {
              return this->did_queue_generator_resubmit_;
            },
            [](const JobID &job_id,
               const std::string &type,
               const std::string &error_message,
               double timestamp) { return Status::OK(); },
            max_lineage_bytes,
            *task_event_buffer_fake_.get(),
            fake_ray_event_recorder_,
            [](const ActorID &actor_id)
                -> std::shared_ptr<ray::rpc::CoreWorkerClientInterface> {
              return nullptr;
            },
            fake_gcs_client_,
            fake_task_by_state_counter_,
            fake_total_lineage_bytes_gauge_,
            fake_task_retry_submissions_counter_,
            record_resource_usage ? &task_resource_usage_metrics_ : nullptr,
            /*free_actor_object_callback=*/[](const ObjectID &object_id) {},
            /*set_direct_transport_metadata=*/
            [](const ObjectID &, const std::string &) {},
            /*free_stale_unconsumed_generator_objects_async=*/
            [this](const ObjectID &object_id, const absl::flat_hash_set<NodeID> &nodes) {
              freed_objects_.emplace_back(object_id, nodes);
            },
            /*clock=*/clock_) {}

  virtual void TearDown() { AssertNoLeaks(); }

  void AssertNoLeaks() {
    absl::MutexLock lock(&manager_.mu_);
    ASSERT_EQ(manager_.submissible_tasks_.size(), 0);
    ASSERT_EQ(manager_.num_pending_tasks_, 0);
    ASSERT_EQ(manager_.total_lineage_footprint_bytes_, 0);
  }

  void CompletePendingStreamingTask(const TaskSpecification &spec,
                                    const rpc::Address &caller_address,
                                    int64_t num_streaming_generator_returns,
                                    bool set_in_plasma = false) {
    rpc::PushTaskReply reply;
    for (size_t i = 0; i < spec.NumReturns(); i++) {
      const auto return_id = spec.ReturnId(i);
      auto return_object = reply.add_return_objects();
      return_object->set_object_id(return_id.Binary());
      auto data = GenerateRandomBuffer();
      return_object->set_data(data->Data(), data->Size());
    }
    for (int64_t i = 0; i < num_streaming_generator_returns; i++) {
      auto return_id_proto = reply.add_streaming_generator_return_ids();
      return_id_proto->set_object_id(spec.ReturnId(i + 1).Binary());
      return_id_proto->set_is_plasma_object(set_in_plasma);
    }
    manager_.CompletePendingTask(spec.TaskId(), reply, caller_address, false);
  }

  bool ReportPlasmaReturn(const TaskSpecification &spec, int64_t item_index) {
    return manager_.HandleReportGeneratorItemReturns(
        GetIntermediateTaskReturn(item_index,
                                  /*finished=*/false,
                                  /*generator_id=*/spec.ReturnId(0),
                                  /*dynamic_return_id=*/spec.ReturnId(item_index + 1),
                                  GenerateRandomBuffer(),
                                  /*set_in_plasma=*/true),
        /*execution_signal_callback=*/[](Status) {});
  }

  // Records every task status passed to the task event buffer into `out` so a
  // test can assert whether the task ended up FAILED vs FINISHED. Call once at
  // the start of a test, before any status event is emitted.
  void RecordTaskStatuses(std::vector<rpc::TaskStatus> *out) {
    task_event_buffer_fake_->record_task_status_event_hook =
        [out](rpc::TaskStatus status) {
          out->push_back(status);
          return false;
        };
  }

  double RecordedRetrySubmissions(const TaskSpecification &spec,
                                  const std::string &reason) const {
    const auto tag_to_value = fake_task_retry_submissions_counter_.GetTagToValue();
    auto it = tag_to_value.find({{"Reason", reason}, {"Name", spec.GetName()}});
    return it == tag_to_value.end() ? 0 : it->second;
  }

  bool lineage_pinning_enabled_;
  bool did_queue_generator_resubmit_ = false;
  rpc::Address addr_;
  std::shared_ptr<pubsub::FakePublisher> publisher_;
  std::shared_ptr<pubsub::FakeSubscriber> subscriber_;
  std::unique_ptr<FakeTaskEventBuffer> task_event_buffer_fake_;
  std::shared_ptr<gcs::FakeGcsClient> fake_gcs_client_;
  std::shared_ptr<ReferenceCounterInterface> reference_counter_;
  InstrumentedIOContextWithThread io_context_;
  Clock clock_;
  std::shared_ptr<CoreWorkerMemoryStore> store_;
  bool node_died_ = false;
  ray::observability::FakeRayEventRecorder fake_ray_event_recorder_;
  // Declared before manager_, which refers to them, so that they outlive it.
  // Owned by task_resource_usage_metrics_. Kept to read what it recorded.
  ray::observability::FakeHistogram *fake_task_avg_cpu_cores_ =
      new ray::observability::FakeHistogram();
  TaskResourceUsageMetrics task_resource_usage_metrics_{
      std::unique_ptr<ray::observability::FakeHistogram>(fake_task_avg_cpu_cores_),
      std::make_unique<ray::observability::FakeHistogram>(),
      std::make_unique<ray::observability::FakeHistogram>(),
      std::make_unique<ray::observability::FakeHistogram>(),
      std::make_unique<ray::observability::FakeHistogram>(),
      std::make_unique<ray::observability::FakeHistogram>()};
  TaskManager manager_;
  int num_retries_ = 0;
  uint32_t last_delay_ms_ = 0;
  std::unordered_set<ObjectID> stored_in_plasma;
  std::vector<std::pair<ObjectID, absl::flat_hash_set<NodeID>>> freed_objects_;
  // Error type recorded when put_in_local_plasma_callback_ receives an
  // exception RayObject. Cleared for non-exception puts of the same id.
  std::unordered_map<ObjectID, rpc::ErrorType> plasma_put_error_types_;
  std::unordered_map<ObjectID, std::string> plasma_put_error_data_;
  ray::observability::FakeGauge fake_task_by_state_counter_;
  ray::observability::FakeGauge fake_total_lineage_bytes_gauge_;
  ray::observability::FakeCounter fake_task_retry_submissions_counter_;
};

class TaskManagerLineageTest : public TaskManagerTest {
 public:
  TaskManagerLineageTest() : TaskManagerTest(true, /*max_lineage_bytes=*/10000) {}
};

TEST_F(TaskManagerTest, TestRecordsResourceUsageOfSuccessfulTasksOnly) {
  for (const std::string outcome : {"error", "canceled", "success"}) {
    auto spec = CreateTaskHelper(1, {});
    manager_.AddPendingTask(addr_, spec, "");
    manager_.MarkDependenciesResolved(spec.TaskId());
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(spec.ReturnId(0).Binary());
    auto data = GenerateRandomBuffer();
    return_object->set_data(data->Data(), data->Size());
    reply.mutable_resource_usage()->set_avg_cpu_cores(1.5);
    if (outcome == "canceled") {
      manager_.MarkTaskCanceled(spec.TaskId());
    }
    manager_.CompletePendingTask(
        spec.TaskId(), reply, addr_, /*is_application_error=*/outcome == "error");
    manager_.RecordMetrics();

    const auto values = fake_task_avg_cpu_cores_->GetTagToValue();
    if (outcome != "success") {
      EXPECT_TRUE(values.empty()) << outcome;
    } else {
      ASSERT_EQ(values.size(), 1);
      EXPECT_EQ(values.at({{"Name", spec.GetName()}}), 1.5);
    }
  }
}

// The attempt's FINISHED or FAILED event carries what it used, even when the metrics
// leave the attempt out, so that the state API shows it.
TEST_F(TaskManagerTest, TestAddsResourceUsageToTheFinalEvent) {
  for (const bool is_application_error : {false, true}) {
    auto spec = CreateTaskHelper(1, {});
    manager_.AddPendingTask(addr_, spec, "");
    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(spec.ReturnId(0).Binary());
    auto data = GenerateRandomBuffer();
    return_object->set_data(data->Data(), data->Size());
    reply.mutable_resource_usage()->set_avg_cpu_cores(1.5);
    task_event_buffer_fake_->state_updates.clear();
    manager_.CompletePendingTask(spec.TaskId(), reply, addr_, is_application_error);

    const auto final_status =
        is_application_error ? rpc::TaskStatus::FAILED : rpc::TaskStatus::FINISHED;
    const auto &updates = task_event_buffer_fake_->state_updates;
    const auto it = std::find_if(updates.begin(), updates.end(), [&](const auto &update) {
      return update.first == final_status;
    });
    ASSERT_NE(it, updates.end()) << is_application_error;
    ASSERT_NE(it->second.resource_usage, nullptr) << is_application_error;
    EXPECT_EQ(it->second.resource_usage->avg_cpu_cores(), 1.5);
  }
}

class TaskManagerWithoutResourceUsageTest : public TaskManagerTest {
 public:
  TaskManagerWithoutResourceUsageTest()
      : TaskManagerTest(/*lineage_pinning_enabled=*/false,
                        /*max_lineage_bytes=*/1024 * 1024 * 1024,
                        /*record_resource_usage=*/false) {}
};

// A worker with resource usage enabled can run a task for an owner without it.
TEST_F(TaskManagerWithoutResourceUsageTest, TestIgnoresResourceUsage) {
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(addr_, spec, "");
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(spec.ReturnId(0).Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  reply.mutable_resource_usage()->set_avg_cpu_cores(1.5);
  // The owner has nothing to record the usage in, so it completes the task without it.
  manager_.CompletePendingTask(spec.TaskId(), reply, addr_, false);
  manager_.RecordMetrics();
  EXPECT_FALSE(manager_.IsTaskPending(spec.TaskId()));
}

// A worker that dies reports nothing, so the attempt after it is the task's first
// execution and counts.
TEST_F(TaskManagerTest, TestRecordsResourceUsageOfARetryAfterASystemFailure) {
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(addr_, spec, "", /*max_retries=*/1);
  manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(num_retries_, 1);

  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(spec.ReturnId(0).Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  reply.mutable_resource_usage()->set_avg_cpu_cores(1.5);
  manager_.CompletePendingTask(
      spec.TaskId(), reply, addr_, /*is_application_error=*/false);
  manager_.RecordMetrics();

  const auto values = fake_task_avg_cpu_cores_->GetTagToValue();
  ASSERT_EQ(values.size(), 1);
  EXPECT_EQ(values.at({{"Name", spec.GetName()}}), 1.5);
}

TEST_F(TaskManagerTest, TestRecordMetrics) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(caller_address, spec, "");
  manager_.RecordMetrics();
  auto tag_to_value = fake_task_by_state_counter_.GetTagToValue();
  ASSERT_EQ(tag_to_value.size(), 1);  // one task state data point
  ASSERT_EQ(tag_to_value.begin()->first.at("State"),
            rpc::TaskStatus_Name(rpc::TaskStatus::PENDING_ARGS_AVAIL));
  ASSERT_EQ(tag_to_value.begin()->second, 1);  // one task in the PENDING_ARGS_AVAIL state
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
}

// A pending task must stay visible in the owner-side gauge on every
// RecordMetrics() tick, not only on state transitions, so it does not vanish
// between scrapes when the metrics backend clears gauge observations after each
// export (#56405).
TEST_F(TaskManagerTest, TestRecordMetricsReEmitsAcrossTicksWithoutTransitions) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(caller_address, spec, "");

  // First tick emits PENDING_ARGS_AVAIL=1 for the new task.
  manager_.RecordMetrics();
  auto first_tick = fake_task_by_state_counter_.GetTagToValue();
  ASSERT_EQ(first_tick.size(), 1);
  ASSERT_EQ(first_tick.begin()->first.at("State"),
            rpc::TaskStatus_Name(rpc::TaskStatus::PENDING_ARGS_AVAIL));
  ASSERT_EQ(first_tick.begin()->second, 1);

  // Clear observations to detect re-emission.
  fake_task_by_state_counter_.Clear();
  ASSERT_TRUE(fake_task_by_state_counter_.GetTagToValue().empty());

  // With no transitions since the last tick, the pending task must still be
  // re-asserted rather than dropping out of the gauge.
  manager_.RecordMetrics();
  auto second_tick = fake_task_by_state_counter_.GetTagToValue();
  ASSERT_EQ(second_tick.size(), 1) << "pending task must persist without a transition";
  ASSERT_EQ(second_tick, first_tick);

  // Failing the task drops it out of PENDING_ARGS_AVAIL. On the next tick the gauge
  // must be retracted to 0 (the on-change callback fires for the now-zero key),
  // rather than remaining at its last value of 1.
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
  manager_.RecordMetrics();
  auto retracted = fake_task_by_state_counter_.GetTagToValue();
  double pending_args_avail = -1;
  for (const auto &[tags, value] : retracted) {
    if (tags.at("State") == rpc::TaskStatus_Name(rpc::TaskStatus::PENDING_ARGS_AVAIL)) {
      pending_args_avail = value;
    }
  }
  ASSERT_EQ(pending_args_avail, 0) << "gauge must be retracted to 0 after the task fails";
}

TEST_F(TaskManagerTest, TestConsumeOnceReturnsAreMovable) {
  auto spec = CreateActorTaskHelper(/*num_returns=*/2);
  manager_.AddPendingTask(
      rpc::Address(), spec, "", /*max_retries=*/0, /*consume_once=*/true);
  ASSERT_EQ(reference_counter_->GetMoveState(spec.ReturnId(0)), MoveState::MOVABLE);
  ASSERT_EQ(reference_counter_->GetMoveState(spec.ReturnId(1)), MoveState::MOVABLE);
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
}

TEST_F(TaskManagerTest, TestReturnsAreNotMovableByDefault) {
  auto spec = CreateActorTaskHelper(/*num_returns=*/1);
  manager_.AddPendingTask(rpc::Address(), spec, "");
  ASSERT_EQ(reference_counter_->GetMoveState(spec.ReturnId(0)), MoveState::NOT_MOVABLE);
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
}

TEST_F(TaskManagerTest, TestConsumeOnceStreamingGeneratorYieldsAreMovable) {
  auto spec = CreateActorStreamingGeneratorTaskHelper(
      /*generator_backpressure_num_objects=*/-1,
      /*actor_generator_backpressure_num_objects=*/1);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(
      caller_address, spec, "", /*max_retries=*/0, /*consume_once=*/true);
  ASSERT_EQ(reference_counter_->GetMoveState(generator_id), MoveState::NOT_MOVABLE);

  // The item report creates the yielded object.
  auto reported_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto req = GetIntermediateTaskReturn(/*idx*/ 0,
                                       /*finished*/ false,
                                       generator_id,
                                       reported_id,
                                       GenerateRandomBuffer(),
                                       /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_EQ(reference_counter_->GetMoveState(reported_id), MoveState::MOVABLE);

  // A peek creates the next yielded object before its report.
  ObjectID read_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read_id).ok());
  ASSERT_EQ(read_id, reported_id);
  auto [peeked_id, ready] = manager_.PeekObjectRefStream(generator_id);
  ASSERT_EQ(peeked_id, ObjectID::FromIndex(spec.TaskId(), 3));
  ASSERT_FALSE(ready);
  ASSERT_EQ(reference_counter_->GetMoveState(peeked_id), MoveState::MOVABLE);

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestRetryOfMovedStreamingGeneratorYieldFreesExtraCopy) {
  auto spec = CreateActorStreamingGeneratorTaskHelper(
      /*generator_backpressure_num_objects=*/-1,
      /*actor_generator_backpressure_num_objects=*/1);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(
      caller_address, spec, "", /*max_retries=*/1, /*consume_once=*/true);
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  auto reported_id = ObjectID::FromIndex(spec.TaskId(), 2);
  // Returns whether the report wrote a new object to the stream.
  auto report_from = [&](const NodeID &node_id) {
    auto req = GetIntermediateTaskReturn(/*idx*/ 0,
                                         /*finished*/ false,
                                         generator_id,
                                         reported_id,
                                         GenerateRandomBuffer(),
                                         /*set_in_plasma*/ true,
                                         node_id);
    return manager_.HandleReportGeneratorItemReturns(
        req,
        /*execution_signal_callback*/ [](Status status) { ASSERT_TRUE(status.ok()); });
  };
  auto pinned_at = [&]() {
    bool owned_by_us = false;
    NodeID node_id;
    bool spilled = false;
    RAY_CHECK(reference_counter_->IsPlasmaObjectPinnedOrSpilled(
        reported_id, &owned_by_us, &node_id, &spilled));
    return node_id;
  };

  ASSERT_TRUE(report_from(producer));
  ObjectID read_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read_id).ok());
  ASSERT_EQ(read_id, reported_id);
  ASSERT_TRUE(reference_counter_->TryCommitMoves({reported_id}).ok());
  ASSERT_EQ(reference_counter_->UpdateObjectPrimaryMoved(reported_id, consumer),
            producer);

  // A retry yields the moved object again on the producer's node. The consumer's
  // copy stays the primary, and the retry's copy is freed.
  ASSERT_FALSE(report_from(producer));
  ASSERT_EQ(pinned_at(), consumer);
  ASSERT_EQ(freed_objects_.size(), 1);
  ASSERT_EQ(freed_objects_[0].first, reported_id);
  ASSERT_EQ(freed_objects_[0].second, absl::flat_hash_set<NodeID>{producer});

  // A retry on the consumer's node reports the primary itself.
  ASSERT_FALSE(report_from(consumer));
  ASSERT_EQ(pinned_at(), consumer);
  ASSERT_EQ(freed_objects_.size(), 1);

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestStreamingGeneratorYieldsAreNotMovableByDefault) {
  auto spec = CreateActorStreamingGeneratorTaskHelper(
      /*generator_backpressure_num_objects=*/-1,
      /*actor_generator_backpressure_num_objects=*/1);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "");

  auto reported_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto req = GetIntermediateTaskReturn(/*idx*/ 0,
                                       /*finished*/ false,
                                       generator_id,
                                       reported_id,
                                       GenerateRandomBuffer(),
                                       /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_EQ(reference_counter_->GetMoveState(generator_id), MoveState::NOT_MOVABLE);
  ASSERT_EQ(reference_counter_->GetMoveState(reported_id), MoveState::NOT_MOVABLE);

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestTaskSuccess) {
  rpc::Address caller_address;
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  manager_.AddPendingTask(caller_address, spec, "");
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  auto return_id = spec.ReturnId(0);
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  ASSERT_TRUE(reference_counter_->IsObjectPendingCreation(return_id));

  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  // Only the return object reference should remain.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 1);
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  std::vector<std::shared_ptr<RayObject>> results;
  RAY_CHECK_OK(store_->Get({return_id}, 1, -1, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  ASSERT_FALSE(results[0]->IsException());
  ASSERT_EQ(std::memcmp(results[0]->GetData()->Data(),
                        return_object->data().data(),
                        return_object->data().size()),
            0);
  ASSERT_EQ(num_retries_, 0);

  std::vector<ObjectID> removed;
  reference_counter_->RemoveLocalReference(return_id, &removed);
  ASSERT_EQ(removed[0], return_id);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerTest, TestTaskFailure) {
  rpc::Address caller_address;
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  manager_.AddPendingTask(caller_address, spec, "");
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  auto return_id = spec.ReturnId(0);
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  ASSERT_TRUE(reference_counter_->IsObjectPendingCreation(return_id));

  auto error = rpc::ErrorType::WORKER_DIED;
  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  // Only the return object reference should remain.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 1);
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  std::vector<std::shared_ptr<RayObject>> results;
  RAY_CHECK_OK(store_->Get({return_id}, 1, -1, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, error);
  ASSERT_EQ(num_retries_, 0);

  std::vector<ObjectID> removed;
  reference_counter_->RemoveLocalReference(return_id, &removed);
  ASSERT_EQ(removed[0], return_id);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerTest, TestPlasmaConcurrentFailure) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  manager_.AddPendingTask(caller_address, spec, "");
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  auto return_id = spec.ReturnId(0);
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));

  ASSERT_TRUE(reference_counter_->FlushObjectsToRecover().empty());
  node_died_ = true;

  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  return_object->set_in_plasma(true);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);

  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));

  std::vector<std::shared_ptr<RayObject>> results;
  // Caller of FlushObjectsToRecover is responsible for deleting the object
  // from the in-memory store and recovering the object.
  ASSERT_TRUE(store_->Get({return_id}, 1, 0, ctx, &results).ok());
  auto objects_to_recover = reference_counter_->FlushObjectsToRecover();
  ASSERT_EQ(objects_to_recover.size(), 1);
  ASSERT_EQ(objects_to_recover[0], return_id);
}

TEST_F(TaskManagerTest, TestFailPendingTask) {
  rpc::Address caller_address;
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  auto return_id = spec.ReturnId(0);
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  ASSERT_TRUE(reference_counter_->IsObjectPendingCreation(return_id));

  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::LOCAL_RAYLET_DIED);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  // Only the return object reference should remain.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 1);
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  std::vector<std::shared_ptr<RayObject>> results;
  RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, rpc::ErrorType::LOCAL_RAYLET_DIED);

  std::vector<ObjectID> removed;
  reference_counter_->RemoveLocalReference(return_id, &removed);
  ASSERT_EQ(removed[0], return_id);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerTest, TestFailPendingTaskAfterCancellation) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(caller_address, spec, "");
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  manager_.MarkTaskCanceled(spec.TaskId());
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::LOCAL_RAYLET_DIED);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));

  // Check that the error type is set to TASK_CANCELLED
  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({spec.ReturnId(0)}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, rpc::ErrorType::TASK_CANCELLED);
}

TEST_F(TaskManagerTest, TestTaskReconstruction) {
  rpc::Address caller_address;
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  auto return_id = spec.ReturnId(0);
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  ASSERT_TRUE(reference_counter_->IsObjectPendingCreation(return_id));

  auto error = rpc::ErrorType::WORKER_DIED;
  for (int i = 0; i < num_retries; i++) {
    RAY_LOG(INFO) << "Retry " << i;
    manager_.FailOrRetryPendingTask(spec.TaskId(), error);
    ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
    ASSERT_TRUE(reference_counter_->IsObjectPendingCreation(return_id));
    ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
    std::vector<std::shared_ptr<RayObject>> results;
    ASSERT_FALSE(store_->Get({return_id}, 1, 0, ctx, &results).ok());
    ASSERT_EQ(num_retries_, i + 1);
    ASSERT_EQ(last_delay_ms_, RayConfig::instance().task_retry_delay_ms());
  }

  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  // Only the return object reference should remain.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 1);
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  std::vector<std::shared_ptr<RayObject>> results;
  RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, error);

  std::vector<ObjectID> removed;
  reference_counter_->RemoveLocalReference(return_id, &removed);
  ASSERT_EQ(removed[0], return_id);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerTest, TestTaskKill) {
  rpc::Address caller_address;
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 1);
  auto return_id = spec.ReturnId(0);
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));

  manager_.MarkTaskCanceled(spec.TaskId());
  auto error = rpc::ErrorType::TASK_CANCELLED;
  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  std::vector<std::shared_ptr<RayObject>> results;
  RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, error);
}

TEST_F(TaskManagerTest, TestResubmitCanceledTask) {
  // Set up a pending task.
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));

  // Complete the task, but still pin it in the submissible tasks map.
  auto return_id = spec.ReturnId(0);
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  return_object->set_in_plasma(true);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  ASSERT_TRUE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));

  // Check that resubmitting a canceled task does not crash and returns
  // OBJECT_UNRECONSTRUCTABLE_TASK_CANCELLED.
  manager_.MarkTaskCanceled(spec.TaskId());
  std::vector<ObjectID> task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &task_deps),
            rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_TASK_CANCELLED);

  // Final cleanup.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
}

TEST_F(TaskManagerTest, TestTaskOomKillNoOomRetryFailsImmediately) {
  RayConfig::instance().initialize(R"({"task_oom_retries": 0})");

  {
    int num_retries = 10;

    rpc::Address caller_address;
    auto spec = CreateTaskHelper(1, {});
    manager_.AddPendingTask(caller_address, spec, "", num_retries);
    auto return_id = spec.ReturnId(0);

    auto error = rpc::ErrorType::OUT_OF_MEMORY;
    manager_.FailOrRetryPendingTask(spec.TaskId(), error);

    std::vector<std::shared_ptr<RayObject>> results;
    WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
    RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
    ASSERT_EQ(results.size(), 1);
    rpc::ErrorType stored_error;
    ASSERT_TRUE(results[0]->IsException(&stored_error));
    ASSERT_EQ(stored_error, error);
  }

  {
    int num_retries = -1;

    rpc::Address caller_address;
    auto spec = CreateTaskHelper(1, {});
    manager_.AddPendingTask(caller_address, spec, "", num_retries);
    auto return_id = spec.ReturnId(0);

    auto error = rpc::ErrorType::OUT_OF_MEMORY;
    manager_.FailOrRetryPendingTask(spec.TaskId(), error);

    std::vector<std::shared_ptr<RayObject>> results;
    WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
    RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
    ASSERT_EQ(results.size(), 1);
    rpc::ErrorType stored_error;
    ASSERT_TRUE(results[0]->IsException(&stored_error));
    ASSERT_EQ(stored_error, error);
  }
}

TEST_F(TaskManagerTest, TestTaskOomAndNonOomKillReturnsLastError) {
  RayConfig::instance().initialize(R"({"task_oom_retries": 1})");
  int num_retries = 1;

  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  auto return_id = spec.ReturnId(0);

  ASSERT_EQ(num_retries_, 0);
  ray::rpc::ErrorType error;

  error = rpc::ErrorType::OUT_OF_MEMORY;
  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_EQ(num_retries_, 1);
  ASSERT_EQ(last_delay_ms_, RayConfig::instance().task_oom_retry_delay_base_ms());

  error = rpc::ErrorType::WORKER_DIED;
  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_EQ(num_retries_, 2);
  ASSERT_EQ(last_delay_ms_, RayConfig::instance().task_retry_delay_ms());

  error = rpc::ErrorType::WORKER_DIED;
  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_EQ(num_retries_, 2);
  // Only the two attempts that were retried are counted, by failure reason.
  ASSERT_EQ(RecordedRetrySubmissions(spec, "OUT_OF_MEMORY"), 1);
  ASSERT_EQ(RecordedRetrySubmissions(spec, "WORKER_DIED"), 1);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, rpc::ErrorType::WORKER_DIED);
}

TEST(GetTaskRetryDelayMsTest, TestRetryDelayByErrorType) {
  RayConfig::instance().initialize(
      R"({"task_retry_delay_ms": 0,
          "task_oom_retry_delay_base_ms": 1000,
          "task_actor_unavailable_retry_delay_base_ms": 100,
          "task_actor_unavailable_retry_max_delay_ms": 5000})");

  // ACTOR_UNAVAILABLE: exponential backoff with base 100ms, cap 5000ms.
  ASSERT_EQ(GetTaskRetryDelayMs(0, rpc::ErrorType::ACTOR_UNAVAILABLE), 100);
  ASSERT_EQ(GetTaskRetryDelayMs(1, rpc::ErrorType::ACTOR_UNAVAILABLE), 200);
  ASSERT_EQ(GetTaskRetryDelayMs(2, rpc::ErrorType::ACTOR_UNAVAILABLE), 400);
  ASSERT_EQ(GetTaskRetryDelayMs(3, rpc::ErrorType::ACTOR_UNAVAILABLE), 800);
  ASSERT_EQ(GetTaskRetryDelayMs(4, rpc::ErrorType::ACTOR_UNAVAILABLE), 1600);
  ASSERT_EQ(GetTaskRetryDelayMs(5, rpc::ErrorType::ACTOR_UNAVAILABLE), 3200);
  ASSERT_EQ(GetTaskRetryDelayMs(6, rpc::ErrorType::ACTOR_UNAVAILABLE), 5000);
  ASSERT_EQ(GetTaskRetryDelayMs(7, rpc::ErrorType::ACTOR_UNAVAILABLE), 5000);
  ASSERT_EQ(GetTaskRetryDelayMs(100, rpc::ErrorType::ACTOR_UNAVAILABLE), 5000);

  // OOM: exponential backoff with base 1000ms, default cap (60s).
  ASSERT_EQ(GetTaskRetryDelayMs(0, rpc::ErrorType::OUT_OF_MEMORY), 1000);
  ASSERT_EQ(GetTaskRetryDelayMs(1, rpc::ErrorType::OUT_OF_MEMORY), 2000);
  ASSERT_EQ(GetTaskRetryDelayMs(2, rpc::ErrorType::OUT_OF_MEMORY), 4000);

  // Other errors: flat delay.
  ASSERT_EQ(GetTaskRetryDelayMs(0, rpc::ErrorType::WORKER_DIED), 0);
  ASSERT_EQ(GetTaskRetryDelayMs(5, rpc::ErrorType::WORKER_DIED), 0);
  ASSERT_EQ(GetTaskRetryDelayMs(0, rpc::ErrorType::NODE_DIED), 0);
}

TEST_F(TaskManagerTest, TestActorUnavailableRetryWithBackoff) {
  RayConfig::instance().initialize(
      R"({"task_actor_unavailable_retry_delay_base_ms": 100,
          "task_actor_unavailable_retry_max_delay_ms": 5000})");
  int num_retries = -1;  // Infinite retries.

  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  spec.GetMutableMessage().set_max_retries(num_retries);
  manager_.AddPendingTask(caller_address, spec, "", num_retries);

  ASSERT_EQ(num_retries_, 0);

  // ACTOR_UNAVAILABLE should use exponential backoff with base 100ms.
  rpc::RayErrorInfo error_info;
  error_info.set_error_type(rpc::ErrorType::ACTOR_UNAVAILABLE);
  error_info.set_error_message("The actor is temporarily unavailable");
  manager_.FailOrRetryPendingTask(spec.TaskId(),
                                  error_info.error_type(),
                                  /*status=*/nullptr,
                                  &error_info,
                                  /*mark_task_object_failed=*/false,
                                  /*fail_immediately=*/false);
  ASSERT_EQ(num_retries_, 1);
  ASSERT_EQ(last_delay_ms_,
            RayConfig::instance().task_actor_unavailable_retry_delay_base_ms());

  // A WORKER_DIED error on the same task should use the default (non-backoff) delay.
  rpc::RayErrorInfo worker_died_error;
  worker_died_error.set_error_type(rpc::ErrorType::WORKER_DIED);
  worker_died_error.set_error_message("Worker died");
  manager_.FailOrRetryPendingTask(spec.TaskId(),
                                  worker_died_error.error_type(),
                                  /*status=*/nullptr,
                                  &worker_died_error,
                                  /*mark_task_object_failed=*/false,
                                  /*fail_immediately=*/false);
  ASSERT_EQ(num_retries_, 2);
  ASSERT_EQ(last_delay_ms_, RayConfig::instance().task_retry_delay_ms());

  // Cleanup.
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
}

TEST_F(TaskManagerTest, TestTaskOomInfiniteRetry) {
  RayConfig::instance().initialize(R"({"task_oom_retries": -1})");

  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  int num_retries = 1;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);

  for (int i = 0; i < 10000; i++) {
    ASSERT_EQ(num_retries_, i);
    manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::OUT_OF_MEMORY);
  }

  manager_.MarkTaskCanceled(spec.TaskId());
  manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::TASK_CANCELLED);
}

TEST_F(TaskManagerTest, TestTaskOomKillWithFiniteOomRetryDecrementsCounter) {
  const int kOomRetries = 3;
  RayConfig::instance().initialize(
      absl::StrFormat(R"({"task_oom_retries": %d})", kOomRetries));

  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/10);
  auto return_id = spec.ReturnId(0);

  for (int i = 0; i < kOomRetries; i++) {
    ASSERT_EQ(num_retries_, i);
    manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::OUT_OF_MEMORY);
    ASSERT_EQ(num_retries_, i + 1);
    ASSERT_EQ(last_delay_ms_, RayConfig::instance().task_oom_retry_delay_base_ms());
  }

  ASSERT_EQ(num_retries_, kOomRetries);
  manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::OUT_OF_MEMORY);
  ASSERT_EQ(num_retries_, kOomRetries);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, rpc::ErrorType::OUT_OF_MEMORY);
}

TEST_F(TaskManagerTest, TestTaskNotRetriableOomFailsImmediatelyEvenWithOomRetryCounter) {
  RayConfig::instance().initialize(R"({"task_oom_retries": 1})");
  int num_retries = 0;

  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  auto return_id = spec.ReturnId(0);

  ASSERT_EQ(num_retries_, 0);
  ray::rpc::ErrorType error;

  error = rpc::ErrorType::OUT_OF_MEMORY;
  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_EQ(num_retries_, 0);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  rpc::ErrorType stored_error;
  ASSERT_TRUE(results[0]->IsException(&stored_error));
  ASSERT_EQ(stored_error, rpc::ErrorType::OUT_OF_MEMORY);
}

TEST_F(TaskManagerTest, TestFailsImmediatelyOverridesRetry) {
  RayConfig::instance().initialize(R"({"task_oom_retries": 1})");

  {
    ray::rpc::ErrorType error = rpc::ErrorType::OUT_OF_MEMORY;

    rpc::Address caller_address;
    auto spec = CreateTaskHelper(1, {});
    manager_.AddPendingTask(caller_address, spec, "", /*max retries*/ 10);
    auto return_id = spec.ReturnId(0);

    manager_.FailOrRetryPendingTask(spec.TaskId(),
                                    error,
                                    /*status*/ nullptr,
                                    /*error info*/ nullptr,
                                    /*mark object failed*/ true,
                                    /*fail immediately*/ true);

    std::vector<std::shared_ptr<RayObject>> results;
    WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
    RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
    ASSERT_EQ(results.size(), 1);
    rpc::ErrorType stored_error;
    ASSERT_TRUE(results[0]->IsException(&stored_error));
    ASSERT_EQ(stored_error, error);
  }

  {
    ray::rpc::ErrorType error = rpc::ErrorType::WORKER_DIED;

    rpc::Address caller_address;
    auto spec = CreateTaskHelper(1, {});
    manager_.AddPendingTask(caller_address, spec, "", /*max retries*/ 10);
    auto return_id = spec.ReturnId(0);

    manager_.FailOrRetryPendingTask(spec.TaskId(),
                                    error,
                                    /*status*/ nullptr,
                                    /*error info*/ nullptr,
                                    /*mark object failed*/ true,
                                    /*fail immediately*/ true);

    std::vector<std::shared_ptr<RayObject>> results;
    WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
    RAY_CHECK_OK(store_->Get({return_id}, 1, 0, ctx, &results));
    ASSERT_EQ(results.size(), 1);
    rpc::ErrorType stored_error;
    ASSERT_TRUE(results[0]->IsException(&stored_error));
    ASSERT_EQ(stored_error, error);
  }
}

// Test to make sure that the task spec and dependencies for an object are
// evicted when lineage pinning is disabled in the ReferenceCounter.
TEST_F(TaskManagerTest, TestLineageEvicted) {
  rpc::Address caller_address;
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);

  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  auto return_id = spec.ReturnId(0);
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  return_object->set_in_plasma(true);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  // The task is still pinned because its return ID is still in scope.
  ASSERT_TRUE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  // The dependencies should not be pinned because lineage pinning is
  // disabled.
  ASSERT_FALSE(reference_counter_->HasReference(dep1));
  ASSERT_FALSE(reference_counter_->HasReference(dep2));
  ASSERT_TRUE(reference_counter_->HasReference(return_id));

  // Once the return ID goes out of scope, the task spec and its dependencies
  // are released.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(return_id));
}

TEST_F(TaskManagerTest, TestLocalityDataAdded) {
  auto spec = CreateTaskHelper(1, {});
  auto return_id = spec.ReturnId(0);
  auto node_id = NodeID::FromRandom();
  int object_size = 100;
  store_->GetAsync(
      return_id, [return_id, object_size, node_id, this](std::shared_ptr<RayObject> obj) {
        // By the time the return object is available to get, we should be able
        // to get the locality data too.
        auto locality_data = reference_counter_->GetLocalityData(return_id);
        ASSERT_TRUE(locality_data.has_value());
        ASSERT_EQ(locality_data->object_size, object_size);
        ASSERT_TRUE(locality_data->nodes_containing_object.contains(node_id));
      });

  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  return_object->set_in_plasma(true);
  return_object->set_size(object_size);
  rpc::Address worker_addr;
  worker_addr.set_node_id(node_id.Binary());
  manager_.AddPendingTask(rpc::Address(), spec, "", 0);
  manager_.CompletePendingTask(spec.TaskId(), reply, worker_addr, false);
}

// Test to make sure that the task spec and actor
// for an actor task return object are
// pinned when lineage pinning is enabled in the ReferenceCounter.
TEST_F(TaskManagerLineageTest, TestActorLineagePinned) {
  rpc::Address caller_address;
  ActorID actor_id = ActorID::FromHex("f4ce02420592ca68c1738a0d01000000");
  const ObjectID actor_creation_dummy_object_id =
      ObjectID::FromIndex(TaskID::ForActorCreationTask(actor_id), /*index=*/1);
  int num_retries = 3;
  TaskSpecBuilder builder;
  builder.SetCommonTaskSpec(
      TaskID::ForActorTask(JobID::Nil(), TaskID::Nil(), 0, actor_id),
      "dummy_actor_task",
      Language::PYTHON,
      FunctionDescriptorBuilder::BuildPython("a", "", "", ""),
      JobID::Nil(),
      rpc::JobConfig(),
      TaskID::Nil(),
      0,
      TaskID::Nil(),
      rpc::Address(),
      1,
      false,
      false,
      -1,
      {},
      {},
      "",
      0,
      TaskID::Nil(),
      "");
  builder.SetActorTaskSpec(actor_id,
                           actor_creation_dummy_object_id,
                           num_retries,
                           false,
                           "",
                           0,
                           std::nullopt,
                           /*is_detached_actor=*/false);
  TaskSpecification spec = std::move(builder).ConsumeAndBuild();

  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  auto return_id = spec.ReturnId(0);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  // 2 objects are in scope: actor handle and actor task return object.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 2);

  // The task completes.
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  return_object->set_in_plasma(true);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);

  // The task should still be in the lineage because its return ID is in scope.
  ASSERT_TRUE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_TRUE(reference_counter_->HasReference(spec.ActorCreationDummyObjectId()));
  ASSERT_TRUE(reference_counter_->HasReference(return_id));

  // All lineage should be erased.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(spec.ActorCreationDummyObjectId()));
  ASSERT_FALSE(reference_counter_->HasReference(return_id));
}

// Test to make sure that the task spec and dependencies for an object are
// pinned when lineage pinning is enabled in the ReferenceCounter.
TEST_F(TaskManagerLineageTest, TestLineagePinned) {
  rpc::Address caller_address;
  // Submit a task with 2 arguments.
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  auto return_id = spec.ReturnId(0);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);

  // The task completes.
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  return_object->set_in_plasma(true);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  // The task should still be in the lineage because its return ID is in scope.
  ASSERT_TRUE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_TRUE(reference_counter_->HasReference(dep1));
  ASSERT_TRUE(reference_counter_->HasReference(dep2));
  ASSERT_TRUE(reference_counter_->HasReference(return_id));

  // All lineage should be erased.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(dep1));
  ASSERT_FALSE(reference_counter_->HasReference(dep2));
  ASSERT_FALSE(reference_counter_->HasReference(return_id));
}

// Lineage pinning enabled; budget large enough to avoid implicit eviction.
class TaskManagerLineageEvictionTest : public TaskManagerTest {
 public:
  TaskManagerLineageEvictionTest()
      : TaskManagerTest(/*lineage_pinning_enabled=*/true,
                        /*max_lineage_bytes=*/1024 * 1024) {}
};

// EvictLineage() must report released bytes as non-negative and stop at the
// target. RemoveLineageReference() used to return `new - prev`, so the
// accumulator never advanced and the loop drained the whole queue.
TEST_F(TaskManagerLineageEvictionTest, TestEvictLineageStopsAtTarget) {
  rpc::Address caller_address;
  auto add_and_complete_task = [this, &caller_address]() {
    auto spec = CreateTaskHelper(/*num_returns=*/1, /*dependencies=*/{});
    // Infinite retries, so that completed tasks stay reconstructable (ELIGIBLE).
    manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/-1);
    manager_.MarkDependenciesResolved(spec.TaskId());
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(spec.ReturnId(0).Binary());
    return_object->set_in_plasma(true);
    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
    return spec;
  };

  auto older_spec = add_and_complete_task();
  auto newer_spec = add_and_complete_task();

  const int64_t total_footprint = manager_.TotalLineageFootprintBytes();
  ASSERT_GT(total_footprint, 0);

  const auto older_return_id = older_spec.ReturnId(0);
  const auto newer_return_id = newer_spec.ReturnId(0);
  ASSERT_EQ(reference_counter_->GetLineageReconstructionEligibility(older_return_id),
            LineageReconstructionEligibility::ELIGIBLE);
  ASSERT_EQ(reference_counter_->GetLineageReconstructionEligibility(newer_return_id),
            LineageReconstructionEligibility::ELIGIBLE);

  // Evicting a single byte must release exactly one task's lineage and stop.
  const int64_t released_bytes =
      reference_counter_->EvictLineage(/*min_bytes_to_evict=*/1);

  // Pre-fix this was negative (the raw footprint delta).
  ASSERT_GT(released_bytes, 0);
  ASSERT_EQ(manager_.TotalLineageFootprintBytes(), total_footprint - released_bytes);

  // Only the oldest object was evicted; the queue was not drained.
  ASSERT_EQ(reference_counter_->GetLineageReconstructionEligibility(older_return_id),
            LineageReconstructionEligibility::INELIGIBLE_LINEAGE_EVICTED);
  ASSERT_EQ(reference_counter_->GetLineageReconstructionEligibility(newer_return_id),
            LineageReconstructionEligibility::ELIGIBLE);

  // Release the remaining references so that AssertNoLeaks() passes.
  reference_counter_->RemoveLocalReference(newer_return_id, nullptr);
  reference_counter_->RemoveLocalReference(older_return_id, nullptr);
  ASSERT_EQ(manager_.TotalLineageFootprintBytes(), 0);
}

// Test to make sure that the task spec and dependencies for an object are
// evicted if the object is returned by value, instead of stored in plasma.
TEST_F(TaskManagerLineageTest, TestDirectObjectNoLineage) {
  rpc::Address caller_address;
  // Submit a task with 2 arguments.
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  auto return_id = spec.ReturnId(0);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);

  // The task completes.
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  return_object->set_in_plasma(false);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  // All lineage should be erased because the return object was not stored in
  // plasma.
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(dep1));
  ASSERT_FALSE(reference_counter_->HasReference(dep2));
  ASSERT_TRUE(reference_counter_->HasReference(return_id));
}

// Test to make sure that the task spec and dependencies for an object are
// pinned if the object goes out of scope before the task finishes. This is
// needed in case the pending task fails and needs to be retried.
TEST_F(TaskManagerLineageTest, TestLineagePinnedOutOfOrder) {
  rpc::Address caller_address;
  // Submit a task with 2 arguments.
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  int num_retries = 3;
  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  auto return_id = spec.ReturnId(0);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);

  // The return ID goes out of scope. The lineage should still be pinned
  // because the task has not completed yet.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_TRUE(reference_counter_->HasReference(dep1));
  ASSERT_TRUE(reference_counter_->HasReference(dep2));
  ASSERT_FALSE(reference_counter_->HasReference(return_id));

  // The task completes.
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  return_object->set_in_plasma(true);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  // All lineage should be erased.
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(dep1));
  ASSERT_FALSE(reference_counter_->HasReference(dep2));
  ASSERT_FALSE(reference_counter_->HasReference(return_id));
}

// Test for pinning the lineage of an object, where the lineage is a chain of
// tasks that each depend on the previous. All tasks should be pinned until the
// final object goes out of scope.
TEST_F(TaskManagerLineageTest, TestRecursiveLineagePinned) {
  rpc::Address caller_address;

  ObjectID dep = ObjectID::FromRandom();
  for (int i = 0; i < 3; i++) {
    auto spec = CreateTaskHelper(1, {dep});
    int num_retries = 3;
    manager_.AddPendingTask(caller_address, spec, "", num_retries);
    auto return_id = spec.ReturnId(0);

    // The task completes.
    manager_.MarkDependenciesResolved(spec.TaskId());
    ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
    ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(return_id.Binary());
    auto data = GenerateRandomBuffer();
    return_object->set_data(data->Data(), data->Size());
    return_object->set_in_plasma(true);
    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);

    // All tasks should be pinned in the lineage.
    ASSERT_EQ(manager_.NumSubmissibleTasks(), i + 1);
    // All objects in the lineage of the newest return ID, plus the return ID
    // itself, should be pinned.
    ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), i + 2);

    reference_counter_->RemoveLocalReference(dep, nullptr);
    dep = return_id;
  }

  // The task's return ID goes out of scope before the task finishes.
  reference_counter_->RemoveLocalReference(dep, nullptr);
  ASSERT_EQ(manager_.NumSubmissibleTasks(), 0);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

// Test for evicting the lineage of an object passed by value, where the
// lineage is a chain of tasks that each depend on the previous and each return
// a direct value. All tasks should be evicted as soon as they complete, even
// though the final object is still in scope.
TEST_F(TaskManagerLineageTest, TestRecursiveDirectObjectNoLineage) {
  rpc::Address caller_address;

  ObjectID dep = ObjectID::FromRandom();
  reference_counter_->AddLocalReference(dep, "");
  for (int i = 0; i < 3; i++) {
    auto spec = CreateTaskHelper(1, {dep});
    int num_retries = 3;
    manager_.AddPendingTask(caller_address, spec, "", num_retries);
    auto return_id = spec.ReturnId(0);
    reference_counter_->RemoveLocalReference(dep, nullptr);

    // The task completes.
    manager_.MarkDependenciesResolved(spec.TaskId());
    ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
    ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(return_id.Binary());
    auto data = GenerateRandomBuffer();
    return_object->set_data(data->Data(), data->Size());
    return_object->set_in_plasma(false);
    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);

    // No tasks should be pinned because they returned direct objects.
    ASSERT_EQ(manager_.NumSubmissibleTasks(), 0);
    // Only the newest return ID should be in scope because all objects in the
    // lineage were direct.
    ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 1);

    dep = return_id;
  }

  reference_counter_->RemoveLocalReference(dep, nullptr);
  ASSERT_EQ(manager_.NumSubmissibleTasks(), 0);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

// Test to make sure that the task manager only resubmits tasks whose specs are
// pinned and that are not already pending execution.
TEST_F(TaskManagerLineageTest, TestResubmitTask) {
  rpc::Address caller_address;
  // Submit a task with 2 arguments.
  ObjectID dep1 = ObjectID::FromRandom();
  ObjectID dep2 = ObjectID::FromRandom();
  auto spec = CreateTaskHelper(1, {dep1, dep2});
  auto return_id = spec.ReturnId(0);
  int num_retries = 3;

  // Cannot resubmit a task whose spec we do not have.
  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps),
            rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_MAX_ATTEMPTS_EXCEEDED);
  ASSERT_TRUE(resubmitted_task_deps.empty());
  ASSERT_EQ(num_retries_, 0);
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  // A task that is already pending does not get resubmitted.
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  ASSERT_TRUE(resubmitted_task_deps.empty());
  ASSERT_EQ(num_retries_, 0);
  ASSERT_TRUE(reference_counter_->IsObjectPendingCreation(return_id));

  // The task completes.
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  return_object->set_in_plasma(true);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  // The task finished, its return ID is still in scope, and the return object
  // was stored in plasma. It is okay to resubmit it now.
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  ASSERT_EQ(resubmitted_task_deps, spec.GetDependencyIds());
  ASSERT_EQ(num_retries_, 1);
  ASSERT_EQ(last_delay_ms_, 0);
  ASSERT_EQ(RecordedRetrySubmissions(spec, "LINEAGE_RECONSTRUCTION"), 1);
  resubmitted_task_deps.clear();

  // The return ID goes out of scope.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  // The task is still pending execution.
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  // A task that is already pending does not get resubmitted.
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  ASSERT_TRUE(resubmitted_task_deps.empty());
  ASSERT_EQ(num_retries_, 1);
  // Object is out of scope, so no longer pending creation.
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  // The resubmitted task finishes.
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  // The task cannot be resubmitted because its spec has been released.
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps),
            rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_MAX_ATTEMPTS_EXCEEDED);
  ASSERT_TRUE(resubmitted_task_deps.empty());
  ASSERT_EQ(num_retries_, 1);
  ASSERT_EQ(RecordedRetrySubmissions(spec, "LINEAGE_RECONSTRUCTION"), 1);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

// Lineage reconstruction runs a finished task again to recover its results. The task
// already counted, so the usage of that run must not.
TEST_F(TaskManagerLineageTest, TestRecordsResourceUsageOfTheFirstExecutionOnly) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(spec.ReturnId(0).Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  return_object->set_in_plasma(true);
  reply.mutable_resource_usage()->set_avg_cpu_cores(1.5);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);

  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  reply.mutable_resource_usage()->set_avg_cpu_cores(2.5);
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  manager_.RecordMetrics();

  // The fake keeps the last value recorded.
  const auto values = fake_task_avg_cpu_cores_->GetTagToValue();
  ASSERT_EQ(values.size(), 1);
  EXPECT_EQ(values.at({{"Name", spec.GetName()}}), 1.5);
  // Lets the task manager release the task's lineage.
  reference_counter_->RemoveLocalReference(spec.ReturnId(0), nullptr);
}

TEST_F(TaskManagerLineageTest, TestResubmitTaskWithTensorTransportFails) {
  rpc::Address caller_address;
  ObjectID dep = ObjectID::FromRandom();

  auto assert_resubmit_fails = [&](TaskSpecification spec) {
    ASSERT_TRUE(spec.UsesTensorTransport());
    auto return_id = spec.ReturnId(0);
    manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/3);
    manager_.MarkDependenciesResolved(spec.TaskId());
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(return_id.Binary());
    auto data = GenerateRandomBuffer();
    return_object->set_data(data->Data(), data->Size());
    return_object->set_in_plasma(true);
    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);

    std::vector<ObjectID> resubmitted_task_deps;
    ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps),
              rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_RDT_DEPENDENCY);
    ASSERT_TRUE(resubmitted_task_deps.empty());
    ASSERT_EQ(num_retries_, 0);
    reference_counter_->RemoveLocalReference(return_id, nullptr);
  };

  auto spec_with_rdt_ref_arg = CreateTaskHelper(/*num_returns=*/1, {dep});
  spec_with_rdt_ref_arg.GetMutableMessage()
      .mutable_args(0)
      ->mutable_object_ref()
      ->set_tensor_transport("random transport");
  assert_resubmit_fails(spec_with_rdt_ref_arg);

  auto spec_with_inlined_rdt_arg = CreateTaskHelper(/*num_returns=*/1, {dep});
  spec_with_inlined_rdt_arg.GetMutableMessage().mutable_args(0)->set_tensor_transport(
      "random transport");
  assert_resubmit_fails(spec_with_inlined_rdt_arg);

  auto spec_with_rdt_return = CreateTaskHelper(/*num_returns=*/1, {});
  spec_with_rdt_return.GetMutableMessage().set_tensor_transport("random transport");
  assert_resubmit_fails(spec_with_rdt_return);
}

// A running streaming generator's resubmit is queued, and the submitter later re-runs it
// through MarkGeneratorFailedAndResubmit without calling ResubmitTask again. So a
// generator that takes an RDT arg has to be rejected before its resubmit is queued.
TEST_F(TaskManagerLineageTest, TestResubmitRunningGeneratorWithTensorTransportFails) {
  rpc::Address caller_address;
  // If the RDT check were skipped, queueing would succeed and ResubmitTask would
  // return std::nullopt.
  did_queue_generator_resubmit_ = true;
  auto spec = CreateTaskHelper(/*num_returns=*/1,
                               {ObjectID::FromRandom()},
                               /*dynamic_returns=*/true,
                               /*streaming_generator=*/true,
                               /*generator_backpressure_num_objects=*/2);
  spec.GetMutableMessage().mutable_args(0)->mutable_object_ref()->set_tensor_transport(
      "random transport");
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/2);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  std::vector<ObjectID> task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &task_deps),
            rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_RDT_DEPENDENCY);
  ASSERT_TRUE(task_deps.empty());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  ASSERT_EQ(num_retries_, 0);

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/0);
}

// Test resubmission for a task that was successfully executed once and stored
// its return values in plasma. On re-execution, the task's return values
// should be stored in plasma again, even if the worker returns its values
// directly.
TEST_F(TaskManagerLineageTest, TestResubmittedTaskNondeterministicReturns) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(2, {});
  auto return_id1 = spec.ReturnId(0);
  auto return_id2 = spec.ReturnId(1);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/1);
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

  // The task completes. Both return objects are stored in plasma.
  {
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    rpc::PushTaskReply reply;
    auto return_object1 = reply.add_return_objects();
    return_object1->set_object_id(return_id1.Binary());
    auto data = GenerateRandomBuffer();
    return_object1->set_data(data->Data(), data->Size());
    return_object1->set_in_plasma(true);
    auto return_object2 = reply.add_return_objects();
    return_object2->set_object_id(return_id2.Binary());
    return_object2->set_data(data->Data(), data->Size());
    return_object2->set_in_plasma(true);
    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  }

  // The task finished, its return ID is still in scope, and the return object
  // was stored in plasma. It is okay to resubmit it now.
  ASSERT_TRUE(stored_in_plasma.empty());
  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  ASSERT_EQ(num_retries_, 1);
  ASSERT_EQ(last_delay_ms_, 0);

  // The re-executed task completes again. One of the return objects is now
  // returned directly.
  {
    reference_counter_->AddLocalReference(return_id1, "");
    reference_counter_->AddLocalReference(return_id2, "");
    manager_.MarkDependenciesResolved(spec.TaskId());
    ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
    ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    rpc::PushTaskReply reply;
    auto return_object1 = reply.add_return_objects();
    return_object1->set_object_id(return_id1.Binary());
    auto data = GenerateRandomBuffer();
    return_object1->set_data(data->Data(), data->Size());
    return_object1->set_in_plasma(false);
    auto return_object2 = reply.add_return_objects();
    return_object2->set_object_id(return_id2.Binary());
    return_object2->set_data(data->Data(), data->Size());
    return_object2->set_in_plasma(true);
    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  }
  ASSERT_TRUE(stored_in_plasma.count(return_id1));
  ASSERT_FALSE(stored_in_plasma.count(return_id2));
}

// Test that we update ref counter correctly for tasks with
// num_returns="dynamic".
TEST_F(TaskManagerLineageTest, TestResubmittedTaskFails) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(2, {});
  auto return_id1 = spec.ReturnId(0);
  auto return_id2 = spec.ReturnId(1);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/1);
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

  // The task completes. One return object is stored in plasma.
  {
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    rpc::PushTaskReply reply;
    auto return_object1 = reply.add_return_objects();
    return_object1->set_object_id(return_id1.Binary());
    auto data = GenerateRandomBuffer();
    return_object1->set_data(data->Data(), data->Size());
    return_object1->set_in_plasma(true);
    auto return_object2 = reply.add_return_objects();
    return_object2->set_object_id(return_id2.Binary());
    return_object2->set_data(data->Data(), data->Size());
    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  }

  // The task finished, its return ID is still in scope, and the return object
  // was stored in plasma. It is okay to resubmit it now.
  ASSERT_TRUE(stored_in_plasma.empty());
  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  ASSERT_EQ(num_retries_, 1);
  ASSERT_EQ(last_delay_ms_, 0);

  // The re-executed task fails due to worker crashed.
  {
    reference_counter_->AddLocalReference(return_id1, "");
    reference_counter_->AddLocalReference(return_id2, "");
    manager_.MarkDependenciesResolved(spec.TaskId());
    ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
    ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

    manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
  }
  ASSERT_TRUE(stored_in_plasma.count(return_id1));
  ASSERT_FALSE(stored_in_plasma.count(return_id2));
}

// Test submission and resubmission for a task with dynamic returns.
TEST_F(TaskManagerLineageTest, TestDynamicReturnsTask) {
  auto spec = CreateTaskHelper(1, {}, /*dynamic_returns=*/true);
  auto return_id = spec.ReturnId(0);
  manager_.AddPendingTask(addr_, spec, "", /*num_retries=*/1);
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

  std::vector<ObjectID> dynamic_return_ids;

  // The task completes and returns dynamic returns.
  {
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(return_id.Binary());
    auto data = GenerateRandomBuffer();
    return_object->set_data(data->Data(), data->Size());

    for (int i = 0; i < 3; i++) {
      auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), i + 2);
      dynamic_return_ids.push_back(dynamic_return_id);
      auto dynamic_return_object = reply.add_dynamic_return_objects();
      dynamic_return_object->set_object_id(dynamic_return_id.Binary());
      dynamic_return_object->set_data(data->Data(), data->Size());
      dynamic_return_object->set_in_plasma(true);
    }

    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  }

  // The task finished, its return ID is still in scope, and the return object
  // was stored in plasma. It is okay to resubmit it now.
  ASSERT_TRUE(stored_in_plasma.empty());

  // Generator ref and all 3 internal refs are in scope.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 4);
  for (const auto &dynamic_return_id : dynamic_return_ids) {
    rpc::Address owner_addr;
    ASSERT_TRUE(reference_counter_->GetOwner(dynamic_return_id, &owner_addr));
    ASSERT_EQ(owner_addr.worker_id(), addr_.worker_id());
  }

  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  std::vector<std::shared_ptr<RayObject>> results;
  RAY_CHECK_OK(store_->Get(dynamic_return_ids, 3, -1, ctx, &results));
  ASSERT_EQ(results.size(), 3);
  for (int i = 0; i < 3; i++) {
    ASSERT_TRUE(results[i]->IsInPlasmaError());
  }
  // If we remove the generator ref, all internal refs also go out of scope.
  // This is equivalent to deleting the generator ObjectRef without iterating
  // over its internal ObjectRefs.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

// Test resubmission for a task with num_returns="dynamic" that returns objects
// in plasma. If the task fails, we should store errors for all internal
// ObjectRefs in plasma.
TEST_F(TaskManagerLineageTest, TestResubmittedDynamicReturnsTaskFails) {
  auto spec = CreateTaskHelper(1, {}, /*dynamic_returns=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(addr_, spec, "", /*num_retries=*/1);
  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

  std::vector<ObjectID> dynamic_return_ids;

  // The task completes and returns dynamic returns.
  {
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    rpc::PushTaskReply reply;
    auto return_object = reply.add_return_objects();
    return_object->set_object_id(generator_id.Binary());
    auto data = GenerateRandomBuffer();
    return_object->set_data(data->Data(), data->Size());

    for (int i = 0; i < 3; i++) {
      auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), i + 2);
      dynamic_return_ids.push_back(dynamic_return_id);
      auto dynamic_return_object = reply.add_dynamic_return_objects();
      dynamic_return_object->set_object_id(dynamic_return_id.Binary());
      dynamic_return_object->set_data(data->Data(), data->Size());
      dynamic_return_object->set_in_plasma(true);
    }

    manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  }

  // Resubmit the task.
  ASSERT_TRUE(stored_in_plasma.empty());
  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  ASSERT_EQ(num_retries_, 1);
  ASSERT_EQ(last_delay_ms_, 0);

  // Dereference the generator to a list of its internal ObjectRefs.
  for (const auto &dynamic_return_id : dynamic_return_ids) {
    reference_counter_->AddLocalReference(dynamic_return_id, "");
  }
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  store_->Delete({generator_id});

  // The re-executed task fails.
  {
    manager_.MarkDependenciesResolved(spec.TaskId());
    ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
    ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
    manager_.MarkTaskWaitingForExecution(
        spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
    ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

    manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
  }

  // No error stored for the generator ID, which should have gone out of scope.
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  std::vector<std::shared_ptr<RayObject>> results;
  ASSERT_FALSE(store_->Get({generator_id}, 1, 0, ctx, &results).ok());

  // The internal ObjectRefs have the right error.
  RAY_CHECK_OK(store_->Get(dynamic_return_ids, 3, -1, ctx, &results));
  ASSERT_EQ(results.size(), 3);
  for (int i = 0; i < 3; i++) {
    rpc::ErrorType stored_error;
    ASSERT_TRUE(results[i]->IsException(&stored_error));
    ASSERT_EQ(stored_error, rpc::ErrorType::OBJECT_IN_PLASMA);
  }
  ASSERT_EQ(stored_in_plasma.size(), 3);
}

// High-level tests around plasma put failures and retries using a real memory store
TEST_F(TaskManagerTest, PlasmaPut_ObjectStoreFull_FailsTaskAndWritesError) {
  auto local_ref_counter = std::make_shared<ReferenceCounter>(
      addr_,
      publisher_.get(),
      subscriber_.get(),
      /*is_node_dead=*/[this](const NodeID &) { return node_died_; },
      /*free_object_on_nodes_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      *std::make_shared<ray::observability::FakeGauge>(),
      *std::make_shared<ray::observability::FakeGauge>(),
      lineage_pinning_enabled_);
  auto local_store =
      std::make_shared<CoreWorkerMemoryStore>(io_context_.GetIoService(), clock_);

  ray::observability::FakeRayEventRecorder failing_mgr_recorder;
  TaskManager failing_mgr(
      *local_store,
      *local_ref_counter,
      /*put_in_local_plasma_callback=*/
      [](const RayObject &, const ObjectID &) {
        return Status::ObjectStoreFull("simulated");
      },
      [this](TaskSpecification &spec, uint32_t delay_ms) {
        num_retries_++;
        last_delay_ms_ = delay_ms;
      },
      [this](const TaskSpecification &spec) {
        return this->did_queue_generator_resubmit_;
      },
      [](const JobID &, const std::string &, const std::string &, double) {
        return Status::OK();
      },
      /*max_lineage_bytes*/ 1024 * 1024,
      *task_event_buffer_fake_.get(),
      failing_mgr_recorder,
      [](const ActorID &) -> std::shared_ptr<ray::rpc::CoreWorkerClientInterface> {
        return nullptr;
      },
      fake_gcs_client_,
      fake_task_by_state_counter_,
      fake_total_lineage_bytes_gauge_,
      fake_task_retry_submissions_counter_,
      &task_resource_usage_metrics_,
      /*free_actor_object_callback=*/[](const ObjectID &object_id) {},
      /*set_direct_transport_metadata=*/[](const ObjectID &, const std::string &) {},
      /*free_stale_unconsumed_generator_objects_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      /*clock=*/clock_);

  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  failing_mgr.AddPendingTask(caller_address, spec, "");
  failing_mgr.MarkDependenciesResolved(spec.TaskId());
  failing_mgr.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  auto return_id = spec.ReturnId(0);
  return_object->set_object_id(return_id.Binary());
  return_object->set_in_plasma(true);
  failing_mgr.CompletePendingTask(
      spec.TaskId(), reply, rpc::Address(), /*app_err=*/false);

  ASSERT_FALSE(failing_mgr.IsTaskPending(spec.TaskId()));
  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(local_store->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  ASSERT_TRUE(results[0]->IsException());
}

TEST_F(TaskManagerTest, PlasmaPut_TransientFull_RetriesThenSucceeds) {
  std::shared_ptr<std::atomic<int>> attempts = std::make_shared<std::atomic<int>>(0);
  auto local_ref_counter = std::make_shared<ReferenceCounter>(
      addr_,
      publisher_.get(),
      subscriber_.get(),
      /*is_node_dead=*/[this](const NodeID &) { return node_died_; },
      /*free_object_on_nodes_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      *std::make_shared<ray::observability::FakeGauge>(),
      *std::make_shared<ray::observability::FakeGauge>(),
      lineage_pinning_enabled_);
  auto local_store =
      std::make_shared<CoreWorkerMemoryStore>(io_context_.GetIoService(), clock_);
  ray::observability::FakeRayEventRecorder retry_mgr_recorder;
  TaskManager retry_mgr(
      *local_store,
      *local_ref_counter,
      /*put_in_local_plasma_callback=*/
      [attempts](const RayObject &, const ObjectID &) {
        int n = ++(*attempts);
        if (n < 3) {
          return Status::TransientObjectStoreFull("retry");
        }
        return Status::OK();
      },
      [this](TaskSpecification &spec, uint32_t delay_ms) {
        num_retries_++;
        last_delay_ms_ = delay_ms;
      },
      [this](const TaskSpecification &spec) {
        return this->did_queue_generator_resubmit_;
      },
      [](const JobID &, const std::string &, const std::string &, double) {
        return Status::OK();
      },
      /*max_lineage_bytes*/ 1024 * 1024,
      *task_event_buffer_fake_.get(),
      retry_mgr_recorder,
      [](const ActorID &) -> std::shared_ptr<ray::rpc::CoreWorkerClientInterface> {
        return nullptr;
      },
      fake_gcs_client_,
      fake_task_by_state_counter_,
      fake_total_lineage_bytes_gauge_,
      fake_task_retry_submissions_counter_,
      &task_resource_usage_metrics_,
      /*free_actor_object_callback=*/[](const ObjectID &object_id) {},
      /*set_direct_transport_metadata=*/[](const ObjectID &, const std::string &) {},
      /*free_stale_unconsumed_generator_objects_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      /*clock=*/clock_);

  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  retry_mgr.AddPendingTask(caller_address, spec, "");
  retry_mgr.MarkDependenciesResolved(spec.TaskId());
  retry_mgr.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  auto return_id = spec.ReturnId(0);
  return_object->set_object_id(return_id.Binary());
  return_object->set_in_plasma(true);
  retry_mgr.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), /*app_err=*/false);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(local_store->Get({return_id}, 1, 0, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  ASSERT_TRUE(results[0]->IsInPlasmaError());
}

TEST_F(TaskManagerTest, DynamicReturn_PlasmaPutFailure_FailsTaskImmediately) {
  bool first_fail_done = false;
  auto local_ref_counter = std::make_shared<ReferenceCounter>(
      addr_,
      publisher_.get(),
      subscriber_.get(),
      /*is_node_dead=*/[this](const NodeID &) { return node_died_; },
      /*free_object_on_nodes_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      *std::make_shared<ray::observability::FakeGauge>(),
      *std::make_shared<ray::observability::FakeGauge>(),
      lineage_pinning_enabled_);
  auto local_store =
      std::make_shared<CoreWorkerMemoryStore>(io_context_.GetIoService(), clock_);
  ray::observability::FakeRayEventRecorder dyn_mgr_recorder;
  TaskManager dyn_mgr(
      *local_store,
      *local_ref_counter,
      /*put_in_local_plasma_callback=*/
      [&first_fail_done](const RayObject &, const ObjectID &) {
        if (!first_fail_done) {
          first_fail_done = true;
          return Status::IOError("broken pipe");
        }
        return Status::OK();
      },
      [this](TaskSpecification &spec, uint32_t delay_ms) {
        num_retries_++;
        last_delay_ms_ = delay_ms;
      },
      [this](const TaskSpecification &spec) {
        return this->did_queue_generator_resubmit_;
      },
      [](const JobID &, const std::string &, const std::string &, double) {
        return Status::OK();
      },
      /*max_lineage_bytes*/ 1024 * 1024,
      *task_event_buffer_fake_.get(),
      dyn_mgr_recorder,
      [](const ActorID &) -> std::shared_ptr<ray::rpc::CoreWorkerClientInterface> {
        return nullptr;
      },
      fake_gcs_client_,
      fake_task_by_state_counter_,
      fake_total_lineage_bytes_gauge_,
      fake_task_retry_submissions_counter_,
      &task_resource_usage_metrics_,
      /*free_actor_object_callback=*/[](const ObjectID &object_id) {},
      /*set_direct_transport_metadata=*/[](const ObjectID &, const std::string &) {},
      /*free_stale_unconsumed_generator_objects_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      /*clock=*/clock_);

  auto spec = CreateTaskHelper(1, {}, /*dynamic_returns=*/true);
  dyn_mgr.AddPendingTask(addr_, spec, "", /*num_retries=*/0);
  dyn_mgr.MarkDependenciesResolved(spec.TaskId());
  dyn_mgr.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  rpc::PushTaskReply reply;
  auto generator_id = spec.ReturnId(0);
  auto gen_obj = reply.add_return_objects();
  gen_obj->set_object_id(generator_id.Binary());
  auto data = GenerateRandomBuffer();
  gen_obj->set_data(data->Data(), data->Size());
  for (int i = 0; i < 2; i++) {
    auto dyn_id = ObjectID::FromIndex(spec.TaskId(), i + 2);
    auto dyn_obj = reply.add_dynamic_return_objects();
    dyn_obj->set_object_id(dyn_id.Binary());
    dyn_obj->set_data(data->Data(), data->Size());
    dyn_obj->set_in_plasma(true);
  }

  dyn_mgr.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), /*app_err=*/false);
  ASSERT_FALSE(dyn_mgr.IsTaskPending(spec.TaskId()));
}

TEST_F(TaskManagerTest, TestObjectRefStreamCreateDelete) {
  /**
   * Test create and deletion of stream works.
   * CREATE EXISTS (true) DELETE EXISTS (false)
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);
  ASSERT_TRUE(manager_.ObjectRefStreamExists(generator_id));
  // Deletion does not succeed until task is completed too.
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_TRUE(manager_.ObjectRefStreamExists(generator_id));
  // Test TryDelObjectRefStream is idempotent
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_TRUE(manager_.ObjectRefStreamExists(generator_id));

  // Task completes. Deletion succeeds.
  CompletePendingStreamingTask(spec, caller_address, 0);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_FALSE(manager_.ObjectRefStreamExists(generator_id));
}

TEST_F(TaskManagerTest, TestObjectRefStreamDeletedStreamIgnored) {
  /**
   * Test that when DELETE is called, all subsequent Writes are ignored.
   * CREATE DELETE WRITE READ
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);
  CompletePendingStreamingTask(spec, caller_address, 0);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_FALSE(manager_.ObjectRefStreamExists(generator_id));

  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();

  // WRITE
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
}

TEST_F(TaskManagerTest, TestObjectRefStreamBasic) {
  /**
   * Test the basic cases (write -> read).
   * CREATE WRITE, WRITE, WRITEEoF, READ, READ, KeyERROR DELETE
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto last_idx = 2;
  std::vector<ObjectID> dynamic_return_ids;
  std::vector<std::shared_ptr<Buffer>> datas;
  for (auto i = 0; i < last_idx; i++) {
    auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), i + 2);
    dynamic_return_ids.push_back(dynamic_return_id);
    auto data = GenerateRandomBuffer();
    datas.push_back(data);

    auto req = GetIntermediateTaskReturn(
        /*idx*/ i,
        /*finished*/ false,
        generator_id,
        /*dynamic_return_id*/ dynamic_return_id,
        /*data*/ data,
        /*set_in_plasma*/ false);
    // WRITE * 2
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback*/ [](Status) {}));
  }

  CompletePendingStreamingTask(spec, caller_address, last_idx);

  // Verify PeekObjectRefStream is idempotent and doesn't consume indexes.
  for (auto i = 0; i < 10; i++) {
    auto [obj_id, ready] = manager_.PeekObjectRefStream(generator_id);
    ASSERT_EQ(obj_id, dynamic_return_ids[0]);
  }

  ObjectID obj_id;
  for (auto i = 0; i < last_idx; i++) {
    // READ * 2
    auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(obj_id, dynamic_return_ids[i]);
  }
  // READ (EoF)
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.IsObjectRefEndOfStream());
  // DELETE
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamMarksPeekedRefsAfterEof) {
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  auto post_eof_id = ObjectID::FromIndex(spec.TaskId(), 4);

  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  auto peeked = manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(peeked.size(), 3);
  ASSERT_EQ(peeked[0].first, dynamic_return_id);
  ASSERT_TRUE(peeked[0].second);
  ASSERT_EQ(peeked[1].first, eof_id);
  ASSERT_FALSE(peeked[1].second);
  ASSERT_EQ(peeked[2].first, post_eof_id);
  ASSERT_FALSE(peeked[2].second);

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({eof_id, post_eof_id}, 2, 1, ctx, &results));
  ASSERT_EQ(results.size(), 2);
  for (const auto &result : results) {
    rpc::ErrorType error_type;
    ASSERT_TRUE(result->IsException(&error_type));
    ASSERT_EQ(error_type, rpc::ErrorType::END_OF_STREAMING_GENERATOR);
  }

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkPeekAfterEofReturnsEof) {
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  auto post_eof_id = ObjectID::FromIndex(spec.TaskId(), 4);

  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);

  auto after_eof = manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(after_eof.size(), 3);
  ASSERT_EQ(after_eof[0].first, dynamic_return_id);
  ASSERT_TRUE(after_eof[0].second);
  ASSERT_EQ(after_eof[1].first, eof_id);
  ASSERT_TRUE(after_eof[1].second);
  ASSERT_EQ(after_eof[2].first, post_eof_id);
  ASSERT_TRUE(after_eof[2].second);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({eof_id, post_eof_id}, 2, 1, ctx, &results));
  ASSERT_EQ(results.size(), 2);
  for (const auto &result : results) {
    rpc::ErrorType error_type;
    ASSERT_TRUE(result->IsException(&error_type));
    ASSERT_EQ(error_type, rpc::ErrorType::END_OF_STREAMING_GENERATOR);
  }

  manager_.TryDelObjectRefStream(generator_id);
}

// When a streaming generator ends because of a failure (not a clean return),
// refs peeked past the last produced item must surface the real terminal error
// (e.g. TASK_CANCELLED / ACTOR_DIED) rather than a generic end-of-stream, so an
// eager bulk consumer sees why the ref will never be produced. The following
// tests cover both peek orderings (before vs. after the stream is ended) and
// terminal paths that can race with eager peeking.
namespace {

// Assert every id in `ids` stores an exception whose error type is `expected`.
void ExpectStreamRefsCarryError(CoreWorkerMemoryStore &store,
                                const std::vector<ObjectID> &ids,
                                rpc::ErrorType expected) {
  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(
      store.Get(ids, static_cast<int>(ids.size()), /*timeout_ms=*/1, ctx, &results));
  ASSERT_EQ(results.size(), ids.size());
  for (const auto &result : results) {
    rpc::ErrorType error_type;
    ASSERT_TRUE(result->IsException(&error_type));
    ASSERT_EQ(error_type, expected);
  }
}

}  // namespace

// Peek refs before the stream is ended, then fail the task. The peeked refs
// (the EOF sentinel and everything past it, since nothing was produced) must
// carry the failure error, which is written when MarkEndOfStream later
// materializes the temporarily-owned peeked refs.
TEST_F(TaskManagerTest, TestObjectRefStreamBulkPeekBeforeFailurePropagatesError) {
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);
  ObjectID eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  ObjectID post_eof_id = ObjectID::FromIndex(spec.TaskId(), 4);

  // Peek before anything is produced or EOF is marked. EofIndex() is still -1,
  // so PeekObjectRefStreamN writes nothing yet; it only temporarily owns them.
  auto peeked = manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(peeked.size(), 3);
  ASSERT_EQ(peeked[0].first, value_id);
  ASSERT_EQ(peeked[1].first, eof_id);
  ASSERT_EQ(peeked[2].first, post_eof_id);
  for (const auto &p : peeked) {
    ASSERT_FALSE(p.second);
  }

  // The generator's actor dies before producing anything. FailPendingTask ends
  // the stream with ACTOR_DIED, materializing the peeked refs with that error.
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::ACTOR_DIED);

  ExpectStreamRefsCarryError(
      *store_, {value_id, eof_id, post_eof_id}, rpc::ErrorType::ACTOR_DIED);

  manager_.TryDelObjectRefStream(generator_id);
}

// After PeekN + bulk consume advances next_index_ past EOF, a later single
// peek returns a fresh past-EOF ObjectID that MarkEndOfStream / PeekN never
// saw. PeekObjectRefStream must materialize the terminal error on that ID.
TEST_F(TaskManagerTest,
       TestObjectRefStreamSinglePeekAfterBulkConsumePastEofMaterializesError) {
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::ACTOR_DIED);

  // Peek and consume two EOF-region refs (EOF lands at index 0 when nothing
  // was produced). Cursor advances to 2 while EofIndex() is 0.
  ASSERT_EQ(manager_.PeekObjectRefStreamN(generator_id, 2).size(), 2UL);
  ASSERT_TRUE(manager_.TryReadObjectRefStreamN(generator_id, 2).ok());

  const auto [past_eof_id, ready] = manager_.PeekObjectRefStream(generator_id);
  ASSERT_TRUE(ready);
  ASSERT_EQ(past_eof_id, ObjectID::FromIndex(spec.TaskId(), 4));
  ExpectStreamRefsCarryError(*store_, {past_eof_id}, rpc::ErrorType::ACTOR_DIED);

  manager_.TryDelObjectRefStream(generator_id);
}

// Fail the task first, then peek. PeekObjectRefStreamN itself materializes the
// past-EOF refs (EofIndex() is already set), and must use the recorded terminal
// error rather than a hardcoded end-of-stream.
TEST_F(TaskManagerTest, TestObjectRefStreamBulkPeekAfterFailurePropagatesError) {
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto value_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  auto post_eof_id = ObjectID::FromIndex(spec.TaskId(), 4);

  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::ACTOR_DIED);

  auto peeked = manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(peeked.size(), 3);
  ASSERT_EQ(peeked[0].first, value_id);
  ASSERT_EQ(peeked[1].first, eof_id);
  ASSERT_EQ(peeked[2].first, post_eof_id);

  ExpectStreamRefsCarryError(
      *store_, {value_id, eof_id, post_eof_id}, rpc::ErrorType::ACTOR_DIED);

  manager_.TryDelObjectRefStream(generator_id);
}

// Actor submitter paths can call MarkTaskNoRetry before failing a queued task
// whose actor has died. MarkTaskNoRetry must not record clean EOF first; the
// later FailPendingTask call carries the actual actor-death error.
TEST_F(TaskManagerTest, TestObjectRefStreamNoRetryThenFailurePropagatesError) {
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  const ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);
  const ObjectID eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  const ObjectID post_eof_id = ObjectID::FromIndex(spec.TaskId(), 4);

  std::vector<std::pair<ObjectID, bool>> peeked =
      manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(peeked.size(), 3);

  manager_.MarkTaskNoRetry(spec.TaskId());
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::ACTOR_DIED);

  ExpectStreamRefsCarryError(
      *store_, {value_id, eof_id, post_eof_id}, rpc::ErrorType::ACTOR_DIED);

  manager_.TryDelObjectRefStream(generator_id);
}

// Cancellation must win over a later actor-death notification: both the
// eagerly-peeked refs and the generator completion object report TASK_CANCELLED.
TEST_F(TaskManagerTest, TestObjectRefStreamBulkPeekCancellationPropagatesError) {
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  const ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);
  const ObjectID eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  const ObjectID post_eof_id = ObjectID::FromIndex(spec.TaskId(), 4);

  std::vector<std::pair<ObjectID, bool>> peeked =
      manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(peeked.size(), 3);

  // Simulate cancellation racing with actor death. Cancellation is published
  // under mu_ before the stream is ended, so FailPendingTask uses the same
  // TASK_CANCELLED terminal reason for the generator completion object.
  manager_.MarkTaskCanceled(spec.TaskId());
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::ACTOR_DIED);

  ExpectStreamRefsCarryError(
      *store_, {value_id, eof_id, post_eof_id}, rpc::ErrorType::TASK_CANCELLED);
  ExpectStreamRefsCarryError(*store_, {generator_id}, rpc::ErrorType::TASK_CANCELLED);

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamPeekedEofSentinelNotOverReleasedOnDelete) {
  // A peeked EOF sentinel must be released exactly once at teardown; a double
  // release would free a consumer's still-held peeked ref.
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto eof_id = ObjectID::FromIndex(spec.TaskId(), 3);

  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // Peek past the produced object (before EOF is marked) so the EOF sentinel is
  // temporarily owned by the stream.
  auto peeked = manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(peeked.size(), 3);
  ASSERT_EQ(peeked[1].first, eof_id);

  // Simulate the consumer retaining the peeked sentinel ref. PeekObjectRefStreamN
  // hands back ObjectRefs without skip_adding_local_ref, so each peeked ref adds
  // its own consumer-side local reference on top of the owner-side one.
  reference_counter_->AddLocalReference(eof_id, "");
  ASSERT_TRUE(reference_counter_->HasReference(eof_id));

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);

  // Tearing down the stream releases owner-side refs for unconsumed items. The
  // consumer's reference on the sentinel must survive.
  manager_.TryDelObjectRefStream(generator_id);
  ASSERT_TRUE(reference_counter_->HasReference(eof_id))
      << "EOF sentinel was over-released at stream teardown, freeing a "
         "consumer-held peeked reference.";

  reference_counter_->RemoveLocalReference(eof_id, nullptr);
}

TEST_F(TaskManagerTest, TestObjectRefStreamValueEofCollisionNotOverReleasedOnDelete) {
  // Cancellation can set EOF at an index that already has a produced value.
  // Teardown should release the stream-owned ref once, not once as a value and
  // again as the EOF sentinel.
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  const ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);

  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ value_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // Peek the produced value the way a Python consumer would (ObjectRefGenerator
  // / bulk wait), then retain that ObjectRef. Peek hands back ObjectRefs without
  // skip_adding_local_ref, so AddLocalReference models the consumer-side hold
  // on top of the owner-side ref from the generator report.
  std::vector<std::pair<ObjectID, bool>> peeked =
      manager_.PeekObjectRefStreamN(generator_id, 1);
  ASSERT_EQ(peeked.size(), 1UL);
  ASSERT_EQ(peeked[0].first, value_id);
  reference_counter_->AddLocalReference(value_id, "");
  ASSERT_TRUE(reference_counter_->HasReference(value_id));

  manager_.MarkTaskCanceled(spec.TaskId());
  ASSERT_FALSE(
      manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED));

  manager_.TryDelObjectRefStream(generator_id);
  ASSERT_TRUE(reference_counter_->HasReference(value_id))
      << "Value ref was over-released at stream teardown after EOF collided "
         "with an already-produced value.";

  reference_counter_->RemoveLocalReference(value_id, nullptr);
}

TEST_F(TaskManagerTest, TestObjectRefStreamPeekAfterEofReturnsEof) {
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto eof_id = ObjectID::FromIndex(spec.TaskId(), 3);

  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);

  ObjectID obj_id;
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id);

  auto [peek_after_read, ready_after_read] = manager_.PeekObjectRefStream(generator_id);
  ASSERT_EQ(peek_after_read, eof_id);
  ASSERT_TRUE(ready_after_read);

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamCancellation) {
  /**
   * Test streaming generator task cancelled during execution. The caller
   * should receive an EOF error the next time it tries to read from the stream
   * after the task has been marked cancelled, even if we already received a
   * value for that return index.
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto last_idx = 2;
  std::vector<ObjectID> dynamic_return_ids;
  std::vector<std::shared_ptr<Buffer>> datas;
  for (auto i = 0; i < last_idx; i++) {
    auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), i + 2);
    dynamic_return_ids.push_back(dynamic_return_id);
    auto data = GenerateRandomBuffer();
    datas.push_back(data);

    auto req = GetIntermediateTaskReturn(
        /*idx*/ i,
        /*finished*/ false,
        generator_id,
        /*dynamic_return_id*/ dynamic_return_id,
        /*data*/ data,
        /*set_in_plasma*/ false);
    // WRITE * 2
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback*/ [](Status) {}));
  }

  // Read first object.
  {
    ObjectID obj_id;
    auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(obj_id, dynamic_return_ids[0]);
  }

  manager_.MarkTaskCanceled(spec.TaskId());
  auto error = rpc::ErrorType::WORKER_DIED;
  ASSERT_FALSE(manager_.FailOrRetryPendingTask(spec.TaskId(), error));

  // Next object should return EOS error, even though we have a value stored
  // for the object.
  {
    ObjectID obj_id;
    auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
    ASSERT_TRUE(status.IsObjectRefEndOfStream());
    ASSERT_EQ(obj_id, dynamic_return_ids[1]);
  }

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamCancellationOutOfOrderReports) {
  /**
   * Test streaming generator task cancelled during execution, and the caller
   * receives out-of-order item reports. The caller should receive an EOF error
   * the next time it tries to read from the stream after the task has been
   * marked cancelled, instead of hanging waiting for that index to be
   * reported.
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  std::vector<int64_t> idx_to_report = {0, 3};
  std::vector<ObjectID> dynamic_return_ids;
  std::vector<std::shared_ptr<Buffer>> datas;
  for (auto idx : idx_to_report) {
    auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), idx + 2);
    dynamic_return_ids.push_back(dynamic_return_id);
    auto data = GenerateRandomBuffer();
    datas.push_back(data);

    auto req = GetIntermediateTaskReturn(
        /*idx*/ idx,
        /*finished*/ false,
        generator_id,
        /*dynamic_return_id*/ dynamic_return_id,
        /*data*/ data,
        /*set_in_plasma*/ false);
    // WRITE * 2
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback*/ [](Status) {}));
  }

  // Read first object.
  {
    ObjectID obj_id;
    int64_t idx_expected = 0;
    auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(obj_id, ObjectID::FromIndex(spec.TaskId(), idx_expected + 2));
  }

  manager_.MarkTaskCanceled(spec.TaskId());
  auto error = rpc::ErrorType::WORKER_DIED;
  ASSERT_FALSE(manager_.FailOrRetryPendingTask(spec.TaskId(), error));

  // Next object should return EOS error instead of blocking the caller to wait
  // for the index to be reported.
  {
    ObjectID obj_id;
    int64_t idx_expected = 1;
    auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
    ASSERT_TRUE(status.IsObjectRefEndOfStream());
    ASSERT_EQ(obj_id, ObjectID::FromIndex(spec.TaskId(), idx_expected + 2));
  }

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestPeekObjectReady) {
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  // WRITE
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);

  {
    auto [obj_id, ready] = manager_.PeekObjectRefStream(generator_id);
    ASSERT_FALSE(ready);
  }
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  {
    auto [obj_id, ready] = manager_.PeekObjectRefStream(generator_id);
    ASSERT_TRUE(ready);
  }
  CompletePendingStreamingTask(spec, caller_address, 1);
}

TEST_F(TaskManagerTest, TestObjectRefStreamMixture) {
  /**
   * Test the basic cases, but write and read are mixed up.
   * CREATE WRITE READ WRITE READ WRITEEoF KeyError DELETE
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto last_idx = 2;
  std::vector<ObjectID> dynamic_return_ids;
  std::vector<std::shared_ptr<Buffer>> datas;
  for (auto i = 0; i < last_idx; i++) {
    auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), i + 2);
    dynamic_return_ids.push_back(dynamic_return_id);
    auto data = GenerateRandomBuffer();
    datas.push_back(data);

    auto req = GetIntermediateTaskReturn(
        /*idx*/ i,
        /*finished*/ false,
        generator_id,
        /*dynamic_return_id*/ dynamic_return_id,
        /*data*/ data,
        /*set_in_plasma*/ false);
    // WRITE
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback*/ [](Status) {}));
    // READ
    ObjectID obj_id;
    auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(obj_id, dynamic_return_ids[i]);
  }
  // WRITEEoF
  CompletePendingStreamingTask(spec, caller_address, 2);

  ObjectID obj_id;
  // READ (EoF)
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.IsObjectRefEndOfStream());
  // DELETE
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefEndOfStream) {
  /**
   * Test that after writing EoF, write/read doesn't work.
   * CREATE WRITE WRITEEoF, WRITE(verify no op) DELETE
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  // WRITE
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  CompletePendingStreamingTask(spec, caller_address, 1);
  // READ (works)
  ObjectID obj_id;
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id);

  // WRITE
  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  // READ (doesn't works because EoF is already written)
  status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.IsObjectRefEndOfStream());
}

TEST_F(TaskManagerTest, TestObjectRefStreamIndexDiscarded) {
  /**
   * Test that when the ObjectRefStream is already written
   * the WRITE will be ignored.
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  // WRITE
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  // READ
  ObjectID obj_id;
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id);

  // WRITE to the first index again.
  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  // READ (New write will be ignored).
  status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, ObjectID::Nil());
  CompletePendingStreamingTask(spec, caller_address, 1);
}

// Regression test: a streaming generator whose replay produces fewer objects
// than the first successful attempt must fail the task (not just mark
// individual object refs) with rpc::ErrorType::STREAMING_GENERATOR_REPLAY_INCONSISTENT.
// Without the fix, downstream consumers block on indices that will never be
// produced (silent hang). Failing the task propagates the failure through
// lineage to downstream consumers that may have already processed objects
// from the first successful attempt (streaming generators are consumed
// pipelined, so by replay time those consumers have already run).
TEST_F(TaskManagerTest, TestStreamingGeneratorReplayFewerObjectsFailsLoudly) {
  std::vector<rpc::TaskStatus> recorded_statuses;
  RecordTaskStatuses(&recorded_statuses);

  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  // attempt 0: yield 3 objects in plasma.
  for (int64_t i = 0; i < 3; i++) {
    auto obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    auto data = GenerateRandomBuffer();
    auto req = GetIntermediateTaskReturn(/*idx=*/i,
                                         /*finished=*/false,
                                         generator_id,
                                         /*dynamic_return_id=*/obj_id,
                                         data,
                                         /*set_in_plasma=*/true);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {}));
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/3,
                               /*set_in_plasma=*/true);

  // Simulate lineage reconstruction triggering a replay.
  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  // attempt 1: yield only 2 objects. The third (index 2) is missing - this is
  // the partial replay we are testing.
  for (int64_t i = 0; i < 2; i++) {
    auto obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    auto data = GenerateRandomBuffer();
    auto req = GetIntermediateTaskReturn(/*idx=*/i,
                                         /*finished=*/false,
                                         generator_id,
                                         /*dynamic_return_id=*/obj_id,
                                         data,
                                         /*set_in_plasma=*/true);
    manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {});
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  // The replay must mark the task FAILED. This is the assertion that actually
  // proves the fix ran: a same-object-count replay records FINISHED here
  // instead.
  ASSERT_NE(
      std::find(
          recorded_statuses.begin(), recorded_statuses.end(), rpc::TaskStatus::FAILED),
      recorded_statuses.end());

  // The task must be FAILED. FailPendingTask erases it from
  // submissible_tasks_, so NumPendingTasks drops back to 0.
  ASSERT_EQ(manager_.NumPendingTasks(), 0);

  // Non-determinism is not a transient failure - fail_immediately=true must
  // prevent a retry. num_retries_ reflects only the lineage-reconstruction
  // Resubmit we triggered explicitly above.
  ASSERT_EQ(num_retries_, 1);

  // Object-level error markers are best-effort: MarkTaskReturnObjectsFailed
  // (invoked from FailPendingTask) tries to write STREAMING_GENERATOR_REPLAY_INCONSISTENT
  // to each return ref in the expected range, but MemoryStore::Put is a no-op
  // on existing entries (sentinels from attempt 0) and is skipped entirely
  // when the reference counter no longer tracks the object (e.g. after node
  // death cleared the sentinel). The core guarantee is the task-level FAILED
  // status asserted above, which propagates through lineage to downstream
  // consumers. We do not assert on individual object markers here.
}

// When a replay returns MORE objects than the first successful attempt, the
// extra objects (indices >= expected_count) are silently dropped by
// ObjectRefStream::InsertToStream because the stream EOF is pinned to the
// expected count. The consumer stops at the expected EOF and never sees the
// extras, which means the consumer's logical data stream may be silently
// truncated or have inconsistent block boundaries. The fix fails the task so
// the failure propagates through lineage to downstream consumers.
TEST_F(TaskManagerTest, TestStreamingGeneratorReplayMoreObjectsFailsLoudly) {
  std::vector<rpc::TaskStatus> recorded_statuses;
  RecordTaskStatuses(&recorded_statuses);

  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  // attempt 0: yield 2 objects.
  for (int64_t i = 0; i < 2; i++) {
    auto obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    auto data = GenerateRandomBuffer();
    auto req = GetIntermediateTaskReturn(/*idx=*/i,
                                         /*finished=*/false,
                                         generator_id,
                                         /*dynamic_return_id=*/obj_id,
                                         data,
                                         /*set_in_plasma=*/true);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {}));
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  // attempt 1: yield 3 objects (one more than the first successful attempt).
  // The third object (index 2) is silently dropped by InsertToStream because
  // it exceeds the EOF pinned to 2 by the first execution.
  for (int64_t i = 0; i < 3; i++) {
    auto obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    auto data = GenerateRandomBuffer();
    auto req = GetIntermediateTaskReturn(/*idx=*/i,
                                         /*finished=*/false,
                                         generator_id,
                                         /*dynamic_return_id=*/obj_id,
                                         data,
                                         /*set_in_plasma=*/true);
    manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {});
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/3,
                               /*set_in_plasma=*/true);

  // The task must be FAILED.
  ASSERT_NE(
      std::find(
          recorded_statuses.begin(), recorded_statuses.end(), rpc::TaskStatus::FAILED),
      recorded_statuses.end());
  ASSERT_EQ(manager_.NumPendingTasks(), 0);
  ASSERT_EQ(num_retries_, 1);

  // The core guarantee of the fail-task approach is that the task is FAILED
  // (asserted above), which propagates through lineage to downstream
  // consumers. Object-level error markers are best-effort: indices 0/1
  // already hold OBJECT_IN_PLASMA sentinels from the replay's
  // HandleTaskReturn, and MarkTaskReturnObjectsFailed's Put is a no-op on
  // them (MemoryStore::Put does not overwrite existing entries). In
  // production, consumers that already fetched from plasma will get the
  // (potentially inconsistent) data; the task-level FAILED status is what
  // surfaces the problem to downstream tasks that haven't run yet.
}

TEST_F(TaskManagerTest, TestStreamingGeneratorReplayMismatchWithEmptyReturnsFails) {
  std::vector<rpc::TaskStatus> recorded_statuses;
  RecordTaskStatuses(&recorded_statuses);

  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  ASSERT_TRUE(ReportPlasmaReturn(spec, /*item_index=*/0));
  ASSERT_TRUE(ReportPlasmaReturn(spec, /*item_index=*/1));
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  rpc::PushTaskReply malformed_reply;
  auto return_id_proto = malformed_reply.add_streaming_generator_return_ids();
  return_id_proto->set_object_id(spec.ReturnId(1).Binary());
  return_id_proto->set_is_plasma_object(true);

  manager_.CompletePendingTask(spec.TaskId(),
                               malformed_reply,
                               caller_address,
                               /*is_application_error=*/false);

  ASSERT_NE(
      std::find(
          recorded_statuses.begin(), recorded_statuses.end(), rpc::TaskStatus::FAILED),
      recorded_statuses.end());
  ASSERT_EQ(manager_.NumPendingTasks(), 0);
  ASSERT_EQ(num_retries_, 1);
}

// Regression: app-error replay must not copy return_objects(0) (intentionally
// serialized None for streaming generators) onto stream ObjectRefs. That used
// to recreate lost reconstructable block refs as Python None after plasma
// loss (`TypeError: Not a block type: None` in Ray Data). Retries must be
// reproducible via intermediate reports; CompletePendingTask only stores the
// static return.
TEST_F(TaskManagerTest, TestStreamingGeneratorAppErrorReplayDoesNotFillNone) {
  rpc::Address caller_address;
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  for (int64_t i = 0; i < 2; i++) {
    ObjectID obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    std::shared_ptr<Buffer> data = GenerateRandomBuffer();
    rpc::ReportGeneratorItemReturnsRequest req =
        GetIntermediateTaskReturn(/*idx=*/i,
                                  /*finished=*/false,
                                  generator_id,
                                  /*dynamic_return_id=*/obj_id,
                                  data,
                                  /*set_in_plasma=*/true);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {}));
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  // Same object count as the first attempt so count-mismatch does not fire;
  // only the static return is None (production streaming-generator path).
  stored_in_plasma.clear();
  plasma_put_error_types_.clear();

  // Production replay re-reports the same yields. in_plasma=true matches the
  // first attempt and does not call put_in_local_plasma_callback. A legacy
  // completion with None must not be copied onto the streamed refs.
  for (int64_t i = 0; i < 2; i++) {
    ObjectID obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    std::shared_ptr<Buffer> data = GenerateRandomBuffer();
    rpc::ReportGeneratorItemReturnsRequest req =
        GetIntermediateTaskReturn(/*idx=*/i,
                                  /*finished=*/false,
                                  generator_id,
                                  /*dynamic_return_id=*/obj_id,
                                  data,
                                  /*set_in_plasma=*/true);
    manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {});
  }

  rpc::PushTaskReply app_error_reply;
  rpc::ReturnObject *return_object = app_error_reply.add_return_objects();
  return_object->set_object_id(spec.ReturnId(0).Binary());
  return_object->set_data("\xc0");  // msgpack nil
  for (int64_t i = 0; i < 2; i++) {
    rpc::StreamingGeneratorReturnIdInfo *return_id_proto =
        app_error_reply.add_streaming_generator_return_ids();
    return_id_proto->set_object_id(spec.StreamingGeneratorReturnId(i).Binary());
    return_id_proto->set_is_plasma_object(true);
  }
  app_error_reply.set_task_execution_error("simulated application error");

  manager_.CompletePendingTask(spec.TaskId(),
                               app_error_reply,
                               caller_address,
                               /*is_application_error=*/true);

  // Stream refs must not be rewritten from the static None return. App-error
  // completion does not call MarkTaskReturnObjectsFailed, and the in_plasma
  // re-reports above do not go through put_in_local_plasma_callback.
  for (int64_t i = 0; i < 2; i++) {
    const ObjectID obj_id = spec.StreamingGeneratorReturnId(i);
    ASSERT_FALSE(stored_in_plasma.count(obj_id)) << "stream index " << i;
    ASSERT_FALSE(plasma_put_error_types_.count(obj_id)) << "stream index " << i;
  }
}

// A failed replay's truncated output must retain its serialized application
// error, rather than being classified as a non-deterministic replay.
class StreamingGeneratorFailedReplayTest : public TaskManagerTest,
                                           public ::testing::WithParamInterface<bool> {};

TEST_P(StreamingGeneratorFailedReplayTest, PreservesCause) {
  std::vector<rpc::TaskStatus> recorded_statuses;
  RecordTaskStatuses(&recorded_statuses);

  rpc::Address caller_address;
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/-1);

  for (int64_t i = 0; i < 3; i++) {
    ObjectID obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    std::shared_ptr<Buffer> data = GenerateRandomBuffer();
    rpc::ReportGeneratorItemReturnsRequest req =
        GetIntermediateTaskReturn(/*idx=*/i,
                                  /*finished=*/false,
                                  generator_id,
                                  /*dynamic_return_id=*/obj_id,
                                  data,
                                  /*set_in_plasma=*/true);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {}));
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/3,
                               /*set_in_plasma=*/true);

  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  rpc::PushTaskReply app_error_reply;
  // The generator's static return stays the None completion value; the replay
  // error is reported out of band in its own reply field.
  rpc::ReturnObject *return_object = app_error_reply.add_return_objects();
  return_object->set_object_id(spec.ReturnId(0).Binary());
  return_object->set_data("serialized None");
  rpc::ReturnObject *completion_error =
      app_error_reply.mutable_streaming_generator_completion_error();
  completion_error->set_object_id(spec.ReturnId(0).Binary());
  completion_error->set_data("serialized OutOfDiskError");
  completion_error->set_metadata(
      std::to_string(rpc::ErrorType::TASK_EXECUTION_EXCEPTION));
  stored_in_plasma.clear();
  plasma_put_error_types_.clear();
  plasma_put_error_data_.clear();
  // Fewer stream IDs than the first successful attempt.
  for (int64_t i = 0; i < 2; i++) {
    rpc::StreamingGeneratorReturnIdInfo *return_id_proto =
        app_error_reply.add_streaming_generator_return_ids();
    return_id_proto->set_object_id(spec.StreamingGeneratorReturnId(i).Binary());
    return_id_proto->set_is_plasma_object(true);
  }
  if (GetParam()) {
    app_error_reply.set_task_execution_error("simulated application error");
  }

  manager_.CompletePendingTask(spec.TaskId(),
                               app_error_reply,
                               caller_address,
                               /*is_application_error=*/GetParam());

  ASSERT_NE(
      std::find(
          recorded_statuses.begin(), recorded_statuses.end(), rpc::TaskStatus::FAILED),
      recorded_statuses.end());
  ASSERT_EQ(manager_.NumPendingTasks(), 0);
  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_EQ(num_retries_, 1);
  for (size_t i = 0; i < 2; i++) {
    ASSERT_FALSE(stored_in_plasma.count(spec.StreamingGeneratorReturnId(i)));
  }
  ASSERT_EQ(plasma_put_error_types_.at(spec.StreamingGeneratorReturnId(2)),
            rpc::ErrorType::TASK_EXECUTION_EXCEPTION);
  ASSERT_EQ(plasma_put_error_data_.at(spec.StreamingGeneratorReturnId(2)),
            completion_error->data());
}

INSTANTIATE_TEST_SUITE_P(FailedReplay,
                         StreamingGeneratorFailedReplayTest,
                         ::testing::Bool());

// A failed replay that re-reported every pinned return has nothing to fill, so it
// must keep the task reconstructable. One that reported more returns still ends it.
class StreamingGeneratorFailedReplayCountTest
    : public TaskManagerTest,
      public ::testing::WithParamInterface<int64_t> {};

TEST_P(StreamingGeneratorFailedReplayCountTest, KeepsLineageOnlyWhenCountMatches) {
  const int64_t num_replay_returns = GetParam();
  rpc::Address caller_address;
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  // Two retries: one for the failed replay and one to prove it can replay again.
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/2);

  for (int64_t i = 0; i < 3; i++) {
    ObjectID obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    std::shared_ptr<Buffer> data = GenerateRandomBuffer();
    rpc::ReportGeneratorItemReturnsRequest req =
        GetIntermediateTaskReturn(/*idx=*/i,
                                  /*finished=*/false,
                                  generator_id,
                                  /*dynamic_return_id=*/obj_id,
                                  data,
                                  /*set_in_plasma=*/true);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {}));
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/3,
                               /*set_in_plasma=*/true);

  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  rpc::PushTaskReply reply;
  rpc::ReturnObject *return_object = reply.add_return_objects();
  return_object->set_object_id(generator_id.Binary());
  return_object->set_data("serialized None");
  rpc::ReturnObject *completion_error =
      reply.mutable_streaming_generator_completion_error();
  completion_error->set_object_id(generator_id.Binary());
  completion_error->set_data("serialized ValueError");
  completion_error->set_metadata(
      std::to_string(rpc::ErrorType::TASK_EXECUTION_EXCEPTION));
  for (int64_t i = 0; i < num_replay_returns; i++) {
    rpc::StreamingGeneratorReturnIdInfo *return_id_proto =
        reply.add_streaming_generator_return_ids();
    return_id_proto->set_object_id(spec.StreamingGeneratorReturnId(i).Binary());
    return_id_proto->set_is_plasma_object(true);
  }
  reply.set_task_execution_error("simulated application error");
  stored_in_plasma.clear();
  plasma_put_error_types_.clear();

  manager_.CompletePendingTask(
      spec.TaskId(), reply, caller_address, /*is_application_error=*/true);

  // Every pinned return was reported again, so none is overwritten.
  ASSERT_TRUE(plasma_put_error_types_.empty());
  ASSERT_TRUE(stored_in_plasma.empty());
  ASSERT_EQ(manager_.NumPendingTasks(), 0);
  const bool count_matches = num_replay_returns == 3;
  ASSERT_EQ(manager_.IsTaskSubmissible(spec.TaskId()), count_matches);
  resubmitted_task_deps.clear();
  std::optional<rpc::ErrorType> resubmit_error =
      manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps);
  if (count_matches) {
    ASSERT_EQ(resubmit_error, std::nullopt);
    // Finish the second replay; with no retries left the task is then released.
    CompletePendingStreamingTask(spec,
                                 caller_address,
                                 /*num_streaming_generator_returns=*/3,
                                 /*set_in_plasma=*/true);
    ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  } else {
    ASSERT_EQ(resubmit_error,
              rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_MAX_ATTEMPTS_EXCEEDED);
  }
}

INSTANTIATE_TEST_SUITE_P(FailedReplayCount,
                         StreamingGeneratorFailedReplayCountTest,
                         ::testing::Values(3, 4));

// A re-attempt that the owner has never seen succeed is a plain retry, not a
// lineage replay: its error was already reported as a stream return. The completion
// error must therefore leave the stream alone, otherwise the error shows up a second
// time as an extra stream item and the generator's completion ref raises instead of
// holding None.
TEST_F(TaskManagerTest, TestStreamingGeneratorFirstCompletionIgnoresCompletionError) {
  std::vector<rpc::TaskStatus> recorded_statuses;
  RecordTaskStatuses(&recorded_statuses);

  rpc::Address caller_address;
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  // No successful execution was recorded, so this completion is a first completion
  // even though the worker ran the task on attempt number > 0. The retry budget is
  // irrelevant here: only the first-completion path is under test, and max_retries=0
  // keeps the task from being pinned as reconstructable when it completes.
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/0);

  ObjectID reported_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      GetIntermediateTaskReturn(/*idx=*/0,
                                /*finished=*/false,
                                generator_id,
                                /*dynamic_return_id=*/reported_id,
                                GenerateRandomBuffer(),
                                /*set_in_plasma=*/true),
      /*execution_signal_callback=*/[](Status) {}));
  stored_in_plasma.clear();
  plasma_put_error_types_.clear();
  plasma_put_error_data_.clear();

  rpc::PushTaskReply reply;
  rpc::ReturnObject *return_object = reply.add_return_objects();
  return_object->set_object_id(generator_id.Binary());
  return_object->set_data("serialized None");
  rpc::ReturnObject *completion_error =
      reply.mutable_streaming_generator_completion_error();
  completion_error->set_object_id(generator_id.Binary());
  completion_error->set_data("serialized KeyError");
  completion_error->set_metadata(
      std::to_string(rpc::ErrorType::TASK_EXECUTION_EXCEPTION));
  rpc::StreamingGeneratorReturnIdInfo *return_id_proto =
      reply.add_streaming_generator_return_ids();
  return_id_proto->set_object_id(reported_id.Binary());
  return_id_proto->set_is_plasma_object(true);

  manager_.CompletePendingTask(spec.TaskId(),
                               reply,
                               caller_address,
                               /*is_application_error=*/false);

  // Nothing is failed on the completion error's behalf, and the reported stream
  // return is left as it was.
  ASSERT_TRUE(plasma_put_error_types_.empty());
  ASSERT_TRUE(stored_in_plasma.empty());
  ASSERT_EQ(manager_.NumPendingTasks(), 0);
  ASSERT_NE(
      std::find(
          recorded_statuses.begin(), recorded_statuses.end(), rpc::TaskStatus::FINISHED),
      recorded_statuses.end());
}

// Sanity: a replay that produces the same number of objects as the first
// successful attempt must NOT trip the inconsistency path. Guards against
// false positives.
TEST_F(TaskManagerTest, TestStreamingGeneratorReplaySameObjectsSucceeds) {
  std::vector<rpc::TaskStatus> recorded_statuses;
  RecordTaskStatuses(&recorded_statuses);

  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  for (int64_t i = 0; i < 2; i++) {
    auto obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    auto data = GenerateRandomBuffer();
    auto req = GetIntermediateTaskReturn(/*idx=*/i,
                                         /*finished=*/false,
                                         generator_id,
                                         /*dynamic_return_id=*/obj_id,
                                         data,
                                         /*set_in_plasma=*/true);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {}));
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  for (int64_t i = 0; i < 2; i++) {
    auto obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    auto data = GenerateRandomBuffer();
    auto req = GetIntermediateTaskReturn(/*idx=*/i,
                                         /*finished=*/false,
                                         generator_id,
                                         /*dynamic_return_id=*/obj_id,
                                         data,
                                         /*set_in_plasma=*/true);
    manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback=*/[](Status) {});
  }
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  // No object should hold a STREAMING_GENERATOR_REPLAY_INCONSISTENT marker
  // when the replay object count matches the first successful attempt.
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  for (int64_t i = 0; i < 2; i++) {
    const auto obj_id = ObjectID::FromIndex(spec.TaskId(), /*index=*/2 + i);
    std::vector<std::shared_ptr<RayObject>> results;
    RAY_CHECK_OK(store_->Get({obj_id}, 1, /*timeout_ms=*/0, ctx, &results));
    ASSERT_EQ(results.size(), 1);
    rpc::ErrorType stored_error = rpc::ErrorType::OBJECT_LOST;
    if (results[0]->IsException(&stored_error)) {
      ASSERT_NE(stored_error, rpc::ErrorType::STREAMING_GENERATOR_REPLAY_INCONSISTENT);
    }
  }

  // The task must NOT be failed - it should complete normally (FINISHED and
  // erased from submissible_tasks_ as non-retryable).
  ASSERT_NE(
      std::find(
          recorded_statuses.begin(), recorded_statuses.end(), rpc::TaskStatus::FINISHED),
      recorded_statuses.end());
  ASSERT_EQ(
      std::find(
          recorded_statuses.begin(), recorded_statuses.end(), rpc::TaskStatus::FAILED),
      recorded_statuses.end());
  ASSERT_EQ(manager_.NumPendingTasks(), 0);
  ASSERT_EQ(num_retries_, 1);
}

TEST_F(TaskManagerTest, TestObjectRefStreamReadIgnoredWhenNothingWritten) {
  /**
   * Test read will return Nil if nothing was written.
   * CREATE READ (no op) WRITE READ (working) READ (no op)
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  // READ (no-op)
  ObjectID obj_id;
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, ObjectID::Nil());

  // WRITE
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  // READ (works this time)
  status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id);

  // READ (nothing should return)
  status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, ObjectID::Nil());
  CompletePendingStreamingTask(spec, caller_address, 1);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadAdvancesUnwrittenRefs) {
  // When the last requested ref is ready, the bulk read may advance past an
  // earlier ref that is still unwritten (out-of-order reports).
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto first_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto second_id = ObjectID::FromIndex(spec.TaskId(), 3);

  auto peeked = manager_.PeekObjectRefStreamN(generator_id, 2);
  ASSERT_EQ(peeked.size(), 2UL);
  ASSERT_EQ(peeked[0].first, first_id);
  ASSERT_EQ(peeked[1].first, second_id);
  ASSERT_TRUE(reference_counter_->HasReference(first_id));
  ASSERT_TRUE(reference_counter_->HasReference(second_id));

  // Report only the last requested ref (index 1); index 0 stays unwritten.
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ second_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  auto status = manager_.TryReadObjectRefStreamN(generator_id, 2);
  ASSERT_TRUE(status.ok()) << status;

  // A late report for the already-consumed earlier ref is ignored.
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ first_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  bool signal_called = false;
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/ [&signal_called](Status callback_status) {
        signal_called = true;
        ASSERT_TRUE(callback_status.ok());
      }));
  ASSERT_TRUE(signal_called);

  // A late location update must not re-own the consumed ref.
  reference_counter_->RemoveLocalReference(first_id, nullptr);
  ASSERT_FALSE(reference_counter_->HasReference(first_id));
  manager_.TemporarilyOwnGeneratorReturnRefIfNeeded(first_id, generator_id);
  ASSERT_FALSE(reference_counter_->HasReference(first_id));

  CompletePendingStreamingTask(spec, caller_address, 2);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadRejectsUnreadyLastRef) {
  // Consuming before the last requested ref is ready is rejected without
  // advancing, instead of silently dropping the unwritten objects.
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  auto first_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto second_id = ObjectID::FromIndex(spec.TaskId(), 3);

  // Make only the first ref ready; the last requested ref is not.
  auto peeked = manager_.PeekObjectRefStreamN(generator_id, 2);
  ASSERT_EQ(peeked.size(), 2UL);
  ASSERT_EQ(peeked[0].first, first_id);
  ASSERT_EQ(peeked[1].first, second_id);

  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ first_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  auto status = manager_.TryReadObjectRefStreamN(generator_id, 2);
  ASSERT_TRUE(status.IsInvalidArgument()) << status;

  // The cursor did not advance: the head is still the first ref.
  auto peeked_after = manager_.PeekObjectRefStreamN(generator_id, 1);
  ASSERT_EQ(peeked_after.size(), 1UL);
  ASSERT_EQ(peeked_after[0].first, first_id);
  ASSERT_TRUE(peeked_after[0].second);

  CompletePendingStreamingTask(spec, caller_address, 1);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadAdvancesPastCleanEofRefs) {
  // Bulk wait may return a batch that contains a generated value followed by
  // EOF-region refs. Consuming that batch must advance past the whole returned
  // batch, otherwise the next bulk peek returns the same EOF ref again.
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  const ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);
  const ObjectID eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  const ObjectID post_eof_id = ObjectID::FromIndex(spec.TaskId(), 4);
  const ObjectID after_batch_id = ObjectID::FromIndex(spec.TaskId(), 5);

  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ value_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);

  std::vector<std::pair<ObjectID, bool>> peeked =
      manager_.PeekObjectRefStreamN(generator_id, 3);
  ASSERT_EQ(peeked.size(), 3UL);
  ASSERT_EQ(peeked[0].first, value_id);
  ASSERT_EQ(peeked[1].first, eof_id);
  ASSERT_EQ(peeked[2].first, post_eof_id);

  Status status = manager_.TryReadObjectRefStreamN(generator_id, 3);
  ASSERT_TRUE(status.ok()) << status;

  std::vector<std::pair<ObjectID, bool>> peeked_after_consume =
      manager_.PeekObjectRefStreamN(generator_id, 1);
  ASSERT_EQ(peeked_after_consume.size(), 1UL);
  ASSERT_EQ(peeked_after_consume[0].first, after_batch_id);
  ASSERT_TRUE(peeked_after_consume[0].second);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({after_batch_id}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1UL);
  rpc::ErrorType error_type;
  ASSERT_TRUE(results[0]->IsException(&error_type));
  ASSERT_EQ(error_type, rpc::ErrorType::END_OF_STREAMING_GENERATOR);

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadAdvancesProducedRefAfterCancel) {
  // If cancellation marks EOF at an index whose value was already written, a
  // bulk consumer may already hold that value ref. Consuming it must still
  // advance the cursor so the value ref is not returned again.
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  const ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);
  const ObjectID after_value_id = ObjectID::FromIndex(spec.TaskId(), 3);

  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ value_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  std::vector<std::pair<ObjectID, bool>> peeked =
      manager_.PeekObjectRefStreamN(generator_id, 1);
  ASSERT_EQ(peeked.size(), 1UL);
  ASSERT_EQ(peeked[0].first, value_id);
  ASSERT_TRUE(peeked[0].second);

  manager_.MarkTaskCanceled(spec.TaskId());
  ASSERT_FALSE(
      manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED));

  Status status = manager_.TryReadObjectRefStreamN(generator_id, 1);
  ASSERT_TRUE(status.ok()) << status;

  std::vector<std::pair<ObjectID, bool>> peeked_after_consume =
      manager_.PeekObjectRefStreamN(generator_id, 1);
  ASSERT_EQ(peeked_after_consume.size(), 1UL);
  ASSERT_EQ(peeked_after_consume[0].first, after_value_id);
  ASSERT_TRUE(peeked_after_consume[0].second);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({after_value_id}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1UL);
  rpc::ErrorType error_type;
  ASSERT_TRUE(results[0]->IsException(&error_type));
  ASSERT_EQ(error_type, rpc::ErrorType::TASK_CANCELLED);

  ObjectID obj_id;
  status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.IsObjectRefEndOfStream());
  ASSERT_EQ(obj_id, after_value_id);

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest,
       TestObjectRefStreamEagerPeekPropagatesUnreportedApplicationError) {
  // A task can fail before its generator executor starts, such as when a
  // by-reference dependency already contains an error. No stream item is
  // reported in that case, but an eager peek must receive the serialized task
  // error rather than a clean EOF marker.
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  const ObjectID first_ref_id = ObjectID::FromIndex(spec.TaskId(), 2);
  const ObjectID past_eof_ref_id = ObjectID::FromIndex(spec.TaskId(), 3);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  std::vector<std::pair<ObjectID, bool>> peeked =
      manager_.PeekObjectRefStreamN(generator_id, 2);
  ASSERT_EQ(peeked.size(), 2UL);
  ASSERT_EQ(peeked[0].first, first_ref_id);
  ASSERT_EQ(peeked[1].first, past_eof_ref_id);

  const std::string error_data = "serialized task error";
  const std::string error_metadata =
      std::to_string(static_cast<int>(rpc::ErrorType::TASK_EXECUTION_EXCEPTION));
  rpc::PushTaskReply reply;
  rpc::ReturnObject *task_error = reply.add_return_objects();
  task_error->set_object_id(generator_id.Binary());
  task_error->set_data(error_data);
  task_error->set_metadata(error_metadata);
  task_error->set_size(error_data.size() + error_metadata.size());
  reply.set_task_execution_error("User exception: dependency failed");
  manager_.CompletePendingTask(
      spec.TaskId(), reply, caller_address, /*is_application_error=*/true);

  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({first_ref_id, past_eof_ref_id}, 2, 1, ctx, &results));
  ASSERT_EQ(results.size(), 2UL);
  for (const std::shared_ptr<RayObject> &result : results) {
    ASSERT_NE(result->GetData(), nullptr);
    ASSERT_NE(result->GetMetadata(), nullptr);
    const std::string result_data(
        reinterpret_cast<const char *>(result->GetData()->Data()),
        result->GetData()->Size());
    const std::string result_metadata(
        reinterpret_cast<const char *>(result->GetMetadata()->Data()),
        result->GetMetadata()->Size());
    ASSERT_EQ(result_data, error_data);
    ASSERT_EQ(result_metadata, error_metadata);
  }

  ASSERT_TRUE(manager_.TryReadObjectRefStreamN(generator_id, 2).ok());
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadDoesNotCountEofIndexForBackpressure) {
  // Cancellation can set EOF at an index that already holds a produced value.
  // Bulk consume advances the cursor past that index, but we do not count
  // end_of_stream_index_ as consumed for backpressure. Executor release then
  // relies on cancel/signals, stream deletion, or owner death — not a
  // consumption update from this read.
  TaskSpecification spec = CreateTaskHelper(1,
                                            {},
                                            /*dynamic_returns=*/true,
                                            /*is_streaming_generator=*/true,
                                            /*generator_backpressure_num_objects=*/1);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  const ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);

  int consumption_updates = 0;
  ConsumptionUpdateCallback consumption_update = [&](Status status,
                                                     int64_t /*num_objects_consumed*/) {
    if (status.ok()) {
      consumption_updates++;
    } else {
      EXPECT_TRUE(status.IsNotFound()) << status;
    }
  };

  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req =
      GetIntermediateTaskReturn(/*idx*/ 0,
                                /*finished*/ false,
                                generator_id,
                                /*dynamic_return_id*/ value_id,
                                /*data*/ data,
                                /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}, consumption_update));

  // Peek so the bulk path owns the ref, then cancel: EOF lands on index 0,
  // which already holds the produced value. FailOrRetryPendingTask completes
  // the task lifecycle (the stream and its consumption callback survive until
  // deletion).
  ASSERT_EQ(manager_.PeekObjectRefStreamN(generator_id, 2).size(), 2UL);
  manager_.MarkTaskCanceled(spec.TaskId());
  ASSERT_FALSE(
      manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED));

  // Bulk-consume the produced-at-EOF value plus a synthetic past-EOF ref. The
  // EOF index is not counted, so consumed stays 0 and no update is sent.
  ASSERT_TRUE(manager_.TryReadObjectRefStreamN(generator_id, 2).ok());
  ASSERT_EQ(consumption_updates, 0);

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadIgnoresLateReportPastEof) {
  // Bulk consume can advance next_index_ past end_of_stream_index_ for peeked
  // EOF-region refs. A delayed/duplicate report at or after EOF must be
  // ignored without aborting the owner (InsertToStream used to RAY_CHECK that
  // next_index_ <= end_of_stream_index_).
  TaskSpecification spec = CreateTaskHelper(1,
                                            {},
                                            /*dynamic_returns=*/true,
                                            /*is_streaming_generator=*/true);
  const ObjectID generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  const ObjectID value_id = ObjectID::FromIndex(spec.TaskId(), 2);
  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req =
      GetIntermediateTaskReturn(/*idx*/ 0,
                                /*finished*/ false,
                                generator_id,
                                /*dynamic_return_id*/ value_id,
                                /*data*/ data,
                                /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // Peek past EOF so the bulk path can consume an EOF-region ref, then finish
  // the generator (EOF at index 1).
  ASSERT_EQ(manager_.PeekObjectRefStreamN(generator_id, 2).size(), 2UL);
  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/1);

  // Cursor advances to 2 while EOF is at 1.
  ASSERT_TRUE(manager_.TryReadObjectRefStreamN(generator_id, 2).ok());

  // Late report for the EOF index must be ignored, not crash.
  const ObjectID eof_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(/*idx*/ 1,
                                  /*finished*/ false,
                                  generator_id,
                                  /*dynamic_return_id*/ eof_id,
                                  /*data*/ data,
                                  /*set_in_plasma*/ false);
  bool signal_called = false;
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/ [&signal_called](Status callback_status) {
        signal_called = true;
        ASSERT_TRUE(callback_status.ok());
      }));
  ASSERT_TRUE(signal_called);

  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadCountsOutOfOrderRefsForBackpressure) {
  // The last ref can be reported before earlier refs. Bulk consumption advances
  // the logical stream cursor, so backpressure must advance by the whole batch,
  // not only the number of reports already received.
  TaskSpecification spec = CreateTaskHelper(1,
                                            {},
                                            /*dynamic_returns=*/true,
                                            /*is_streaming_generator=*/true,
                                            /*generator_backpressure_num_objects=*/1);
  const ObjectID generator_id = spec.ReturnId(0);
  const ObjectID first_id = ObjectID::FromIndex(spec.TaskId(), 2);
  const ObjectID second_id = ObjectID::FromIndex(spec.TaskId(), 3);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  int consumption_updates = 0;
  int64_t last_consumed = -1;
  ConsumptionUpdateCallback consumption_update = [&](Status status,
                                                     int64_t num_objects_consumed) {
    if (status.ok()) {
      consumption_updates++;
      last_consumed = num_objects_consumed;
    } else {
      EXPECT_TRUE(status.IsNotFound()) << status;
    }
  };

  std::vector<std::pair<ObjectID, bool>> peeked =
      manager_.PeekObjectRefStreamN(generator_id, 2);
  ASSERT_EQ(peeked.size(), 2UL);
  ASSERT_EQ(peeked[0].first, first_id);
  ASSERT_EQ(peeked[1].first, second_id);

  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ second_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}, consumption_update));

  Status status = manager_.TryReadObjectRefStreamN(generator_id, 2);
  ASSERT_TRUE(status.ok()) << status;
  ASSERT_EQ(consumption_updates, 1);
  ASSERT_EQ(last_consumed, 2);

  // A delayed report must not reduce the already-published consumed total.
  bool execution_signal_called = false;
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ first_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      [&execution_signal_called](Status callback_status) {
        ASSERT_TRUE(callback_status.ok());
        execution_signal_called = true;
      },
      consumption_update));
  ASSERT_TRUE(execution_signal_called);
  ASSERT_EQ(consumption_updates, 2);
  ASSERT_EQ(last_consumed, 2);

  CompletePendingStreamingTask(spec, caller_address, 2);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamEndtoEnd) {
  /**
   * Test e2e
   * (task submitted -> report intermediate task return -> task finished)
   * This also tests if we can read / write stream before / after task finishes.
   */
  // Submit a task.
  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/0);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  // The results are reported before the task is finished.
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // NumObjectIDsInScope == Generator + intermediate result.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 2);
  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({dynamic_return_id}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1);

  // Make sure you can read.
  ObjectID obj_id;
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id);

  // Finish the task.
  CompletePendingStreamingTask(spec, caller_address, 2);

  // Test you can write to the stream after task finishes.
  // TODO(sang): Make sure this doesn't happen by ensuring the ordering
  // from the executor side.
  auto dynamic_return_id2 = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id2,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // NumObjectIDsInScope == Generator + 2 intermediate result.
  results.clear();
  RAY_CHECK_OK(store_->Get({dynamic_return_id2}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1);

  // Make sure you can read.
  status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id2);

  // Nothing more to read.
  status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.IsObjectRefEndOfStream());

  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestObjectRefStreamDelCleanReferences) {
  /**
   * Verify DEL cleans all references/objects and ignore all future WRITE.
   *
   * CREATE WRITE WRITE DEL (make sure no refs are leaked)
   */
  // Submit a task so that generator ID will be available
  // to the reference counter.
  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/0);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  // WRITE
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  // WRITE 2
  auto dynamic_return_id2 = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id2,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // NumObjectIDsInScope == Generator + 2 WRITE
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  // 2 in memory objects.
  ASSERT_EQ(store_->Size(), 2);
  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({dynamic_return_id}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  results.clear();
  RAY_CHECK_OK(store_->Get({dynamic_return_id2}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  results.clear();

  // DELETE. This should clean all references except generator id.
  CompletePendingStreamingTask(spec, caller_address, 2);
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  // All the in memory objects should be cleaned up. The generator ref returns
  // a direct result that would be GCed once it goes out of scope.
  ASSERT_EQ(store_->Size(), 1);
  ASSERT_TRUE(store_->Get({dynamic_return_id}, 1, 1, ctx, &results).IsTimedOut());
  results.clear();
  ASSERT_TRUE(store_->Get({dynamic_return_id2}, 1, 1, ctx, &results).IsTimedOut());
  results.clear();

  // Clean up the generator ID. Now all lineage is safe to remove.
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));

  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);

  // NOTE: We panic if READ is called after DELETE. The
  // API caller should guarantee this doesn't happen.
  // So we don't test it.
  // WRITE 3. Should be ignored.
  auto dynamic_return_id3 = ObjectID::FromIndex(spec.TaskId(), 4);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 2,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id3,
      /*data*/ data,
      /*set_in_plasma*/ false);
  bool signal_called = false;
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [&](Status) { signal_called = true; }));
  ASSERT_TRUE(signal_called);
  // The write should have been no op. No refs and no obj values.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  // All the in memory objects should be cleaned up.
  ASSERT_EQ(store_->Size(), 1);
  ASSERT_TRUE(store_->Get({dynamic_return_id3}, 1, 1, ctx, &results).IsTimedOut());
  results.clear();
}

TEST_F(TaskManagerTest, TestObjectRefStreamDelCleanReferencesLineageInScope) {
  /**
   * Verify DEL cleans all references/objects and ignore all future WRITE.
   * However, stream and task metadata is not deleted until the generator refs'
   * lineage has gone out of scope.
   *
   * CREATE WRITE WRITE DEL (make sure no refs are leaked)
   */
  // Submit a task so that generator ID will be available
  // to the reference counter.
  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/0);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  // WRITE
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  // WRITE 2
  auto dynamic_return_id2 = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id2,
      /*data*/ data,
      /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // NumObjectIDsInScope == Generator + 2 WRITE
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  // 2 in memory objects.
  ASSERT_EQ(store_->Size(), 2);
  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));
  RAY_CHECK_OK(store_->Get({dynamic_return_id}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  results.clear();

  // Consume one ref.
  ObjectID obj_id;
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id);

  // Write one ref that will stay unconsumed.
  RAY_CHECK_OK(store_->Get({dynamic_return_id2}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  results.clear();

  // DELETE. This should clean all references except generator id.
  CompletePendingStreamingTask(spec, caller_address, 2);
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  // All the unconsumed objects should be cleaned up. The generator ref returns
  // a direct result that would be GCed once it goes out of scope.
  ASSERT_EQ(store_->Size(), 2);
  ASSERT_TRUE(store_->Get({dynamic_return_id2}, 1, 1, ctx, &results).IsTimedOut());
  results.clear();

  // Clean up the generator ID.
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  // Clean up the consumed dynamic return.
  reference_counter_->RemoveLocalReference(dynamic_return_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(dynamic_return_id));

  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  // All the unconsumed in memory objects should be cleaned up. Check for 2
  // in-memory objects: one consumed object ref and the generator ref.
  ASSERT_EQ(store_->Size(), 2);
  ASSERT_TRUE(store_->Get({dynamic_return_id2}, 1, 1, ctx, &results).IsTimedOut());
  results.clear();

  // NOTE: We panic if READ is called after DELETE. The
  // API caller should guarantee this doesn't happen.
  // So we don't test it.
  // WRITE 3. Should be ignored.
  auto dynamic_return_id3 = ObjectID::FromIndex(spec.TaskId(), 4);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 2,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id3,
      /*data*/ data,
      /*set_in_plasma*/ false);
  bool signal_called = false;
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [&](Status) { signal_called = true; }));
  ASSERT_TRUE(signal_called);
  // The write should have been no op. No refs and no obj values except the generator id.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  // All the unconsumed in memory objects should be cleaned up. Check for 2
  // in-memory objects: one consumed object ref and the generator ref.
  ASSERT_EQ(store_->Size(), 2);
  ASSERT_TRUE(store_->Get({dynamic_return_id3}, 1, 1, ctx, &results).IsTimedOut());
  results.clear();
}

TEST_F(TaskManagerTest, TestObjectRefStreamDelCleanReferencesLineageBeforeTaskCompletes) {
  /**
   * Verify DEL cleans all references/objects and ignore all future WRITE.
   * However, stream and task metadata is not deleted until the generator refs'
   * lineage has gone out of scope.
   *
   * CREATE WRITE WRITE DEL (make sure no refs are leaked)
   */
  // Submit a task so that generator ID will be available
  // to the reference counter.
  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/0);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  // WRITE
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // NumObjectIDsInScope == Generator + 2 WRITE
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 2);
  // 2 in memory objects.
  ASSERT_EQ(store_->Size(), 1);

  // Consume one ref.
  ObjectID obj_id;
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(obj_id, dynamic_return_id);

  // Clear consumers' references.
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  reference_counter_->RemoveLocalReference(dynamic_return_id, nullptr);
  // Stream metadata cannot be GCed because EOF not written yet.
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  // DELETE. This should clean all references except generator id.
  CompletePendingStreamingTask(spec, caller_address, 2);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
}

TEST_F(TaskManagerTest, TestObjectRefStreamOutofOrder) {
  /**
   * Test the case where the task return RPC is received out of order
   */
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/0);

  auto last_idx = 2;
  std::vector<ObjectID> dynamic_return_ids;
  // EoF reported first.
  CompletePendingStreamingTask(spec, caller_address, 2);

  // Write index 1 -> 0
  for (auto i = last_idx - 1; i > -1; i--) {
    auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), i + 2);
    dynamic_return_ids.insert(dynamic_return_ids.begin(), dynamic_return_id);
    auto data = GenerateRandomBuffer();

    auto req = GetIntermediateTaskReturn(
        /*idx*/ i,
        /*finished*/ false,
        generator_id,
        /*dynamic_return_id*/ dynamic_return_id,
        /*data*/ data,
        /*set_in_plasma*/ false);
    // WRITE * 2
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback*/ [](Status) {}));
  }

  // Verify read works.
  ObjectID obj_id;
  for (auto i = 0; i < last_idx; i++) {
    auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(obj_id, dynamic_return_ids[i]);
    reference_counter_->RemoveLocalReference(obj_id, nullptr);
  }
  reference_counter_->RemoveLocalReference(generator_id, nullptr);

  // READ (EoF)
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.IsObjectRefEndOfStream());
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
}

TEST_F(TaskManagerTest, TestObjectRefStreamDelOutOfOrder) {
  /**
   * Verify there's no leak when we delete a ObjectRefStream
   * that has out of order WRITEs.
   * WRITE index 1 -> Del -> Write index 0. Both 0 and 1 have to be
   * deleted.
   */
  // Submit a generator task.
  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/0);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  // WRITE to index 1
  auto dynamic_return_id_index_1 = ObjectID::FromIndex(spec.TaskId(), 3);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id_index_1,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_TRUE(reference_counter_->HasReference(dynamic_return_id_index_1));

  // Delete the stream. This should remove references from ^.
  CompletePendingStreamingTask(spec, caller_address, 0);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_FALSE(reference_counter_->HasReference(dynamic_return_id_index_1));

  // WRITE to index 0. It should fail because the stream has been removed.
  auto dynamic_return_id_index_0 = ObjectID::FromIndex(spec.TaskId(), 2);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id_index_0,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_FALSE(reference_counter_->HasReference(dynamic_return_id_index_0));

  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  // All the objects except the generator ref should be cleaned up.
  ASSERT_EQ(store_->Size(), 1);
}

TEST_F(TaskManagerTest, TestObjectRefStreamCallerDeletedFreesUnconsumedPlasmaReturns) {
  /**
   * Once the caller has deleted the generator, a report of an unconsumed
   * in-plasma return must be freed on the reporting worker's node instead of
   * being written to the stream, while an inlined (non-plasma) unconsumed
   * report is simply dropped.
   */
  rpc::Address caller_address;
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/0);
  manager_.MarkDependenciesResolved(spec.TaskId());
  const NodeID executor_node_id = NodeID::FromRandom();
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), executor_node_id, WorkerID::FromRandom());

  // The caller drops the generator while the task is still running. The stream
  // is retained (EOF not written yet) but marked caller-deleted.
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));

  // The executor reports an unconsumed in-plasma return. It must be freed on
  // the executor's node and must not be owned.
  ObjectID plasma_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ plasma_return_id,
      /*data*/ data,
      /*set_in_plasma*/ true,
      /*node_id*/ executor_node_id);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_EQ(freed_objects_.size(), 1);
  ASSERT_EQ(freed_objects_[0].first, plasma_return_id);
  ASSERT_EQ(freed_objects_[0].second, absl::flat_hash_set<NodeID>{executor_node_id});
  ASSERT_FALSE(reference_counter_->HasReference(plasma_return_id));

  // An unconsumed inlined return has no plasma copy; nothing to free.
  ObjectID inlined_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ inlined_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false,
      /*node_id*/ executor_node_id);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_EQ(freed_objects_.size(), 1);
  ASSERT_FALSE(reference_counter_->HasReference(inlined_return_id));

  // Cleanup: finish the task and delete the stream for real.
  CompletePendingStreamingTask(spec, caller_address, 0);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
}

TEST_F(TaskManagerTest, TestObjectRefStreamCallerDeletedReconstructionRetryNotFreed) {
  /**
   * Lineage reconstruction after the caller deleted the generator: the caller
   * consumed index 0 (and still references it) but never consumed index 1,
   * then dropped the generator. When the consumed object is lost and the task
   * is retried, the replay re-reports both indices. The consumed index must be
   * re-materialized, not freed; the unconsumed index must be freed on the
   * executor's node.
   */
  rpc::Address caller_address;
  TaskSpecification spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);
  manager_.MarkDependenciesResolved(spec.TaskId());
  const NodeID executor_node_id = NodeID::FromRandom();
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), executor_node_id, WorkerID::FromRandom());

  // Attempt 0: yield two objects in plasma, consume only index 0, and finish
  // the task.
  ObjectID consumed_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  ObjectID unconsumed_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  for (int64_t i = 0; i < 2; i++) {
    std::shared_ptr<Buffer> data = GenerateRandomBuffer();
    rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
        /*idx*/ i,
        /*finished*/ false,
        generator_id,
        /*dynamic_return_id*/ ObjectID::FromIndex(spec.TaskId(), 2 + i),
        /*data*/ data,
        /*set_in_plasma*/ true,
        /*node_id*/ executor_node_id);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback*/ [](Status) {}));
  }
  ObjectID consumed_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &consumed_id).ok());
  ASSERT_EQ(consumed_id, consumed_return_id);
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  // The caller drops the generator while still holding the consumed ref. The
  // stream is retained because the consumed return's lineage is in scope.
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_TRUE(freed_objects_.empty());

  // The consumed object is lost; lineage reconstruction retries the task.
  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);

  // Attempt 1 replays both yields. The consumed index must be handled
  // (re-materialized in plasma), not freed.
  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ consumed_return_id,
      /*data*/ data,
      /*set_in_plasma*/ true,
      /*node_id*/ executor_node_id);
  manager_.HandleReportGeneratorItemReturns(req,
                                            /*execution_signal_callback*/ [](Status) {});
  ASSERT_TRUE(freed_objects_.empty());
  ASSERT_TRUE(reference_counter_->HasReference(consumed_return_id));

  // The unconsumed index replayed on the deleted stream must be freed on the
  // executor's node and not owned again.
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ unconsumed_return_id,
      /*data*/ data,
      /*set_in_plasma*/ true,
      /*node_id*/ executor_node_id);
  manager_.HandleReportGeneratorItemReturns(req,
                                            /*execution_signal_callback*/ [](Status) {});
  ASSERT_EQ(freed_objects_.size(), 1);
  ASSERT_EQ(freed_objects_[0].first, unconsumed_return_id);
  ASSERT_EQ(freed_objects_[0].second, absl::flat_hash_set<NodeID>{executor_node_id});
  ASSERT_FALSE(reference_counter_->HasReference(unconsumed_return_id));

  // Cleanup: finish the retry, release the consumed ref, delete the stream.
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);
  reference_counter_->RemoveLocalReference(consumed_return_id, nullptr);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
}

TEST_F(TaskManagerTest, TestObjectRefStreamTemporarilyOwnGeneratorReturnRefIfNeeded) {
  /**
   * Test TemporarilyOwnGeneratorReturnRefIfNeeded
   */
  rpc::Address caller_address;
  auto spec =
      CreateTaskHelper(1, {}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  auto generator_id = spec.ReturnId(0);

  /**
   * Test TemporarilyOwnGeneratorReturnRefIfNeeded is no-op when the stream is
   * not created yet.
   */
  auto dynamic_return_id_index_0 = ObjectID::FromIndex(spec.TaskId(), 2);
  manager_.TemporarilyOwnGeneratorReturnRefIfNeeded(dynamic_return_id_index_0,
                                                    generator_id);
  // It is no-op if the object ref stream is not created.
  ASSERT_FALSE(reference_counter_->HasReference(dynamic_return_id_index_0));

  /**
   * Submit a generator task.
   */
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/0);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  /**
   * Test TemporarilyOwnGeneratorReturnRefIfNeeded called before any
   * HandleReportGeneratorItemReturns adds a reference.
   */
  manager_.TemporarilyOwnGeneratorReturnRefIfNeeded(dynamic_return_id_index_0,
                                                    generator_id);
  // We has a reference to this object before the ref is
  // reported via HandleReportGeneratorItemReturns.
  ASSERT_TRUE(reference_counter_->HasReference(dynamic_return_id_index_0));

  /**
   * Test TemporarilyOwnGeneratorReturnRefIfNeeded called after the
   * ref consumed / removed will be no-op.
   */
  // WRITE 0 -> WRITE 1
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id_index_0,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  auto dynamic_return_id_index_1 = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id_index_1,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));

  // READ 0 -> READ 1
  for (auto i = 0; i < 2; i++) {
    ObjectID object_id;
    auto status = manager_.TryReadObjectRefStream(generator_id, &object_id);
    ASSERT_TRUE(status.ok());
  }

  std::vector<ObjectID> removed;
  reference_counter_->RemoveLocalReference(dynamic_return_id_index_1, &removed);
  ASSERT_EQ(removed.size(), 1UL);
  ASSERT_FALSE(reference_counter_->HasReference(dynamic_return_id_index_1));
  // If the ref has been already consumed and deleted,
  // this shouldn't add a reference.
  manager_.TemporarilyOwnGeneratorReturnRefIfNeeded(dynamic_return_id_index_1,
                                                    generator_id);
  ASSERT_FALSE(reference_counter_->HasReference(dynamic_return_id_index_1));

  /**
   * Test TemporarilyOwnGeneratorReturnRefIfNeeded called but
   * HandleReportGeneratorItemReturns is never called. In this case, when
   * the stream is deleted these refs should be cleaned up.
   */
  auto dynamic_return_id_index_2 = ObjectID::FromIndex(spec.TaskId(), 4);
  manager_.TemporarilyOwnGeneratorReturnRefIfNeeded(dynamic_return_id_index_2,
                                                    generator_id);
  ASSERT_TRUE(reference_counter_->HasReference(dynamic_return_id_index_2));
  CompletePendingStreamingTask(spec, caller_address, 2);
  manager_.TryDelObjectRefStream(generator_id);
  ASSERT_FALSE(reference_counter_->HasReference(dynamic_return_id_index_2));
}

TEST_F(TaskManagerTest, TestObjectRefStreamBackpressure) {
  /**
   * Test report visibility is acknowledged immediately and consumed progress
   * is reported separately when the data is consumed or the stream is deleted.
   */
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ 2);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  /// 1 generate, 0 consumed, 2 threshold -> should signal immediately.
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  bool signal_called = false;
  int consumption_updates = 0;
  Status last_consumption_status;
  int64_t last_consumed = -2;
  auto consumption_update = [&](Status status, int64_t num_objects_consumed) {
    consumption_updates++;
    last_consumption_status = status;
    last_consumed = num_objects_consumed;
  };
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&signal_called](Status callback_status) {
        signal_called = true;
        ASSERT_TRUE(callback_status.ok());
      },
      consumption_update));
  ASSERT_TRUE(signal_called);
  ASSERT_EQ(consumption_updates, 0);

  /// 2 generated, 0 consumed, 2 threshold -> report is still acknowledged.
  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  signal_called = false;
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&signal_called](Status status) {
        signal_called = true;
        ASSERT_TRUE(status.ok());
      },
      consumption_update));
  ASSERT_TRUE(signal_called);
  ASSERT_EQ(consumption_updates, 0);

  ObjectID obj_id;
  // Read should send consumed progress to the executor.
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(consumption_updates, 1);
  ASSERT_TRUE(last_consumption_status.ok());
  ASSERT_EQ(last_consumed, 1);
  reference_counter_->RemoveLocalReference(obj_id, nullptr);

  /// 3 generated, 1 consumed, 2 threshold -> report is still acknowledged.
  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 4);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 2,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  signal_called = false;
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&signal_called](Status status) {
        signal_called = true;
        ASSERT_TRUE(status.ok());
      },
      consumption_update));
  ASSERT_TRUE(signal_called);
  ASSERT_EQ(consumption_updates, 1);

  // Deleting the stream should send consumed-progress teardown.
  CompletePendingStreamingTask(spec, caller_address, 2);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_EQ(consumption_updates, 2);
  ASSERT_TRUE(last_consumption_status.IsNotFound());
  ASSERT_EQ(last_consumed, -1);

  /// No need to test out of order case. It won't be different.
}

TEST_F(TaskManagerTest, TestObjectRefStreamBulkReadBackpressure) {
  /**
   * Bulk reads (TryReadObjectRefStreamN) must report consumed progress to the
   * executor so owner backpressure releases, exactly like the single-item
   * TryReadObjectRefStream. Otherwise a backpressured generator stays blocked
   * after bulk consumption.
   */
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ 2);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 0);

  int consumption_updates = 0;
  Status last_consumption_status;
  int64_t last_consumed = -2;
  auto consumption_update = [&](Status status, int64_t num_objects_consumed) {
    consumption_updates++;
    last_consumption_status = status;
    last_consumed = num_objects_consumed;
  };

  // Report two objects. Nothing is consumed yet, so no consumption update fires.
  for (int64_t i = 0; i < 2; i++) {
    auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2 + i);
    auto data = GenerateRandomBuffer();
    auto req = GetIntermediateTaskReturn(
        /*idx*/ i,
        /*finished*/ false,
        generator_id,
        /*dynamic_return_id*/ dynamic_return_id,
        /*data*/ data,
        /*set_in_plasma*/ false);
    ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
        req, /*execution_signal_callback*/ [](Status) {}, consumption_update));
  }
  ASSERT_EQ(consumption_updates, 0);

  // Peek adds the consumer-side local refs that the bulk read releases.
  auto peeked = manager_.PeekObjectRefStreamN(generator_id, 2);
  ASSERT_EQ(peeked.size(), 2UL);

  // Bulk-read both items: the executor must be told that 2 objects were
  // consumed so backpressure can release.
  auto status = manager_.TryReadObjectRefStreamN(generator_id, 2);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(consumption_updates, 1);
  ASSERT_TRUE(last_consumption_status.ok());
  ASSERT_EQ(last_consumed, 2);

  CompletePendingStreamingTask(spec, caller_address, 2);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  manager_.TryDelObjectRefStream(generator_id);
}

TEST_F(TaskManagerTest, TestBackpressureAfterReconstruction) {
  // Report visibility should be acked immediately before and after reconstruction.
  // Consumed progress is delivered only by the consumption callback.
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ 2);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", 1);

  /// 1 generate, 0 consumed, 2 threshold -> should signal immediately.
  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  bool signal_called = false;
  int initial_consumption_updates = 0;
  int retry_consumption_updates = 0;
  int64_t retry_last_consumed = -1;
  auto initial_consumption_update = [&initial_consumption_updates](
                                        Status status, int64_t num_objects_consumed) {
    initial_consumption_updates++;
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(num_objects_consumed, 1);
  };
  auto retry_consumption_update = [&retry_consumption_updates, &retry_last_consumed](
                                      Status status, int64_t num_objects_consumed) {
    retry_consumption_updates++;
    ASSERT_TRUE(status.ok());
    retry_last_consumed = num_objects_consumed;
  };
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&signal_called](Status status) {
        signal_called = true;
        ASSERT_TRUE(status.ok());
      },
      initial_consumption_update));
  ASSERT_TRUE(signal_called);
  ASSERT_EQ(initial_consumption_updates, 0);

  /// 2 generated, 0 consumed, 2 threshold -> report is still acknowledged.
  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  signal_called = false;
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&signal_called](Status status) {
        signal_called = true;
        ASSERT_TRUE(status.ok());
      },
      initial_consumption_update));
  ASSERT_TRUE(signal_called);
  ASSERT_EQ(initial_consumption_updates, 0);

  // Worker failure. New worker should start reporting the task.
  auto error = rpc::ErrorType::WORKER_DIED;
  ASSERT_TRUE(manager_.FailOrRetryPendingTask(spec.TaskId(), error));

  // Two reports come again. Both are duplicate refs already present in the stream, and
  // both should still ack report visibility immediately.
  /// 1 generated, 0 consumed, 2 threshold -> should signal immediately.
  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  bool retry_signal_called = false;
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&retry_signal_called](Status status) {
        retry_signal_called = true;
        ASSERT_TRUE(status.ok());
      },
      retry_consumption_update));
  ASSERT_TRUE(retry_signal_called);
  ASSERT_EQ(retry_consumption_updates, 0);

  /// 2 generated, 0 consumed, 2 threshold -> should signal immediately.
  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  retry_signal_called = false;
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&retry_signal_called](Status status) {
        retry_signal_called = true;
        ASSERT_TRUE(status.ok());
      },
      retry_consumption_update));
  ASSERT_TRUE(retry_signal_called);
  ASSERT_EQ(retry_consumption_updates, 0);

  ObjectID obj_id;
  // Read should notify the latest executor attempt of consumed progress.
  auto status = manager_.TryReadObjectRefStream(generator_id, &obj_id);
  ASSERT_TRUE(status.ok());
  ASSERT_EQ(initial_consumption_updates, 0);
  ASSERT_EQ(retry_consumption_updates, 1);
  ASSERT_EQ(retry_last_consumed, 1);
  CompletePendingStreamingTask(spec, caller_address, 2);
}

TEST_F(TaskManagerLineageTest,
       TestBackpressureReportHandledAfterCallerDeleteWhenReconstructing) {
  // Regression test: a backpressured streaming generator whose ObjectRefGenerator
  // is dropped by the caller while a consumed return is still referenced keeps the
  // stream parked for lineage reconstruction (EOF written, lineage in scope). A
  // later reconstruction report for that consumed return must still be handled
  // (its value re-materialized and consumed progress released) rather than dropped
  // as "Stream is deleted".
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ 1);
  ASSERT_NE(spec.EffectiveStreamingGeneratorOwnerBackpressureThreshold(), -1);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  auto noop_consumption_update = [](Status /*status*/, int64_t /*consumed*/) {};

  // Report the first object (in plasma so it is reconstructable) and consume it.
  auto return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(/*idx*/ 0,
                                       /*finished*/ false,
                                       generator_id,
                                       /*dynamic_return_id*/ return_id,
                                       /*data*/ data,
                                       /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/ [](Status s) { ASSERT_TRUE(s.ok()); },
      noop_consumption_update));

  ObjectID obj_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &obj_id).ok());
  ASSERT_EQ(obj_id, return_id);

  // The generator finishes: EOF is written and the plasma return is recorded as
  // reconstructable, so the task stays pinned for lineage reconstruction.
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/1,
                               /*set_in_plasma=*/true);

  // The caller drops the ObjectRefGenerator. The stream can't be deleted yet
  // because the consumed return still has lineage in scope, so it is retained
  // and marked caller-deleted (EOF is already written).
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));

  // A reconstruction retry re-reports the consumed return. Because the index is
  // already consumed (a still-referenced return being reconstructed, not fresh
  // production the departed caller would drop), it must be handled: signalled OK
  // and consumed progress released, not dropped as "Stream is deleted".
  bool retry_signal_called = false;
  Status retry_signal_status;
  int retry_consumption_updates = 0;
  int64_t retry_last_consumed = -1;
  Status retry_last_consumption_status;
  // NOTE: this callback is also invoked with NotFound during the final
  // TryDelObjectRefStream teardown, so capture the status rather than asserting
  // OK inside the callback.
  auto retry_consumption_update = [&](Status status, int64_t num_objects_consumed) {
    retry_consumption_updates++;
    retry_last_consumed = num_objects_consumed;
    retry_last_consumption_status = status;
  };
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(/*idx*/ 0,
                                  /*finished*/ false,
                                  generator_id,
                                  /*dynamic_return_id*/ return_id,
                                  /*data*/ data,
                                  /*set_in_plasma*/ true);
  // Already-consumed index, so no new object is written (returns false), but the
  // report must not be short-circuited before HandleTaskReturn re-materializes it.
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&retry_signal_called, &retry_signal_status](Status status) {
        retry_signal_called = true;
        retry_signal_status = status;
      },
      retry_consumption_update));
  ASSERT_TRUE(retry_signal_called);
  ASSERT_TRUE(retry_signal_status.ok());    // handled, not "Stream is deleted"
  ASSERT_EQ(retry_consumption_updates, 1);  // consumed progress released
  ASSERT_EQ(retry_last_consumed, 1);
  ASSERT_TRUE(retry_last_consumption_status.ok());

  // Cleanup: releasing the consumed return lets the stream be deleted.
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
}

TEST_F(TaskManagerLineageTest,
       TestBackpressureReportHandledForConsumedIndexAfterCallerDeleteNoEof) {
  // A caller drops a STILL-RUNNING backpressured generator (EOF never written)
  // while holding a consumed return. A lineage-reconstruction retry re-reports
  // that consumed index. Even though EOF was never written, the report must be
  // handled (its value re-materialized), not dropped as "Stream is deleted" -
  // otherwise ray.get on the consumed return would hang. This is the case that a
  // naive "drop when EOF is unwritten" discriminator would break.
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ 1);
  ASSERT_NE(spec.EffectiveStreamingGeneratorOwnerBackpressureThreshold(), -1);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  auto noop_consumption_update = [](Status /*status*/, int64_t /*consumed*/) {};

  // Report the first object and consume it. The generator keeps running: EOF is
  // never written and the task is never completed.
  auto return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(/*idx*/ 0,
                                       /*finished*/ false,
                                       generator_id,
                                       /*dynamic_return_id*/ return_id,
                                       /*data*/ data,
                                       /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/ [](Status s) { ASSERT_TRUE(s.ok()); },
      noop_consumption_update));

  ObjectID obj_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &obj_id).ok());
  ASSERT_EQ(obj_id, return_id);

  // Caller drops the generator while it is still running: EOF is NOT written, so
  // TryDelObjectRefStream defers and the stream is retained + marked caller-deleted.
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_TRUE(manager_.ObjectRefStreamExists(generator_id));

  // Reconstruction retry re-reports the consumed index while EOF is still unwritten.
  bool retry_signal_called = false;
  Status retry_signal_status;
  int retry_consumption_updates = 0;
  int64_t retry_last_consumed = -1;
  Status retry_last_consumption_status;
  auto retry_consumption_update = [&](Status status, int64_t num_objects_consumed) {
    retry_consumption_updates++;
    retry_last_consumed = num_objects_consumed;
    retry_last_consumption_status = status;
  };
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(/*idx*/ 0,
                                  /*finished*/ false,
                                  generator_id,
                                  /*dynamic_return_id*/ return_id,
                                  /*data*/ data,
                                  /*set_in_plasma*/ true);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&retry_signal_called, &retry_signal_status](Status status) {
        retry_signal_called = true;
        retry_signal_status = status;
      },
      retry_consumption_update));
  ASSERT_TRUE(retry_signal_called);
  ASSERT_TRUE(retry_signal_status.ok());    // handled, not "Stream is deleted"
  ASSERT_EQ(retry_consumption_updates, 1);  // consumed progress released
  ASSERT_EQ(retry_last_consumed, 1);
  ASSERT_TRUE(retry_last_consumption_status.ok());

  // A fresh (unconsumed) index from the departed caller's generator is still
  // dropped so the executor stops backpressuring.
  auto fresh_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(/*idx*/ 1,
                                  /*finished*/ false,
                                  generator_id,
                                  /*dynamic_return_id*/ fresh_return_id,
                                  /*data*/ data,
                                  /*set_in_plasma*/ true);
  bool fresh_signal_called = false;
  Status fresh_signal_status;
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req,
      /*execution_signal_callback*/
      [&fresh_signal_called, &fresh_signal_status](Status status) {
        fresh_signal_called = true;
        fresh_signal_status = status;
      },
      noop_consumption_update));
  ASSERT_TRUE(fresh_signal_called);
  ASSERT_TRUE(fresh_signal_status.IsNotFound());

  // Cleanup: complete the task to write EOF, then drop the remaining reference.
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/1,
                               /*set_in_plasma=*/true);
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
}

TEST_F(TaskManagerLineageTest,
       TestBackpressureStraddlingBatchSkipsUnconsumedTailAfterCallerDelete) {
  // Models _num_objects_per_yield = 2: each yield is reported as ONE request
  // carrying two objects at consecutive stream indices. A caller reading one ref
  // at a time (the default ObjectRefGenerator.__next__) can leave next_index_
  // mid-batch, so a reconstruction retry of such a batch straddles the consumed
  // boundary. Its already-consumed prefix must be handled (re-materialized) while
  // its unconsumed tail must NOT be written to the stream since nobody reads it.
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ 4);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/1);

  auto noop_consumption_update = [](Status /*status*/, int64_t /*consumed*/) {};

  // Raw ObjectID index = stream index + 2 (return 1 is the generator handle).
  auto id_at = [&](int64_t stream_index) {
    return ObjectID::FromIndex(spec.TaskId(), stream_index + 2);
  };
  // Report one yield of two objects starting at stream index `base`.
  const NodeID executor_node_id = NodeID::FromRandom();
  auto report_yield = [&](int64_t base, const ExecutionSignalCallback &signal) {
    rpc::ReportGeneratorItemReturnsRequest req;
    req.mutable_worker_addr()->set_node_id(executor_node_id.Binary());
    req.set_item_index(base);
    req.set_generator_id(generator_id.Binary());
    for (int64_t i = 0; i < 2; i++) {
      auto *returned_object = req.add_returned_objects();
      returned_object->set_object_id(id_at(base + i).Binary());
      auto batch_data = GenerateRandomBuffer();
      returned_object->set_data(batch_data->Data(), batch_data->Size());
      returned_object->set_in_plasma(true);
    }
    return manager_.HandleReportGeneratorItemReturns(
        req, signal, noop_consumption_update);
  };

  // Two yields of two objects each: stream indices [0,1] and [2,3].
  ASSERT_TRUE(report_yield(0, [](Status s) { ASSERT_TRUE(s.ok()); }));
  ASSERT_TRUE(report_yield(2, [](Status s) { ASSERT_TRUE(s.ok()); }));

  // Consume three refs one at a time, leaving next_index_ = 3 (mid second yield).
  for (int i = 0; i < 3; i++) {
    ObjectID read;
    ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read).ok());
    ASSERT_EQ(read, id_at(i));
  }

  // Caller drops the still-running generator: stream retained + caller-deleted,
  // and the unconsumed tail (index 3) is released from the stream.
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));

  // Reconstruction retry re-reports the second yield's batch [2,3]. Index 2 is
  // already consumed (must handle); index 3 is unconsumed (must skip).
  bool signalled = false;
  Status signal_status;
  ASSERT_FALSE(report_yield(2, [&signalled, &signal_status](Status status) {
    signalled = true;
    signal_status = status;
  }));
  ASSERT_TRUE(signalled);
  ASSERT_TRUE(signal_status.ok());  // consumed prefix handled, batch not dropped

  // The unconsumed tail (index 3) must NOT have been written back to the stream.
  ObjectID next;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &next).ok());
  ASSERT_TRUE(next.IsNil());
  ASSERT_FALSE(reference_counter_->HasReference(id_at(3)));

  // Cleanup. Complete without pinning lineage (set_in_plasma=false) so the task
  // is not retained: the unconsumed tail id_at(3) is already out of scope, so
  // marking it reconstructable here would leak the task metadata (see the known
  // issue noted in CompletePendingTask).
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/4,
                               /*set_in_plasma=*/false);
  for (int i = 0; i < 3; i++) {
    reference_counter_->RemoveLocalReference(id_at(i), nullptr);
  }
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
}

TEST_F(TaskManagerTest, TestStreamingGeneratorFailsReportedReturnsBeforeFirstCompletion) {
  // If a streaming generator task fails before its first completion has recorded
  // its returns on the task spec (e.g. the executing actor died and cannot be
  // restarted), the already-reported returns must still be failed. Otherwise
  // their lost objects never get an error value and stay pending creation
  // forever, hanging ray.get with no ObjectLost/ActorDied error.
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ -1);
  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/0);

  // Report one plasma return and consume it, but never complete the task, so
  // spec.NumStreamingGeneratorReturns() stays 0.
  auto return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto data = GenerateRandomBuffer();
  auto req = GetIntermediateTaskReturn(/*idx*/ 0,
                                       /*finished*/ false,
                                       generator_id,
                                       /*dynamic_return_id*/ return_id,
                                       /*data*/ data,
                                       /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ObjectID obj_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &obj_id).ok());
  ASSERT_EQ(obj_id, return_id);
  ASSERT_EQ(manager_.GetTaskSpec(spec.TaskId())->NumStreamingGeneratorReturns(), 0u);

  // Simulate the object being lost: its only copy was on the dead node, and
  // object recovery deletes the in-memory marker before attempting recovery.
  store_->Delete({return_id});
  ASSERT_FALSE(stored_in_plasma.count(return_id));

  // The task fails permanently (no retries left). With the fix the reported
  // plasma return is failed through the plasma path (put_in_local_plasma_callback_)
  // so its error lands in plasma and wakes a plasma-pull-blocked ray.get, rather
  // than being left with no value (which would hang forever in pending creation).
  auto error = rpc::ErrorType::ACTOR_DIED;
  manager_.FailOrRetryPendingTask(spec.TaskId(), error);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_TRUE(stored_in_plasma.count(return_id));

  reference_counter_->RemoveLocalReference(return_id, nullptr);
}

TEST_F(TaskManagerTest, TestActorWideBackpressureSeparatesReportAckAndConsumption) {
  // Actor-wide backpressure acknowledges report visibility immediately while consumed
  // progress is delivered through the separate consumption callback.
  auto spec = CreateActorStreamingGeneratorTaskHelper(
      /*generator_backpressure_num_objects=*/5,
      /*actor_generator_backpressure_num_objects=*/3);
  ASSERT_EQ(spec.EffectiveStreamingGeneratorOwnerBackpressureThreshold(), 1);

  auto generator_id = spec.ReturnId(0);
  rpc::Address caller_address;
  manager_.AddPendingTask(caller_address, spec, "", /*max_retries=*/5);

  auto data = GenerateRandomBuffer();
  int ack_count = 0;
  int consumption_count = 0;
  int64_t last_consumed = -1;
  auto bump_ack = [&ack_count](Status callback_status) {
    ASSERT_TRUE(callback_status.ok());
    ack_count++;
  };
  auto bump_consumption = [&consumption_count, &last_consumed](
                              Status callback_status, int64_t num_objects_consumed) {
    ASSERT_TRUE(callback_status.ok());
    consumption_count++;
    last_consumed = num_objects_consumed;
  };

  auto dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  auto req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(req, bump_ack, bump_consumption));
  ASSERT_EQ(ack_count, 1);
  ASSERT_EQ(consumption_count, 0);

  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(req, bump_ack, bump_consumption));
  ASSERT_EQ(ack_count, 2);
  ASSERT_EQ(consumption_count, 0);

  ASSERT_TRUE(
      manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED));

  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_FALSE(
      manager_.HandleReportGeneratorItemReturns(req, bump_ack, bump_consumption));
  ASSERT_EQ(ack_count, 3);
  ASSERT_EQ(consumption_count, 0);

  dynamic_return_id = ObjectID::FromIndex(spec.TaskId(), 3);
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 1,
      /*finished*/ false,
      generator_id,
      dynamic_return_id,
      /*data*/ data,
      /*set_in_plasma*/ false);
  ASSERT_FALSE(
      manager_.HandleReportGeneratorItemReturns(req, bump_ack, bump_consumption));
  ASSERT_EQ(ack_count, 4);
  ASSERT_EQ(consumption_count, 0);

  ObjectID obj_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &obj_id).ok());
  ASSERT_FALSE(obj_id.IsNil());
  reference_counter_->RemoveLocalReference(obj_id, nullptr);
  ASSERT_EQ(consumption_count, 1);
  ASSERT_EQ(last_consumed, 1);

  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &obj_id).ok());
  ASSERT_FALSE(obj_id.IsNil());
  reference_counter_->RemoveLocalReference(obj_id, nullptr);
  ASSERT_EQ(consumption_count, 2);
  ASSERT_EQ(last_consumed, 2);

  CompletePendingStreamingTask(
      spec, caller_address, /*num_streaming_generator_returns=*/2);
}

TEST_F(TaskManagerLineageTest, RecoverIntermediateObjectInStreamingGenerator) {
  rpc::Address caller_address;

  // The generator is submitted to the worker and then the resubmit is queued up.
  did_queue_generator_resubmit_ = true;
  auto spec = CreateTaskHelper(1,
                               {},
                               /*dynamic_returns=*/true,
                               /*is_streaming_generator=*/true,
                               /*generator_backpressure_num_objects*/ 2);
  manager_.AddPendingTask(caller_address, spec, "", 2);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));
  std::vector<ObjectID> task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &task_deps), std::nullopt);
  ASSERT_TRUE(task_deps.empty());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

  // This generator loses an output but resubmit is not queued up.
  did_queue_generator_resubmit_ = false;
  auto spec2 = CreateTaskHelper(1,
                                {},
                                /*dynamic_returns=*/true,
                                /*is_streaming_generator=*/true,
                                /*generator_backpressure_num_objects*/ 2);
  manager_.AddPendingTask(caller_address, spec2, "", 2);
  manager_.MarkDependenciesResolved(spec2.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec2.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec2.TaskId()));
  ASSERT_EQ(manager_.ResubmitTask(spec2.TaskId(), &task_deps),
            rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_TASK_CANCELLED);
  ASSERT_TRUE(task_deps.empty());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec2.TaskId()));

  // Just complete the tasks for cleanup.
  CompletePendingStreamingTask(spec, caller_address, 0);
  CompletePendingStreamingTask(spec2, caller_address, 0);
}

TEST_F(TaskManagerLineageTest, TestStreamingGeneratorReconstructableWhileLineageInScope) {
  /**
   * Streaming generator's return objects should still be reconstructable as
   * long as the generator's lineage is in scope.
   */
  rpc::Address caller_address;
  TaskSpecification spec = CreateTaskHelper(1,
                                            {},
                                            /*dynamic_returns=*/true,
                                            /*is_streaming_generator=*/true,
                                            /*generator_backpressure_num_objects=*/1);
  ObjectID generator_id = spec.ReturnId(0);

  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/1);
  ASSERT_TRUE(manager_.ObjectRefStreamExists(generator_id));
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::FromInt(0));

  ObjectID return_id = ObjectID::FromIndex(spec.TaskId(), 2);
  std::shared_ptr<Buffer> data = GenerateRandomBuffer();
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ return_id,
      /*data*/ data,
      /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_TRUE(reference_counter_->HasReference(return_id));
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));
  // Consume the return object.
  ObjectID read_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read_id).ok());
  ASSERT_EQ(read_id, return_id);

  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/1,
                               /*set_in_plasma=*/true);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));

  // Pass the generator's return object to a downstream retriable task whose
  // return object stays in scope. This keeps the the generator's lineage in scope.
  TaskSpecification downstream_spec = CreateTaskHelper(1, {return_id});
  ObjectID downstream_return_id = downstream_spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, downstream_spec, "", /*num_retries=*/1);

  // Simulate the generator's returned object going out of scope.
  reference_counter_->RemoveLocalReference(return_id, nullptr);

  manager_.MarkDependenciesResolved(downstream_spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      downstream_spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  rpc::PushTaskReply downstream_reply;
  auto downstream_return_object = downstream_reply.add_return_objects();
  downstream_return_object->set_object_id(downstream_return_id.Binary());
  auto downstream_data = GenerateRandomBuffer();
  downstream_return_object->set_data(downstream_data->Data(), downstream_data->Size());
  downstream_return_object->set_in_plasma(true);

  manager_.CompletePendingTask(
      downstream_spec.TaskId(), downstream_reply, caller_address, false);
  ASSERT_FALSE(manager_.IsTaskPending(downstream_spec.TaskId()));

  // Simulate generator ref going out of scope. The stream should not be deleted
  // because the downstream task keeps the generator's lineage in scope.
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_TRUE(manager_.ObjectRefStreamExists(generator_id));

  // Begin reconstruction.
  std::vector<ObjectID> resubmitted_task_deps;
  ASSERT_EQ(manager_.ResubmitTask(spec.TaskId(), &resubmitted_task_deps), std::nullopt);
  ASSERT_TRUE(resubmitted_task_deps.empty());
  ASSERT_EQ(num_retries_, 1);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));

  // return item of reconstructed generator should still be available after
  // reconstruction.
  std::vector<std::shared_ptr<RayObject>> results;
  data = GenerateRandomBuffer();
  req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ return_id,
      /*data*/ data,
      /*set_in_plasma*/ true);
  ASSERT_FALSE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ASSERT_TRUE(reference_counter_->HasReference(return_id));
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));
  RAY_CHECK_OK(store_->Get({return_id}, 1, 1, ctx, &results));
  ASSERT_EQ(results.size(), 1);
  results.clear();

  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/1,
                               /*set_in_plasma=*/true);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);
  // The downstream task's return object goes out of scope, releasing the
  // generator return object's lineage.
  reference_counter_->RemoveLocalReference(downstream_return_id, nullptr);
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerLineageTest, TestStreamingGeneratorReturnReleasedBeforeCompletion) {
  // A plasma return the caller frees while a retryable generator still runs
  // must not pin the generator's lineage, and its arguments, once it finishes.
  rpc::Address caller_address;
  ObjectID dep = ObjectID::FromRandom();
  TaskSpecification spec = CreateTaskHelper(1,
                                            {dep},
                                            /*dynamic_returns=*/true,
                                            /*is_streaming_generator=*/true,
                                            /*generator_backpressure_num_objects=*/1);
  ObjectID generator_id = spec.ReturnId(0);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/1);
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());

  ObjectID return_id = spec.ReturnId(1);
  rpc::ReportGeneratorItemReturnsRequest req = GetIntermediateTaskReturn(
      /*idx*/ 0,
      /*finished*/ false,
      generator_id,
      /*dynamic_return_id*/ return_id,
      /*data*/ GenerateRandomBuffer(),
      /*set_in_plasma*/ true);
  ASSERT_TRUE(manager_.HandleReportGeneratorItemReturns(
      req, /*execution_signal_callback*/ [](Status) {}));
  ObjectID read_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read_id).ok());
  ASSERT_EQ(read_id, return_id);
  reference_counter_->RemoveLocalReference(return_id, nullptr);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));

  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/1,
                               /*set_in_plasma=*/true);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);

  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(dep));
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerLineageTest, TestStreamingGeneratorRetryReportsReleasedReturn) {
  // A retry reports every item again. A return the caller already freed must stay
  // out of the lineage, and one it still holds must stay reconstructable.
  rpc::Address caller_address;
  ObjectID dep = ObjectID::FromRandom();
  TaskSpecification spec = CreateTaskHelper(
      1, {dep}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  ObjectID return_id1 = spec.ReturnId(1);
  ObjectID return_id2 = spec.ReturnId(2);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/2);

  ASSERT_TRUE(ReportPlasmaReturn(spec, /*item_index=*/0));
  ASSERT_TRUE(ReportPlasmaReturn(spec, /*item_index=*/1));
  ObjectID read_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read_id).ok());
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read_id).ok());
  reference_counter_->RemoveLocalReference(return_id1, nullptr);

  ASSERT_TRUE(
      manager_.FailOrRetryPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED));
  ReportPlasmaReturn(spec, /*item_index=*/0);
  ReportPlasmaReturn(spec, /*item_index=*/1);
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);

  ASSERT_TRUE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_TRUE(reference_counter_->HasReference(dep));
  reference_counter_->RemoveLocalReference(return_id2, nullptr);
  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(dep));
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerLineageTest, TestStreamingGeneratorDeletedBeforeReturnReported) {
  // Returns reported after the caller deleted the generator are freed without ever
  // being referenced, so they must not pin the generator's lineage.
  rpc::Address caller_address;
  ObjectID dep = ObjectID::FromRandom();
  TaskSpecification spec = CreateTaskHelper(
      1, {dep}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  ObjectID return_id1 = spec.ReturnId(1);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/1);

  ASSERT_TRUE(ReportPlasmaReturn(spec, /*item_index=*/0));
  ObjectID read_id;
  ASSERT_TRUE(manager_.TryReadObjectRefStream(generator_id, &read_id).ok());
  reference_counter_->RemoveLocalReference(return_id1, nullptr);
  ASSERT_FALSE(manager_.TryDelObjectRefStream(generator_id));
  reference_counter_->RemoveLocalReference(generator_id, nullptr);

  ASSERT_FALSE(ReportPlasmaReturn(spec, /*item_index=*/1));
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);

  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(dep));
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerLineageTest, TestStreamingGeneratorDeletedWithUnconsumedReturns) {
  // Deleting the generator releases its reported but unconsumed returns, which must
  // release the lineage of a retryable generator whether it is deleted while the
  // task runs or after it finishes.
  for (bool delete_before_completion : {true, false}) {
    rpc::Address caller_address;
    ObjectID dep = ObjectID::FromRandom();
    TaskSpecification spec = CreateTaskHelper(
        1, {dep}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
    ObjectID generator_id = spec.ReturnId(0);
    manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/1);
    ASSERT_TRUE(ReportPlasmaReturn(spec, /*item_index=*/0));
    ASSERT_TRUE(ReportPlasmaReturn(spec, /*item_index=*/1));

    auto complete_task = [&]() {
      CompletePendingStreamingTask(spec,
                                   caller_address,
                                   /*num_streaming_generator_returns=*/2,
                                   /*set_in_plasma=*/true);
    };
    if (!delete_before_completion) {
      complete_task();
      ASSERT_TRUE(manager_.IsTaskSubmissible(spec.TaskId()));
    }
    manager_.TryDelObjectRefStream(generator_id);
    reference_counter_->RemoveLocalReference(generator_id, nullptr);
    if (delete_before_completion) {
      complete_task();
    }

    ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()))
        << "delete_before_completion=" << delete_before_completion;
    ASSERT_FALSE(reference_counter_->HasReference(dep));
    ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
    ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
  }
}

TEST_F(TaskManagerLineageTest, TestStreamingGeneratorReturnBulkReadBeforeReport) {
  // Reports can arrive out of order, so a bulk read can consume a return before it
  // is reported. The return must still be reconstructable while the caller holds it.
  rpc::Address caller_address;
  ObjectID dep = ObjectID::FromRandom();
  TaskSpecification spec = CreateTaskHelper(
      1, {dep}, /*dynamic_returns=*/true, /*is_streaming_generator=*/true);
  ObjectID generator_id = spec.ReturnId(0);
  ObjectID return_id1 = spec.ReturnId(1);
  ObjectID return_id2 = spec.ReturnId(2);
  manager_.AddPendingTask(caller_address, spec, "", /*num_retries=*/1);

  ASSERT_EQ(manager_.PeekObjectRefStreamN(generator_id, 2).size(), 2UL);
  reference_counter_->AddLocalReference(return_id1, "");
  reference_counter_->AddLocalReference(return_id2, "");
  ReportPlasmaReturn(spec, /*item_index=*/1);
  ASSERT_TRUE(manager_.TryReadObjectRefStreamN(generator_id, 2).ok());
  ReportPlasmaReturn(spec, /*item_index=*/0);
  CompletePendingStreamingTask(spec,
                               caller_address,
                               /*num_streaming_generator_returns=*/2,
                               /*set_in_plasma=*/true);
  reference_counter_->RemoveLocalReference(generator_id, nullptr);

  reference_counter_->RemoveLocalReference(return_id2, nullptr);
  ASSERT_TRUE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_TRUE(reference_counter_->HasReference(dep));
  reference_counter_->RemoveLocalReference(return_id1, nullptr);
  ASSERT_FALSE(manager_.IsTaskSubmissible(spec.TaskId()));
  ASSERT_FALSE(reference_counter_->HasReference(dep));
  ASSERT_TRUE(manager_.TryDelObjectRefStream(generator_id));
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 0);
}

TEST_F(TaskManagerTest, TestGPUObjectTaskSuccess) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(/*num_returns*/ 1,
                               {},
                               /*dynamic_returns=*/false,
                               /*streaming_generator=*/false,
                               /*generator_backpressure_num_objects*/ -1,
                               /*enable_tensor_transport=*/true);

  // Pass a GPU ObjectRef as an argument.
  ObjectID gpu_obj_ref = ObjectID::FromRandom();
  auto *arg = spec.GetMutableMessage().add_args();
  arg->set_is_inlined(false);
  arg->set_tensor_transport("random transport");
  arg->mutable_object_ref()->set_object_id(gpu_obj_ref.Binary());

  // `gpu_obj_ref` should have a local reference when the sender actor
  // generates the ObjectRef.
  reference_counter_->AddLocalReference(gpu_obj_ref, "");

  // Call AddPendingTask to add the task to the task manager.
  auto object_refs = manager_.AddPendingTask(caller_address, spec, "");
  ASSERT_EQ(object_refs.size(), 1);
  ASSERT_EQ(manager_.NumSubmissibleTasks(), 1);
  ASSERT_EQ(manager_.NumPendingTasks(), 1);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));

  // GPU object, the return object and the actor creation dummy object are in
  // scope.
  auto return_id = spec.ReturnId(0);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 3);
  ASSERT_TRUE(reference_counter_->IsObjectPendingCreation(return_id));

  manager_.MarkDependenciesResolved(spec.TaskId());
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));
  ASSERT_FALSE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

  manager_.MarkTaskWaitingForExecution(
      spec.TaskId(), NodeID::FromRandom(), WorkerID::FromRandom());
  ASSERT_TRUE(manager_.IsTaskWaitingForExecution(spec.TaskId()));

  rpc::PushTaskReply reply;
  auto return_object = reply.add_return_objects();
  return_object->set_object_id(return_id.Binary());
  auto data = GenerateRandomBuffer();
  return_object->set_data(data->Data(), data->Size());
  manager_.CompletePendingTask(spec.TaskId(), reply, rpc::Address(), false);
  ASSERT_FALSE(manager_.IsTaskPending(spec.TaskId()));
  // We assume that the GPU object ref is still in scope, so both the return object
  // and the GPU object ref should remain.
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 2);
  ASSERT_FALSE(reference_counter_->IsObjectPendingCreation(return_id));

  // Call `RemoveLocalReference` to simulate that the GPU object ref is out of scope.
  // Then, the GPU object should be removed.
  std::vector<ObjectID> removed;
  reference_counter_->RemoveLocalReference(gpu_obj_ref, &removed);
  ASSERT_EQ(removed[0], gpu_obj_ref);
  ASSERT_EQ(reference_counter_->NumObjectIDsInScope(), 1);
}

TEST_F(TaskManagerTest, TestTaskRetriedOnNodePreemption) {
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  spec.GetMutableMessage().set_max_retries(1);
  int num_retries = 1;  // 1 normal retry allowed

  manager_.AddPendingTask(caller_address, spec, "", num_retries);
  ASSERT_TRUE(manager_.IsTaskPending(spec.TaskId()));

  NodeID node_id = NodeID::FromRandom();
  WorkerID worker_id = WorkerID::FromRandom();
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(spec.TaskId(), node_id, worker_id);

  // First, fail the task with WORKER_DIED to consume the normal retry
  rpc::RayErrorInfo worker_died_error;
  worker_died_error.set_error_type(rpc::ErrorType::WORKER_DIED);

  ASSERT_EQ(num_retries_, 0);
  bool will_retry = manager_.RetryTaskIfPossible(spec.TaskId(), worker_died_error);
  ASSERT_TRUE(will_retry);     // Should retry (consuming the 1 retry)
  ASSERT_EQ(num_retries_, 1);  // Verify retry was called

  // Reset and mark the task as waiting for execution again for the retry
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(spec.TaskId(), node_id, worker_id);

  // Mock the GCS client to return the preempted node info
  rpc::GcsNodeAddressAndLiveness node_info;
  node_info.set_node_id(node_id.Binary());
  node_info.mutable_death_info()->set_reason(
      rpc::NodeDeathInfo::AUTOSCALER_DRAIN_PREEMPTED);
  fake_gcs_client_->fake_node_accessor->SetNodeAddressAndLiveness(node_id, node_info);

  // Task should be retried because the node was preempted, even with 0 retries left
  rpc::RayErrorInfo node_died_error;
  node_died_error.set_error_type(rpc::ErrorType::NODE_DIED);
  will_retry = manager_.RetryTaskIfPossible(spec.TaskId(), node_died_error);
  ASSERT_TRUE(will_retry);     // Should retry despite 0 retries left due to preemption
  ASSERT_EQ(num_retries_, 2);  // Verify retry was called again

  // Reset the task state to test preemption scenario
  manager_.MarkDependenciesResolved(spec.TaskId());
  manager_.MarkTaskWaitingForExecution(spec.TaskId(), node_id, worker_id);

  // Now the task has 0 retries left. Test that normal failure would not retry
  will_retry = manager_.RetryTaskIfPossible(spec.TaskId(), worker_died_error);
  ASSERT_FALSE(will_retry);    // Should NOT retry (no retries left)
  ASSERT_EQ(num_retries_, 2);  // No additional retry called

  // Cleanup
  manager_.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
}

class PlasmaShutdownRaceTest : public ::testing::Test {
 public:
  PlasmaShutdownRaceTest() : is_shutting_down_(false) {}

  Status SimulatePlasmaCallback(const ObjectID &object_id, bool simulate_failure) {
    if (is_shutting_down_) {
      skipped_operations_.insert(object_id);
      return Status::OK();
    }

    if (simulate_failure) {
      auto status = Status::IOError("Broken pipe");
      if (status.IsIOError() && is_shutting_down_) {
        tolerated_operations_.insert(object_id);
        return Status::OK();
      } else {
        failed_operations_.insert(object_id);
        return status;
      }
    }

    successful_operations_.insert(object_id);
    return Status::OK();
  }

  void SetShuttingDown(bool shutting_down) { is_shutting_down_ = shutting_down; }

 protected:
  bool is_shutting_down_;
  std::unordered_set<ObjectID> skipped_operations_;
  std::unordered_set<ObjectID> tolerated_operations_;
  std::unordered_set<ObjectID> successful_operations_;
  std::unordered_set<ObjectID> failed_operations_;
};

// Test plasma callback behavior during shutdown to prevent RAY_CHECK crashes
TEST_F(PlasmaShutdownRaceTest, PlasmaCallbackHandlesShutdownRaceCondition) {
  auto object_id = ObjectID::FromRandom();

  SetShuttingDown(false);
  ASSERT_TRUE(SimulatePlasmaCallback(object_id, false).ok());
  ASSERT_EQ(successful_operations_.count(object_id), 1);

  auto object_id2 = ObjectID::FromRandom();
  auto status = SimulatePlasmaCallback(object_id2, true);
  ASSERT_FALSE(status.ok());
  ASSERT_TRUE(status.IsIOError());
  ASSERT_EQ(failed_operations_.count(object_id2), 1);

  auto object_id3 = ObjectID::FromRandom();
  SetShuttingDown(true);
  ASSERT_TRUE(SimulatePlasmaCallback(object_id3, false).ok());
  ASSERT_EQ(skipped_operations_.count(object_id3), 1);

  auto object_id4 = ObjectID::FromRandom();
  SetShuttingDown(false);
  auto status4 = Status::IOError("Broken pipe");
  SetShuttingDown(true);

  if (status4.IsIOError() && is_shutting_down_) {
    tolerated_operations_.insert(object_id4);
  } else {
    failed_operations_.insert(object_id4);
  }
  ASSERT_EQ(tolerated_operations_.count(object_id4), 1);
}

// Test that error message is sent to push_error_callback when task fails and will be
// retried
TEST_F(TaskManagerTest, TestRetryErrorMessageSentToCallback) {
  std::string captured_error_message;
  std::string captured_error_type;

  // Create a TaskManager with a custom push_error_callback that captures the message
  auto capturing_push_error_callback = [&captured_error_message, &captured_error_type](
                                           const JobID &job_id,
                                           const std::string &type,
                                           const std::string &error_message,
                                           double timestamp) {
    captured_error_type = type;
    captured_error_message = error_message;
    return Status::OK();
  };

  auto local_reference_counter = std::make_shared<ReferenceCounter>(
      addr_,
      publisher_.get(),
      subscriber_.get(),
      /*is_node_dead=*/[this](const NodeID &) { return node_died_; },
      /*free_object_on_nodes_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      *std::make_shared<ray::observability::FakeGauge>(),
      *std::make_shared<ray::observability::FakeGauge>(),
      false);
  auto local_store =
      std::make_shared<CoreWorkerMemoryStore>(io_context_.GetIoService(), clock_);

  ray::observability::FakeRayEventRecorder test_manager_recorder;
  TaskManager test_manager(
      *local_store,
      *local_reference_counter,
      [this](const RayObject &object, const ObjectID &object_id) {
        stored_in_plasma.insert(object_id);
        return Status::OK();
      },
      [this](TaskSpecification &spec, uint32_t delay_ms) {
        num_retries_++;
        last_delay_ms_ = delay_ms;
      },
      [this](const TaskSpecification &spec) {
        return this->did_queue_generator_resubmit_;
      },
      capturing_push_error_callback,  // This will capture the error message
      1024 * 1024 * 1024,
      *task_event_buffer_fake_.get(),
      test_manager_recorder,
      [](const ActorID &actor_id)
          -> std::shared_ptr<ray::rpc::CoreWorkerClientInterface> { return nullptr; },
      fake_gcs_client_,
      fake_task_by_state_counter_,
      fake_total_lineage_bytes_gauge_,
      fake_task_retry_submissions_counter_,
      &task_resource_usage_metrics_,
      /*free_actor_object_callback=*/[](const ObjectID &object_id) {},
      /*set_direct_transport_metadata=*/[](const ObjectID &, const std::string &) {},
      /*free_stale_unconsumed_generator_objects_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      /*clock=*/clock_);

  // Create a task with retries enabled
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  spec.GetMutableMessage().set_max_retries(2);  // Allow 2 retries
  int num_retries = 2;

  test_manager.AddPendingTask(caller_address, spec, "", num_retries);
  ASSERT_TRUE(test_manager.IsTaskPending(spec.TaskId()));

  NodeID node_id = NodeID::FromRandom();
  WorkerID worker_id = WorkerID::FromRandom();
  test_manager.MarkDependenciesResolved(spec.TaskId());
  test_manager.MarkTaskWaitingForExecution(spec.TaskId(), node_id, worker_id);

  // Fail the task which should trigger a retry
  rpc::RayErrorInfo error_info;
  error_info.set_error_type(rpc::ErrorType::WORKER_DIED);
  error_info.set_error_message("Worker crashed during task execution");

  bool will_retry = test_manager.RetryTaskIfPossible(spec.TaskId(), error_info);
  ASSERT_TRUE(will_retry);  // Should retry

  // Verify that the expected retry message was sent to the callback
  EXPECT_NE(captured_error_message.find(
                "There are 2 retries remaining, so the task will be retried. Error:"),
            std::string::npos);
  EXPECT_NE(captured_error_message.find("Worker crashed during task execution"),
            std::string::npos);
  EXPECT_EQ(captured_error_type, "WORKER_DIED");

  // Cleanup
  test_manager.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
}

#if GTEST_HAS_STREAM_REDIRECTION
// Test that error log is printed when push_error_callback fails
TEST_F(TaskManagerTest, TestErrorLogWhenPushErrorCallbackFails) {
  using testing::internal::CaptureStderr;
  using testing::internal::GetCapturedStderr;

  // Create a TaskManager with a failing push_error_callback
  auto failing_push_error_callback = [](const JobID &job_id,
                                        const std::string &type,
                                        const std::string &error_message,
                                        double timestamp) {
    return Status::IOError("Failed to push error to driver");
  };

  auto local_reference_counter = std::make_shared<ReferenceCounter>(
      addr_,
      publisher_.get(),
      subscriber_.get(),
      /*is_node_dead=*/[this](const NodeID &) { return node_died_; },
      /*free_object_on_nodes_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      *std::make_shared<ray::observability::FakeGauge>(),
      *std::make_shared<ray::observability::FakeGauge>(),
      false);
  auto local_store =
      std::make_shared<CoreWorkerMemoryStore>(io_context_.GetIoService(), clock_);

  ray::observability::FakeRayEventRecorder test_manager_recorder;
  TaskManager test_manager(
      *local_store,
      *local_reference_counter,
      [this](const RayObject &object, const ObjectID &object_id) {
        stored_in_plasma.insert(object_id);
        return Status::OK();
      },
      [this](TaskSpecification &spec, uint32_t delay_ms) {
        num_retries_++;
        last_delay_ms_ = delay_ms;
      },
      [this](const TaskSpecification &spec) {
        return this->did_queue_generator_resubmit_;
      },
      failing_push_error_callback,  // This will fail
      1024 * 1024 * 1024,
      *task_event_buffer_fake_.get(),
      test_manager_recorder,
      [](const ActorID &actor_id)
          -> std::shared_ptr<ray::rpc::CoreWorkerClientInterface> { return nullptr; },
      fake_gcs_client_,
      fake_task_by_state_counter_,
      fake_total_lineage_bytes_gauge_,
      fake_task_retry_submissions_counter_,
      &task_resource_usage_metrics_,
      /*free_actor_object_callback=*/[](const ObjectID &object_id) {},
      /*set_direct_transport_metadata=*/[](const ObjectID &, const std::string &) {},
      /*free_stale_unconsumed_generator_objects_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      /*clock=*/clock_);

  // Create a task that will be retried
  rpc::Address caller_address;
  auto spec = CreateTaskHelper(1, {});
  spec.GetMutableMessage().set_max_retries(1);
  int num_retries = 1;

  test_manager.AddPendingTask(caller_address, spec, "", num_retries);
  ASSERT_TRUE(test_manager.IsTaskPending(spec.TaskId()));

  NodeID node_id = NodeID::FromRandom();
  WorkerID worker_id = WorkerID::FromRandom();
  test_manager.MarkDependenciesResolved(spec.TaskId());
  test_manager.MarkTaskWaitingForExecution(spec.TaskId(), node_id, worker_id);

  // Capture stderr to check for error log
  CaptureStderr();

  // Fail the task which should trigger a retry and call push_error_callback
  rpc::RayErrorInfo error_info;
  error_info.set_error_type(rpc::ErrorType::WORKER_DIED);
  error_info.set_error_message("Worker crashed during task execution");

  bool will_retry = test_manager.RetryTaskIfPossible(spec.TaskId(), error_info);
  ASSERT_TRUE(will_retry);  // Should retry

  // Get the captured stderr output
  std::string stderr_output = GetCapturedStderr();

  // Verify that the expected error log message is present
  std::string expected_log_message =
      "Failed to push error to driver for task " + spec.TaskId().Hex();
  EXPECT_NE(stderr_output.find(expected_log_message), std::string::npos);

  // Cleanup
  test_manager.FailPendingTask(spec.TaskId(), rpc::ErrorType::WORKER_DIED);
}
#endif  // GTEST_HAS_STREAM_REDIRECTION

}  // namespace core
}  // namespace ray
