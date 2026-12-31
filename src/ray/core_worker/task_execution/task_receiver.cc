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

#include "ray/core_worker/task_execution/task_receiver.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "ray/core_worker/common.h"
#include "ray/core_worker/task_execution/common.h"
#include "ray/core_worker/task_execution/ordered_actor_task_execution_queue.h"
#include "ray/core_worker/task_execution/unordered_actor_task_execution_queue.h"

namespace ray {
namespace core {

void TaskReceiver::HandleTaskExecutionResult(
    Status status,
    const TaskSpecification &task_spec,
    const TaskExecutionResult &result,
    const rpc::SendReplyCallback &send_reply_callback,
    rpc::PushTaskReply *reply) {
  reply->set_is_retryable_error(result.is_retryable_error);
  reply->set_is_application_error(!result.application_error.empty());
  std::string task_execution_error;

  if (!result.application_error.empty()) {
    task_execution_error = "User exception:\n" + result.application_error;
  }
  if (!status.ok()) {
    if (!task_execution_error.empty()) {
      task_execution_error += "\n\n";
    }
    task_execution_error += "System error:\n" + status.ToString();
  }

  if (!task_execution_error.empty()) {
    reply->set_task_execution_error(task_execution_error);
  }

  for (const auto &it : result.streaming_generator_returns) {
    const auto &object_id = it.first;
    bool is_plasma_object = it.second;
    auto return_id_proto = reply->add_streaming_generator_return_ids();
    return_id_proto->set_object_id(object_id.Binary());
    return_id_proto->set_is_plasma_object(is_plasma_object);
  }
  if (result.streaming_generator_completion_error != nullptr) {
    // Reported out of band so the generator's return object keeps its None completion
    // value. Whether to act on it is decided by TaskManager::CompletePendingTask, which
    // ignores it unless the task already has a successful execution, i.e. for a replay.
    SerializeReturnObject(task_spec.ReturnId(0),
                          result.streaming_generator_completion_error,
                          reply->mutable_streaming_generator_completion_error());
  }

  bool objects_valid = result.return_objects.size() == task_spec.NumReturns();
  size_t empty_object_idx = 0;
  for (size_t i = 0; i < result.return_objects.size(); i++) {
    if (result.return_objects[i].second == nullptr) {
      objects_valid = false;
      empty_object_idx = i;
    }
  }

  if (objects_valid) {
    if (task_spec.ReturnsDynamic()) {
      size_t num_dynamic_returns_expected = task_spec.DynamicReturnIds().size();
      if (num_dynamic_returns_expected > 0) {
        RAY_CHECK(result.dynamic_return_objects.size() == num_dynamic_returns_expected)
            << "Expected " << num_dynamic_returns_expected
            << " dynamic returns, but task generated "
            << result.dynamic_return_objects.size();
      }
    } else {
      RAY_CHECK(result.dynamic_return_objects.size() == 0)
          << "Task with static num_returns returned "
          << result.dynamic_return_objects.size() << " objects dynamically";
    }
    for (const auto &dynamic_return : result.dynamic_return_objects) {
      auto return_object_proto = reply->add_dynamic_return_objects();
      SerializeReturnObject(
          dynamic_return.first, dynamic_return.second, return_object_proto);
    }
    for (size_t i = 0; i < result.return_objects.size(); i++) {
      const auto &return_object = result.return_objects[i];
      auto return_object_proto = reply->add_return_objects();
      SerializeReturnObject(
          return_object.first, return_object.second, return_object_proto);
    }

    if (task_spec.IsActorCreationTask()) {
      concurrency_groups_ = task_spec.ConcurrencyGroups();
      if (is_asyncio_) {
        fiber_state_manager_ = std::make_shared<ConcurrencyGroupManager<FiberState>>(
            concurrency_groups_, fiber_max_concurrency_, initialize_thread_callback_);
      } else {
        const int default_max_concurrency = task_spec.MaxActorConcurrency();
        pool_manager_ = std::make_shared<ConcurrencyGroupManager<BoundedExecutor>>(
            concurrency_groups_, default_max_concurrency, initialize_thread_callback_);
      }

      if (status.IsCreationTaskError()) {
        RAY_LOG(WARNING) << "Actor creation task finished with errors, task_id: "
                         << task_spec.TaskId()
                         << ", actor_id: " << task_spec.ActorCreationId()
                         << ", status: " << status;
      } else {
        if (!result.actor_repr_name.empty()) {
          reply->set_actor_repr_name(result.actor_repr_name);
        }
        RAY_LOG(INFO) << "Actor creation task finished, task_id: " << task_spec.TaskId()
                      << ", actor_id: " << task_spec.ActorCreationId()
                      << ", actor_repr_name: " << result.actor_repr_name;
      }
    }
  }
  RAY_CHECK(!status.IsTimedOut())
      << "Timeout unexpected! We assume calls to the raylet don't timeout!";
  if (status.IsIntentionalSystemExit() || status.IsUnexpectedSystemExit() ||
      status.IsCreationTaskError() || status.IsInterrupted() || status.IsIOError() ||
      status.IsDisconnected()) {
    reply->set_worker_exiting(true);
    if (objects_valid) {
      send_reply_callback(Status::OK(), nullptr, nullptr);
    } else {
      send_reply_callback(status, nullptr, nullptr);
    }
  } else {
    RAY_CHECK_OK(status);
    RAY_CHECK(objects_valid) << task_spec.NumReturns() << " return objects expected, "
                             << result.return_objects.size()
                             << " returned. Object at idx " << empty_object_idx
                             << " was not stored.";
    send_reply_callback(Status::OK(), nullptr, nullptr);
  }
}

void TaskReceiver::BeginActorTaskArgsFetch(const rpc::PushTaskRequest &request) {
  RAY_CHECK_EQ(request.task_spec().type(), TaskType::ACTOR_TASK)
      << "BeginActorTaskArgsFetch must only be called for actor tasks";

  // Copy rather than move since `request` needs task_spec further down
  TaskSpecification task_spec(request.task_spec());
  const auto dependencies = task_spec.GetDependencies();
  if (dependencies.empty()) {
    return;
  }
  // The waiter keys this fetch by (task_id, attempt_number). This is safe because
  // the executor receives a given (task_id, attempt_number) at most once per actor
  // lifecycle:
  // 1. each attempt is popped from the submit queue and sent exactly once
  // 2. PushTask is not retried at the gRPC layer
  // 3. Every resubmission (retry lineage reconstruction, or reconnect) increments the
  // attempt number.
  // So no two BeginArgsFetch/MarkReady calls ever collide on the same key.
  waiter_.BeginArgsFetch(dependencies,
                         task_spec.GetDependencyIsMove(),
                         TaskAttempt{task_spec.TaskId(), task_spec.AttemptNumber()});
}

void TaskReceiver::QueueTaskForExecution(rpc::PushTaskRequest request,
                                         rpc::PushTaskReply *reply,
                                         rpc::SendReplyCallback send_reply_callback) {
  TaskSpecification task_spec =
      TaskSpecification(std::move(*request.mutable_task_spec()));
  if (stopping_) {
    reply->set_was_cancelled_before_running(true);
    if (task_spec.IsActorTask()) {
      reply->set_worker_exiting(true);
    }
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }

  // Only assign resources for non-actor tasks. Actor tasks inherit the resources
  // assigned at initial actor creation time.
  std::optional<ResourceMappingType> resource_ids;
  if (!task_spec.IsActorTask()) {
    resource_ids.emplace();
    for (auto &mapping : *request.mutable_resource_mapping()) {
      std::vector<std::pair<int64_t, double>> rids;
      rids.reserve(mapping.resource_ids().size());
      for (const auto &ids : mapping.resource_ids()) {
        rids.emplace_back(ids.index(), ids.quantity());
      }
      resource_ids->emplace(std::move(*mapping.mutable_name()), std::move(rids));
    }
  }

  if (task_spec.IsActorCreationTask()) {
    SetupActor(task_spec.IsAsyncioActor(),
               task_spec.MaxActorConcurrency(),
               task_spec.AllowOutOfOrderExecution());
    normal_task_execution_queue_->EnqueueTask(
        TaskToExecute(std::move(task_spec),
                      std::move(resource_ids),
                      reply,
                      std::move(send_reply_callback)));
  } else if (task_spec.IsActorTask()) {
    const auto caller_worker_id = task_spec.CallerWorkerId();
    std::shared_ptr<ActorTaskExecutionQueueInterface> queue;
    bool new_caller = false;
    {
      absl::MutexLock lock(&actor_queues_mutex_);
      auto [it, inserted] = actor_task_execution_queues_.try_emplace(caller_worker_id);
      new_caller = inserted;
      if (new_caller) {
        if (allow_out_of_order_execution_) {
          it->second =
              std::make_shared<UnorderedActorTaskExecutionQueue>(task_execution_service_,
                                                                 waiter_,
                                                                 task_event_buffer_,
                                                                 ray_task_event_recorder_,
                                                                 pool_manager_,
                                                                 fiber_state_manager_,
                                                                 is_asyncio_,
                                                                 fiber_max_concurrency_,
                                                                 concurrency_groups_,
                                                                 execute_task_callback_,
                                                                 cancel_task_callback_);
        } else {
          it->second = std::make_shared<OrderedActorTaskExecutionQueue>(
              task_execution_service_,
              waiter_,
              task_event_buffer_,
              ray_task_event_recorder_,
              pool_manager_,
              RayConfig::instance().actor_scheduling_queue_max_reorder_wait_seconds(),
              execute_task_callback_,
              cancel_task_callback_);
        }
      }
      queue = it->second;
    }
    if (new_caller) {
      watch_actor_caller_(caller_worker_id);
    }
    queue->EnqueueTask(request.sequence_number(),
                       request.client_processed_up_to(),
                       TaskToExecute(std::move(task_spec),
                                     std::move(resource_ids),
                                     reply,
                                     std::move(send_reply_callback)));
  } else {
    normal_task_execution_queue_->EnqueueTask(
        TaskToExecute(std::move(task_spec),
                      std::move(resource_ids),
                      reply,
                      std::move(send_reply_callback)));
  }
}

void TaskReceiver::ExecuteTask(TaskToExecute &task) {
  TaskExecutionResult result;
  auto status = task_handler_(task.TaskSpec(),
                              std::move(task.resource_ids()),
                              &result.return_objects,
                              &result.dynamic_return_objects,
                              &result.streaming_generator_returns,
                              &result.streaming_generator_completion_error,
                              task.reply()->mutable_borrowed_refs(),
                              &result.is_retryable_error,
                              &result.actor_repr_name,
                              &result.application_error);

  HandleTaskExecutionResult(
      status, task.TaskSpec(), result, task.send_reply_callback(), task.reply());
}

void TaskReceiver::CancelTask(const TaskToExecute &task, const Status &status) {
  const TaskSpecification &task_spec = task.TaskSpec();
  if (task_spec.IsActorTask()) {
    // If task cancelation is due to worker shutdown, propagate that information
    // to the submitter.
    if (stopping_) {
      task.reply()->set_worker_exiting(true);
      task.reply()->set_was_cancelled_before_running(true);
      task.send_reply_callback()(Status::OK(), nullptr, nullptr);
    } else {
      task.send_reply_callback()(status, nullptr, nullptr);
    }
  } else {
    task.reply()->set_was_cancelled_before_running(true);
    task.send_reply_callback()(status, nullptr, nullptr);
  }
}

void TaskReceiver::ExecuteQueuedNormalTasks() {
  normal_task_execution_queue_->ExecuteQueuedTasks();
}

bool TaskReceiver::CancelQueuedActorTask(const WorkerID &caller_worker_id,
                                         const TaskID &task_id) {
  std::shared_ptr<ActorTaskExecutionQueueInterface> queue;
  {
    absl::MutexLock lock(&actor_queues_mutex_);
    auto it = actor_task_execution_queues_.find(caller_worker_id);
    if (it != actor_task_execution_queues_.end()) {
      queue = it->second;
    }
  }
  return queue != nullptr && queue->CancelTaskIfFound(task_id);
}

void TaskReceiver::OnActorCallerDied(const WorkerID &caller_worker_id) {
  if (stopping_) {
    return;
  }
  dead_actor_callers_.insert(caller_worker_id);
  ReclaimDeadActorQueues();
  if (!dead_actor_callers_.empty() && !actor_queue_reclaimer_) {
    actor_queue_reclaimer_ = PeriodicalRunner::Create(task_execution_service_);
    actor_queue_reclaimer_->RunFnPeriodically([this]() { ReclaimDeadActorQueues(); },
                                              /*period_ms=*/1000,
                                              "TaskReceiver.ReclaimDeadActorQueues");
  }
}

void TaskReceiver::ReclaimDeadActorQueues() {
  if (stopping_) {
    actor_queue_reclaimer_.reset();
    return;
  }
  {
    absl::MutexLock lock(&actor_queues_mutex_);
    for (auto caller = dead_actor_callers_.begin();
         caller != dead_actor_callers_.end();) {
      auto queue = actor_task_execution_queues_.find(*caller);
      if (queue == actor_task_execution_queues_.end()) {
        dead_actor_callers_.erase(caller++);
      } else if (queue->second.use_count() == 1 && queue->second->Empty()) {
        // The map owns the only reference, so nothing is using the queue on
        // a pool thread or fiber. Do not stop the actor-wide executors here.
        actor_task_execution_queues_.erase(queue);
        dead_actor_callers_.erase(caller++);
      } else {
        ++caller;
      }
    }
  }
  if (dead_actor_callers_.empty()) {
    actor_queue_reclaimer_.reset();
  }
}

bool TaskReceiver::CancelQueuedNormalTask(TaskID task_id) {
  // Look up the task to be canceled in the queue of normal tasks. If it is found and
  // removed successfully, return true.
  return normal_task_execution_queue_->CancelTaskIfFound(task_id);
}

void TaskReceiver::SetupActor(bool is_asyncio,
                              int fiber_max_concurrency,
                              bool allow_out_of_order_execution) {
  RAY_CHECK(fiber_max_concurrency_ == 0)
      << "SetupActor should only be called at most once.";
  // Note: It's possible to have allow_out_of_order_execution as false but max_concurrency
  // > 1, from the C++ / Java API's.
  RAY_CHECK(is_asyncio ? allow_out_of_order_execution : true)
      << "allow_out_of_order_execution must be true if is_asyncio is true";
  is_asyncio_ = is_asyncio;
  fiber_max_concurrency_ = fiber_max_concurrency;
  allow_out_of_order_execution_ = allow_out_of_order_execution;
}

void TaskReceiver::RunOnActorExecutor(const std::string &concurrency_group,
                                      std::function<void()> fn) {
  if (stopping_) {
    return;
  }
  if (is_asyncio_) {
    fiber_state_manager_
        ->GetExecutor(concurrency_group, FunctionDescriptorBuilder::Empty())
        ->EnqueueFiber(std::move(fn));
    return;
  }
  std::shared_ptr<BoundedExecutor> pool =
      pool_manager_->GetExecutor(concurrency_group, FunctionDescriptorBuilder::Empty());
  if (pool == nullptr) {
    fn();
  } else {
    pool->Post(std::move(fn));
  }
}

void TaskReceiver::Stop() {
  if (stopping_.exchange(true)) {
    return;
  }
  std::vector<std::shared_ptr<ActorTaskExecutionQueueInterface>> actor_queues;
  {
    absl::MutexLock lock(&actor_queues_mutex_);
    actor_queues.reserve(actor_task_execution_queues_.size());
    for (const auto &[_, queue] : actor_task_execution_queues_) {
      actor_queues.push_back(queue);
    }
  }
  if (actor_queues.empty()) {
    pool_manager_->Stop();
    if (fiber_state_manager_) {
      fiber_state_manager_->Stop();
    }
  } else {
    for (const auto &queue : actor_queues) {
      queue->Stop();
    }
  }
  if (normal_task_execution_queue_) {
    normal_task_execution_queue_->Stop();
  }
}

}  // namespace core
}  // namespace ray
