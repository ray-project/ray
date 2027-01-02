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

#include "ray/core_worker/task_execution/unordered_actor_task_execution_queue.h"

#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "src/ray/protobuf/common.pb.h"

namespace ray {
namespace core {

UnorderedActorTaskExecutionQueue::UnorderedActorTaskExecutionQueue(
    instrumented_io_context &task_execution_service,
    ActorTaskExecutionArgWaiterInterface &waiter,
    worker::TaskEventBuffer &task_event_buffer,
    ray::observability::RayEventRecorderInterface &ray_task_event_recorder,
    std::shared_ptr<ConcurrencyGroupManager<BoundedExecutor>> pool_manager,
    std::shared_ptr<ConcurrencyGroupManager<FiberState>> fiber_state_manager,
    bool is_asyncio,
    int fiber_max_concurrency,
    const std::vector<ConcurrencyGroup> &concurrency_groups,
    ExecuteTaskCallback execute_task,
    CancelTaskCallback cancel_task)
    : task_execution_service_(task_execution_service),
      main_thread_id_(std::this_thread::get_id()),
      waiter_(waiter),
      task_event_buffer_(task_event_buffer),
      ray_task_event_recorder_(ray_task_event_recorder),
      pool_manager_(pool_manager),
      fiber_state_manager_(fiber_state_manager),
      execute_task_(std::move(execute_task)),
      cancel_task_(std::move(cancel_task)),
      is_asyncio_(is_asyncio) {
  if (is_asyncio_) {
    std::stringstream ss;
    ss << "Setting actor as asyncio with max_concurrency=" << fiber_max_concurrency
       << ", and defined concurrency groups are:" << std::endl;
    for (const auto &concurrency_group : concurrency_groups) {
      ss << "\t" << concurrency_group.name_ << " : "
         << concurrency_group.max_concurrency_;
    }
    RAY_LOG(INFO) << ss.str();
  }
}

void UnorderedActorTaskExecutionQueue::CancelAllQueuedTasks(const std::string &msg) {
  absl::MutexLock lock(&mu_);

  Status status = Status::SchedulingCancelled(msg);

  while (!queued_actor_tasks_.empty()) {
    auto it = queued_actor_tasks_.begin();
    cancel_task_(it->second, status);
    pending_task_id_to_is_canceled.erase(it->first);
    queued_actor_tasks_.erase(it);
  }
}

void UnorderedActorTaskExecutionQueue::Stop() {
  {
    absl::MutexLock lock(&mu_);
    stopped_ = true;
  }
  if (pool_manager_) {
    pool_manager_->Stop();
  }
  if (fiber_state_manager_) {
    fiber_state_manager_->Stop();
  }

  CancelAllQueuedTasks("Actor task execution queue stopped; canceling all queued tasks.");
}

void UnorderedActorTaskExecutionQueue::EnqueueTask(int64_t seq_no,
                                                   int64_t client_processed_up_to,
                                                   TaskToExecute task) {
  // Add and execute a task. For different attempts of the same
  // task id, if an attempt is running, the other attempt will
  // wait until the first attempt finishes so that no more
  // than one attempt of the same task run at the same time.
  // The reason why we don't run multiple attempts of the same
  // task concurrently is that it's not safe to assume user's
  // code can handle concurrent execution of the same actor method.
  RAY_CHECK(std::this_thread::get_id() == main_thread_id_);
  TaskID task_id = task.TaskID();
  bool is_stopped = false;
  bool run_task = true;
  std::optional<TaskToExecute> task_to_cancel;
  {
    absl::MutexLock lock(&mu_);
    if (stopped_) {
      is_stopped = true;
      run_task = false;
    } else if (pending_task_id_to_is_canceled.contains(task_id)) {
      // There is a previous attempt of the same task running,
      // queue the current attempt.
      run_task = false;

      auto it = queued_actor_tasks_.find(task_id);
      if (it != queued_actor_tasks_.end()) {
        // There is already an attempt of the same task queued,
        // keep the one with larger attempt number and cancel the other one.
        RAY_CHECK_NE(it->second.AttemptNumber(), task.AttemptNumber());
        if (it->second.AttemptNumber() > task.AttemptNumber()) {
          // This can happen if the PushTaskRequest arrives out of order.
          // TODO(karticam): This attempt's args-fetch IPC is in flight; its
          // eventual MarkReady will be stored in the waiter, but will never be
          // consumed. Fix the small memory leak.
          task_to_cancel = std::move(task);
        } else {
          task_to_cancel = std::move(it->second);
          queued_actor_tasks_.insert_or_assign(task_id, std::move(task));
        }
      } else {
        queued_actor_tasks_.emplace(task_id, std::move(task));
      }
    } else {
      pending_task_id_to_is_canceled.emplace(task_id, false);
      run_task = true;
    }
  }

  if (is_stopped) {
    cancel_task_(task,
                 Status::SchedulingCancelled(
                     "Actor task execution queue stopped; canceling all queued tasks."));
    return;
  }

  if (run_task) {
    RunRequest(std::move(task));
  }

  if (task_to_cancel.has_value()) {
    cancel_task_(*task_to_cancel,
                 Status::SchedulingCancelled(
                     "In favor of the same task with larger attempt number"));
  }
}

bool UnorderedActorTaskExecutionQueue::CancelTaskIfFound(TaskID task_id) {
  absl::MutexLock lock(&mu_);
  if (pending_task_id_to_is_canceled.find(task_id) !=
      pending_task_id_to_is_canceled.end()) {
    // Mark the task is canceled.
    pending_task_id_to_is_canceled[task_id] = true;
    return true;
  } else {
    return false;
  }
}

bool UnorderedActorTaskExecutionQueue::CancelIfStopped(const TaskToExecute &request) {
  {
    absl::MutexLock lock(&mu_);
    if (!stopped_) {
      return false;
    }
    pending_task_id_to_is_canceled.erase(request.TaskID());
  }
  cancel_task_(request,
               Status::SchedulingCancelled(
                   "Actor task execution queue stopped; canceling all queued tasks."));
  return true;
}

void UnorderedActorTaskExecutionQueue::RunRequestWithResolvedDependencies(
    TaskToExecute request) {
  RAY_CHECK(request.DependenciesResolved());
  // After Stop() the executors are closed (EnqueueFiber would fail its RAY_CHECK),
  // so a task that becomes runnable now is canceled.
  if (CancelIfStopped(request)) {
    return;
  }
  const auto task_id = request.TaskID();
  if (is_asyncio_) {
    // Process async actor task.
    auto fiber = fiber_state_manager_->GetExecutor(request.ConcurrencyGroupName(),
                                                   request.FunctionDescriptor());
    fiber->EnqueueFiber([this, request = std::move(request), task_id]() mutable {
      AcceptRequestOrRejectIfCanceled(task_id, request);
    });
  } else {
    // Process actor tasks.
    RAY_CHECK(pool_manager_ != nullptr);
    auto pool = pool_manager_->GetExecutor(request.ConcurrencyGroupName(),
                                           request.FunctionDescriptor());
    if (pool == nullptr) {
      AcceptRequestOrRejectIfCanceled(task_id, request);
    } else {
      pool->Post([this, request = std::move(request), task_id]() mutable {
        AcceptRequestOrRejectIfCanceled(task_id, request);
      });
    }
  }
}

void UnorderedActorTaskExecutionQueue::RunRequest(TaskToExecute request) {
  if (CancelIfStopped(request)) {
    return;
  }
  const TaskSpecification &task_spec = request.TaskSpec();
  if (!request.PendingDependencies().empty()) {
    RAY_UNUSED(task_event_buffer_.RecordTaskStatusEventIfNeeded(
        task_spec.TaskId(),
        task_spec.JobId(),
        task_spec.AttemptNumber(),
        task_spec,
        rpc::TaskStatus::PENDING_ACTOR_TASK_ARGS_FETCH,
        /* include_task_info */ false));
    worker::RecordTaskStatusEventToRecorderIfNeeded(
        ray_task_event_recorder_,
        task_spec.TaskId(),
        task_spec.JobId(),
        task_spec.AttemptNumber(),
        task_spec,
        rpc::TaskStatus::PENDING_ACTOR_TASK_ARGS_FETCH,
        task_event_buffer_.GetCurrentTimestampNanos(),
        task_event_buffer_.GetSessionName(),
        task_event_buffer_.GetNodeID(),
        /*include_task_info=*/false);
    const TaskAttempt task_attempt{task_spec.TaskId(), task_spec.AttemptNumber()};
    waiter_.OnArgsReady(task_attempt, [this, request = std::move(request)]() mutable {
      RAY_CHECK_EQ(std::this_thread::get_id(), main_thread_id_);

      const TaskSpecification &task = request.TaskSpec();
      RAY_UNUSED(task_event_buffer_.RecordTaskStatusEventIfNeeded(
          task.TaskId(),
          task.JobId(),
          task.AttemptNumber(),
          task,
          rpc::TaskStatus::PENDING_ACTOR_TASK_ORDERING_OR_CONCURRENCY,
          /* include_task_info */ false));
      worker::RecordTaskStatusEventToRecorderIfNeeded(
          ray_task_event_recorder_,
          task.TaskId(),
          task.JobId(),
          task.AttemptNumber(),
          task,
          rpc::TaskStatus::PENDING_ACTOR_TASK_ORDERING_OR_CONCURRENCY,
          task_event_buffer_.GetCurrentTimestampNanos(),
          task_event_buffer_.GetSessionName(),
          task_event_buffer_.GetNodeID(),
          /*include_task_info=*/false);

      request.MarkDependenciesResolved();
      RunRequestWithResolvedDependencies(std::move(request));
    });
  } else {
    RAY_UNUSED(task_event_buffer_.RecordTaskStatusEventIfNeeded(
        task_spec.TaskId(),
        task_spec.JobId(),
        task_spec.AttemptNumber(),
        task_spec,
        rpc::TaskStatus::PENDING_ACTOR_TASK_ORDERING_OR_CONCURRENCY,
        /* include_task_info */ false));
    worker::RecordTaskStatusEventToRecorderIfNeeded(
        ray_task_event_recorder_,
        task_spec.TaskId(),
        task_spec.JobId(),
        task_spec.AttemptNumber(),
        task_spec,
        rpc::TaskStatus::PENDING_ACTOR_TASK_ORDERING_OR_CONCURRENCY,
        task_event_buffer_.GetCurrentTimestampNanos(),
        task_event_buffer_.GetSessionName(),
        task_event_buffer_.GetNodeID(),
        /*include_task_info=*/false);
    request.MarkDependenciesResolved();
    RunRequestWithResolvedDependencies(std::move(request));
  }
}

void UnorderedActorTaskExecutionQueue::AcceptRequestOrRejectIfCanceled(
    TaskID task_id, TaskToExecute &request) {
  bool is_canceled = false;
  {
    absl::MutexLock lock(&mu_);
    auto it = pending_task_id_to_is_canceled.find(task_id);
    if (it != pending_task_id_to_is_canceled.end()) {
      is_canceled = it->second;
    }
  }

  // Accept can be very long, and we shouldn't hold a lock.
  if (is_canceled) {
    cancel_task_(request,
                 Status::SchedulingCancelled("Task is canceled before it is scheduled."));
  } else {
    execute_task_(request);
  }

  std::optional<TaskToExecute> request_to_run;
  std::optional<TaskToExecute> request_to_cancel;
  {
    absl::MutexLock lock(&mu_);
    auto it = queued_actor_tasks_.find(task_id);
    if (it != queued_actor_tasks_.end()) {
      if (stopped_) {
        request_to_cancel = std::move(it->second);
        queued_actor_tasks_.erase(it);
        pending_task_id_to_is_canceled.erase(task_id);
      } else {
        request_to_run = std::move(it->second);
        queued_actor_tasks_.erase(it);
      }
    } else {
      pending_task_id_to_is_canceled.erase(task_id);
    }
  }

  if (request_to_cancel.has_value()) {
    cancel_task_(*request_to_cancel,
                 Status::SchedulingCancelled(
                     "Actor task execution queue stopped; canceling all queued tasks."));
  } else if (request_to_run.has_value()) {
    task_execution_service_.post(
        [this, request = std::move(*request_to_run)]() mutable {
          RunRequest(std::move(request));
        },
        "UnorderedActorTaskExecutionQueue.RunRequest");
  }
}

}  // namespace core
}  // namespace ray
