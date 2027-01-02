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

#pragma once

#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/synchronization/mutex.h"
#include "ray/common/id.h"
#include "ray/common/task/task_spec.h"
#include "ray/core_worker/task_event_buffer.h"
#include "ray/core_worker/task_execution/actor_task_execution_queue_interface.h"
#include "ray/core_worker/task_execution/common.h"
#include "ray/core_worker/task_execution/concurrency_group_manager.h"
#include "ray/core_worker/task_execution/fiber.h"
#include "ray/core_worker/task_execution/thread_pool.h"
#include "ray/rpc/rpc_callback_types.h"

namespace ray {
namespace core {

/// Schedules actor tasks as soon as their dependencies are resolved.
/// Does not guarantee that tasks are executed in submission order.
class UnorderedActorTaskExecutionQueue : public ActorTaskExecutionQueueInterface {
 public:
  UnorderedActorTaskExecutionQueue(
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
      CancelTaskCallback cancel_task);

  void Stop() override;

  void EnqueueTask(int64_t seq_no,
                   int64_t client_processed_up_to,
                   TaskToExecute task) override;

  /// Cancel the actor task in the queue.
  /// Tasks are in the queue if it is either queued, or executing.
  /// Return true if a task is in the queue. False otherwise.
  /// This method has to be THREAD-SAFE.
  bool CancelTaskIfFound(TaskID task_id) override;

 private:
  void CancelAllQueuedTasks(const std::string &msg);

  void RunRequest(TaskToExecute request);

  void RunRequestWithResolvedDependencies(TaskToExecute request);

  /// If Stop() has run, remove the task's pending entry, cancel it outside mu_, and
  /// return true.
  bool CancelIfStopped(const TaskToExecute &request);

  /// Accept the given TaskToExecute or reject it if a task id is canceled via
  /// CancelTaskIfFound.
  void AcceptRequestOrRejectIfCanceled(TaskID task_id, TaskToExecute &request);

  instrumented_io_context &task_execution_service_;
  /// The id of the thread that constructed this scheduling queue.
  std::thread::id main_thread_id_;
  ActorTaskExecutionArgWaiterInterface &waiter_;
  worker::TaskEventBuffer &task_event_buffer_;
  /// Records task events to the event aggregator.
  ray::observability::RayEventRecorderInterface &ray_task_event_recorder_;
  /// If concurrent calls are allowed, holds the pools for executing these tasks.
  std::shared_ptr<ConcurrencyGroupManager<BoundedExecutor>> pool_manager_;
  /// Manage the running fiber states of actors in this worker. It works with
  /// python asyncio if this is an asyncio actor.
  std::shared_ptr<ConcurrencyGroupManager<FiberState>> fiber_state_manager_;
  /// Callbacks used to execute a queued task or reply that it's canceled.
  ExecuteTaskCallback execute_task_;
  CancelTaskCallback cancel_task_;
  /// Whether we should enqueue requests into asyncio pool. Setting this to true
  /// will instantiate all tasks as fibers that can be yielded.
  bool is_asyncio_ = false;
  /// Mutext to protect attributes used for thread safe APIs.
  absl::Mutex mu_;
  /// This stores all the tasks that have previous attempts that are pending.
  /// They are queued and will be executed after the previous attempt finishes.
  /// This can happen if transient network error happens after an actor
  /// task is submitted and received by the actor and the caller retries
  /// the same task.
  absl::flat_hash_map<TaskID, TaskToExecute> queued_actor_tasks_ ABSL_GUARDED_BY(mu_);
  /// A map of actor task IDs -> is_canceled.
  // Pending means tasks are queued or running.
  absl::flat_hash_map<TaskID, bool> pending_task_id_to_is_canceled ABSL_GUARDED_BY(mu_);
  /// Set by Stop(). Tasks that become runnable afterwards are canceled.
  bool stopped_ ABSL_GUARDED_BY(mu_) = false;

  FRIEND_TEST(UnorderedActorTaskExecutionQueueTest, TestSameTaskMultipleAttempts);
  FRIEND_TEST(UnorderedActorTaskExecutionQueueTest,
              TestSameTaskMultipleAttemptsCancellation);
  FRIEND_TEST(UnorderedActorTaskExecutionQueueTest,
              StopCancelsQueuedRetryWhilePreviousAttemptRunning);
  FRIEND_TEST(UnorderedActorTaskExecutionQueueTest,
              EnqueueAfterStopWithPendingAttemptCancelsWithoutLeak);
};

}  // namespace core
}  // namespace ray
