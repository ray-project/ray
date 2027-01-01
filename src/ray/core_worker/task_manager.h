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

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_map.h"
#include "absl/synchronization/mutex.h"
#include "ray/common/id.h"
#include "ray/common/ray_object.h"
#include "ray/common/status.h"
#include "ray/core_worker/core_worker_options.h"
#include "ray/core_worker/reference_counter_interface.h"
#include "ray/core_worker/store_provider/memory_store/memory_store.h"
#include "ray/core_worker/task_event_buffer.h"
#include "ray/core_worker/task_manager_interface.h"
#include "ray/core_worker/task_resource_usage_metrics.h"
#include "ray/core_worker_rpc_client/core_worker_client_interface.h"
#include "ray/gcs_rpc_client/gcs_client.h"
#include "ray/observability/metric_interface.h"
#include "ray/util/clock.h"
#include "ray/util/counter_map.h"
#include "ray/util/exponential_backoff.h"
#include "src/ray/protobuf/common.pb.h"
#include "src/ray/protobuf/core_worker.pb.h"
#include "src/ray/protobuf/gcs.pb.h"

namespace ray {
namespace core {

/**
 * Compute the retry delay for a failed task based on the error type and attempt number.
 * OOM errors use exponential backoff with task_oom_retry_delay_base_ms.
 * ACTOR_UNAVAILABLE errors use exponential backoff with a configurable base and cap.
 * All other errors use the flat task_retry_delay_ms.
 *
 * \param[in] attempt_number Zero-based retry attempt index used for exponential
 * backoff.
 * \param[in] error_type The error that caused the task to fail.
 * \return Delay in milliseconds before the next retry.
 */
inline uint32_t GetTaskRetryDelayMs(uint64_t attempt_number, rpc::ErrorType error_type) {
  if (error_type == rpc::ErrorType::OUT_OF_MEMORY) {
    return ExponentialBackoff::GetBackoffMs(
        attempt_number, ::RayConfig::instance().task_oom_retry_delay_base_ms());
  } else if (error_type == rpc::ErrorType::ACTOR_UNAVAILABLE) {
    return ExponentialBackoff::GetBackoffMs(
        attempt_number,
        ::RayConfig::instance().task_actor_unavailable_retry_delay_base_ms(),
        ::RayConfig::instance().task_actor_unavailable_retry_max_delay_ms());
  } else {
    return ::RayConfig::instance().task_retry_delay_ms();
  }
}

class ActorManager;

using TaskStatusCounter = CounterMap<std::tuple<std::string, rpc::TaskStatus, bool>>;
using PutInLocalPlasmaCallback =
    std::function<Status(const RayObject &object, const ObjectID &object_id)>;
using AsyncRetryTaskCallback =
    std::function<void(TaskSpecification &spec, uint32_t delay_ms)>;
using ReconstructObjectCallback = std::function<void(const ObjectID &object_id)>;
using PushErrorCallback = std::function<Status(const JobID &job_id,
                                               const std::string &type,
                                               const std::string &error_message,
                                               double timestamp)>;
using ExecutionSignalCallback = std::function<void(Status)>;
using ConsumptionUpdateCallback = std::function<void(Status, int64_t)>;
// Callback to asynchronously free an object's copies on the given set of nodes.
using FreeObjectOnNodesCallback = std::function<void(
    const ObjectID &object_id, const absl::flat_hash_set<NodeID> &locations)>;

/**
 * When the streaming generator tasks are submitted,
 * the intermediate return objects are streamed
 * back to the task manager.
 * This class manages the references of intermediately
 * streamed object references.
 *
 * The API is not thread-safe.
 */
class ObjectRefStream {
 public:
  explicit ObjectRefStream(ObjectID generator_id)
      : generator_task_id_(generator_id.TaskId()),
        generator_id_(std::move(generator_id)) {}

  /**
   * Asynchronously read object reference of the next index.
   *
   * \param[out] object_id_out The next object ID from the stream.
   * Nil ID is returned if the next index hasn't been written.
   * \return ObjectRefEndOfStream if the cursor has reached EOF. Ok otherwise.
   */
  Status TryReadNextItem(ObjectID *object_id_out);

  /**
   * Advance the stream by num_items without checking whether each item has
   * already been written to the stream.
   *
   * This is intended for callers that have already waited on deterministic
   * generated ObjectIDs and need to mark those indexes as consumed.
   *
   * \param[in] num_items The number of indexes to advance past, starting from
   * the current head of the stream.
   * \param[out] consumed_object_ids Appended with all object ids actually
   * advanced past, including EOF-region refs. The caller is responsible for
   * releasing the owner-side references held for these objects.
   * \return InvalidArgument if the last requested ref is not ready, or if the
   * requested range would exceed max_num_generator_returns. Ok otherwise.
   */
  Status TryReadNextItems(int64_t num_items, std::vector<ObjectID> *consumed_object_ids);

  /**
   * Return True if the cursor has reached or passed EOF. False otherwise.
   */
  bool IsFinished() const;

  std::pair<ObjectID, bool> PeekNextItem();

  /**
   * Read multiple upcoming indexes without consuming them.
   *
   * Returned refs start at the next unconsumed index and are deterministic.
   *
   * \param[in] num_items The number of indexes to peek at, starting from the
   * current head of the stream.
   * \return A list of num_items object ids for the next indexes, each paired
   * with a bool indicating whether the corresponding index has been written to
   * the stream.
   */
  std::vector<std::pair<ObjectID, bool>> PeekNextItems(int64_t num_items);

  /**
   * Return True if the item_index is already consumed.
   */
  bool IsObjectConsumed(int64_t item_index) const;

  /**
   * Insert the object id to the stream of an index item_index.
   *
   * If the item_index has been already read (by TryReadNextItem),
   * the write request will be ignored. If the item_index has been
   * already written, it will be no-op. It doesn't override.
   *
   * \param[in] object_id The object id that will be read at index item_index.
   * \param[in] item_index The index where the object id will be written.
   * If -1 is given, it means an index is not known yet. In this case,
   * the ref will be temporarily written until it is written with an index.
   * \return True if the ref is written to a stream. False otherwise.
   */
  bool InsertToStream(const ObjectID &object_id, int64_t item_index);

  /**
   * Sometimes, index of the object ID is not known.
   *
   * In this case, we should temporarily write the object ref to the
   * stream until it is written with an index.
   *
   * In the following scenario, the API will be no-op because
   * it means the object ID was already written with an index.
   * - If the object ID is already consumed.
   * - If the object ID is already written with an index.
   *
   * \param[in] object_id The temporarily written object id.
   * \return True if object ID is temporarily written. False otherwise.
   */
  bool TemporarilyInsertToStreamIfNeeded(const ObjectID &object_id);

  /**
   * Mark that after a given item_index, the stream cannot be written anymore.
   *
   * \param[in] item_index The item index for the end of the stream. The
   * caller should pass 1 past the highest index that the generator is
   * guaranteed to return. The EOF index will be set to the max of this index
   * and the next index for the caller to consume.
   * \param[in] end_of_stream_error The object written to every EOF-region ref
   * (the sentinel and any refs peeked past EOF). END_OF_STREAMING_GENERATOR for
   * a clean completion; the real terminal error (TASK_CANCELLED, ACTOR_DIED, or
   * a serialized RayTaskError for a task that failed before reporting a stream
   * item) otherwise. Recorded once, on the first call (first-writer-wins,
   * matching the end_of_stream_index_ guard below).
   * \param[out] object_ids_to_eof The ObjectIDs that should be marked with the
   * EOF sentinel. This includes the EOF index itself and any already-peeked
   * refs after EOF.
   */
  void MarkEndOfStream(int64_t item_index,
                       RayObject end_of_stream_error,
                       std::vector<ObjectID> *object_ids_to_eof);

  /**
   * Pop all ObjectIDs that are not read yet via
   * TryReadNextItem.
   *
   * \return A list of object IDs that are not read yet.
   */
  std::vector<ObjectID> PopUnconsumedItems();

  /**
   * \return Index of the last consumed item, -1 if nothing is consumed yet.
   */
  int64_t LastConsumedIndex() const { return next_index_ - 1; }

  int64_t EofIndex() const { return end_of_stream_index_; }

  /**
   * \brief The object written to every EOF-region ref, recorded by
   * MarkEndOfStream.
   *
   * Only valid once the stream has been ended (EofIndex() != -1).
   *
   * \return The terminal RayObject for EOF-region refs.
   */
  const RayObject &EndOfStreamError() const { return *end_of_stream_error_; }

  /**
   * Total number of object that's written to the stream
   */
  int64_t TotalNumObjectWritten() const { return total_num_object_written_; }
  int64_t TotalNumObjectConsumed() const { return total_num_object_consumed_; }

  /**
   * Whether the caller has requested deletion of this stream (i.e. the
   * language-frontend generator went out of scope). The stream may still be
   * retained after this point until EOF is written and the lineage of its
   * consumed returns goes out of scope.
   */
  void MarkCallerDeleted() { caller_deleted_ = true; }
  bool IsCallerDeleted() const { return caller_deleted_; }

  /// Record that a reported return was stored in plasma. These are the returns
  /// that can be lost (e.g. their node dies) and must be failed if the generator
  /// task fails before its first completion recorded them on the task spec.
  /// Inline returns live in the owner's memory store and are not lost this way.
  void MarkReportedInPlasma(const ObjectID &object_id) {
    reported_plasma_refs_.insert(object_id);
  }
  std::vector<ObjectID> GetReportedPlasmaRefs() const {
    return {reported_plasma_refs_.begin(), reported_plasma_refs_.end()};
  }

 private:
  ObjectID GetObjectRefAtIndex(int64_t generator_index) const;
  bool IsObjectRefAfterEndOfStream(const ObjectID &object_id) const;

  TaskID generator_task_id_;
  ObjectID generator_id_;

  /// Refs that are temporarily owned. It means a ref is
  /// written to a stream, but index is not known yet.
  absl::flat_hash_set<ObjectID> temporarily_owned_refs_;
  // A set of refs that's already written to a stream -> size of the object.
  absl::flat_hash_set<ObjectID> refs_written_to_stream_;
  /// Reported returns that were stored in plasma (and can therefore be lost).
  /// See MarkReportedInPlasma.
  absl::flat_hash_set<ObjectID> reported_plasma_refs_;
  /// The last index of the stream.
  /// item_index < last will contain object references.
  /// If -1, that means the stream hasn't reached to EoF.
  int64_t end_of_stream_index_ = -1;
  /// The object written to every EOF-region ref. END_OF_STREAMING_GENERATOR for
  /// a clean completion; the real terminal error (TASK_CANCELLED, ACTOR_DIED, a
  /// serialized RayTaskError, ...) otherwise. Built and recorded once, when
  /// end_of_stream_index_ is first set.
  std::optional<RayObject> end_of_stream_error_;
  /// The next index of the stream. Bulk consumers may advance this past
  /// end_of_stream_index_ after consuming EOF-region refs that were already
  /// returned by PeekNextItems.
  int64_t next_index_ = 0;
  /// The maximum index that we have seen from the executor. We need to track
  /// this in case the first execution fails mid-generator, and the second task
  /// ends with fewer returns. Then, we mark one past this index as the end of
  /// the stream.
  int64_t max_index_seen_ = -1;
  /// The total number of the objects that are written to stream.
  int64_t total_num_object_written_{};
  /// The total number of the objects that are consumed from stream.
  int64_t total_num_object_consumed_{};
  /// Set once the caller requests deletion of the stream (the generator went
  /// out of scope). Used to decide whether a backpressured executor should be
  /// released while the stream is still retained. See MarkCallerDeleted.
  bool caller_deleted_ = false;
};

class TaskManager : public TaskManagerInterface {
 public:
  TaskManager(
      CoreWorkerMemoryStore &in_memory_store,
      ReferenceCounterInterface &reference_counter,
      PutInLocalPlasmaCallback put_in_local_plasma_callback,
      AsyncRetryTaskCallback async_retry_task_callback,
      std::function<bool(const TaskSpecification &spec)> queue_generator_resubmit,
      PushErrorCallback push_error_callback,
      int64_t max_lineage_bytes,
      worker::TaskEventBuffer &task_event_buffer,
      ray::observability::RayEventRecorderInterface &ray_task_event_recorder,
      std::function<std::optional<std::shared_ptr<rpc::CoreWorkerClientInterface>>(
          const ActorID &)> get_actor_rpc_client_callback,
      std::shared_ptr<gcs::GcsClient> gcs_client,
      ray::observability::MetricInterface &task_by_state_counter,
      ray::observability::MetricInterface &total_lineage_bytes_gauge,
      ray::observability::MetricInterface &task_retry_submissions_counter,
      TaskResourceUsageMetrics *task_resource_usage_metrics,
      FreeActorObjectCallback free_actor_object_callback,
      SetDirectTransportMetadata set_direct_transport_metadata,
      FreeObjectOnNodesCallback free_stale_unconsumed_generator_objects_async,
      ClockInterface &clock)
      : in_memory_store_(in_memory_store),
        reference_counter_(reference_counter),
        put_in_local_plasma_callback_(std::move(put_in_local_plasma_callback)),
        async_retry_task_callback_(std::move(async_retry_task_callback)),
        queue_generator_resubmit_(std::move(queue_generator_resubmit)),
        push_error_callback_(std::move(push_error_callback)),
        max_lineage_bytes_(max_lineage_bytes),
        task_event_buffer_(task_event_buffer),
        ray_task_event_recorder_(ray_task_event_recorder),
        get_actor_rpc_client_callback_(std::move(get_actor_rpc_client_callback)),
        gcs_client_(std::move(gcs_client)),
        task_by_state_counter_(task_by_state_counter),
        total_lineage_bytes_gauge_(total_lineage_bytes_gauge),
        task_retry_submissions_counter_(task_retry_submissions_counter),
        task_resource_usage_metrics_(task_resource_usage_metrics),
        free_actor_object_callback_(std::move(free_actor_object_callback)),
        set_direct_transport_metadata_(std::move(set_direct_transport_metadata)),
        free_stale_unconsumed_generator_objects_async_(
            std::move(free_stale_unconsumed_generator_objects_async)),
        clock_(clock) {
    // On change, only retract keys that dropped to zero (emit their final 0). Live
    // keys are re-asserted every tick by the ForEachEntry loop in RecordMetrics, so
    // emitting them here too would double-record. Keeps each key recorded once/tick.
    task_counter_.SetOnChangeCallback(
        [this](const std::tuple<std::string, rpc::TaskStatus, bool> &key)
            ABSL_EXCLUSIVE_LOCKS_REQUIRED(&mu_) {
              if (task_counter_.Get(key) == 0) {
                RecordTaskState(key, /*value=*/0);
              }
            });
    reference_counter_.SetReleaseLineageCallback(
        [this](const ObjectID &object_id, std::vector<ObjectID> *ids_to_release) {
          return RemoveLineageReference(object_id, ids_to_release);
          ShutdownIfNeeded();
        });
  }

  std::vector<rpc::ObjectReference> AddPendingTask(const rpc::Address &caller_address,
                                                   const TaskSpecification &spec,
                                                   const std::string &call_site,
                                                   int max_retries = 0,
                                                   bool consume_once = false) override;

  std::optional<rpc::ErrorType> ResubmitTask(const TaskID &task_id,
                                             std::vector<ObjectID> *task_deps) override;

  /**
   * Wait for all pending tasks to finish, and then shutdown.
   *
   * \param shutdown The shutdown callback to call.
   */
  void DrainAndShutdown(std::function<void()> shutdown);

  void CompletePendingTask(const TaskID &task_id,
                           const rpc::PushTaskReply &reply,
                           const rpc::Address &worker_addr,
                           bool is_application_error) override;

  /**
   * The below APIs support streaming generator.
   *
   * API NOTES
   * ---------
   * - The stream must be created when a task is submitted first time. The stream
   * must be deleted by the language frontend when the stream
   * is not used anymore. The DelObjectRefStream APIs guarantee to clean
   * up object references associated with the stream.
   * - The generator return values are reported via HandleReportGeneratorItemReturns.
   * The report ordering is not guaranteed. HandleReportGeneratorItemReturns
   * must handle the out of ordering report correctly.
   * - Streaming generator return reference IDs are deterministic.
   * Ray preserves first `max_num_generator_returns` indexes for a streaming
   * generator returns.
   * - MarkEndOfStream must be called when a task finishes or fails.
   * Once this API is called, the stream will contain terminal-error objects
   * for EOF-region refs. Clean completion uses END_OF_STREAMING_GENERATOR;
   * failures use their real error type. The language frontend can catch this
   * error and take proper actions.
   * - The generator's first return value contains an exception
   * if the task fails by a system error. Otherwise, it contains nothing.
   *
   * Backpressure Impl
   * -----------------
   * Streaming generator optionally supports backpressure when
   * `generator_backpressure_num_objects` is included in a task spec.
   *
   * Executor Side:
   * - When a new object is yielded, executor sends a gRPC request that
   *   contains an object size and records total_object_generated.
   * - The report RPC is acknowledged once the owner has accepted the yielded
   *   ObjectRef into the stream. This only tracks visibility, not consumption.
   * - If a total_object_generated - total_object_consumed > threshold,
   *   it blocks a thread and pauses execution. The consumer communicates
   *   `object_consumed` (via a separate owner->executor RPC) when objects are consumed,
   *   and the execution resumes.
   * - If a gRPC request fails, the executor assumes all the objects are
   *   consumed and resume execution. (alternatively, we can fail execution).
   *
   * Client Side:
   * - Report visibility is acknowledged immediately after inserting the ref
   *   into the stream.
   * - If a yielded ObjectRef is consumed via TryReadObjectRefStream, it sends
   *   consumed progress to the executor.
   * - If objects are not going to be consumed (e.g., generator is deleted), it
   *   sends a consumed-progress failure update so the executor can unblock.
   *
   * Reference implementation of streaming generator using the following APIs
   * is available from `_raylet.ObjectRefGenerator`.
   */

  /**
   * Handle the generator task return so that it will be accessible
   * via TryReadObjectRefStream.
   *
   * Generator tasks can report task returns before task is finished.
   * It is the opposite of regular tasks which can only batch
   * report the task returns after the task finishes.
   *
   * \param[in] request The request that contains reported objects.
   * \param[in] execution_signal_callback Note: this callback is NOT GUARANTEED
   * to run in the same thread as the caller. It acknowledges report visibility.
   * Status is OK if the report was accepted and NotFound if the stream was
   * already deleted or the object is from a previous attempt.
   * \param[in] consumption_update_callback Called when consumed progress changes
   * or when the stream is deleted before consumption can continue.
   *
   * \return True if a task return is registered. False otherwise.
   */
  bool HandleReportGeneratorItemReturns(
      const rpc::ReportGeneratorItemReturnsRequest &request,
      const ExecutionSignalCallback &execution_signal_callback,
      const ConsumptionUpdateCallback &consumption_update_callback = nullptr)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Temporarily register a given generator return reference.
   *
   * For a generator return, the references are not known until
   * it is reported from an executor (via HandleReportGeneratorItemReturns).
   * However, there are times when generator return references need to be
   * owned before the return values are reported.
   *
   * For example, when an object is created or spilled from the object store,
   * pinning or OBOD update requests could be sent from raylets,
   * and it is possible those requests come before generator returns
   * are reported. In this case, we should own a reference temporarily,
   * otherwise, these requests will be ignored.
   *
   * In the following scenario, references don't need to be owned. In this case,
   * the API will be no-op.
   * - The stream has been already deleted.
   * - The reference is already read/consumed from a stream.
   *   In this case, we already owned or GC'ed the reference.
   * - The reference is already owned via HandleReportGeneratorItemReturns.
   *
   * \param object_id The object ID to temporarily owns.
   * \param generator_id The return ref ID of a generator task.
   * \return True if we temporarily owned the reference. False otherwise.
   */
  bool TemporarilyOwnGeneratorReturnRefIfNeeded(const ObjectID &object_id,
                                                const ObjectID &generator_id)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Delete the object ref stream. The caller must guarantee that the
   * generator ref and all returned refs have been deleted from the reference
   * counter (all lineage out of scope) before calling this method.
   *
   * Garbage collects any callbacks and unconsumed refs for a streaming
   * generator task. All registered execution signal callbacks will be
   * triggered and cleared. Future callbacks will be triggered immediately.
   * All unconsumed objects in scope will be released and removed from the
   * in-memory store.
   *
   * If present, this method also deletes the task metadata for the streaming
   * generator task to avoid a memory leak in the edge case where the task
   * completes after all returned refs have already gone out of scope.
   *
   * This method is idempotent. Can return false in any of the following cases:
   * - The generator ref or one of the returned refs is still in the ref
   * counter (lineage is in scope).
   * - Generator task not complete yet. Task metadata is present but the task
   * is still pending completion, because we need to wait until the task
   * finishes or fails before we erase it. Otherwise, it is possible for the
   * task metadata to leak, because we have already deleted the corresponding
   * stream metadata.
   *
   * If the method returns false, the caller should repeat until this method
   * returns true.
   *
   * \param[in] generator_id The object ref id of the streaming
   * generator task.
   * \return Whether the task metadata and stream metadata were successfully
   * erased.
   */
  bool TryDelObjectRefStream(const ObjectID &generator_id) ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Return true if the object ref stream exists.
   *
   * \param[in] generator_id The object ref id of the streaming
   * generator task.
   */
  bool ObjectRefStreamExists(const ObjectID &generator_id) ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Read object reference of the next index from the
   * object stream of a generator_id.
   *
   * This API consumes the next index, meaning it is not idempotent.
   * If you don't want to consume the next index, use PeekObjectRefStream.
   * This API always return immediately.
   *
   * The caller should ensure the ObjectRefStream is already
   * created, by calling AddPendingTask.
   * If it is called after the stream hasn't been created or deleted
   * it will panic.
   *
   * \param[out] object_id_out The next object ID from the stream.
   * Nil ID is returned if the next index hasn't been written.
   * \return ObjectRefEndOfStream if it reaches to EoF. Ok otherwise.
   */
  Status TryReadObjectRefStream(const ObjectID &generator_id, ObjectID *object_id_out)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Advance the ObjectRefStream cursor by num_items.
   *
   * Unlike TryReadObjectRefStream, this does not require each index to be
   * present in refs_written_to_stream_. This is intended for bulk consumers
   * that have already waited for the deterministic refs to become ready.
   *
   * \param[in] generator_id The object ref id of the streaming generator task.
   * \param[in] num_items The number of indexes to advance past, starting from
   * the current head of the stream.
   * \return Status InvalidArgument if the last requested ref is not ready, or
   * if the requested range would exceed max_num_generator_returns. OK
   * otherwise.
   */
  Status TryReadObjectRefStreamN(const ObjectID &generator_id, int64_t num_items)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Returns true if there are no more objects to read from the streaming
   * generator task.
   *
   * \param[in] generator_id The ObjectRef ID returned by the streaming
   * generator task.
   * \return True if there are no more objects to read from the generator.
   */
  bool StreamingGeneratorIsFinished(const ObjectID &generator_id) const
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Read the next index of a ObjectRefStream of generator_id without
   * consuming an index.
   *
   * This API must be idempotent.
   *
   * \param[in] generator_id The object ref id of the streaming
   * generator task.
   * \return A object reference of the next index and if the object is already ready
   * (meaning if the object's value if retrievable).
   * It should not be nil.
   */
  std::pair<ObjectID, bool> PeekObjectRefStream(const ObjectID &generator_id)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Read multiple next indexes of an ObjectRefStream of generator_id without
   * consuming them.
   *
   * This API must be idempotent.
   *
   * \param[in] generator_id The object ref id of the streaming generator task.
   * \param[in] num_items Number of next refs to peek.
   * \return Object references for the next indexes and whether each object is
   * ready.
   */
  std::vector<std::pair<ObjectID, bool>> PeekObjectRefStreamN(
      const ObjectID &generator_id, int64_t num_items) ABSL_LOCKS_EXCLUDED(mu_);

  void MarkGeneratorFailedAndResubmit(const TaskID &task_id) override;

  bool RetryTaskIfPossible(const TaskID &task_id,
                           const rpc::RayErrorInfo &error_info) override;

  bool FailOrRetryPendingTask(const TaskID &task_id,
                              rpc::ErrorType error_type,
                              const Status *status = nullptr,
                              const rpc::RayErrorInfo *ray_error_info = nullptr,
                              bool mark_task_object_failed = true,
                              bool fail_immediately = false) override;

  void FailPendingTask(const TaskID &task_id,
                       rpc::ErrorType error_type,
                       const Status *status = nullptr,
                       const rpc::RayErrorInfo *ray_error_info = nullptr) override;

  /**
   * Treat a pending task's returned Ray object as failed. The lock should not be held
   * when calling this method because it may trigger callbacks in this or other classes.
   *
   * \param[in] spec The TaskSpec that contains return object.
   * \param[in] error_type The error type the returned Ray object will store.
   * \param[in] ray_error_info The error information of a given error type.
   * \param[in] store_in_plasma_ids Return IDs that must be written to plasma.
   * \param[in] serialized_task_error Serialized application exception, if available.
   * \param[in] num_streaming_returns_to_keep Number of leading stream indices the
   * replay already reported. Only indices at or beyond this are failed here, so the
   * values the replay did produce are left intact.
   */
  void MarkTaskReturnObjectsFailed(
      const TaskSpecification &spec,
      rpc::ErrorType error_type,
      const rpc::RayErrorInfo *ray_error_info,
      const absl::flat_hash_set<ObjectID> &store_in_plasma_ids,
      const std::optional<rpc::ReturnObject> &serialized_task_error = std::nullopt,
      size_t num_streaming_returns_to_keep = 0) ABSL_LOCKS_EXCLUDED(mu_);

  void OnTaskDependenciesInlined(const std::vector<ObjectID> &inlined_dependency_ids,
                                 const std::vector<ObjectID> &contained_ids) override;

  void MarkTaskNoRetry(const TaskID &task_id) override;

  void MarkTaskCanceled(const TaskID &task_id) override;

  bool IsTaskCanceled(const TaskID &task_id) const override;

  std::optional<TaskSpecification> GetTaskSpec(const TaskID &task_id) const override;

  /**
   * Return specs for pending children tasks of the given parent task.
   */
  std::vector<TaskID> GetPendingChildrenTasks(const TaskID &parent_task_id) const;

  /**
   * Return whether this task can be submitted for execution.
   *
   * \param[in] task_id ID of the task to query.
   * \return Whether the task can be submitted for execution.
   */
  bool IsTaskSubmissible(const TaskID &task_id) const;

  bool IsTaskPending(const TaskID &task_id) const override;

  /**
   * Return whether the task is scheduled adn waiting for execution.
   *
   * \param[in] task_id ID of the task to query.
   * \return Whether the task is waiting for execution.
   */
  bool IsTaskWaitingForExecution(const TaskID &task_id) const;

  /**
   * Return the number of submissible tasks. This includes both tasks that are
   * pending execution and tasks that have finished but that may be
   * re-executed to recover from a failure.
   */
  size_t NumSubmissibleTasks() const;

  /**
   * Return the number of pending tasks.
   */
  size_t NumPendingTasks() const;

  int64_t TotalLineageFootprintBytes() const {
    absl::MutexLock lock(&mu_);
    return total_lineage_footprint_bytes_;
  }

  void MarkDependenciesResolved(const TaskID &task_id) override;

  void MarkTaskWaitingForExecution(const TaskID &task_id,
                                   const NodeID &node_id,
                                   const WorkerID &worker_id) override;

  /**
   * Add debug information about the current task status for the ObjectRefs
   * included in the given stats.
   *
   * \param[out] stats Will be populated with objects' current task status, if
   * any.
   */
  void AddTaskStatusInfo(rpc::CoreWorkerStats *stats) const;

  /**
   * Fill every task information of the current worker to GetCoreWorkerStatsReply.
   */
  void FillTaskInfo(rpc::GetCoreWorkerStatsReply *reply, const int64_t limit) const;

  /**
   * Return the ongoing retry tasks triggered by lineage reconstruction.
   * Key is the lineage reconstruction task info.
   * Value is the number of ongoing lineage reconstruction tasks of this type.
   */
  std::unordered_map<rpc::LineageReconstructionTask, uint64_t>
  GetOngoingLineageReconstructionTasks(const ActorManager &actor_manager) const;

  /**
   * Returns the generator ID that contains the dynamically allocated
   * ObjectRefs, if the task is dynamic. Else, returns Nil.
   */
  ObjectID TaskGeneratorId(const TaskID &task_id) const;

  /**
   * Record OCL metrics.
   */
  void RecordMetrics();

 private:
  /**
   * Records the owner-side task-state gauge for a single key. Shared by the
   * on-change callback and the per-tick re-emit in RecordMetrics so both go
   * through one implementation.
   *
   * \param key The (function name, task status, is_retry) key to record.
   * \param value The current count for `key`, passed in by the caller (which
   * already has it) to avoid a redundant counter lookup.
   */
  void RecordTaskState(const std::tuple<std::string, rpc::TaskStatus, bool> &key,
                       int64_t value) ABSL_EXCLUSIVE_LOCKS_REQUIRED(&mu_);

  /**
   * Records one resubmission of a task this worker owns.
   *
   * \param spec The spec of the task being resubmitted.
   * \param reason The rpc::ErrorType name of the failed attempt, or
   * LINEAGE_RECONSTRUCTION when the task re-runs to recover a lost object.
   */
  void RecordTaskRetrySubmission(const TaskSpecification &spec,
                                 const std::string &reason);

  struct TaskEntry {
    TaskEntry(TaskSpecification spec,
              int num_retries_left,
              size_t num_returns,
              TaskStatusCounter &counter,
              int64_t num_oom_retries_left)
        : spec_(std::move(spec)),
          num_retries_left_(num_retries_left),
          counter_(&counter),
          num_oom_retries_left_(num_oom_retries_left),
          is_canceled_(false) {
      reconstructable_return_ids_.reserve(num_returns);
      for (size_t i = 0; i < num_returns; i++) {
        reconstructable_return_ids_.insert(spec_.ReturnId(i));
      }
      status_ =
          std::make_tuple(spec_.GetName(), rpc::TaskStatus::PENDING_ARGS_AVAIL, false);
      counter_->Increment(status_);
    }

    void SetStatus(rpc::TaskStatus new_status) {
      auto new_tuple = std::make_tuple(spec_.GetName(), new_status, is_retry_);
      if (IsPending()) {
        counter_->Swap(status_, new_tuple);
      } else {
        // FINISHED and FAILED are monotonically increasing.
        // TODO(jjyao): We should use Counter instead of Gauge
        // for FINISHED and FAILED tasks.
        counter_->Increment(new_tuple);
      }
      status_ = std::move(new_tuple);
    }

    void MarkRetry() { is_retry_ = true; }

    rpc::TaskStatus GetStatus() const { return std::get<1>(status_); }

    // Get the NodeID where the task is executed.
    NodeID GetNodeId() const { return node_id_; }
    // Set the NodeID where the task is executed.
    void SetNodeId(const NodeID &node_id) { node_id_ = node_id; }

    bool IsPending() const {
      return GetStatus() != rpc::TaskStatus::FINISHED &&
             GetStatus() != rpc::TaskStatus::FAILED;
    }

    bool IsWaitingForExecution() const {
      return GetStatus() == rpc::TaskStatus::SUBMITTED_TO_WORKER;
    }

    /// The task spec. This is pinned as long as the following are true:
    /// - The task is still pending execution. This means that the task may
    /// fail and so it may be retried in the future.
    /// - The task finished execution, but it has num_retries_left > 0 and
    /// reconstructable_return_ids_ is not empty. This means that the task may
    /// be retried in the future to recreate its return objects.
    /// TODO(swang): The TaskSpec protobuf must be copied into the
    /// PushTaskRequest protobuf when sent to a worker so that we can retry it if
    /// the worker fails. We could avoid this by either not caching the full
    /// TaskSpec for tasks that cannot be retried (e.g., actor tasks), or by
    /// storing a shared_ptr to a PushTaskRequest protobuf for all tasks.
    TaskSpecification spec_;
    // Number of times this task may be resubmitted. If this reaches 0, then
    // the task entry may be erased.
    int32_t num_retries_left_;
    // Reference to the task stats tracker.
    TaskStatusCounter *counter_;
    // Number of times this task may be resubmitted if the task failed
    // due to out of memory failure.
    int32_t num_oom_retries_left_;
    // Whether the task has been marked for cancellation.
    // Canceled tasks will never be retried.
    bool is_canceled_;
    // Objects returned by this task that are reconstructable. This is set
    // objects may be reconstructed by resubmitting the task. Once the task
    // finishes its first execution, then the objects that the task returned by
    // value are removed from this set because they can be inlined in any
    // dependent tasks. Objects that the task returned through plasma are
    // reconstructable, so they are only removed from this set once:
    // 1) The language frontend no longer has a reference to the object ID.
    // 2) There are no tasks that depend on the object. This includes both
    //    pending tasks and tasks that finished execution but that may be
    //    retried in the future.
    absl::flat_hash_set<ObjectID> reconstructable_return_ids_;
    // The size of this (serialized) task spec in bytes, if the task spec is
    // not pending, i.e. it is being pinned because it's in another object's
    // lineage. We cache this because the task spec protobuf can mutate
    // out-of-band.
    int64_t lineage_footprint_bytes_ = 0;
    // Number of times this task successfully completed execution so far.
    int num_successful_executions_ = 0;

   private:
    // The task's current execution and metric status (name, status, is_retry).
    std::tuple<std::string, rpc::TaskStatus, bool> status_;
    // The node id where task is executed.
    NodeID node_id_;
    // Whether this is a task retry due to task failure.
    bool is_retry_ = false;
  };

  /**
   * Set the task retry number to 0. If canceled is true, mark the task as
   * canceled and end a streaming generator's stream with TASK_CANCELLED so
   * eagerly-peeked, never-to-be-produced refs surface the cancellation instead
   * of a generic end-of-stream. Non-cancel no-retry paths do not end the stream
   * here; their terminal error is recorded via FailPendingTask instead.
   *
   * \param[in] task_id The task whose retries should be disabled.
   * \param[in] canceled Whether the task was canceled. When true, also marks
   * the task canceled and ends a streaming generator stream with
   * TASK_CANCELLED.
   */
  void MarkTaskNoRetryInternal(const TaskID &task_id, bool canceled)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Update nested ref count info and store the task's return object.
   *
   * \param[in] object_id The ID of the return object to store.
   * \param[in] return_object The return object payload and metadata from the
   * worker.
   * \param[in] worker_node_id The node where the worker that produced the
   * return object ran. Used to record plasma pin location when applicable.
   * \param[in] store_in_plasma Whether the object must be stored in plasma
   * even if it was returned by value (e.g. on retry after a prior plasma
   * store).
   * \return StatusOr<bool> where the bool is true if the object was returned
   * directly in-memory (not stored in plasma).
   */
  StatusOr<bool> HandleTaskReturn(const ObjectID &object_id,
                                  const rpc::ReturnObject &return_object,
                                  const NodeID &worker_node_id,
                                  bool store_in_plasma) ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Remove a lineage reference to this object ID. This should be called
   * whenever a task that depended on this object ID can no longer be retried.
   *
   * \param[in] object_id The object ID whose lineage to delete.
   * \param[out] ids_to_release If a task was deleted, then these are the
   * task's arguments whose lineage should also be released.
   * \param[out] The amount of lineage in bytes that was removed.
   */
  int64_t RemoveLineageReference(const ObjectID &object_id,
                                 std::vector<ObjectID> *ids_to_release)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Helper function to call RemoveSubmittedTaskReferences on the remaining
   * dependencies of the given task spec after the task has finished or
   * failed. The remaining dependencies are plasma objects and any ObjectIDs
   * that were inlined in the task spec.
   */
  void RemoveFinishedTaskReferences(
      TaskSpecification &spec,
      bool release_lineage,
      const rpc::Address &worker_addr,
      const ReferenceCounterInterface::ReferenceTableProto &borrowed_refs);

  /**
   * @brief Finalize a failed task without making another retry decision.
   *
   * @param[in] task_id ID of the task to fail.
   * @param[in] error_type Failure type; cancellation takes precedence when the
   * task has already been marked as canceled.
   * @param[in] status Optional execution or transport status; may be nullptr.
   * @param[in] ray_error_info Optional detailed failure information; may be nullptr.
   * @param[in] worker_addr Address of the executing worker for merging borrowed
   * refs, or an empty address when no execution reply is available.
   * @param[in] execution_error_reply Optional completed execution reply whose
   * streaming_generator_completion_error carries the serialized application
   * exception of a failed replay. Its borrowed refs are merged during cleanup,
   * and its serialized error terminates the stream returns the replay did not
   * produce. May be nullptr when no execution reply is available.
   */
  void FailPendingTaskInternal(const TaskID &task_id,
                               rpc::ErrorType error_type,
                               const Status *status,
                               const rpc::RayErrorInfo *ray_error_info,
                               const rpc::Address &worker_addr,
                               const rpc::PushTaskReply *execution_error_reply)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Get the objects that were stored in plasma upon the first successful
   * execution of this task. If the task is re-executed, these objects should
   * get stored in plasma again, even if they are small and were returned
   * directly in the worker's reply. This ensures that any reference holders
   * that are already scheduled at the raylet can retrieve these objects
   * through plasma.
   *
   * \param[in] task_id The task ID.
   * \param[out] first_execution Whether the task has been successfully
   * executed before. If this is false, then the objects to store in plasma
   * will be empty.
   * \param [out] Return objects that should be stored in plasma. If the
   * task has been already terminated, it returns an empty set.
   */
  absl::flat_hash_set<ObjectID> GetTaskReturnObjectsToStoreInPlasma(
      const TaskID &task_id, bool *first_execution = nullptr) const
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * \brief The plasma-backed object ids reported to the streaming generator's
   * object ref stream so far, or empty if the stream no longer exists.
   *
   * Used to fail already-reported returns when the task fails before its first
   * completion recorded them on the task spec.
   *
   * \param[in] generator_id The object ref id of the streaming generator task.
   * \return Plasma-backed ObjectIDs reported so far, or empty if the stream is
   * gone.
   */
  std::vector<ObjectID> GetStreamingGeneratorReportedPlasmaRefs(
      const ObjectID &generator_id) const ABSL_LOCKS_EXCLUDED(object_ref_stream_ops_mu_);

  /**
   * \brief Shutdown if all tasks are finished and shutdown is scheduled.
   */
  void ShutdownIfNeeded() ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Updates the task entry state (e.g. status, is_retry, lineage_footprint_bytes_,
   * num_retries_left) + related global task manager state.
   */
  void SetupTaskEntryForResubmit(TaskEntry &task_entry)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);

  /**
   * Set the TaskStatus
   *
   * Sets the task status on the TaskEntry, and record the task status change events in
   * the TaskEventBuffer if enabled.
   *
   * \param task_entry corresponding TaskEntry of a task to record the event.
   * \param status new status.
   * \param state_update The state update for the task status change event.
   * \param include_task_info Whether to include task info in the task status change
   * event.
   * \param attempt_number The attempt number to record the task status change
   * event. If not specified, the attempt number will be the current attempt number of
   * the task.
   *
   * \note This function updates `task_entry` in place. Please only call
   * this function within the same lock scope where `task_entry` is retrieved from
   * `submissible_tasks_`. If not, the task entry may be invalidated if the flat_hash_map
   * is rehashed or the element is removed from the map.
   */
  void SetTaskStatus(
      TaskEntry &task_entry,
      rpc::TaskStatus status,
      std::optional<worker::TaskStatusEvent::TaskStateUpdate> state_update = std::nullopt,
      bool include_task_info = false,
      std::optional<int32_t> attempt_number = std::nullopt)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mu_);

  /**
   * Mark the stream is ended.
   *
   * The EOF-region refs are materialized with the terminal error recorded for
   * the stream: END_OF_STREAMING_GENERATOR for clean completion, or the real
   * failure for cancellation / actor death / worker death.
   *
   * \param[in] generator_id The object ref id of the streaming generator task.
   * \param[in] end_of_stream_index The index of the end of the stream. If -1 is
   * specified, it will mark the current last index as end of stream. This
   * should be used when a task fails (which means we know the task won't report
   * any more generator return values).
   * \param[in] error_type The terminal error to write to the EOF-region objects
   * (the sentinel and any refs peeked past EOF). Defaults to
   * END_OF_STREAMING_GENERATOR for a clean completion; failure paths pass the
   * real error (TASK_CANCELLED, ACTOR_DIED, ...) so an eager consumer that waits
   * on a not-yet-produced ref surfaces the real reason. Recorded once
   * (first-writer-wins), so the first path to end the stream determines it.
   * \param[in] error_info Optional rich error info for error_type.
   * \param[in] error_return_object Optional inlined generator completion error
   * to copy to EOF-region refs. Used only when task failure produced no stream
   * item, so eagerly peeked refs retain the task's serialized exception.
   */
  void MarkEndOfStream(
      const ObjectID &generator_id,
      int64_t end_of_stream_index,
      rpc::ErrorType error_type = rpc::ErrorType::END_OF_STREAMING_GENERATOR,
      const std::optional<rpc::RayErrorInfo> &error_info = std::nullopt,
      const std::optional<rpc::ReturnObject> &error_return_object = std::nullopt)
      ABSL_LOCKS_EXCLUDED(object_ref_stream_ops_mu_) ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Fail a streaming generator task if a replay reports a different object
   * count than the first successful attempt. Must run before completion
   * bookkeeping in CompletePendingTask. A replay that raised is intercepted
   * earlier via streaming_generator_completion_error, and a first execution has
   * no pinned count to compare against, so those never reach here.
   *
   * \param task_id The streaming generator task id.
   * \param reply Completing attempt; count from
   *   streaming_generator_return_ids_size().
   * \return true if the task was failed (skip normal completion); false
   *   otherwise.
   */
  bool FailStreamingGeneratorReplayIfInconsistent(const TaskID &task_id,
                                                  const rpc::PushTaskReply &reply)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Fail a streaming generator task whose replay produced a different number
   * of objects than the first successful attempt. Two failure modes:
   * - fewer objects: downstream consumers block on indices that will never
   *   be produced (silent hang).
   * - more objects: extras beyond the pinned EOF are silently dropped by
   *   ObjectRefStream::InsertToStream (silent data loss).
   * Failing the task (rather than only marking object refs) propagates the
   * failure through lineage to downstream tasks that haven't run yet.
   *
   * \param task_id The streaming generator task id.
   * \param generator_id The generator ObjectID (for logging context).
   * \param expected_count Number of objects reported by the first successful
   *   attempt (recorded on the task spec).
   * \param actual_count Number of objects reported by the replay attempt.
   */
  void FailStreamingGeneratorReplayInconsistency(const TaskID &task_id,
                                                 const ObjectID &generator_id,
                                                 int64_t expected_count,
                                                 int64_t actual_count)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Keep a plasma return reported by a streaming generator's first execution
   * reconstructable for as long as it is referenced. No-op on later executions.
   */
  void AddReconstructableStreamingReturn(const ObjectID &object_id)
      ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * See TemporarilyOwnGeneratorReturnRefIfNeeded for a docstring.
   */
  bool TemporarilyOwnGeneratorReturnRefIfNeededInternal(const ObjectID &object_id,
                                                        const ObjectID &generator_id)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(object_ref_stream_ops_mu_) ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * \brief If object_id is in the EOF region of stream, Put the recorded
   * terminal error so a waiter on that ObjectID does not hang.
   *
   * Used by both single and bulk peek: bulk consume can advance next_index_
   * past EOF, after which a later peek may return a past-EOF ID that
   * MarkEndOfStream never saw.
   *
   * \param[in] stream The object ref stream that may have been ended.
   * \param[in] object_id The peeked object ID that may need an EOF error.
   */
  void PutEndOfStreamErrorIfNeeded(const ObjectRefStream &stream,
                                   const ObjectID &object_id)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(object_ref_stream_ops_mu_);

  /**
   * Helper method for TryDelObjectRefStream. Fails any pending callbacks,
   * sends consumed-progress teardown, and releases unconsumed refs. Return true if it is
   * safe to delete the stream and task metadata for the generator.
   */
  bool TryDelObjectRefStreamInternal(const ObjectID &generator_id)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(object_ref_stream_ops_mu_) ABSL_LOCKS_EXCLUDED(mu_);

  /**
   * Update the references for a task that is being resubmitted.
   */
  void UpdateReferencesForResubmit(const TaskSpecification &spec,
                                   std::vector<ObjectID> *task_deps)
      ABSL_LOCKS_EXCLUDED(mu_);

  /// Used to store task results.
  CoreWorkerMemoryStore &in_memory_store_;

  /// Used for reference counting objects.
  /// The task manager is responsible for managing all references related to
  /// submitted tasks (dependencies and return objects).
  ReferenceCounterInterface &reference_counter_;

  /**
   * Mapping from a streaming generator task id -> object ref stream.
   */
  absl::flat_hash_map<ObjectID, ObjectRefStream> object_ref_streams_
      ABSL_GUARDED_BY(object_ref_stream_ops_mu_);

  /**
   * Report visibility is acknowledged immediately and consumed progress is
   * pushed separately to the executor.
   */
  absl::flat_hash_map<ObjectID, ConsumptionUpdateCallback>
      ref_stream_consumption_update_callbacks_ ABSL_GUARDED_BY(object_ref_stream_ops_mu_);

  /// Callback to store objects in plasma. This is used for objects that were
  /// originally stored in plasma. During reconstruction, we ensure that these
  /// objects get stored in plasma again so that any reference holders can
  /// retrieve them.
  const PutInLocalPlasmaCallback put_in_local_plasma_callback_;

  /// Called when a task should be retried.
  const AsyncRetryTaskCallback async_retry_task_callback_;

  /**
   * For when a streaming generator task currently in progress needs to be resubmitted.
   */
  std::function<bool(const TaskSpecification &spec)> queue_generator_resubmit_;

  // Called to push an error to the relevant driver.
  const PushErrorCallback push_error_callback_;

  const int64_t max_lineage_bytes_;

  // The number of task failures we have logged total.
  int64_t num_failure_logs_ ABSL_GUARDED_BY(mu_) = 0;

  // The last time we logged a task failure.
  int64_t last_log_time_ms_ ABSL_GUARDED_BY(mu_) = 0;

  /// Protects below fields.
  mutable absl::Mutex mu_;

  /// The lock to protect concurrency problems when
  /// using object ref stream APIs
  mutable absl::Mutex object_ref_stream_ops_mu_;

  /**
   * Tracks per-task-state counters for metric purposes.
   */
  TaskStatusCounter task_counter_ ABSL_GUARDED_BY(mu_);

  /**
   * This map contains one entry per task that may be submitted for
   * execution. This includes both tasks that are currently pending execution
   * and tasks that finished execution but that may be retried again in the
   * future.
   */
  absl::flat_hash_map<TaskID, TaskEntry> submissible_tasks_ ABSL_GUARDED_BY(mu_);

  /// Number of tasks that are pending. This is a count of all tasks in
  /// submissible_tasks_ that have been submitted and are currently pending
  /// execution.
  size_t num_pending_tasks_ = 0;

  int64_t total_lineage_footprint_bytes_ ABSL_GUARDED_BY(mu_) = 0;

  /**
   * Optional shutdown hook to call when pending tasks all finish.
   */
  std::function<void()> shutdown_hook_ ABSL_GUARDED_BY(mu_) = nullptr;

  /// A task state events buffer initialized managed by the CoreWorker.
  /// task_event_buffer_.Enabled() will return false if disabled (due to config or set-up
  /// error).
  worker::TaskEventBuffer &task_event_buffer_;

  /// Records task events to the event aggregator.
  ray::observability::RayEventRecorderInterface &ray_task_event_recorder_;

  /**
   * Callback to get the actor RPC client.
   */
  std::function<std::optional<std::shared_ptr<ray::rpc::CoreWorkerClientInterface>>(
      const ActorID &actor_id)>
      get_actor_rpc_client_callback_;

  std::shared_ptr<gcs::GcsClient> gcs_client_;

  // Metric to track the number of tasks by state.
  // Expected tags:
  // - State: the task state, as described by rpc::TaskState proto in common.proto
  // - Name: the name of the function called
  // - IsRetry: whether the task is a retry
  // - Source: component reporting, e.g., "core_worker", "executor", or "pull_manager"
  observability::MetricInterface &task_by_state_counter_;

  /// Metric to track the total amount of memory used to store task specs for lineage
  /// reconstruction.
  observability::MetricInterface &total_lineage_bytes_gauge_;

  /// Counts task resubmissions, tagged by Reason and Name.
  observability::MetricInterface &task_retry_submissions_counter_;

  /// Records the resources that successful tasks used. Null if that's disabled.
  TaskResourceUsageMetrics *const task_resource_usage_metrics_;

  /// Callback to free GPU object from the in-actor RDT store.
  FreeActorObjectCallback free_actor_object_callback_;

  /// Callback to set the direct transport metadata for an object.
  SetDirectTransportMetadata set_direct_transport_metadata_;

  /// Callback to asynchronously free an object's copies on a set of nodes.
  FreeObjectOnNodesCallback free_stale_unconsumed_generator_objects_async_;

  ClockInterface &clock_;

  friend class TaskManagerTest;
};

/**
 * Extract plasma dependencies from a task specification.
 * This includes arguments passed by reference, inlined GPU objects,
 * inlined references, and actor creation dummy object IDs.
 *
 * \param[in] spec The task specification to extract dependencies from.
 * \return Vector of ObjectIDs representing plasma dependencies.
 */
std::vector<ObjectID> ExtractPlasmaDependencies(const TaskSpecification &spec);

}  // namespace core
}  // namespace ray
