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
// Type definitions used by ReferenceCounterInterface

#pragma once

#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ray/common/id.h"
#include "ray/common/status_or.h"
#include "ray/core_worker/lease_policy.h"
#include "ray/pubsub/publisher_interface.h"
#include "ray/pubsub/subscriber_interface.h"
#include "ray/rpc/utils.h"

namespace ray {
namespace core {

/// Lineage eligibility for object reconstruction.
/// Determined before task resubmission. See
/// https://github.com/ray-project/ray/pull/59625.
enum class LineageReconstructionEligibility {
  /// Eligible - lineage is available for reconstruction attempt.
  ELIGIBLE,
  /// Created by ray.put(), no task lineage to replay.
  INELIGIBLE_PUT,
  /// Task created with max_retries=0.
  INELIGIBLE_NO_RETRIES,
  /// Lineage evicted due to memory pressure.
  INELIGIBLE_LINEAGE_EVICTED,
  /// Lineage pinning is disabled system-wide, reconstruction not supported.
  INELIGIBLE_LINEAGE_DISABLED,
  /// Object reference not found in table.
  INELIGIBLE_REF_NOT_FOUND,
};

/**
 * Move state of an owned object.
 * The state only moves forward. An object starts in either NOT_MOVABLE or MOVABLE state
 * depending on consume_once flag. A consume-once object goes from MOVABLE to MOVED when
 * it is passed to its one consuming actor task.
 **/
enum class MoveState {
  /// Default. The object can be passed to any number of tasks and borrowed.
  NOT_MOVABLE,
  /// Created with `consume_once=True` and not yet passed to a consuming actor task.
  MOVABLE,
  /// After a MOVABLE ref is passed to its consuming actor task.
  MOVED,
};

/**
 * @brief Convert LineageReconstructionEligibility to the corresponding ErrorType for
 * reporting to users.
 *
 * @param eligibility The lineage eligibility to convert.
 * @return The corresponding ErrorType, or std::nullopt if the object is eligible for
 * reconstruction.
 */
inline std::optional<rpc::ErrorType> ToErrorType(
    LineageReconstructionEligibility eligibility) {
  switch (eligibility) {
  case LineageReconstructionEligibility::ELIGIBLE:
    return std::nullopt;
  case LineageReconstructionEligibility::INELIGIBLE_PUT:
    return rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_PUT;
  case LineageReconstructionEligibility::INELIGIBLE_NO_RETRIES:
    return rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_RETRIES_DISABLED;
  case LineageReconstructionEligibility::INELIGIBLE_LINEAGE_EVICTED:
    return rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_LINEAGE_EVICTED;
  case LineageReconstructionEligibility::INELIGIBLE_LINEAGE_DISABLED:
    return rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_LINEAGE_DISABLED;
  case LineageReconstructionEligibility::INELIGIBLE_REF_NOT_FOUND:
    return rpc::ErrorType::OBJECT_UNRECONSTRUCTABLE_REF_NOT_FOUND;
  }
  // Should not reach here, but return OBJECT_LOST as fallback.
  return rpc::ErrorType::OBJECT_LOST;
}

class ReferenceCounterInterface {
 protected:
  // Returns the amount of lineage in bytes released.
  using LineageReleasedCallback =
      std::function<int64_t(const ObjectID &, std::vector<ObjectID> *)>;

 public:
  using ReferenceTableProto =
      ::google::protobuf::RepeatedPtrField<rpc::ObjectReferenceCount>;

  /**
   * @brief Wait for all object references to go out of scope, and then shutdown.
   *
   * @param shutdown The shutdown callback to call.
   */
  virtual void DrainAndShutdown(std::function<void()> shutdown) = 0;

  /**
   * @brief Return the size of the reference count table
   * (i.e. the number of objects that have references).
   */
  virtual size_t Size() const = 0;

  /**
   * @brief Return true if the object is owned by us.
   */
  virtual bool OwnedByUs(const ObjectID &object_id) const = 0;

  /**
   * @brief Increase the reference count for the ObjectID by one.
   *
   * If there is no entry for the ObjectID, one will be created. The object ID
   * will not have any owner information, since we don't know how it was
   * created.
   *
   * @param[in] object_id The object to to increment the count for.
   */
  virtual void AddLocalReference(const ObjectID &object_id,
                                 const std::string &call_site) = 0;

  /**
   * @brief Decrease the local reference count for the ObjectID by one.
   *
   * @param[in] object_id The object to decrement the count for.
   * @param[out] deleted List to store objects that hit zero ref count.
   */
  virtual void RemoveLocalReference(const ObjectID &object_id,
                                    std::vector<ObjectID> *deleted) = 0;

  /**
   * @brief Add references for the provided object IDs that correspond to them being
   * dependencies to a submitted task.
   *
   * If lineage pinning is enabled, then this will also pin the Reference entry
   * for each new argument until the argument's lineage ref is released.
   *
   * @param[in] argument_ids_to_add The arguments of the task to add
   * references for.
   * @param[out] argument_ids_to_remove The arguments of the task to remove
   * references for.
   * @param[out] deleted Any objects that are newly out of scope after this
   * function call.
   */
  virtual void UpdateSubmittedTaskReferences(
      const std::vector<ObjectID> &return_ids,
      const std::vector<ObjectID> &argument_ids_to_add,
      const std::vector<ObjectID> &argument_ids_to_remove = std::vector<ObjectID>(),
      std::vector<ObjectID> *deleted = nullptr) = 0;

  /**
   * @brief Add references for the object dependencies of a resubmitted task.
   *
   * This does not increment the arguments' lineage ref counts because we should
   * have already incremented them when the task was first submitted.
   *
   * @param[in] argument_ids The arguments of the task to add references for.
   */
  virtual void UpdateResubmittedTaskReferences(
      const std::vector<ObjectID> &argument_ids) = 0;

  /**
   * @brief Update object references that were given to a submitted task.
   *
   * The task may still be borrowing any object IDs that were contained in its
   * arguments. This should be called when the task finishes.
   *
   * @param[in] object_ids The object IDs to remove references for.
   * @param[in] release_lineage Whether to decrement the arguments' lineage
   * ref count.
   * @param[in] worker_addr The address of the worker that executed the task.
   * @param[in] borrowed_refs The references that the worker borrowed during
   * the task. This table includes all task arguments that were passed by
   * reference and any object IDs that were transitively nested in the
   * arguments. Some references in this table may still be borrowed by the
   * worker and/or a task that the worker submitted.
   * @param[out] deleted The object IDs whos reference counts reached zero.
   */
  virtual void UpdateFinishedTaskReferences(
      const std::vector<ObjectID> &return_ids,
      const std::vector<ObjectID> &argument_ids,
      bool release_lineage,
      const rpc::Address &worker_addr,
      const ::google::protobuf::RepeatedPtrField<rpc::ObjectReferenceCount>
          &borrowed_refs,
      std::vector<ObjectID> *deleted) = 0;

  /**
   * @brief Add an object that we own.
   *
   * The object may depend on other objects. Dependencies for each ObjectID must
   * be set at most once. The local reference count for the ObjectID is set to
   * zero, which assumes that an ObjectID for it will be created in the language
   * frontend after this call.
   *
   * TODO(swang): We could avoid copying the owner_address since
   * we are the owner, but it is easier to store a copy for now, since the
   * owner ID will change for workers executing normal tasks and it is
   * possible to have leftover references after a task has finished.
   *
   * NOTE: RAY CHECK fails if the object was already added.
   *
   * @param[in] object_id The ID of the object that we own.
   * @param[in] contained_ids ObjectIDs that are contained in the object's value.
   * As long as the object_id is in scope, the inner objects should not be GC'ed.
   * @param[in] owner_address The address of the object's owner.
   * @param[in] call_site Description of the call site where the reference was created.
   * @param[in] object_size Object size if known, otherwise -1;
   * @param[in] lineage_eligibility The eligibility of this object for lineage-based
   * reconstruction. Use LineageReconstructionEligibility::ELIGIBLE if the object can
   * attempt reconstruction (though it may still fail in task resubmission).
   * @param[in] add_local_ref Whether to initialize the local ref count to 1.
   * This is used to ensure that the ref is considered in scope before the
   * corresponding ObjectRef has been returned to the language frontend.
   * @param[in] pinned_at_node_id The primary location for the object, if it
   * is already known. This is only used for ray.put calls.
   * @param[in] tensor_transport The transport used for the object.
   * @param[in] move_state The initial move state. MOVABLE for the returns of an actor
   * task submitted with `consume_once=True`, NOT_MOVABLE otherwise.
   * @param[in] yields_consume_once Whether the objects a streaming generator yields are
   * created MOVABLE. Only set on the generator object of a streaming generator task
   * submitted with `consume_once=True`.
   */
  virtual void AddOwnedObject(
      const ObjectID &object_id,
      const std::vector<ObjectID> &contained_ids,
      const rpc::Address &owner_address,
      const std::string &call_site,
      const int64_t object_size,
      LineageReconstructionEligibility lineage_eligibility,
      bool add_local_ref,
      const std::optional<NodeID> &pinned_at_node_id = std::optional<NodeID>(),
      const std::optional<std::string> &tensor_transport = std::nullopt,
      MoveState move_state = MoveState::NOT_MOVABLE,
      bool yields_consume_once = false) = 0;

  /**
   * @brief Add an owned object that was dynamically created.
   *
   * These are objects that were created by a task that we called, but that we
   * own.
   *
   * @param[in] object_id The ID of the object that we now own.
   * @param[in] generator_id The ID of the object that wraps the dynamically
   * created object ref. This should be an object that we own, and we will
   * update its ref count info to show that it contains the dynamically
   * created ObjectID.
   */
  virtual void AddDynamicReturn(const ObjectID &object_id,
                                const ObjectID &generator_id) = 0;

  /**
   * @brief Own an object that the current owner (current process) dynamically created.
   *
   * The API is idempotent.
   *
   * TODO(sang): This API should be merged with AddDynamicReturn when
   * we turn on streaming generator by default.
   *
   * For normal task return, the owner creates and owns the references before
   * the object values are created. However, when you dynamically create objects,
   * the owner doesn't know (i.e., own) the references until it is reported from
   * the executor side.
   *
   * This API is used to own this type of dynamically generated references.
   * The executor should ensure the objects are not GC'ed until the owner
   * registers the dynamically created references by this API.
   *
   * @param[in] object_id The ID of the object that we now own.
   * @param[in] generator_id The Object ID of the streaming generator task.
   */
  virtual void OwnDynamicStreamingTaskReturnRef(const ObjectID &object_id,
                                                const ObjectID &generator_id) = 0;

  /**
   * @brief Try to decrement the local ref count for the given objects, if they are
   * still in scope.
   *
   * @param[in] object_ids The object refs to decrement the count for, if they
   * are in scope.
   * @param[out] deleted Any released object refs that went out of scope. The
   * object values should be deleted.
   */
  virtual void TryReleaseLocalRefs(const std::vector<ObjectID> &object_ids,
                                   std::vector<ObjectID> *deleted) = 0;

  /**
   * @brief Check if a generator's lineage has gone out of scope.
   *
   * This checks if we still have entries for the generator ref and all refs
   * returned by the generator, including the sentinel EOF object. If true, then
   * the lineage (task and stream metadata) is safe to remove.
   *
   * @param[in] generator_id The generator ID.
   * @param[in] num_objects_generated The total number of objects generated by
   * the streaming generator task, including the EOF object.
   * @return true if the generators' returned refs have gone out of scope.
   */
  virtual bool CheckGeneratorRefsLineageOutOfScope(const ObjectID &generator_id,
                                                   int64_t num_objects_generated) = 0;

  /**
   * @brief Update the size of the object.
   *
   * @param[in] object_id The ID of the object.
   * @param[in] size The known size of the object.
   */
  virtual void UpdateObjectSize(const ObjectID &object_id, int64_t object_size) = 0;

  /**
   * @brief Add an object that we are borrowing.
   *
   * @param[in] object_id The ID of the object that we are borrowing.
   * @param[in] outer_id The ID of the object that contained this object ID,
   * if one exists. An outer_id may not exist if object_id was inlined
   * directly in a task spec, or if it was passed in the application
   * out-of-band.
   * @param[in] owner_address The owner's address.
   */
  virtual bool AddBorrowedObject(const ObjectID &object_id,
                                 const ObjectID &outer_id,
                                 const rpc::Address &owner_address) = 0;

  /**
   * @brief Get the owner address of the given object.
   *
   * Use `HasOwner` instead if the caller doesn't need to use owner_address for
   * performance.
   *
   * @param[in] object_id The ID of the object to look up.
   * @param[out] owner_address The address of the object owner.
   * @return false if the object is out of scope or we do not yet have
   * ownership information. The latter can happen when object IDs are passed
   * out of band.
   */
  virtual bool GetOwner(const ObjectID &object_id,
                        rpc::Address *owner_address = nullptr) const = 0;

  /**
   * @brief Check if the object has an owner.
   *
   * @param[in] object_id The ID of the object.
   * @return if the object has an owner.
   */
  virtual bool HasOwner(const ObjectID &object_id) const = 0;

  /**
   * @brief Checks to see if objects have an owner.
   *
   * @param[in] object_ids The IDs of the objects.
   * @return StatusT::OK if all objects have owners.
   * @return StatusT::NotFound if any object does not have an owner. The error message
   * contains objects without owners.
   */
  virtual StatusSet<StatusT::NotFound> HasOwner(
      const std::vector<ObjectID> &object_ids) const = 0;

  /**
   * @brief Get the owner addresses of the given objects.
   *
   * The owner address must be registered for these objects.
   *
   * @param[in] object_ids The IDs of the object to look up.
   * @return The addresses of the objects' owners.
   */
  virtual std::vector<rpc::Address> GetOwnerAddresses(
      const std::vector<ObjectID> &object_ids) const = 0;

  /**
   * @brief Check whether an object value has been freed.
   *
   * @param[in] object_id The object to check.
   * @return Whether the object value has been freed.
   */
  virtual bool IsPlasmaObjectFreed(const ObjectID &object_id) const = 0;

  /**
   * @brief Mark an object that was freed as being in use again.
   *
   * If another copy of the object is subsequently pinned, we will not delete it
   * until free is called again, or the ObjectRef goes out of scope.
   *
   * @param[in] object_id The object to un-free.
   * @return Whether it was successful. This call will fail if the object ref
   * is no longer in scope or if the object was not actually freed.
   */
  virtual bool TryMarkFreedObjectInUseAgain(const ObjectID &object_id) = 0;

  /**
   * @brief Release the underlying value from plasma (if any) for these objects.
   *
   * @param[in] object_ids The IDs whose values to free.
   */
  virtual void FreePlasmaObjects(const std::vector<ObjectID> &object_ids) = 0;

  /**
   * @brief Adds the callback that will be run when the object goes out of scope
   * (Reference.OutOfScope() returns true).
   *
   * @return true if the object was in scope and the callback was added, else false.
   */
  virtual bool AddObjectOutOfScopeOrFreedCallback(
      const ObjectID &object_id,
      const std::function<void(const ObjectID &)> callback) = 0;

  /**
   * @brief Stores the callback that will be run when the object reference is deleted
   * from the reference table (all refs including lineage ref count go to 0).
   *
   * There could be multiple callbacks for the same object due to retries and we store
   * them all to prevent the message reordering case where an earlier callback overwrites
   * the later one.
   *
   * @return true if the object was in the reference table and the callback was added
   * else false.
   */
  virtual bool AddObjectRefDeletedCallback(
      const ObjectID &object_id, std::function<void(const ObjectID &)> callback) = 0;

  /**
   * @brief So we call PublishRefRemovedInternal when we are no longer borrowing this
   * object (when our ref count goes to 0).
   *
   * @param[in] object_id The object ID to set the callback for.
   * @param[in] contained_in_id The object ID that contains object_id, if any.
   * This is used for cases when object_id was returned from a task that we
   * submitted. Then, as long as we have contained_in_id in scope, we are
   * borrowing object_id.
   * @param[in] owner_address The owner of object_id's address.
   */
  virtual void SubscribeRefRemoved(const ObjectID &object_id,
                                   const ObjectID &contained_in_id,
                                   const rpc::Address &owner_address) = 0;

  /**
   * @brief Set a callback to call whenever a Reference that we own is deleted.
   *
   * A Reference can only be deleted if:
   * 1. The ObjectID's ref count is 0 on all workers.
   * 2. There are no tasks that depend on the object that may be retried in
   * the future.
   *
   * @param[in] callback The callback to call.
   */
  virtual void SetReleaseLineageCallback(const LineageReleasedCallback &callback) = 0;

  /**
   * @brief Just calls PublishRefRemovedInternal with a lock.
   */
  virtual void PublishRefRemoved(const ObjectID &object_id) = 0;

  /**
   * @brief Returns the total number of ObjectIDs currently in scope.
   */
  virtual size_t NumObjectIDsInScope() const = 0;

  /**
   * @brief Returns the total number of objects owned by this worker.
   */
  virtual size_t NumObjectsOwnedByUs() const = 0;

  /**
   * @brief Returns the total number of actors owned by this worker.
   */
  virtual size_t NumActorsOwnedByUs() const = 0;

  /**
   * @brief Reports owner-side observability metrics to underlying monitoring system.
   */
  virtual void RecordOwnerMetrics() = 0;

  /**
   * @brief Returns a set of all ObjectIDs currently in scope (i.e., nonzero reference
   * count).
   */
  virtual std::unordered_set<ObjectID> GetAllInScopeObjectIDs() const = 0;

  /**
   * @brief Returns a map of all ObjectIDs currently in scope with a pair of their
   * (local, submitted_task) reference counts. For debugging purposes.
   */
  virtual std::unordered_map<ObjectID, std::pair<size_t, size_t>> GetAllReferenceCounts()
      const = 0;

  virtual std::string DebugString() const = 0;

  /**
   * @brief Populate a table with ObjectIDs that we were or are still borrowing.
   *
   * This should be called when a task returns, and the argument should be any
   * IDs that were passed by reference in the task spec or that were
   * serialized in inlined arguments.
   *
   * NOTE(swang): Task arguments should be pinned with a fake local reference
   * during task execution. This method removes the fake references so that
   * the reference deletion is atomic with removing the ref count information.
   *
   * See GetAndClearLocalBorrowersInternal for the spec of the returned table
   * and how this mutates the local reference count.
   *
   * @param[in] borrowed_ids The object IDs that we or another worker were or
   * are still borrowing. These are the IDs that were given to us via task
   * submission and includes: (1) any IDs that were passed by reference in the
   * task spec, and (2) any IDs that were serialized in the task's inlined
   * arguments.
   * @param[out] proto The protobuf table to populate with the borrowed
   * references.
   */
  virtual void PopAndClearLocalBorrowers(
      const std::vector<ObjectID> &borrowed_ids,
      ::google::protobuf::RepeatedPtrField<rpc::ObjectReferenceCount> *proto,
      std::vector<ObjectID> *deleted) = 0;

  /**
   * @brief Mark that this ObjectID contains another ObjectID(s).
   *
   * This should be called in two cases:
   * 1. We are storing the value of an object and the value contains
   * serialized copies of other ObjectIDs. If the outer object is owned by a
   * remote process, then they are now a borrower of the nested IDs.
   * 2. We submitted a task that returned an ObjectID(s) in its return values
   * and we are processing the worker's reply. In this case, we own the task's
   * return objects and are borrowing the nested IDs.
   *
   * This method is idempotent.
   *
   * @param[in] object_id The ID of the object that contains other ObjectIDs.
   * @param[in] inner_ids The object IDs are nested in object_id's value.
   * @param[in] owner_address The owner address of the outer object_id. If
   * this is not provided, then the outer object ID must be owned by us. the
   * outer object ID is not owned by us, then this is used to contact the
   * outer object's owner, since it is considered a borrower for the inner
   * IDs.
   */
  virtual void AddNestedObjectIds(const ObjectID &object_id,
                                  const std::vector<ObjectID> &inner_ids,
                                  const rpc::Address &owner_address) = 0;

  /**
   * @brief Update the pinned location of an object stored in plasma.
   *
   * @param[in] object_id The object to update.
   * @param[in] node_id The raylet that is now pinning the object ID.
   */
  virtual void UpdateObjectPinnedAtRaylet(const ObjectID &object_id,
                                          const NodeID &node_id) = 0;

  /**
   * @brief Record that a moved object's primary copy is now pinned at another
   * node, and pick the previous primary's copy for the caller to free.
   *
   * Nothing changes when the new node is already dead, or when its copy is being
   * freed: the previous primary was never freed and stays the primary. No copy is picked
   * when there is no previous primary (recovery is in flight) or when the previous
   * primary is the new node (a repeated update). A picked copy is left out of
   * GetObjectLocationsForRecovery until that node reports it removed or dies, or the
   * object goes out of scope.
   *
   * @param[in] object_id The moved object.
   * @param[in] node_id The node that now pins the primary copy.
   * @return The node whose copy the caller must free, or nullopt.
   */
  virtual std::optional<NodeID> UpdateObjectPrimaryMoved(const ObjectID &object_id,
                                                         const NodeID &node_id) = 0;

  /**
   * @brief Check whether a reported copy of a moved object is an extra copy, and if
   * so, record that the caller frees it.
   *
   * A retry of a streaming generator yields a moved object again, and creates a new
   * copy on its node when the move already freed the copy there. The copy is extra
   * when the object's primary copy is on another live node, and then the primary
   * stays where it is. The node is left out of GetObjectLocationsForRecovery until
   * it reports the copy removed or dies, or the object goes out of scope.
   *
   * @param[in] object_id The reported object.
   * @param[in] node_id The node that holds the reported copy.
   * @return Whether the copy is extra and the caller must free it.
   */
  virtual bool MarkExtraCopyOfMovedObject(const ObjectID &object_id,
                                          const NodeID &node_id) = 0;

  /**
   * @brief Check whether the object is pinned at a remote plasma store node or
   * spilled to external storage.
   *
   * In either case, a copy of the object is available to fetch.
   *
   * @param[in] object_id The object to check.
   * @param[out] owned_by_us Whether this object is owned by us. The pinned_at
   * and spilled out-parameters are set if this is true.
   * @param[out] pinned_at The node ID of the raylet at which this object is
   * @param[out] spilled Whether this object has been spilled.
   * pinned. Set to nil if the object is not pinned.
   * @return True if the reference exists, false otherwise.
   */
  virtual bool IsPlasmaObjectPinnedOrSpilled(const ObjectID &object_id,
                                             bool *owned_by_us,
                                             NodeID *pinned_at,
                                             bool *spilled) const = 0;

  /**
   * @brief Get and reset the objects that were pinned or spilled on the given node.
   *
   * This method should be called upon a node failure, to trigger
   * reconstruction for any lost objects that are still in scope.
   *
   * If a deletion callback was set for a lost object, it will be invoked and
   * reset.
   *
   * @param[in] node_id The node whose object store has been removed.
   * @return The set of objects that were pinned on the given node.
   */
  virtual void ResetObjectsOnRemovedNode(const NodeID &node_id) = 0;

  virtual std::vector<ObjectID> FlushObjectsToRecover() = 0;

  /**
   * @brief Re-queue an object for recovery if it is still in scope.
   *
   * @param[in] object_id The object to mark for recovery.
   */
  virtual void MarkObjectForRecovery(const ObjectID &object_id) = 0;

  /**
   * @brief Whether we have a reference to a particular ObjectID.
   *
   * @param[in] object_id The object ID to check for.
   * @return Whether we have a reference to the object ID.
   */
  virtual bool HasReference(const ObjectID &object_id) const = 0;

  /**
   * @brief Whether the object has no in-scope references left, in which case its
   * value may already have been deleted.
   *
   * A Reference can outlive that point: with lineage pinning it is kept until no
   * task that may be retried depends on the object, so HasReference and GetOwner
   * keep returning true.
   *
   * @param[in] object_id The object ID to check for.
   * @return Whether the object has no in-scope references left (true if it is
   * out of scope or not tracked at all).
   */
  virtual bool IsObjectOutOfScope(const ObjectID &object_id) const = 0;

  /**
   * @brief Write the current reference table to the given proto.
   *
   * @param[out] stats The proto to write references to.
   */
  virtual void AddObjectRefStats(
      const absl::flat_hash_map<ObjectID, std::pair<int64_t, std::string>>
          &pinned_objects,
      rpc::CoreWorkerStats *stats,
      const int64_t limit) const = 0;

  /**
   * @brief Add a new location for the given object.
   *
   * The owner must have the object ref in scope.
   *
   * @param[in] object_id The object to update.
   * @param[in] node_id The new object location to be added.
   * @return True if the reference exists, false otherwise.
   */
  virtual bool AddObjectLocation(const ObjectID &object_id, const NodeID &node_id) = 0;

  /**
   * @brief Remove a location for the given object.
   *
   * The owner must have the object ref in scope.
   *
   * @param[in] object_id The object to update.
   * @param[in] node_id The object location to be removed.
   * @return True if the reference exists, false otherwise.
   */
  virtual bool RemoveObjectLocation(const ObjectID &object_id, const NodeID &node_id) = 0;

  /**
   * @brief Get the locations of the given object.
   *
   * The owner must have the object ref in scope.
   *
   * @param[in] object_id The object to get locations for.
   * @return The nodes that have the object if the reference exists, empty optional
   *         otherwise.
   */
  virtual std::optional<absl::flat_hash_set<NodeID>> GetObjectLocations(
      const ObjectID &object_id) = 0;

  /**
   * @brief Get the locations of the given object that recovery may pin.
   *
   * Same as GetObjectLocations, minus the nodes whose copy is being freed
   * after the object's primary moved away from them: pinning such a copy can
   * succeed just before the free deletes it.
   *
   * @param[in] object_id The object to get locations for.
   * @return The nodes recovery may pin if the reference exists, empty optional
   *         otherwise.
   */
  virtual std::optional<absl::flat_hash_set<NodeID>> GetObjectLocationsForRecovery(
      const ObjectID &object_id) = 0;

  /**
   * @brief Publish the snapshot of the object location for the given object id.
   * and mark the object as subscribed, so its later location publishes are not
   * skipped. Publish the empty locations if object is already evicted or not
   * owned by this worker.
   *
   * @param[in] object_id The object whose locations we want.
   */
  virtual void PublishObjectLocationSnapshot(const ObjectID &object_id) = 0;

  /**
   * @brief Fill up the object information.
   *
   * @param[in] object_id The object id
   * @param[out] object_info The object information that will be filled by a given object
   * id.
   */
  virtual void FillObjectInformation(
      const ObjectID &object_id, rpc::WorkerObjectLocationsPubMessage *object_info) = 0;

  /**
   * @brief Handle an object has been spilled to external storage.
   *
   * This notifies the primary raylet that the object is safe to release and
   * records the spill URL, spill node ID, and updated object size.
   *
   * @param[in] object_id The object that has been spilled.
   * @param[in] spilled_url The URL to which the object has been spilled.
   * @param[in] spilled_node_id The ID of the node on which the object was spilled.
   * @param[in] reporter_node_id The node whose raylet spilled the object, set
   * even when it spilled to external storage. A moved object's spill is
   * recorded only when this node holds its primary copy.
   * @return True if the reference exists and is in scope, false otherwise.
   */
  virtual bool HandleObjectSpilled(const ObjectID &object_id,
                                   const std::string &spilled_url,
                                   const NodeID &spilled_node_id,
                                   const NodeID &reporter_node_id) = 0;

  /**
   * @brief Get locality data for object.
   *
   * This is used by the leasing policy to implement locality-aware leasing.
   *
   * @param[in] object_id Object whose locality data we want.
   * @return Locality data.
   */
  virtual std::optional<LocalityData> GetLocalityData(
      const ObjectID &object_id) const = 0;

  /**
   * @brief Report locality data for object.
   *
   * This is used by the FutureResolver to report locality data for borrowed refs.
   *
   * @param[in] object_id Object whose locality data we're reporting.
   * @param[in] locations Locations of the object.
   * @param[in] object_size Size of the object.
   * @return True if the reference exists, false otherwise.
   */
  virtual bool ReportLocalityData(const ObjectID &object_id,
                                  const absl::flat_hash_set<NodeID> &locations,
                                  uint64_t object_size) = 0;

  /**
   * @brief Add borrower address in owner's worker.
   *
   * This function will add borrower address to the `object_id_refs_`, then call
   * WaitForRefRemoved() to monitor borrowed object in borrower's worker.
   *
   * @param[in] object_id The ID of Object whose been borrowed.
   * @param[in] borrower_address The address of borrower.
   */
  virtual void AddBorrowerAddress(const ObjectID &object_id,
                                  const rpc::Address &borrower_address) = 0;

  /**
   * @brief Check if an object is eligible for lineage-based reconstruction.
   *
   * @param[in] object_id The ID of the object to check.
   * @return The lineage eligibility of the object.
   */
  virtual LineageReconstructionEligibility GetLineageReconstructionEligibility(
      const ObjectID &object_id) const = 0;

  /**
   * @brief Evict lineage of objects that are still in scope.
   *
   * This evicts lineage in FIFO order, based on when the ObjectRef was created.
   *
   * @param[in] min_bytes_to_evict The minimum number of bytes to evict.
   */
  virtual int64_t EvictLineage(int64_t min_bytes_to_evict) = 0;

  /**
   * @brief Update whether the object is pending creation.
   */
  virtual void UpdateObjectPendingCreation(const ObjectID &object_id,
                                           bool pending_creation) = 0;

  /**
   * @brief Whether the object is pending creation (the task that creates it is
   * scheduled/executing).
   */
  virtual bool IsObjectPendingCreation(const ObjectID &object_id) const = 0;

  /**
   * @brief Release all local references which registered on this local.
   */
  virtual void ReleaseAllLocalReferences() = 0;

  /**
   * @brief Get the tensor transport for the given object.
   */
  virtual std::optional<std::string> GetTensorTransport(
      const ObjectID &object_id) const = 0;

  /**
   * @brief Get the move state of the given object.
   *
   * @return The object's move state, or std::nullopt if there is no reference to it.
   * Upto the caller to see if std::nullopt is expected or not.
   */
  virtual std::optional<MoveState> GetMoveState(const ObjectID &object_id) const = 0;

  /**
   * @brief Whether this worker owns any consume-once object, i.e. one that is MOVABLE or
   * MOVED. Doesn't take the lock, so callers can skip move-state lookups when it's false.
   *
   * @return True if at least one object owned by this worker is MOVABLE or MOVED.
   */
  virtual bool HasConsumeOnceObjects() const = 0;

  /**
   * @brief Get the move states of the given objects, under a single lock.
   *
   * @return One entry per input ID, in the same order, as for GetMoveState.
   */
  virtual std::vector<std::optional<MoveState>> GetMoveStates(
      const std::vector<ObjectID> &object_ids) const = 0;

  /**
   * @brief Move the given objects to their consuming actor task: every MOVABLE
   * object becomes MOVED. All-or-nothing: if any object is already MOVED, nothing
   * changes. NOT_MOVABLE objects and IDs without a reference are left alone. An ID
   * repeated in the list is moved once.
   *
   * @param object_ids The by-reference argument IDs of the consuming task.
   * @return InvalidArgument naming the first object that is already MOVED.
   * Otherwise, one entry per ID in object_ids: true if this call moved the object.
   * Both entries of a repeated ID (for eg: f.remote(ref, ref), if ref is
   * _consume_once) are true.
   */
  virtual StatusOr<std::vector<bool>> TryCommitMoves(
      const std::vector<ObjectID> &object_ids) = 0;

  /**
   * @brief Set whether lineage pinning is enabled, i.e. whether objects owned by
   * this worker can be reconstructed from lineage if lost. This is used to
   * apply the job-level `disable_job_level_lineage_reconstruction` setting:
   * workers only learn their job config with the first task they receive,
   * which is before they can own any objects.
   *
   * @param lineage_pinning_enabled whether to enable lineage pinning on this worker.
   */
  virtual void SetLineagePinningEnabled(bool lineage_pinning_enabled) = 0;

  virtual ~ReferenceCounterInterface() = default;
};

}  // namespace core
}  // namespace ray
