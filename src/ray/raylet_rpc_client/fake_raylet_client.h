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

#pragma once

#include <functional>
#include <limits>
#include <list>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/time/clock.h"
#include "ray/common/id.h"
#include "ray/common/scheduling/scheduling_ids.h"
#include "ray/common/status.h"
#include "ray/raylet_rpc_client/raylet_client_interface.h"
#include "ray/rpc/rpc_callback_types.h"

namespace ray {
namespace rpc {

class FakeRayletClient : public RayletClientInterface {
 public:
  void PinObjectIDs(const Address &caller_address,
                    const std::vector<ObjectID> &object_ids,
                    const ObjectID &generator_id,
                    const WorkerID &producer_worker_id,
                    const ClientCallback<PinObjectIDsReply> &callback) override {
    for (const ObjectID &object_id : object_ids) {
      pinned_producer_worker_ids[object_id] = producer_worker_id;
    }
  }

  void RequestWorkerLease(
      rpc::RequestWorkerLeaseRequest &&request,
      const ClientCallback<RequestWorkerLeaseReply> &callback) override {
    num_workers_requested += 1;
    callbacks.push_back(callback);
  }

  void ReturnWorkerLease(int worker_port,
                         const LeaseID &lease_id,
                         bool disconnect_worker,
                         const std::string &disconnect_worker_error_detail,
                         bool worker_exiting) override {
    if (disconnect_worker) {
      num_workers_disconnected++;
    } else {
      num_workers_returned++;
    }
  }

  void PrestartWorkers(const PrestartWorkersRequest &request,
                       const ClientCallback<PrestartWorkersReply> &callback) override {}

  void ReleaseUnusedActorWorkers(
      const std::vector<WorkerID> &workers_in_use,
      const ClientCallback<ReleaseUnusedActorWorkersReply> &callback) override {
    num_release_unused_workers += 1;
    release_callbacks.push_back(callback);
  }

  void CancelWorkerLease(
      const LeaseID &lease_id,
      const ClientCallback<CancelWorkerLeaseReply> &callback) override {
    num_leases_canceled += 1;
    cancel_callbacks.push_back(callback);
  }

  bool GrantWorkerLease() {
    return GrantWorkerLease("", 0, WorkerID::FromRandom(), node_id_, NodeID::Nil());
  }

  bool GrantWorkerLease(const std::string &address,
                        int port,
                        const WorkerID &worker_id,
                        const NodeID &node_id,
                        const NodeID &retry_at_node_id,
                        Status status = Status::OK(),
                        bool rejected = false) {
    RequestWorkerLeaseReply reply;
    if (!retry_at_node_id.IsNil()) {
      reply.mutable_retry_at_raylet_address()->set_ip_address(address);
      reply.mutable_retry_at_raylet_address()->set_port(port);
      reply.mutable_retry_at_raylet_address()->set_node_id(retry_at_node_id.Binary());
    } else {
      reply.mutable_worker_address()->set_ip_address(address);
      reply.mutable_worker_address()->set_port(port);
      reply.mutable_worker_address()->set_node_id(node_id.Binary());
      reply.mutable_worker_address()->set_worker_id(worker_id.Binary());
    }
    if (rejected) {
      reply.set_rejected(true);
      auto resources_data = reply.mutable_resources_data();
      resources_data->set_node_id(node_id.Binary());
    }

    if (callbacks.size() == 0) {
      return false;
    } else {
      auto callback = callbacks.front();
      callback(status, std::move(reply));
      callbacks.pop_front();
      return true;
    }
  }

  bool ReplyCancelWorkerLease() {
    CancelWorkerLeaseReply reply;
    if (cancel_callbacks.size() == 0) {
      return false;
    } else {
      auto callback = cancel_callbacks.front();
      callback(Status::OK(), std::move(reply));
      cancel_callbacks.pop_front();
      return true;
    }
  }

  bool ReplyReleaseUnusedActorWorkers() {
    ReleaseUnusedActorWorkersReply reply;
    if (release_callbacks.size() == 0) {
      return false;
    } else {
      auto callback = release_callbacks.front();
      callback(Status::OK(), std::move(reply));
      release_callbacks.pop_front();
      return true;
    }
  }

  bool ReplyDrainRaylet() {
    if (drain_raylet_callbacks.size() == 0) {
      return false;
    } else {
      DrainRayletReply reply;
      reply.set_is_accepted(true);
      auto callback = drain_raylet_callbacks.front();
      callback(Status::OK(), std::move(reply));
      drain_raylet_callbacks.pop_front();
      return true;
    }
  }

  // Fires the oldest pending UpdateRayletLabels callback with an OK reply carrying
  // `resulting_labels` (the label set the raylet would report back).
  bool ReplyUpdateRayletLabels(
      const std::unordered_map<std::string, std::string> &resulting_labels = {}) {
    if (update_raylet_labels_callbacks.empty()) {
      return false;
    }
    UpdateRayletLabelsReply reply;
    for (const auto &[key, value] : resulting_labels) {
      (*reply.mutable_labels())[key] = value;
    }
    auto callback = update_raylet_labels_callbacks.front();
    callback(Status::OK(), std::move(reply));
    update_raylet_labels_callbacks.pop_front();
    return true;
  }

  bool ReplyResizeLocalResourceInstances(
      const absl::flat_hash_map<std::string, double> &total_resources,
      const Status &status = Status::OK()) {
    if (resize_local_resource_instances_callbacks.empty()) {
      return false;
    } else {
      ResizeLocalResourceInstancesReply reply;
      reply.mutable_total_resources()->insert(total_resources.begin(),
                                              total_resources.end());
      auto callback = resize_local_resource_instances_callbacks.front();
      callback(status, std::move(reply));
      resize_local_resource_instances_callbacks.pop_front();
      return true;
    }
  }

  void PrepareBundleResources(
      const std::vector<std::shared_ptr<const BundleSpecification>> &bundle_specs,
      const ClientCallback<PrepareBundleResourcesReply> &callback) override {
    num_lease_requested += 1;
    lease_callbacks.push_back(callback);
  }

  void CommitBundleResources(
      const std::vector<std::shared_ptr<const BundleSpecification>> &bundle_specs,
      const ClientCallback<CommitBundleResourcesReply> &callback) override {
    num_commit_requested += 1;
    commit_callbacks.push_back(callback);
  }

  void RemovePlacementGroupBundles(
      const PlacementGroupID &placement_group_id,
      const std::vector<std::shared_ptr<const BundleSpecification>> &bundle_specs,
      const ClientCallback<RemovePlacementGroupBundlesReply> &callback) override {
    num_remove_pg_bundles_requested += 1;
    num_bundles_removed += bundle_specs.size();
    remove_pg_bundles_callbacks.push_back(callback);
  }

  void ReleaseUnusedBundles(
      const std::vector<Bundle> &bundles_in_use,
      const ClientCallback<ReleaseUnusedBundlesReply> &callback) override {
    ++num_release_unused_bundles_requested;
  }

  bool GrantPrepareBundleResources(bool success = true,
                                   const Status &status = Status::OK()) {
    PrepareBundleResourcesReply reply;
    reply.set_success(success);
    if (lease_callbacks.size() == 0) {
      return false;
    } else {
      auto callback = lease_callbacks.front();
      callback(status, std::move(reply));
      lease_callbacks.pop_front();
      return true;
    }
  }

  bool GrantCommitBundleResources(const Status &status = Status::OK()) {
    CommitBundleResourcesReply reply;
    if (commit_callbacks.size() == 0) {
      return false;
    } else {
      auto callback = commit_callbacks.front();
      callback(status, std::move(reply));
      commit_callbacks.pop_front();
      return true;
    }
  }

  bool GrantRemovePlacementGroupBundles(bool success = true) {
    Status status = Status::OK();
    RemovePlacementGroupBundlesReply reply;
    if (remove_pg_bundles_callbacks.size() == 0) {
      return false;
    } else {
      auto callback = remove_pg_bundles_callbacks.front();
      callback(status, std::move(reply));
      remove_pg_bundles_callbacks.pop_front();
      return true;
    }
  }

  void ReportWorkerBacklog(const rpc::ReportWorkerBacklogRequest &request) override {}

  void GetResourceLoad(const ClientCallback<GetResourceLoadReply> &callback) override {}

  void RegisterMutableObjectReader(
      const ObjectID &writer_object_id,
      int64_t num_readers,
      const ObjectID &reader_object_id,
      const ClientCallback<RegisterMutableObjectReply> &callback) override {}

  void PushMutableObject(
      const ObjectID &writer_object_id,
      uint64_t data_size,
      uint64_t metadata_size,
      void *data,
      void *metadata,
      const ClientCallback<PushMutableObjectReply> &callback) override {}

  void GetWorkerFailureCause(
      const LeaseID &lease_id,
      const ClientCallback<GetWorkerFailureCauseReply> &callback) override {
    GetWorkerFailureCauseReply reply;
    callback(Status::OK(), std::move(reply));
    num_get_task_failure_causes += 1;
  }

  void GetSystemConfig(const ClientCallback<GetSystemConfigReply> &callback) override {}

  void NotifyGCSRestart(const ClientCallback<NotifyGCSRestartReply> &callback) override {}

  void ShutdownRaylet(const NodeID &node_id,
                      bool graceful,
                      const ClientCallback<ShutdownRayletReply> &callback) override {}

  void DrainRaylet(const autoscaler::DrainNodeReason &reason,
                   const std::string &reason_message,
                   int64_t deadline_timestamp_ms,
                   const ClientCallback<DrainRayletReply> &callback) override {
    DrainRayletReply reply;
    reply.set_is_accepted(true);
    drain_raylet_callbacks.push_back(callback);
  }

  void UpdateRayletLabels(
      google::protobuf::Map<std::string, std::string> labels,
      const ClientCallback<UpdateRayletLabelsReply> &callback) override {
    update_raylet_labels_callbacks.push_back(callback);
  }

  void ResizeLocalResourceInstances(
      google::protobuf::Map<std::string, double> resources,
      const ClientCallback<ResizeLocalResourceInstancesReply> &callback) override {
    last_resize_local_resource_instances_request.clear();
    last_resize_local_resource_instances_request.insert(resources.begin(),
                                                        resources.end());
    resize_local_resource_instances_callbacks.push_back(callback);
  }

  void CancelLeasesWithResourceShapes(
      const std::vector<google::protobuf::Map<std::string, double>> &resource_shapes,
      const ClientCallback<CancelLeasesWithResourceShapesReply> &callback) override {}

  void IsLocalWorkerDead(
      const WorkerID &worker_id,
      const ClientCallback<IsLocalWorkerDeadReply> &callback) override {
    num_is_local_worker_dead_requests += 1;
    if (is_local_worker_dead_hook) {
      is_local_worker_dead_hook(worker_id, callback);
    }
  }

  std::shared_ptr<grpc::Channel> GetChannel() const override { return nullptr; }

  void GetNodeStats(const GetNodeStatsRequest &request,
                    const ClientCallback<GetNodeStatsReply> &callback) override {}

  void KillLocalActor(const KillLocalActorRequest &request,
                      const ClientCallback<KillLocalActorReply> &callback) override {
    killed_actors.push_back(ActorID::FromBinary(request.intended_actor_id()));
    killed_workers.push_back(WorkerID::FromBinary(request.worker_id()));
  }

  void GlobalGC(const ClientCallback<GlobalGCReply> &callback) override {}

  int64_t GetPinsInFlight() const override { return 0; }

  void CancelLocalTask(const CancelLocalTaskRequest &request,
                       const ClientCallback<CancelLocalTaskReply> &callback) override {
    num_cancel_local_task_requested += 1;
  }

  void FreeLocalObjects(
      const FreeLocalObjectsRequest &request,
      const ClientCallback<FreeLocalObjectsReply> &callback = {}) override {
    num_free_local_objects_requested += 1;
    free_local_objects_batches.push_back(request.object_ids_size());
    if (callback != nullptr) {
      free_local_objects_callbacks.push_back(callback);
    }
  }

  bool ReplyFreeLocalObjects(const Status &status = Status::OK()) {
    if (free_local_objects_callbacks.empty()) {
      return false;
    }
    auto callback = free_local_objects_callbacks.front();
    callback(status, FreeLocalObjectsReply());
    free_local_objects_callbacks.pop_front();
    return true;
  }

  int num_workers_requested = 0;
  int num_workers_returned = 0;
  int num_workers_disconnected = 0;
  int num_leases_canceled = 0;
  int num_release_unused_workers = 0;
  int num_get_task_failure_causes = 0;
  int num_lease_requested = 0;
  int num_remove_pg_bundles_requested = 0;
  int num_bundles_removed = 0;
  int num_commit_requested = 0;
  int num_cancel_local_task_requested = 0;
  int num_free_local_objects_requested = 0;
  // The producer worker each PinObjectIDs request carried, by object.
  absl::flat_hash_map<ObjectID, WorkerID> pinned_producer_worker_ids;
  // Object count of each FreeLocalObjects RPC, and the still-pending replies.
  std::vector<int> free_local_objects_batches;
  std::list<ClientCallback<FreeLocalObjectsReply>> free_local_objects_callbacks = {};
  int num_release_unused_bundles_requested = 0;
  int num_is_local_worker_dead_requests = 0;
  // Optional hook to drive IsLocalWorkerDead callbacks; no-op by default.
  std::function<void(const WorkerID &, const ClientCallback<IsLocalWorkerDeadReply> &)>
      is_local_worker_dead_hook;
  NodeID node_id_ = NodeID::FromRandom();
  std::vector<ActorID> killed_actors;
  std::vector<WorkerID> killed_workers;
  absl::flat_hash_map<std::string, double> last_resize_local_resource_instances_request;
  std::list<ClientCallback<DrainRayletReply>> drain_raylet_callbacks = {};
  std::list<ClientCallback<UpdateRayletLabelsReply>> update_raylet_labels_callbacks = {};
  std::list<ClientCallback<ResizeLocalResourceInstancesReply>>
      resize_local_resource_instances_callbacks = {};
  std::list<ClientCallback<RequestWorkerLeaseReply>> callbacks = {};
  std::list<ClientCallback<CancelWorkerLeaseReply>> cancel_callbacks = {};
  std::list<ClientCallback<ReleaseUnusedActorWorkersReply>> release_callbacks = {};
  std::list<ClientCallback<PrepareBundleResourcesReply>> lease_callbacks = {};
  std::list<ClientCallback<CommitBundleResourcesReply>> commit_callbacks = {};
  std::list<ClientCallback<RemovePlacementGroupBundlesReply>>
      remove_pg_bundles_callbacks = {};
};

}  // namespace rpc
}  // namespace ray
