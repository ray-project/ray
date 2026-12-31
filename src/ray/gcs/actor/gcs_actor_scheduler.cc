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

#include "ray/gcs/actor/gcs_actor_scheduler.h"

#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "ray/asio/asio_util.h"
#include "ray/common/ray_config.h"
#include "ray/common/scheduling/label_selector.h"

namespace ray {
namespace gcs {

GcsActorScheduler::GcsActorScheduler(
    instrumented_io_context &io_context,
    GcsActorTable &gcs_actor_table,
    const GcsNodeManager &gcs_node_manager,
    GcsActorSchedulerFailureCallback schedule_failure_handler,
    GcsActorSchedulerSuccessCallback schedule_success_handler,
    rpc::RayletClientPool &raylet_client_pool,
    rpc::CoreWorkerClientPool &worker_client_pool,
    ray::observability::MetricInterface &scheduler_placement_time_ms_histogram,
    ClockInterface &clock)
    : io_context_(io_context),
      gcs_actor_table_(gcs_actor_table),
      gcs_node_manager_(gcs_node_manager),
      schedule_failure_handler_(std::move(schedule_failure_handler)),
      schedule_success_handler_(std::move(schedule_success_handler)),
      raylet_client_pool_(raylet_client_pool),
      worker_client_pool_(worker_client_pool),
      scheduler_placement_time_ms_histogram_(scheduler_placement_time_ms_histogram),
      clock_(clock) {
  RAY_CHECK(schedule_failure_handler_ != nullptr && schedule_success_handler_ != nullptr);
}

void GcsActorScheduler::Schedule(std::shared_ptr<GcsActor> actor) {
  // TODO(irabbani): Understand why this CHECK exists and either remove or
  // add an error message.
  RAY_CHECK(actor->GetNodeID().IsNil() && actor->GetWorkerID().IsNil());

  // Select a node to where the actor is forwarded.
  auto node_id = SelectForwardingNode(actor);

  auto node = gcs_node_manager_.GetAliveNode(node_id);
  if (!node.has_value()) {
    // There are no available nodes to schedule the actor, so just trigger the failed
    // handler.
    schedule_failure_handler_(std::move(actor),
                              rpc::RequestWorkerLeaseReply::SCHEDULING_FAILED,
                              "No available nodes to schedule the actor");
    return;
  }

  // Update the address of the actor as it is tied to a node.
  rpc::Address address;
  address.set_node_id(node.value()->node_id());
  actor->UpdateAddress(address);

  // TODO(irabbani): Understand why this CHECK exists and either remove or
  // add an error message.
  RAY_CHECK(node_to_actors_when_leasing_[actor->GetNodeID()]
                .emplace(actor->GetActorID())
                .second);

  // Lease worker directly from the node.
  actor->SetGrantOrReject(false);
  LeaseWorkerFromNode(actor, node.value());
}

NodeID GcsActorScheduler::SelectForwardingNode(std::shared_ptr<GcsActor> actor) {
  // Select a node to lease worker for the actor.
  std::shared_ptr<const rpc::GcsNodeInfo> node;

  const auto &lease_spec = actor->GetLeaseSpecification();

  // If the actor targets a specific node -- via either a `ray.io/node-id` label selector
  // or a NodeAffinitySchedulingStrategy (soft or hard), regardless of resource demand --
  // forward the lease directly to that node, and fall back to the default logic only if
  // the node is not alive. This:
  //  1. reduces spillbacks, since the lease goes straight to the node the actor should be
  //     scheduled on; and
  //  2. avoids a race with resource-view propagation through the syncer -- otherwise the
  //     node GCS picks may not have the pinned node's labels in its view yet, so a hard
  //     affinity is transiently treated as infeasible and the actor creation is cancelled
  //     with an ActorUnschedulableError.
  if (auto hard_node_ids = GetHardNodeAffinityValues(lease_spec.GetLabelSelector());
      hard_node_ids.has_value()) {
    // Sort for deterministic selection when a label selector pins multiple nodes and
    // more than one is alive (absl::flat_hash_set iteration order is randomized).
    std::vector<std::string> sorted_node_ids(hard_node_ids->begin(),
                                             hard_node_ids->end());
    std::sort(sorted_node_ids.begin(), sorted_node_ids.end());
    for (const auto &node_hex : sorted_node_ids) {
      const auto node_id = NodeID::FromHex(node_hex);
      if (gcs_node_manager_.GetAliveNode(node_id).has_value()) {
        return node_id;
      }
    }
  }
  if (lease_spec.IsNodeAffinitySchedulingStrategy()) {
    const auto node_id = lease_spec.GetNodeAffinitySchedulingStrategyNodeId();
    if (gcs_node_manager_.GetAliveNode(node_id).has_value()) {
      return node_id;
    }
  }

  // If an actor has resource requirements, we will try to schedule it on the same node as
  // the owner if possible.
  if (!lease_spec.GetRequiredResources().IsEmpty()) {
    auto maybe_node = gcs_node_manager_.GetAliveNode(actor->GetOwnerNodeID());
    node = maybe_node.has_value() ? maybe_node.value()
                                  : gcs_node_manager_.SelectRandomAliveNode();
  } else {
    node = gcs_node_manager_.SelectRandomAliveNode();
  }

  return node ? NodeID::FromBinary(node->node_id()) : NodeID::Nil();
}

void GcsActorScheduler::Reschedule(std::shared_ptr<GcsActor> actor) {
  if (!actor->GetWorkerID().IsNil()) {
    RAY_LOG(INFO) << "Actor " << actor->GetActorID()
                  << " is already tied to a leased worker. Create actor directly on "
                     "worker. Job id = "
                  << actor->GetActorID().JobId();
    auto leased_worker = std::make_shared<GcsLeasedWorker>(
        actor->GetAddress(),
        VectorFromProtobuf(actor->GetMutableActorTableData()->resource_mapping()),
        actor->GetActorID());
    auto iter_node = node_to_workers_when_creating_.find(actor->GetNodeID());
    if (iter_node != node_to_workers_when_creating_.end()) {
      if (0 == iter_node->second.count(leased_worker->GetWorkerID())) {
        iter_node->second.emplace(leased_worker->GetWorkerID(), leased_worker);
      }
    } else {
      node_to_workers_when_creating_[actor->GetNodeID()].emplace(
          leased_worker->GetWorkerID(), leased_worker);
    }
    CreateActorOnWorker(actor, leased_worker);
  } else {
    Schedule(actor);
  }
}

std::vector<ActorID> GcsActorScheduler::CancelOnNode(const NodeID &node_id) {
  // Remove all the actors from the map associated with this node, and return them as they
  // will be reconstructed later.
  std::vector<ActorID> actor_ids;

  // Remove all actors in phase of leasing.
  {
    auto iter = node_to_actors_when_leasing_.find(node_id);
    if (iter != node_to_actors_when_leasing_.end()) {
      actor_ids.insert(actor_ids.end(), iter->second.begin(), iter->second.end());
      node_to_actors_when_leasing_.erase(iter);
    }
  }

  // Remove all actors in phase of creating.
  {
    auto iter = node_to_workers_when_creating_.find(node_id);
    if (iter != node_to_workers_when_creating_.end()) {
      for (auto &entry : iter->second) {
        actor_ids.emplace_back(entry.second->GetAssignedActorID());
      }
      node_to_workers_when_creating_.erase(iter);
    }
  }

  return actor_ids;
}

void GcsActorScheduler::CancelOnLeasing(const NodeID &node_id,
                                        const ActorID &actor_id,
                                        const LeaseID &lease_id) {
  // NOTE: This method will cancel the outstanding lease request and remove leasing
  // information from the internal state.
  RAY_LOG(DEBUG) << "Canceling worker lease request " << lease_id;
  auto node_it = node_to_actors_when_leasing_.find(node_id);
  RAY_CHECK(node_it != node_to_actors_when_leasing_.end());
  node_it->second.erase(actor_id);
  if (node_it->second.empty()) {
    node_to_actors_when_leasing_.erase(node_it);
  }

  const auto alive_nodes = gcs_node_manager_.GetAllAliveNodes();
  const auto &iter = alive_nodes.find(node_id);
  if (iter != alive_nodes.end()) {
    const auto &node_info = iter->second;
    rpc::Address address;
    address.set_node_id(node_info->node_id());
    address.set_ip_address(node_info->node_manager_address());
    address.set_port(node_info->node_manager_port());
    auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(address);
    raylet_client->CancelWorkerLease(
        lease_id, [](const Status &status, const rpc::CancelWorkerLeaseReply &reply) {});
  }
}

ActorID GcsActorScheduler::CancelOnWorker(const NodeID &node_id,
                                          const WorkerID &worker_id) {
  // Remove the worker from creating map and return ID of the actor associated with the
  // removed worker if exist, else return NilID.
  ActorID assigned_actor_id;
  auto iter = node_to_workers_when_creating_.find(node_id);
  if (iter != node_to_workers_when_creating_.end()) {
    auto actor_iter = iter->second.find(worker_id);
    if (actor_iter != iter->second.end()) {
      assigned_actor_id = actor_iter->second->GetAssignedActorID();
      iter->second.erase(actor_iter);
      if (iter->second.empty()) {
        node_to_workers_when_creating_.erase(iter);
      }
    }
  }
  return assigned_actor_id;
}

void GcsActorScheduler::ReleaseUnusedActorWorkers(
    const absl::flat_hash_map<NodeID, std::vector<WorkerID>> &node_to_workers) {
  // The purpose of this function is to release leased workers that may be leaked.
  // When GCS restarts, it doesn't know which workers it has leased in the previous
  // lifecycle. In this case, GCS will send a list of worker ids that are still needed.
  // And Raylet will release other leased workers.
  // If the node is dead, there is no need to send the request of release unused
  // workers.
  const auto alive_nodes = gcs_node_manager_.GetAllAliveNodes();
  for (const auto &alive_node : alive_nodes) {
    const auto &node_id = alive_node.first;
    nodes_of_releasing_unused_workers_.insert(node_id);

    rpc::Address address;
    address.set_node_id(alive_node.second->node_id());
    address.set_ip_address(alive_node.second->node_manager_address());
    address.set_port(alive_node.second->node_manager_port());
    auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(address);
    auto release_unused_workers_callback =
        [this, node_id](const Status &status,
                        const rpc::ReleaseUnusedActorWorkersReply &reply) {
          nodes_of_releasing_unused_workers_.erase(node_id);
        };
    auto iter = node_to_workers.find(alive_node.first);

    // When GCS restarts, the reply of RequestWorkerLease may not be processed, so some
    // nodes do not have leased workers. In this case, GCS will send an empty list.
    auto workers_in_use =
        iter != node_to_workers.end() ? iter->second : std::vector<WorkerID>{};
    raylet_client->ReleaseUnusedActorWorkers(workers_in_use,
                                             release_unused_workers_callback);
  }
}

void GcsActorScheduler::LeaseWorkerFromNode(
    std::shared_ptr<GcsActor> actor, std::shared_ptr<const rpc::GcsNodeInfo> node) {
  RAY_CHECK(actor && node);

  auto node_id = NodeID::FromBinary(node->node_id());
  RAY_LOG(INFO)
          .WithField(actor->GetActorID())
          .WithField(actor->GetActorID().JobId())
          .WithField(node_id)
      << "Leasing worker for actor.";

  // We need to ensure that the RequestWorkerLease won't be sent before the reply of
  // ReleaseUnusedActorWorkers is returned.
  if (nodes_of_releasing_unused_workers_.contains(node_id)) {
    RetryLeasingWorkerFromNode(actor, node);
    return;
  }

  rpc::Address remote_address;
  remote_address.set_node_id(node->node_id());
  remote_address.set_ip_address(node->node_manager_address());
  remote_address.set_port(node->node_manager_port());
  auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(remote_address);
  // Actor leases should be sent to the raylet immediately, so we should never build up a
  // backlog in GCS.
  // Counter for generating unique lease IDs.
  static uint32_t lease_id_counter = 0;
  const auto lease_id = LeaseID::FromWorker(WorkerID::FromRandom(), lease_id_counter++);
  actor->GetMutableLeaseSpec()->set_lease_id(lease_id.Binary());
  pending_lease_requests_.insert(lease_id);

  rpc::RequestWorkerLeaseRequest request;
  request.mutable_lease_spec()->CopyFrom(actor->GetLeaseSpecification().GetMessage());
  request.set_grant_or_reject(actor->GetGrantOrReject());
  request.set_backlog_size(0);
  request.set_is_selected_based_on_locality(false);
  raylet_client->RequestWorkerLease(
      std::move(request),
      [this, actor, node, lease_id](const Status &status,
                                    const rpc::RequestWorkerLeaseReply &reply) {
        const auto lease_node_id = NodeID::FromBinary(node->node_id());
        const bool granted = status.ok() && !reply.worker_address().node_id().empty();
        if (pending_lease_requests_.erase(lease_id) == 0) {
          // Another grant already satisfied this request. Even if the actor has
          // restarted again, this reply must not consume its new leasing state.
          if (granted) {
            auto address = rpc::RayletClientPool::GenerateRayletAddress(
                lease_node_id, node->node_manager_address(), node->node_manager_port());
            KillLeasedWorkerForActor(address, reply.worker_address(), ActorID::Nil());
          }
          return;
        }

        const auto current_lease_id = actor->GetLeaseSpecification().LeaseId();
        if (lease_id != current_lease_id) {
          // A compatible old grant may satisfy the current attempt. Other stale
          // replies must not fail or retry the replacement request.
          if (!granted) {
            return;
          }
          auto iter = node_to_actors_when_leasing_.find(lease_node_id);
          if (iter != node_to_actors_when_leasing_.end() &&
              iter->second.contains(actor->GetActorID())) {
            pending_lease_requests_.erase(current_lease_id);
            // Retire callback authority before sending cancellation. The raylet
            // may have already granted this lease; its reply will clean it up.
            auto address = rpc::RayletClientPool::GenerateRayletAddress(
                lease_node_id, node->node_manager_address(), node->node_manager_port());
            raylet_client_pool_.GetOrConnectByAddress(address)->CancelWorkerLease(
                current_lease_id,
                [](const Status &, const rpc::CancelWorkerLeaseReply &) {});
          }
        }
        HandleWorkerLeaseReply(actor, node, status, reply);
      });
}

void GcsActorScheduler::RetryLeasingWorkerFromNode(
    std::shared_ptr<GcsActor> actor, std::shared_ptr<const rpc::GcsNodeInfo> node) {
  const auto lease_id = actor->GetLeaseSpecification().LeaseId();
  const auto attempt =
      actor->GetCreationTaskSpecification().GetMessage().attempt_number();
  RAY_UNUSED(execute_after(
      io_context_,
      [this, node, actor, lease_id, attempt] {
        // A destroyed actor keeps its lease ID, and its creation task spec must
        // not be read once it is DEAD.
        if (actor->GetState() != rpc::ActorTableData::DEAD &&
            actor->GetLeaseSpecification().LeaseId() == lease_id &&
            actor->GetCreationTaskSpecification().GetMessage().attempt_number() ==
                attempt) {
          DoRetryLeasingWorkerFromNode(actor, node);
        }
      },
      std::chrono::milliseconds(
          RayConfig::instance().gcs_lease_worker_retry_interval_ms())));
}

void GcsActorScheduler::DoRetryLeasingWorkerFromNode(
    std::shared_ptr<GcsActor> actor, std::shared_ptr<const rpc::GcsNodeInfo> node) {
  auto iter = node_to_actors_when_leasing_.find(actor->GetNodeID());
  if (iter != node_to_actors_when_leasing_.end()) {
    // If the node is still available, the actor must be still in the
    // leasing map as it is erased from leasing map only when
    // `CancelOnNode`, `RequestWorkerLeaseReply` or `CancelOnLeasing` is received, so try
    // leasing again.
    if (iter->second.count(actor->GetActorID())) {
      LeaseWorkerFromNode(actor, node);
    }
  }
}

void GcsActorScheduler::HandleWorkerLeaseGrantedReply(
    std::shared_ptr<GcsActor> actor,
    const ray::rpc::RequestWorkerLeaseReply &reply,
    std::shared_ptr<const rpc::GcsNodeInfo> node) {
  const auto &retry_at_raylet_address = reply.retry_at_raylet_address();
  const auto &worker_address = reply.worker_address();
  if (worker_address.node_id().empty()) {
    // The worker did not succeed in the lease, but the specified node returned a new
    // node, and then try again on the new node.
    RAY_CHECK(!retry_at_raylet_address.node_id().empty());
    auto spill_back_node_id = NodeID::FromBinary(retry_at_raylet_address.node_id());
    auto maybe_spill_back_node = gcs_node_manager_.GetAliveNode(spill_back_node_id);
    if (maybe_spill_back_node.has_value()) {
      auto spill_back_node = maybe_spill_back_node.value();
      actor->UpdateAddress(retry_at_raylet_address);
      RAY_CHECK(node_to_actors_when_leasing_[actor->GetNodeID()]
                    .emplace(actor->GetActorID())
                    .second);
      // When receving the lease request, the spillback node only detects whether there
      // are enough resources locally. If not, it rejects the request and we will then go
      // back to the actor's owner's node for scheduling again. This design aims to
      // reducing scheduling latency due to the stale resource view of spillback nodes.
      actor->SetGrantOrReject(true);
      LeaseWorkerFromNode(actor, spill_back_node);
    } else {
      // If the spill back node is dead, we need to schedule again.
      actor->UpdateAddress(rpc::Address());
      actor->GetMutableActorTableData()->clear_resource_mapping();
      Schedule(actor);
    }
  } else {
    // The worker is leased successfully from the specified node.
    std::vector<rpc::ResourceMapEntry> resources;
    for (auto &resource : reply.resource_mapping()) {
      resources.emplace_back(resource);
      actor->GetMutableActorTableData()->add_resource_mapping()->CopyFrom(resource);
    }
    auto leased_worker = std::make_shared<GcsLeasedWorker>(
        worker_address, std::move(resources), actor->GetActorID());
    auto node_id = leased_worker->GetNodeID();
    RAY_CHECK(node_to_workers_when_creating_[node_id]
                  .emplace(leased_worker->GetWorkerID(), leased_worker)
                  .second);
    rpc::Address actor_local_raylet_address;
    actor_local_raylet_address.set_node_id(node->node_id());
    actor_local_raylet_address.set_ip_address(node->node_manager_address());
    actor_local_raylet_address.set_port(node->node_manager_port());
    actor->UpdateLocalRayletAddress(actor_local_raylet_address);
    actor->UpdateAddress(leased_worker->GetAddress());
    actor->GetMutableActorTableData()->set_pid(reply.worker_pid());
    actor->GetMutableTaskSpec()->set_lease_grant_timestamp_ms(clock_.NowUnixMillis());
    actor->GetCreationTaskSpecification().EmitTaskMetrics(
        scheduler_placement_time_ms_histogram_);
    // Make sure to connect to the client before persisting actor info to GCS.
    // Without this, there could be a possible race condition. Related issues:
    // https://github.com/ray-project/ray/pull/9215/files#r449469320
    worker_client_pool_.GetOrConnect(leased_worker->GetAddress());
    gcs_actor_table_.Put(
        actor->GetActorID(),
        actor->GetActorTableData(),
        {[this, actor, leased_worker, actor_local_raylet_address](Status status) {
           RAY_CHECK_OK(status);
           if (actor->GetState() == rpc::ActorTableData::DEAD) {
             // The actor was killed while its table entry was being persisted, so the
             // creation task was never pushed. Free the lease here to avoid resource
             // leak.
             KillLeasedWorkerForActor(
                 actor_local_raylet_address, leased_worker->GetAddress(), ActorID::Nil());
             return;
           }
           CreateActorOnWorker(actor, leased_worker);
         },
         io_context_});
  }
}

void GcsActorScheduler::HandleRequestWorkerLeaseCanceled(
    std::shared_ptr<GcsActor> actor,
    const NodeID &node_id,
    rpc::RequestWorkerLeaseReply::SchedulingFailureType failure_type,
    const std::string &scheduling_failure_message) {
  RAY_LOG(INFO)
          .WithField(actor->GetActorID())
          .WithField(actor->GetActorID().JobId())
          .WithField(node_id)
      << "Lease request was canceled: "
      << rpc::RequestWorkerLeaseReply::SchedulingFailureType_Name(failure_type);

  schedule_failure_handler_(actor, failure_type, scheduling_failure_message);
}

void GcsActorScheduler::CreateActorOnWorker(std::shared_ptr<GcsActor> actor,
                                            std::shared_ptr<GcsLeasedWorker> worker) {
  RAY_CHECK(actor && worker);
  RAY_LOG(INFO)
          .WithField(actor->GetActorID())
          .WithField(worker->GetWorkerID())
          .WithField(actor->GetNodeID())
          .WithField(actor->GetActorID().JobId())
      << "Submitting actor creation task to worker.";

  auto request = std::make_unique<rpc::PushTaskRequest>();
  request->set_intended_worker_id(worker->GetWorkerID().Binary());
  request->mutable_task_spec()->CopyFrom(
      actor->GetCreationTaskSpecification().GetMessage());
  google::protobuf::RepeatedPtrField<rpc::ResourceMapEntry> resources;
  for (auto resource : worker->GetLeasedResources()) {
    resources.Add(std::move(resource));
  }
  request->mutable_resource_mapping()->CopyFrom(resources);

  auto client = worker_client_pool_.GetOrConnect(worker->GetAddress());
  client->PushNormalTask(
      std::move(request),
      [this, actor, worker](Status status, const rpc::PushTaskReply &reply) {
        // If the actor is still in the creating map and the status is ok, remove the
        // actor from the creating map and invoke the schedule_success_handler_.
        // Otherwise, create again, because it may be a network exception.
        // If the actor is not in the creating map, it means that the actor has been
        // cancelled as the worker or node is dead, just do nothing in this case because
        // the gcs_actor_manager will reconstruct it again.
        auto iter = node_to_workers_when_creating_.find(actor->GetNodeID());
        if (iter != node_to_workers_when_creating_.end()) {
          auto worker_iter = iter->second.find(actor->GetWorkerID());
          if (worker_iter != iter->second.end()) {
            RAY_LOG(DEBUG) << "Worker " << worker_iter->first << " is in creating map.";
            // The worker is still in the creating map.
            if (status.ok()) {
              // Remove related worker in phase of creating.
              iter->second.erase(worker_iter);
              if (iter->second.empty()) {
                node_to_workers_when_creating_.erase(iter);
              }
              RAY_LOG(INFO)
                      .WithField(actor->GetActorID())
                      .WithField(worker->GetWorkerID())
                      .WithField(actor->GetActorID().JobId())
                      .WithField(actor->GetNodeID())
                  << "Actor creation task succeeded.";
              schedule_success_handler_(actor, reply);
            } else {
              RAY_LOG(INFO)
                      .WithField(actor->GetActorID())
                      .WithField(worker->GetWorkerID())
                      .WithField(actor->GetActorID().JobId())
                      .WithField(actor->GetNodeID())
                  << "Actor creation task failed, will be retried.";
              RetryCreatingActorOnWorker(actor, worker);
            }
          }
        } else {
          RAY_LOG(DEBUG) << "Actor " << actor->GetActorID()
                         << " has been removed from creating map. Actor status "
                         << actor->GetState();
          auto actor_id = status.ok() ? actor->GetActorID() : ActorID::Nil();
          if (actor->LocalRayletAddress().has_value()) {
            KillLeasedWorkerForActor(
                actor->LocalRayletAddress().value(), worker->GetAddress(), actor_id);
          }
        }
      });
}

void GcsActorScheduler::RetryCreatingActorOnWorker(
    std::shared_ptr<GcsActor> actor, std::shared_ptr<GcsLeasedWorker> worker) {
  RAY_LOG(DEBUG) << "Retry creating actor " << actor->GetActorID() << " on worker "
                 << worker->GetWorkerID();
  RAY_UNUSED(execute_after(
      io_context_,
      [this, actor, worker] { DoRetryCreatingActorOnWorker(actor, worker); },
      std::chrono::milliseconds(
          RayConfig::instance().gcs_create_actor_retry_interval_ms())));
}

void GcsActorScheduler::DoRetryCreatingActorOnWorker(
    std::shared_ptr<GcsActor> actor, std::shared_ptr<GcsLeasedWorker> worker) {
  auto iter = node_to_workers_when_creating_.find(actor->GetNodeID());
  if (iter != node_to_workers_when_creating_.end()) {
    auto worker_iter = iter->second.find(actor->GetWorkerID());
    if (worker_iter != iter->second.end()) {
      // The worker is still in the creating map, try create again.
      // The worker is erased from creating map only when `CancelOnNode`
      // or `CancelOnWorker` or the actor is created successfully.
      CreateActorOnWorker(actor, worker);
    }
  }
}

bool GcsActorScheduler::KillLeasedWorkerForActor(const rpc::Address &raylet_address,
                                                 const rpc::Address &worker_address,
                                                 ActorID actor_id) {
  if (raylet_address.node_id().empty() || worker_address.node_id().empty()) {
    RAY_LOG(DEBUG) << "Invalid raylet or worker address, skip the killing of actor "
                   << actor_id;
    return false;
  }

  auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(raylet_address);
  rpc::KillLocalActorRequest request;
  // death_cause is not set because the actor was already killed and we are just cleaning
  // up the worker leased to the actor.
  request.set_intended_actor_id(actor_id.Binary());
  request.set_worker_id(worker_address.worker_id());
  request.set_force_kill(true);

  raylet_client->KillLocalActor(
      request, [actor_id](const Status &status, const rpc::KillLocalActorReply &) {
        if (!status.ok()) {
          RAY_LOG(ERROR) << "Failed to kill actor " << actor_id
                         << ", return status: " << status.ToString();
        } else {
          RAY_LOG(INFO) << "Killed actor " << actor_id << " successfully.";
        }
      });
  return true;
}

std::string GcsActorScheduler::DebugString() const {
  std::ostringstream stream;
  stream << "GcsActorScheduler: "
         << "\n- node_to_actors_when_leasing_: " << node_to_actors_when_leasing_.size()
         << "\n- node_to_workers_when_creating_: "
         << node_to_workers_when_creating_.size()
         << "\n- nodes_of_releasing_unused_workers_: "
         << nodes_of_releasing_unused_workers_.size();
  return stream.str();
}

void GcsActorScheduler::HandleWorkerLeaseReply(
    std::shared_ptr<GcsActor> actor,
    std::shared_ptr<const rpc::GcsNodeInfo> node,
    const Status &status,
    const rpc::RequestWorkerLeaseReply &reply) {
  // If the actor is still in the leasing map and the status is ok, remove the actor
  // from the leasing map and handle the reply. Otherwise, lease again, because it
  // may be a network exception.
  // If the actor is not in the leasing map, it means that the actor has been
  // cancelled as the node is dead, just do nothing in this case because the
  // gcs_actor_manager will reconstruct it again.
  auto node_id = NodeID::FromBinary(node->node_id());
  auto iter = node_to_actors_when_leasing_.find(node_id);
  if (iter != node_to_actors_when_leasing_.end()) {
    auto actor_iter = iter->second.find(actor->GetActorID());
    if (actor_iter == iter->second.end()) {
      // if actor is not in leasing state, it means it is cancelled.
      // The actor may have been killed (DEAD) or restarted and rescheduled
      // (RESTARTING). In either case, the granted worker is no longer needed
      // and must be released to avoid a worker leak on the raylet.
      RAY_LOG(INFO).WithField(actor->GetActorID()).WithField(actor->GetActorID().JobId())
          << "Ignoring granted lease for canceled lease request, actor state: "
          << rpc::ActorTableData::ActorState_Name(actor->GetState());
      if (!reply.worker_address().node_id().empty()) {
        auto raylet_address = rpc::RayletClientPool::GenerateRayletAddress(
            node_id, node->node_manager_address(), node->node_manager_port());
        KillLeasedWorkerForActor(raylet_address, reply.worker_address(), ActorID::Nil());
      }
      return;
    }

    if (status.ok()) {
      if (reply.canceled()) {
        HandleRequestWorkerLeaseCanceled(
            actor,
            node_id,
            reply.failure_type(),
            /*scheduling_failure_message*/ reply.scheduling_failure_message());
        return;
      }

      if (reply.worker_address().node_id().empty() &&
          reply.retry_at_raylet_address().node_id().empty() && !reply.rejected()) {
        // Actor creation task has been cancelled. It is triggered by `ray.kill`. If
        // the number of remaining restarts of the actor is not equal to 0, GCS will
        // reschedule the actor, so it return directly here.
        RAY_LOG(DEBUG) << "Actor " << actor->GetActorID()
                       << " creation task has been cancelled.";
        return;
      }

      // Remove the actor from the leasing map as the reply is returned from the
      // remote node.
      iter->second.erase(actor_iter);
      if (iter->second.empty()) {
        node_to_actors_when_leasing_.erase(iter);
      }

      if (reply.rejected()) {
        RAY_LOG(INFO) << "Failed to lease worker from node " << node_id << " for actor "
                      << actor->GetActorID()
                      << " as the resources are not enough, job id = "
                      << actor->GetActorID().JobId();
        HandleWorkerLeaseRejectedReply(actor, reply);
      } else {
        RAY_LOG(INFO) << "Finished leasing worker from " << node_id << " for actor "
                      << actor->GetActorID()
                      << ", job id = " << actor->GetActorID().JobId();
        HandleWorkerLeaseGrantedReply(actor, reply, node);
      }
    } else {
      RetryLeasingWorkerFromNode(actor, node);
    }
  } else if (!reply.worker_address().node_id().empty()) {
    // The actor's node is not in the leasing map at all. This can happen when:
    // 1. The node died, or
    // 2. CancelOnLeasing removed the last actor for this node, erasing the entry.
    // In either case, the granted worker is no longer needed and must be released
    // to avoid a worker leak.
    RAY_LOG(INFO).WithField(actor->GetActorID())
        << "Lease reply arrived but node " << node_id
        << " not in leasing map, actor state: "
        << rpc::ActorTableData::ActorState_Name(actor->GetState())
        << ". Killing leaked worker.";
    auto raylet_address = rpc::RayletClientPool::GenerateRayletAddress(
        node_id, node->node_manager_address(), node->node_manager_port());
    KillLeasedWorkerForActor(raylet_address, reply.worker_address(), ActorID::Nil());
  }
}

void GcsActorScheduler::HandleWorkerLeaseRejectedReply(
    std::shared_ptr<GcsActor> actor, const rpc::RequestWorkerLeaseReply &reply) {
  // The request was rejected because of insufficient resources.
  if (!actor->GetAcquiredResources().IsEmpty()) {
    // Return the actor's acquired resources, which updates GCS' resource view.
    ReturnActorAcquiredResources(actor);
  }
  actor->UpdateAddress(rpc::Address());
  Reschedule(actor);
}

void GcsActorScheduler::OnActorDestruction(std::shared_ptr<GcsActor> actor) {
  if (!actor->GetAcquiredResources().IsEmpty()) {
    ReturnActorAcquiredResources(actor);
  }
}

void GcsActorScheduler::ReturnActorAcquiredResources(std::shared_ptr<GcsActor> actor) {
  actor->SetAcquiredResources(ResourceRequest());
}

}  // namespace gcs
}  // namespace ray
