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

#include "ray/raylet/scheduling/cluster_resource_manager.h"

#include <string>
#include <utility>
#include <vector>

#include "ray/common/grpc_util.h"
#include "ray/common/ray_config.h"
#include "ray/raylet/metrics.h"

namespace ray {

namespace {
bool IsIndexedResource(scheduling::ResourceID resource_id) {
  return !resource_id.IsPredefinedResource() && !resource_id.IsImplicitResource();
}
}  // namespace

ClusterResourceManager::ClusterResourceManager(
    std::shared_ptr<PeriodicalRunnerInterface> periodical_runner)
    : periodical_runner_(std::move(periodical_runner)),
      local_resource_view_node_count_gauge_(
          raylet::GetLocalResourceViewNodeCountGaugeMetric()) {
  if (periodical_runner_ == nullptr) {
    return;
  }
  periodical_runner_->RunFnPeriodically(
      [this]() {
        auto syncer_delay = absl::Milliseconds(
            RayConfig::instance().ray_syncer_message_refresh_interval_ms());
        for (auto &[node_id, resource] : received_node_resources_) {
          auto modified_ts = GetNodeResourceModifiedTs(node_id);
          if (modified_ts && *modified_ts + syncer_delay < absl::Now()) {
            AddOrUpdateNode(node_id, resource);
          }
        }
      },
      RayConfig::instance().ray_syncer_message_refresh_interval_ms(),
      "ClusterResourceManager.ResetRemoteNodeView");
}

std::optional<absl::Time> ClusterResourceManager::GetNodeResourceModifiedTs(
    scheduling::NodeID node_id) const {
  auto iter = nodes_.find(node_id);
  if (iter == nodes_.end()) {
    return std::nullopt;
  }
  return iter->second.GetViewModifiedTs();
}

void ClusterResourceManager::AddOrUpdateNode(
    scheduling::NodeID node_id,
    const absl::flat_hash_map<std::string, double> &resources_total,
    const absl::flat_hash_map<std::string, double> &resources_available) {
  NodeResources node_resources =
      ResourceMapToNodeResources(resources_total, resources_available);
  AddOrUpdateNode(node_id, node_resources);
}

void ClusterResourceManager::AddToResourceIndex(scheduling::NodeID node_id,
                                                scheduling::ResourceID resource_id) {
  if (!IsIndexedResource(resource_id)) {
    return;
  }
  resource_to_nodes_[resource_id].insert(node_id);
}

void ClusterResourceManager::RemoveFromResourceIndex(scheduling::NodeID node_id,
                                                     scheduling::ResourceID resource_id) {
  if (resource_id.IsPredefinedResource()) {
    return;
  }
  // Implicit resources are never inserted into `resource_to_nodes_`, so probing
  // the map first avoids `IsImplicitResource()` (which locks `StringIdMap` and
  // allocates via `Binary()`).
  auto it = resource_to_nodes_.find(resource_id);
  if (it == resource_to_nodes_.end()) {
    return;
  }
  it->second.erase(node_id);
  if (it->second.empty()) {
    resource_to_nodes_.erase(it);
  }
}

void ClusterResourceManager::IndexNodeResources(scheduling::NodeID node_id,
                                                const NodeResourceSet &total) {
  for (const auto &[resource_id, quantity] : total.Resources()) {
    if (quantity > FixedPoint(0)) {
      AddToResourceIndex(node_id, resource_id);
    }
  }
}

void ClusterResourceManager::UnindexNodeResources(scheduling::NodeID node_id,
                                                  const NodeResourceSet &total) {
  for (const auto &[resource_id, quantity] : total.Resources()) {
    if (quantity > FixedPoint(0)) {
      RemoveFromResourceIndex(node_id, resource_id);
    }
  }
}

void ClusterResourceManager::UpdateNodeResourceIndex(scheduling::NodeID node_id,
                                                     const NodeResourceSet &old_total,
                                                     const NodeResourceSet &new_total) {
  const auto &new_map = new_total.Resources();
  for (const auto &[resource_id, quantity] : old_total.Resources()) {
    if (resource_id.IsPredefinedResource() || quantity <= FixedPoint(0)) {
      continue;
    }
    const auto new_it = new_map.find(resource_id);
    if (new_it == new_map.end() || new_it->second <= FixedPoint(0)) {
      RemoveFromResourceIndex(node_id, resource_id);
    }
  }
  const auto &old_map = old_total.Resources();
  for (const auto &[resource_id, quantity] : new_map) {
    if (resource_id.IsPredefinedResource() || quantity <= FixedPoint(0)) {
      continue;
    }
    const auto old_it = old_map.find(resource_id);
    if (old_it == old_map.end() || old_it->second <= FixedPoint(0)) {
      AddToResourceIndex(node_id, resource_id);
    }
  }
}

void ClusterResourceManager::AddOrUpdateNode(scheduling::NodeID node_id,
                                             const NodeResources &node_resources) {
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    // This node is new, so add it to the map.
    nodes_.emplace(node_id, node_resources);
    IndexNodeResources(node_id, node_resources.total);
  } else {
    // This node exists, so update its resources.
    const auto &old_total = it->second.GetLocalView().total;
    if (old_total != node_resources.total) {
      UpdateNodeResourceIndex(node_id, old_total, node_resources.total);
    }
    it->second = Node(node_resources);
  }
}

bool ClusterResourceManager::UpdateNode(
    scheduling::NodeID node_id,
    const syncer::ResourceViewSyncMessage &resource_view_sync_message) {
  if (!nodes_.contains(node_id)) {
    return false;
  }

  const auto resources_total =
      MapFromProtobuf(resource_view_sync_message.resources_total());
  const auto resources_available =
      MapFromProtobuf(resource_view_sync_message.resources_available());
  auto node_labels = MapFromProtobuf(resource_view_sync_message.labels());
  NodeResources local_view;
  RAY_CHECK(GetNodeResources(node_id, &local_view));

  local_view.total = NodeResourceSet(resources_total);
  local_view.SetAvailable(NodeResourceSet(resources_available));
  local_view.labels = std::move(node_labels);
  local_view.object_pulls_queued = resource_view_sync_message.object_pulls_queued();

  // Update the idle duration for the node in terms of resources usage.
  local_view.idle_resource_duration_ms = resource_view_sync_message.idle_duration_ms();

  // Last update time to the local node resources view.
  local_view.last_resource_update_time = absl::Now();

  if (!local_view.is_draining) {
    local_view.is_draining = resource_view_sync_message.is_draining();
    local_view.draining_deadline_timestamp_ms =
        resource_view_sync_message.draining_deadline_timestamp_ms();
  }

  AddOrUpdateNode(node_id, local_view);
  received_node_resources_[node_id] = std::move(local_view);
  return true;
}

bool ClusterResourceManager::RemoveNode(scheduling::NodeID node_id) {
  received_node_resources_.erase(node_id);
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }
  UnindexNodeResources(node_id, it->second.GetLocalView().total);
  nodes_.erase(it);
  return true;
}

bool ClusterResourceManager::SetNodeDraining(const scheduling::NodeID &node_id,
                                             bool is_draining,
                                             int64_t draining_deadline_timestamp_ms) {
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }

  auto *local_view = it->second.GetMutableLocalView();
  local_view->is_draining = is_draining;
  local_view->draining_deadline_timestamp_ms = draining_deadline_timestamp_ms;
  auto rnr_it = received_node_resources_.find(node_id);
  if (rnr_it != received_node_resources_.end()) {
    rnr_it->second.is_draining = is_draining;
    rnr_it->second.draining_deadline_timestamp_ms = draining_deadline_timestamp_ms;
  }

  return true;
}

bool ClusterResourceManager::GetNodeResources(scheduling::NodeID node_id,
                                              NodeResources *ret_resources) const {
  auto it = nodes_.find(node_id);
  if (it != nodes_.end()) {
    *ret_resources = it->second.GetLocalView();
    return true;
  } else {
    return false;
  }
}

const NodeResources &ClusterResourceManager::GetNodeResources(
    scheduling::NodeID node_id) const {
  const auto &node = map_find_or_die(nodes_, node_id);
  return node.GetLocalView();
}

int64_t ClusterResourceManager::NumNodes() const { return nodes_.size(); }

bool ClusterResourceManager::UpdateResourceCapacity(scheduling::NodeID node_id,
                                                    scheduling::ResourceID resource_id,
                                                    double resource_total) {
  auto it = nodes_.find(node_id);
  bool node_was_new = false;
  if (it == nodes_.end()) {
    NodeResources node_resources;
    it = nodes_.emplace(node_id, node_resources).first;
    node_was_new = true;
  }

  FixedPoint resource_total_fp(resource_total);
  const auto &const_view = it->second.GetLocalView();
  auto local_total = const_view.total.Get(resource_id);
  auto local_available = const_view.GetAvailableSum(resource_id);
  if (!node_was_new && resource_total_fp == local_total && local_available >= 0) {
    return false;
  }

  auto local_view = it->second.GetMutableLocalView();
  auto diff_capacity = resource_total_fp - local_total;
  auto total = local_total + diff_capacity;
  auto available = local_available + diff_capacity;
  if (total < 0) {
    total = 0;
  }
  if (available < 0) {
    available = 0;
  }
  local_view->total.Set(resource_id, total);
  local_view->SetAvailableResource(resource_id, available);

  const bool had_positive = local_total > FixedPoint(0);
  const bool has_positive = total > FixedPoint(0);
  if (!had_positive && has_positive) {
    AddToResourceIndex(node_id, resource_id);
  } else if (had_positive && !has_positive) {
    RemoveFromResourceIndex(node_id, resource_id);
  }

  return node_was_new || total != local_total;
}

std::string ClusterResourceManager::GetNodeResourceViewString(
    scheduling::NodeID node_id) const {
  const auto &node = map_find_or_die(nodes_, node_id);
  return node.GetLocalView().DictString();
}

const absl::flat_hash_map<scheduling::NodeID, Node>
    &ClusterResourceManager::GetResourceView() const {
  return nodes_;
}

bool ClusterResourceManager::SubtractNodeAvailableResources(
    scheduling::NodeID node_id, const ResourceRequest &resource_request) {
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }

  NodeResources *resources = it->second.GetMutableLocalView();

  resources->SubtractAvailableAndRemoveNegative(resource_request.GetResourceSet());

  // TODO(swang): We should also subtract object store memory if the task has
  // arguments. Right now we do not modify object_pulls_queued in case of
  // performance regressions in spillback.

  return true;
}

bool ClusterResourceManager::HasFeasibleResources(
    scheduling::NodeID node_id, const ResourceRequest &resource_request) const {
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }

  return it->second.GetLocalView().IsFeasible(resource_request);
}

bool ClusterResourceManager::HasAvailableResources(
    scheduling::NodeID node_id,
    const ResourceRequest &resource_request,
    bool ignore_object_store_memory_requirement) const {
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }

  return it->second.GetLocalView().IsAvailable(resource_request,
                                               ignore_object_store_memory_requirement);
}

bool ClusterResourceManager::AddNodeAvailableResources(scheduling::NodeID node_id,
                                                       const ResourceSet &resource_set) {
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }

  auto node_resources = it->second.GetMutableLocalView();
  for (auto &resource_id : resource_set.ResourceIds()) {
    if (node_resources->total.Has(resource_id)) {
      auto available = node_resources->GetAvailableSum(resource_id);
      auto total = node_resources->total.Get(resource_id);
      auto new_available = available + resource_set.Get(resource_id);
      if (new_available > total) {
        new_available = total;
      }
      node_resources->SetAvailableResource(resource_id, new_available);
    }
  }
  return true;
}

std::string ClusterResourceManager::DebugString(
    std::optional<size_t> max_num_nodes_to_include) const {
  std::stringstream buffer;
  size_t num_nodes_included = 0;
  for (auto &node : GetResourceView()) {
    if (max_num_nodes_to_include.has_value() &&
        num_nodes_included >= max_num_nodes_to_include.value()) {
      break;
    }
    buffer << "node id: " << node.first.ToInt();
    buffer << node.second.GetLocalView().DebugString();
    ++num_nodes_included;
  }
  return buffer.str();
}

bool ClusterResourceManager::SetNodeLabels(
    const scheduling::NodeID &node_id,
    absl::flat_hash_map<std::string, std::string> labels) {
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    NodeResources node_resources;
    node_resources.labels = std::move(labels);
    nodes_.emplace(node_id, std::move(node_resources));
    return true;
  }
  if (it->second.GetLocalView().labels == labels) {
    return false;
  }
  it->second.GetMutableLocalView()->labels = std::move(labels);
  return true;
}

const absl::flat_hash_set<scheduling::NodeID> *
ClusterResourceManager::GetNodesWithResource(scheduling::ResourceID resource_id) const {
  auto it = resource_to_nodes_.find(resource_id);
  if (it == resource_to_nodes_.end()) {
    return nullptr;
  }
  return &it->second;
}

const absl::flat_hash_set<scheduling::NodeID> *ClusterResourceManager::GetCandidateNodes(
    const ResourceRequest &resource_request) const {
  static const absl::flat_hash_set<scheduling::NodeID> kEmptyNodeSet;
  const absl::flat_hash_set<scheduling::NodeID> *smallest_candidates = nullptr;
  for (const auto &[resource_id, quantity] :
       resource_request.GetResourceSet().Resources()) {
    if (resource_id.IsPredefinedResource() || quantity <= FixedPoint(0)) {
      continue;
    }
    // Probe `resource_to_nodes_` before calling `IsImplicitResource()` to avoid
    // `StringIdMap` lock + string copy on present custom/PG resources (implicit
    // resources are never inserted into the index).
    auto it = resource_to_nodes_.find(resource_id);
    if (it == resource_to_nodes_.end()) {
      if (!resource_id.IsImplicitResource()) {
        return &kEmptyNodeSet;
      }
      continue;
    }
    if (smallest_candidates == nullptr ||
        it->second.size() < smallest_candidates->size()) {
      smallest_candidates = &it->second;
    }
  }
  return smallest_candidates;
}

const absl::flat_hash_map<std::string, std::string>
    &ClusterResourceManager::GetNodeLabels(scheduling::NodeID node_id) const {
  const auto &node = map_find_or_die(nodes_, node_id);
  return node.GetLocalView().labels;
}

FixedPoint ClusterResourceManager::GetNodeTotalResources(
    scheduling::NodeID node_id, scheduling::ResourceID resource_id) const {
  const auto &node = map_find_or_die(nodes_, node_id);
  return node.GetLocalView().total.Get(resource_id);
}

void ClusterResourceManager::RecordMetrics() const {
  local_resource_view_node_count_gauge_.Record(static_cast<double>(nodes_.size()));
}

}  // namespace ray
