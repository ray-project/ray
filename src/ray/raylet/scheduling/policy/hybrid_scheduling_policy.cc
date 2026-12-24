// Copyright 2021 The Ray Authors.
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

#include "ray/raylet/scheduling/policy/hybrid_scheduling_policy.h"

#include <functional>

namespace ray {

namespace raylet_scheduling_policy {

bool HybridSchedulingPolicy::IsNodeFeasible(
    const scheduling::NodeID &node_id,
    const NodeFilter &node_filter,
    const NodeResources &node_resources,
    const ResourceRequest &resource_request) const {
  if (!is_node_alive_(node_id)) {
    return false;
  }

  if (node_filter != NodeFilter::kAny) {
    const bool has_gpu = node_resources.total.Has(ResourceID::GPU());
    if (node_filter == NodeFilter::kGPU && !has_gpu) {
      return false;
    } else if (node_filter == NodeFilter::kNonGpu && has_gpu) {
      return false;
    }
  }

  return node_resources.IsFeasible(resource_request);
}

namespace {
float ComputeNodeScoreImpl(const NodeResources &node_resources, float spread_threshold) {
  float critical_resource_utilization =
      node_resources.CalculateCriticalResourceUtilization();
  if (critical_resource_utilization < spread_threshold) {
    critical_resource_utilization = 0;
  }
  return critical_resource_utilization;
}
}  // namespace

float HybridSchedulingPolicy::ComputeNodeScore(const scheduling::NodeID &node_id,
                                               float spread_threshold) const {
  const auto local_it = nodes_.find(node_id);
  RAY_CHECK(local_it != nodes_.end());
  return ComputeNodeScoreImpl(local_it->second.GetLocalView(), spread_threshold);
}

scheduling::NodeID HybridSchedulingPolicy::GetBestNode(
    std::vector<std::pair<scheduling::NodeID, float>> &node_scores,
    size_t num_candidate_nodes,
    std::optional<scheduling::NodeID> preferred_node_id,
    float preferred_node_score) const {
  RAY_CHECK(!node_scores.empty());
  RAY_CHECK(num_candidate_nodes >= 1);
  // Pick the top num_candidate_nodes nodes with the lowest score.
  // First, sort nodes by id so that we always break ties between nodes in the same
  // order.
  std::sort(
      node_scores.begin(),
      node_scores.end(),
      [](const std::pair<scheduling::NodeID, float> &a,
         const std::pair<scheduling::NodeID, float> &b) { return a.first < b.first; });
  // Then sort nodes by scores and preserve the order of equivalent elements.
  std::stable_sort(
      node_scores.begin(),
      node_scores.end(),
      [](const std::pair<scheduling::NodeID, float> &a,
         const std::pair<scheduling::NodeID, float> &b) { return a.second < b.second; });

  // If prioritize local node, always pick local node is it has the minimal
  // score across all candidates.
  if (preferred_node_id.has_value()) {
    if (preferred_node_score <= node_scores.front().second) {
      return preferred_node_id.value();
    }
  }
  size_t node_index = absl::Uniform<size_t>(
      bitgenref_, 0u, std::min(num_candidate_nodes, node_scores.size()));
  return node_scores[node_index].first;
}

NodeSchedulingResult HybridSchedulingPolicy::ScheduleImpl(
    const ResourceRequest &resource_request,
    float spread_threshold,
    bool force_spillback,
    bool require_node_available,
    NodeFilter node_filter,
    const std::string &preferred_node,
    int32_t schedule_top_k_absolute,
    float scheduler_top_k_fraction,
    const absl::flat_hash_set<scheduling::NodeID> *candidate_nodes) {
  if (candidate_nodes != nullptr && candidate_nodes->empty()) {
    return NodeSchedulingResult::Infeasible();
  }
  // Nodes that are feasible and currently have available resources.
  std::vector<std::pair<scheduling::NodeID, float>> available_nodes;
  // Nodes that are feasible but currently do not have available resources.
  std::vector<std::pair<scheduling::NodeID, float>> feasible_and_unavailable_nodes;
  // Check whether the local node is available and feasible. We'll use this to
  // help prioritize the local node when force_spillback=false.
  bool preferred_node_is_available = false;
  bool preferred_node_is_feasible = false;
  scheduling::NodeID preferred_node_id = local_node_id_;
  if (!preferred_node.empty()) {
    auto new_id = scheduling::NodeID(preferred_node);
    if (nodes_.contains(new_id)) {
      preferred_node_id = new_id;
    }
  }
  auto evaluate_node = [&](const scheduling::NodeID &node_id,
                           const NodeResources &node_resources) {
    if (force_spillback && node_id == preferred_node_id) {
      return;
    }
    if (IsNodeFeasible(node_id, node_filter, node_resources, resource_request)) {
      bool ignore_pull_manager_at_capacity = false;
      if (node_id == preferred_node_id) {
        // It's okay if the local node's pull manager is at
        // capacity because we will eventually spill the task
        // back from the waiting queue if its args cannot be
        // pulled.
        ignore_pull_manager_at_capacity = true;
        preferred_node_is_feasible = true;
      }
      bool is_available =
          node_resources.IsAvailable(resource_request, ignore_pull_manager_at_capacity);
      if (node_id == preferred_node_id && is_available) {
        preferred_node_is_available = true;
      }
      float node_score = ComputeNodeScoreImpl(node_resources, spread_threshold);
      RAY_LOG(DEBUG) << "Node " << node_id.ToInt() << " is "
                     << (is_available ? "available" : "not available") << " for request "
                     << resource_request.DebugString()
                     << " with critical resource utilization " << node_score
                     << " based on local view " << node_resources.DebugString();
      if (is_available) {
        available_nodes.push_back({node_id, node_score});
      } else {
        feasible_and_unavailable_nodes.push_back({node_id, node_score});
      }
    }
  };

  if (candidate_nodes != nullptr) {
    for (const auto &node_id : *candidate_nodes) {
      const auto it = nodes_.find(node_id);
      RAY_CHECK(it != nodes_.end());
      evaluate_node(node_id, it->second.GetLocalView());
    }
  } else {
    for (const auto &pair : nodes_) {
      evaluate_node(pair.first, pair.second.GetLocalView());
    }
  }

  size_t num_candidate_nodes =
      std::max<int32_t>(schedule_top_k_absolute,
                        static_cast<int32_t>(nodes_.size() * scheduler_top_k_fraction));

  if (!available_nodes.empty()) {
    bool prioritize_preferred_node = !force_spillback && preferred_node_is_available;
    // First prioritize available nodes.
    return NodeSchedulingResult::Scheduled(GetBestNode(
        available_nodes,
        num_candidate_nodes,
        prioritize_preferred_node ? std::optional<scheduling::NodeID>(preferred_node_id)
                                  : std::optional<scheduling::NodeID>(),
        prioritize_preferred_node ? ComputeNodeScore(preferred_node_id, spread_threshold)
                                  : 0.0f));
  }
  if (!feasible_and_unavailable_nodes.empty() && !require_node_available) {
    bool prioritize_preferred_node = !force_spillback && preferred_node_is_feasible;
    // If there are no available nodes, and the caller is okay with an
    // unavailable node, check the feasible nodes next.
    return NodeSchedulingResult::Scheduled(GetBestNode(
        feasible_and_unavailable_nodes,
        num_candidate_nodes,
        prioritize_preferred_node ? std::optional<scheduling::NodeID>(preferred_node_id)
                                  : std::optional<scheduling::NodeID>(),
        prioritize_preferred_node ? ComputeNodeScore(preferred_node_id, spread_threshold)
                                  : 0.0f));
  }
  if (!feasible_and_unavailable_nodes.empty()) {
    return NodeSchedulingResult::NoNodeAvailable();
  }
  return NodeSchedulingResult::Infeasible();
}

NodeSchedulingResult HybridSchedulingPolicy::Schedule(
    const ResourceRequest &resource_request, SchedulingOptions options) {
  RAY_CHECK(options.scheduling_type_ == SchedulingType::HYBRID)
      << "HybridPolicy policy requires type = HYBRID";
  const absl::flat_hash_set<scheduling::NodeID> *candidate_nodes =
      cluster_resource_manager_ != nullptr
          ? cluster_resource_manager_->GetCandidateNodes(resource_request)
          : nullptr;
  if (candidate_nodes != nullptr && candidate_nodes->empty()) {
    return NodeSchedulingResult::Infeasible();
  }
  if (!options.avoid_gpu_nodes_ || resource_request.Has(ResourceID::GPU())) {
    return ScheduleImpl(resource_request,
                        options.spread_threshold_,
                        options.avoid_local_node_,
                        options.require_node_available_,
                        NodeFilter::kAny,
                        options.preferred_node_id_,
                        options.schedule_top_k_absolute_,
                        options.scheduler_top_k_fraction_,
                        candidate_nodes);
  }

  // Try schedule on non-GPU nodes.
  auto result = ScheduleImpl(resource_request,
                             options.spread_threshold_,
                             options.avoid_local_node_,
                             /*require_node_available*/ true,
                             NodeFilter::kNonGpu,
                             options.preferred_node_id_,
                             options.schedule_top_k_absolute_,
                             options.scheduler_top_k_fraction_,
                             candidate_nodes);
  if (result.IsScheduled()) {
    return result;
  }

  // If we cannot find any available node from non-gpu nodes, fallback to the original
  // scheduling
  return ScheduleImpl(resource_request,
                      options.spread_threshold_,
                      options.avoid_local_node_,
                      options.require_node_available_,
                      NodeFilter::kAny,
                      options.preferred_node_id_,
                      options.schedule_top_k_absolute_,
                      options.scheduler_top_k_fraction_,
                      candidate_nodes);
}

}  // namespace raylet_scheduling_policy
}  // namespace ray
