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
// limitations under the License

#include "ray/raylet/placement_group_resource_manager.h"

#include <cctype>
#include <fstream>
#include <memory>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ray/common/scheduling/placement_group_util.h"
#include "ray/raylet/deferred_resource_releaser.h"

namespace ray {

namespace raylet {

void PlacementGroupResourceManager::ReturnUnusedBundle(
    const std::unordered_set<BundleID, pair_hash> &in_use_bundles) {
  for (auto iter = bundle_spec_map_.begin(); iter != bundle_spec_map_.end();) {
    if (0 == in_use_bundles.count(iter->first)) {
      RAY_CHECK_OK(ReturnBundle(*iter->second));
      bundle_spec_map_.erase(iter++);
    } else {
      iter++;
    }
  }
}

NewPlacementGroupResourceManager::NewPlacementGroupResourceManager(
    ClusterResourceScheduler &cluster_resource_scheduler)
    : cluster_resource_scheduler_(cluster_resource_scheduler) {}

bool NewPlacementGroupResourceManager::PrepareBundle(
    const BundleSpecification &bundle_spec) {
  auto iter = pg_bundles_.find(bundle_spec.BundleId());
  if (iter != pg_bundles_.end()) {
    if (iter->second->state_ == CommitState::COMMITTED) {
      // If the bundle state is already committed, it means that prepare request is just
      // stale.
      RAY_LOG(DEBUG) << "Duplicate prepare bundle request, skip it directly. This should "
                        "only happen when GCS restarts.";
      return true;
    } else {
      // If there was a bundle in prepare state, it already locked resources, we will
      // return bundle resources so that we can start from the prepare phase again.
      RAY_CHECK_OK(ReturnBundle(bundle_spec));
    }
  }

  if (cluster_resource_scheduler_.GetLocalResourceManager().IsLocalNodeDraining()) {
    return false;
  }

  auto resource_instances = std::make_shared<TaskResourceInstances>();
  bool allocated =
      cluster_resource_scheduler_.GetLocalResourceManager().AllocateLocalTaskResources(
          bundle_spec.GetRequiredResources(), resource_instances);

  if (!allocated) {
    return false;
  }

  auto bundle_state =
      std::make_shared<BundleTransactionState>(CommitState::PREPARED, resource_instances);
  pg_bundles_[bundle_spec.BundleId()] = bundle_state;
  bundle_spec_map_.emplace(
      bundle_spec.BundleId(),
      std::make_shared<BundleSpecification>(bundle_spec.GetMessage()));

  return true;
}

bool NewPlacementGroupResourceManager::PrepareBundles(
    const std::vector<std::shared_ptr<const BundleSpecification>> &bundle_specs) {
  std::vector<std::shared_ptr<const BundleSpecification>> prepared_bundles;
  for (const auto &bundle_spec : bundle_specs) {
    if (PrepareBundle(*bundle_spec)) {
      prepared_bundles.emplace_back(bundle_spec);
    } else {
      // Terminate the preparation phase if any of bundle cannot be prepared.
      break;
    }
  }

  if (prepared_bundles.size() != bundle_specs.size()) {
    RAY_LOG(DEBUG) << "There are one or more bundles request resource failed, will "
                      "release the requested resources before.";
    for (const auto &bundle : prepared_bundles) {
      RAY_CHECK_OK(ReturnBundle(*bundle));
      // Erase from `bundle_spec_map_`.
      const auto &iter = bundle_spec_map_.find(bundle->BundleId());
      if (iter != bundle_spec_map_.end()) {
        bundle_spec_map_.erase(iter);
      }
    }
    return false;
  }
  return true;
}

void NewPlacementGroupResourceManager::CommitBundle(
    const BundleSpecification &bundle_spec) {
  auto it = pg_bundles_.find(bundle_spec.BundleId());
  if (it == pg_bundles_.end()) {
    // We should only ever receive a commit for a non-existent placement group when a
    // placement group is created and removed in quick succession.
    RAY_LOG(DEBUG)
        << "Received a commit message for an unknown bundle. The bundle info is "
        << bundle_spec.DebugString();
    return;
  } else {
    // Ignore request If the bundle state is already committed.
    if (it->second->state_ == CommitState::COMMITTED) {
      RAY_LOG(DEBUG) << "Duplicate commit bundle request, skip it directly.";
      return;
    }
  }

  const auto &bundle_state = it->second;
  bundle_state->state_ = CommitState::COMMITTED;

  const auto &task_resource_instances = *bundle_state->resources_;

  const auto &resources = bundle_spec.GetFormattedResources();
  for (const auto &resource : resources) {
    const auto &resource_name = resource.first;
    const auto &original_resource_name = GetOriginalResourceName(resource_name);
    if (original_resource_name != kBundle_ResourceLabel) {
      const auto &instances =
          task_resource_instances.Get(ResourceID(original_resource_name));
      cluster_resource_scheduler_.GetLocalResourceManager().AddLocalResourceInstances(
          scheduling::ResourceID{resource_name}, instances);
    } else {
      cluster_resource_scheduler_.GetLocalResourceManager().AddLocalResourceInstances(
          scheduling::ResourceID{resource_name}, {resource.second});
    }
  }
}

void NewPlacementGroupResourceManager::CommitBundles(
    const std::vector<std::shared_ptr<const BundleSpecification>> &bundle_specs) {
  for (const auto &bundle_spec : bundle_specs) {
    CommitBundle(*bundle_spec);
  }
}

Status NewPlacementGroupResourceManager::ReturnBundle(
    const BundleSpecification &bundle_spec) {
  auto it = pg_bundles_.find(bundle_spec.BundleId());
  if (it == pg_bundles_.end()) {
    RAY_LOG(DEBUG) << "Duplicate cancel request, skip it directly.";
    return Status::OK();
  }

  const auto &bundle_state = it->second;
  if (bundle_state->state_ == CommitState::PREPARED) {
    // Commit bundle first so that we can remove the bundle with consistent
    // implementation.
    CommitBundle(bundle_spec);
  }

  DeferredResourceReleaser::FlushedBundleReleases flushed_deferred;
  if (deferred_resource_releaser_ != nullptr) {
    flushed_deferred = deferred_resource_releaser_->FlushBundleScopedReleases(
        bundle_spec.BundleId(), it->second->resources_.get());
  }

  // Substract placement group resources from resource allocator
  // `ClusterResourceScheduler`.
  const auto &placement_group_resources = bundle_spec.GetFormattedResources();
  auto resource_instances = std::make_shared<TaskResourceInstances>();
  auto allocated =
      cluster_resource_scheduler_.GetLocalResourceManager().AllocateLocalTaskResources(
          placement_group_resources, resource_instances);

  if (!allocated) {
    if (!flushed_deferred.empty() && deferred_resource_releaser_ != nullptr) {
      deferred_resource_releaser_->RollbackFlushedBundleReleases(
          std::move(flushed_deferred));
    }
    RAY_LOG(WARNING) << "Bundle resources are still in use. GCS should retry to release "
                        "a bundle. It only happens if a scheduler allocated resources, "
                        "but a worker hasn't been started. "
                     << bundle_spec.DebugString();
    return Status::Invalid("Bundle resources are still in use. Retry again.");
  } else if (!flushed_deferred.empty()) {
    // Transfer active TPU worker-exit waits onto the bundle's underlying
    // node-level TPU resources while releasing non-TPU resources immediately.
    auto remaining_resources =
        std::make_shared<TaskResourceInstances>(*it->second->resources_);
    auto deferred_tpu =
        DeferredResourceReleaser::ExtractDeferredTPUResources(*remaining_resources);
    cluster_resource_scheduler_.GetLocalResourceManager().ReleaseWorkerResources(
        remaining_resources);
    deferred_resource_releaser_->DeferUntilAllExited(
        bundle_spec.BundleId(), std::move(flushed_deferred), std::move(deferred_tpu));
  } else {
    // Return original resources to resource allocator `ClusterResourceScheduler`.
    auto original_resources = it->second->resources_;
    cluster_resource_scheduler_.GetLocalResourceManager().ReleaseWorkerResources(
        original_resources);
  }

  const bool has_other_pending_pg_tpu =
      deferred_resource_releaser_ != nullptr &&
      deferred_resource_releaser_->HasPendingBundleScopedReleasesForPg(
          bundle_spec.PlacementGroupId());

  for (const auto &resource : placement_group_resources) {
    auto resource_id = scheduling::ResourceID{resource.first};
    if (has_other_pending_pg_tpu && IsTPUOrPlacementGroupTPUResource(resource_id)) {
      auto wildcard = ParsePgFormattedResource(resource.first,
                                               /*for_wildcard_resource=*/true,
                                               /*for_indexed_resource=*/false);
      if (wildcard.has_value()) {
        // Another bundle in this placement group still has a pending deferred
        // TPU release referencing the shared wildcard key; keep it until that
        // bundle is returned or its worker exits.
        continue;
      }
    }
    if (cluster_resource_scheduler_.GetLocalResourceManager().IsAvailableResourceEmpty(
            resource_id)) {
      RAY_LOG(DEBUG) << "Available bundle resource:[" << resource.first
                     << "] is empty, Will delete it from local resource";
      // Delete local resource if available resource is empty when return bundle, or there
      // will be resource leak.
      cluster_resource_scheduler_.GetLocalResourceManager().DeleteLocalResource(
          resource_id);
    } else {
      RAY_LOG(DEBUG) << "Available bundle resource:[" << resource.first
                     << "] is not empty. Resources are not deleted from the local node.";
    }
  }
  pg_bundles_.erase(it);
  return Status::OK();
}

}  // namespace raylet
}  // namespace ray
