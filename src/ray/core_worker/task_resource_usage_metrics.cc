// Copyright 2026 The Ray Authors.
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

#include "ray/core_worker/task_resource_usage_metrics.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace ray {
namespace core {

TaskResourceUsageMetrics::TaskResourceUsageMetrics(
    std::unique_ptr<observability::MetricInterface> avg_cpu_cores,
    std::unique_ptr<observability::MetricInterface> peak_cpu_cores,
    std::unique_ptr<observability::MetricInterface> memory_growth_bytes,
    std::unique_ptr<observability::MetricInterface> peak_memory_bytes,
    std::unique_ptr<observability::MetricInterface> gpu_utilization_percent,
    std::unique_ptr<observability::MetricInterface> peak_gpu_memory_bytes)
    : avg_cpu_cores_(std::move(avg_cpu_cores)),
      peak_cpu_cores_(std::move(peak_cpu_cores)),
      memory_growth_bytes_(std::move(memory_growth_bytes)),
      peak_memory_bytes_(std::move(peak_memory_bytes)),
      gpu_utilization_percent_(std::move(gpu_utilization_percent)),
      peak_gpu_memory_bytes_(std::move(peak_gpu_memory_bytes)) {}

void TaskResourceUsageMetrics::Add(const std::string &task_name,
                                   const rpc::TaskResourceUsage &usage) {
  Batch batch;
  {
    absl::MutexLock lock(&mutex_);
    const bool has_own_name =
        names_.contains(task_name) ||
        (names_.size() < kMaxNames && names_.insert(task_name).second);
    pending_.emplace_back(has_own_name ? task_name : kOtherName, usage);
    if (pending_.size() < kBatchSize) {
      return;
    }
    batch.swap(pending_);
  }
  RecordBatch(batch);
}

void TaskResourceUsageMetrics::Flush() {
  Batch batch;
  {
    absl::MutexLock lock(&mutex_);
    batch.swap(pending_);
  }
  RecordBatch(batch);
}

void TaskResourceUsageMetrics::RecordBatch(const Batch &batch) {
  for (const auto &[name, usage] : batch) {
    if (usage.has_avg_cpu_cores()) {
      avg_cpu_cores_->Record(usage.avg_cpu_cores(), {{"Name", name}});
    }
    if (usage.has_peak_cpu_cores()) {
      peak_cpu_cores_->Record(usage.peak_cpu_cores(), {{"Name", name}});
    }
    if (usage.has_start_memory_bytes() && usage.has_peak_memory_bytes()) {
      memory_growth_bytes_->Record(usage.peak_memory_bytes() - usage.start_memory_bytes(),
                                   {{"Name", name}});
      peak_memory_bytes_->Record(usage.peak_memory_bytes(), {{"Name", name}});
    }
    if (usage.has_gpu_utilization_percent()) {
      gpu_utilization_percent_->Record(usage.gpu_utilization_percent(), {{"Name", name}});
    }
    if (usage.has_peak_gpu_memory_bytes()) {
      peak_gpu_memory_bytes_->Record(usage.peak_gpu_memory_bytes(), {{"Name", name}});
    }
  }
}

}  // namespace core
}  // namespace ray
