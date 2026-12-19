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

#include <cmath>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "ray/stats/metric.h"

namespace ray {
namespace core {

TaskResourceUsageMetrics::TaskResourceUsageMetrics(
    std::unique_ptr<observability::MetricInterface> avg_cpu_cores,
    std::unique_ptr<observability::MetricInterface> peak_cpu_cores,
    std::unique_ptr<observability::MetricInterface> memory_growth_bytes,
    std::unique_ptr<observability::MetricInterface> peak_memory_bytes)
    : avg_cpu_cores_(std::move(avg_cpu_cores)),
      peak_cpu_cores_(std::move(peak_cpu_cores)),
      memory_growth_bytes_(std::move(memory_growth_bytes)),
      peak_memory_bytes_(std::move(peak_memory_bytes)) {}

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
  }
}

std::unique_ptr<TaskResourceUsageMetrics> CreateTaskResourceUsageMetrics() {
  const std::vector<std::string> tag_keys = {"Name"};
  // Slightly above the usual core counts, because a task that keeps one core busy uses a
  // bit more than one in total. With a bound at 1, it would look like it needs 1.5.
  const std::vector<double> cpu_bounds = {
      0.1, 0.25, 0.5, 0.75, 1.1, 1.5, 2.2, 3.3, 4.4, 6.6, 8.8, 13, 17.6, 26, 35, 50, 70};
  // 64 MiB to 512 GiB. Each is 1.41 times the previous one, which limits how far off a
  // percentile computed from the buckets can be.
  std::vector<double> memory_bounds;
  for (int i = 0; i <= 26; i++) {
    memory_bounds.push_back(std::round(64.0 * 1024 * 1024 * std::pow(2, i / 2.0)));
  }
  // Many tasks grow the worker's memory by nothing or by a few MiB. Without buckets
  // below 64 MiB, a percentile of such growth would come out near 61 MiB, because
  // Prometheus places values evenly within a bucket.
  std::vector<double> growth_bounds = {0};
  for (int mib = 1; mib < 64; mib *= 2) {
    growth_bounds.push_back(mib * 1024.0 * 1024);
  }
  growth_bounds.insert(growth_bounds.end(), memory_bounds.begin(), memory_bounds.end());
  return std::make_unique<TaskResourceUsageMetrics>(
      std::make_unique<stats::Histogram>(
          /*name=*/"task_cpu_cores_avg",
          /*description=*/
          "Average number of CPU cores that a task used, including its child processes.",
          /*unit=*/"",
          cpu_bounds,
          tag_keys),
      std::make_unique<stats::Histogram>(
          /*name=*/"task_cpu_cores_peak",
          /*description=*/"Number of CPU cores that a task used in its busiest second.",
          /*unit=*/"",
          cpu_bounds,
          tag_keys),
      std::make_unique<stats::Histogram>(
          /*name=*/"task_memory_growth_bytes",
          /*description=*/
          "How far the worker's memory, excluding the object store, rose above its level "
          "at the start of a task.",
          /*unit=*/"bytes",
          growth_bounds,
          tag_keys),
      std::make_unique<stats::Histogram>(
          /*name=*/"task_memory_peak_bytes",
          /*description=*/
          "Peak memory of the worker, excluding the object store, while a task ran.",
          /*unit=*/"bytes",
          memory_bounds,
          tag_keys));
}

}  // namespace core
}  // namespace ray
