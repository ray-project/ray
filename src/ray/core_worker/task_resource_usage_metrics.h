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

#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_set.h"
#include "absl/synchronization/mutex.h"
#include "ray/observability/metric_interface.h"
#include "src/ray/protobuf/public/task_resource_usage.pb.h"

namespace ray {
namespace core {

/**
  Records the resources used by the tasks that this worker owns, as histograms by task
  name.

  The task's owner records them, not the worker that ran it, so that only the nodes of
  the processes that submit tasks export time series, not every node that runs them. It
  records them in batches, because recording each task's values on its own costs about
  twice as much: the owner's other work between two tasks pushes the metrics' data out of
  the CPU cache. Thread-safe.
*/
class TaskResourceUsageMetrics {
 public:
  /// Users can give every task its own name. Tasks with a name beyond this many are
  /// recorded as kOtherName. The metrics agent has a limit for the whole node.
  static constexpr size_t kMaxNames = 100;
  static constexpr char kOtherName[] = "(other)";
  /// Add() records the tasks it collected once there are this many.
  static constexpr size_t kBatchSize = 100;

  TaskResourceUsageMetrics(
      std::unique_ptr<observability::MetricInterface> avg_cpu_cores,
      std::unique_ptr<observability::MetricInterface> peak_cpu_cores,
      std::unique_ptr<observability::MetricInterface> memory_growth_bytes,
      std::unique_ptr<observability::MetricInterface> peak_memory_bytes,
      std::unique_ptr<observability::MetricInterface> gpu_utilization_percent,
      std::unique_ptr<observability::MetricInterface> peak_gpu_memory_bytes);

  /// Add the usage of one successful task, to be recorded with the next batch or by
  /// Flush(). Fields that aren't set are skipped.
  void Add(const std::string &task_name, const rpc::TaskResourceUsage &usage)
      ABSL_LOCKS_EXCLUDED(mutex_);

  /// Record the tasks added since the last batch. The task manager calls this with its
  /// other metrics, every few seconds and before the worker exits.
  void Flush() ABSL_LOCKS_EXCLUDED(mutex_);

 private:
  using Batch = std::vector<std::pair<std::string, rpc::TaskResourceUsage>>;

  void RecordBatch(const Batch &batch);

  const std::unique_ptr<observability::MetricInterface> avg_cpu_cores_;
  const std::unique_ptr<observability::MetricInterface> peak_cpu_cores_;
  const std::unique_ptr<observability::MetricInterface> memory_growth_bytes_;
  const std::unique_ptr<observability::MetricInterface> peak_memory_bytes_;
  const std::unique_ptr<observability::MetricInterface> gpu_utilization_percent_;
  const std::unique_ptr<observability::MetricInterface> peak_gpu_memory_bytes_;

  absl::Mutex mutex_;
  absl::flat_hash_set<std::string> names_ ABSL_GUARDED_BY(mutex_);
  Batch pending_ ABSL_GUARDED_BY(mutex_);
};

}  // namespace core
}  // namespace ray
