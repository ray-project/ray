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

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "absl/base/thread_annotations.h"
#include "absl/synchronization/mutex.h"
#include "ray/core_worker/task_execution/task_resource_usage_tracker.h"
#include "ray/observability/metric_interface.h"

namespace ray {
namespace core {

/**
  Records the resources that this worker's actor uses, as histograms by actor class.

  Unlike the usage of a single call, this covers actors whose calls overlap and actors
  with background threads, because the whole process is the actor's.

  An actor can run for weeks, and one that's killed can't report anything at the end. So
  this divides the actor's life into windows of about a minute and records each as it
  ends. An actor that dies without running its exit code loses only the window it was in.

  Thread-safe.
*/
class ActorResourceUsageRecorder {
 public:
  /// The number of samples in a window, which makes it last about a minute.
  static constexpr int64_t kSamplesPerWindow =
      60 * 1000 / TaskResourceUsageTracker::kSampleIntervalMs;

  ActorResourceUsageRecorder(
      std::unique_ptr<observability::MetricInterface> avg_cpu_cores,
      std::unique_ptr<observability::MetricInterface> peak_cpu_cores,
      std::unique_ptr<observability::MetricInterface> peak_memory_bytes,
      std::function<std::optional<ProcessUsage>()> read_usage = ReadProcessUsage);

  /// Start recording. Call this once, before the actor's creation task runs. Values are
  /// recorded under the last part of the class name, which is the part that the names of
  /// the actor's calls have.
  void Start(const std::string &class_name) ABSL_LOCKS_EXCLUDED(mutex_);

  /// Read the actor's usage, and record the window if it's complete. Call this every
  /// TaskResourceUsageTracker::kSampleIntervalMs. Does nothing if not started.
  void Sample() ABSL_LOCKS_EXCLUDED(mutex_);

  /// Record the last window, which is shorter, and stop. Call this before the worker
  /// exits. Does nothing if not started.
  void Stop() ABSL_LOCKS_EXCLUDED(mutex_);

 private:
  void RecordWindow() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  const std::unique_ptr<observability::MetricInterface> avg_cpu_cores_;
  const std::unique_ptr<observability::MetricInterface> peak_cpu_cores_;
  const std::unique_ptr<observability::MetricInterface> peak_memory_bytes_;

  absl::Mutex mutex_;
  /// Measures each window as if it were a task that runs alone in the process. Not the
  /// tracker that measures the actor's calls, which stops while they overlap.
  TaskResourceUsageTracker tracker_ ABSL_GUARDED_BY(mutex_);
  bool running_ ABSL_GUARDED_BY(mutex_) = false;
  std::string class_name_ ABSL_GUARDED_BY(mutex_);
  int64_t num_samples_ ABSL_GUARDED_BY(mutex_) = 0;
};

}  // namespace core
}  // namespace ray
