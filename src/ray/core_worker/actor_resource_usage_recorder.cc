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

#include "ray/core_worker/actor_resource_usage_recorder.h"

#include <memory>
#include <string>
#include <utility>

namespace ray {
namespace core {

ActorResourceUsageRecorder::ActorResourceUsageRecorder(
    std::unique_ptr<observability::MetricInterface> avg_cpu_cores,
    std::unique_ptr<observability::MetricInterface> peak_cpu_cores,
    std::unique_ptr<observability::MetricInterface> peak_memory_bytes,
    std::function<std::optional<ProcessUsage>()> read_usage)
    : avg_cpu_cores_(std::move(avg_cpu_cores)),
      peak_cpu_cores_(std::move(peak_cpu_cores)),
      peak_memory_bytes_(std::move(peak_memory_bytes)),
      tracker_(std::move(read_usage)) {}

void ActorResourceUsageRecorder::Start(const std::string &class_name) {
  absl::MutexLock lock(&mutex_);
  if (running_) {
    return;
  }
  running_ = true;
  class_name_ = class_name.substr(class_name.find_last_of('.') + 1);
  num_samples_ = 0;
  tracker_.StartTask();
}

void ActorResourceUsageRecorder::Sample() {
  absl::MutexLock lock(&mutex_);
  if (!running_) {
    return;
  }
  tracker_.Sample();
  if (++num_samples_ >= kSamplesPerWindow) {
    RecordWindow();
    num_samples_ = 0;
    tracker_.StartTask();
  }
}

void ActorResourceUsageRecorder::Stop() {
  absl::MutexLock lock(&mutex_);
  if (!running_) {
    return;
  }
  running_ = false;
  RecordWindow();
}

void ActorResourceUsageRecorder::RecordWindow() {
  const auto usage = tracker_.FinishTask();
  if (!usage.has_value()) {
    return;
  }
  if (usage->has_avg_cpu_cores()) {
    avg_cpu_cores_->Record(usage->avg_cpu_cores(), {{"Name", class_name_}});
  }
  if (usage->has_peak_cpu_cores()) {
    peak_cpu_cores_->Record(usage->peak_cpu_cores(), {{"Name", class_name_}});
  }
  if (usage->has_peak_memory_bytes()) {
    peak_memory_bytes_->Record(usage->peak_memory_bytes(), {{"Name", class_name_}});
  }
}

}  // namespace core
}  // namespace ray
