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
#include <deque>
#include <functional>
#include <optional>
#include <utility>

#include "absl/base/thread_annotations.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "src/ray/protobuf/public/task_resource_usage.pb.h"

namespace ray {
namespace core {

/// What this process has used, read at one point in time.
struct ProcessUsage {
  /// Monotonic time of the reading.
  absl::Duration time;
  /// CPU time of all threads since the process started.
  absl::Duration cpu;
  /// CPU time of the child processes that exited and were waited for.
  absl::Duration exited_children_cpu;
  /// Minor page faults of the same child processes. Every process has some, so a
  /// change means that a child ran, even one too short to register CPU time.
  int64_t exited_children_page_faults = 0;
  /// Bytes read from and written to disk, by this process and the same child processes.
  int64_t disk_read_bytes = 0;
  int64_t disk_write_bytes = 0;
  /// Whether there are children whose usage isn't in the fields above.
  bool has_unaccounted_children = false;
  /// Resident memory that isn't shared, so without the object store.
  int64_t memory_bytes = 0;
  /// CPU time of the thread that took the reading.
  absl::Duration thread_cpu;
};

/**
  Read the usage of the current process.

  \return nullopt if the platform doesn't provide it, which only Linux does, or if a read
  fails.
*/
std::optional<ProcessUsage> ReadProcessUsage();

/**
  Measures the CPU, memory and disk that a task or an actor method uses.

  Usage is only available for the whole worker process. That's the task's usage while
  it's the only task running, but what other threads of the process use counts too. So
  tasks that run at the same time, as in an actor that runs methods concurrently, report
  nothing. So do the tasks of a process that uses the CPU between tasks, which is how a
  background thread shows up: after a task, Sample checks the next pause in which no
  task runs. Until a later pause shows the process idle, such a task reports only if
  the threads other than the one that runs it stay under kMaxCoresBetweenTasks. A value
  that the readings can't measure correctly, such as the memory of child processes, is
  left out rather than reported too low.

  Thread-safe. The threads that run tasks call StartTask and FinishTask while another
  thread calls Sample every kSampleIntervalMs.
*/
class TaskResourceUsageTracker {
 public:
  static constexpr int64_t kSampleIntervalMs = 100;
  /// More than this many cores used between two tasks means that something other than
  /// the tasks uses the CPU, and would be counted in them too.
  static constexpr double kMaxCoresBetweenTasks = 0.1;

  explicit TaskResourceUsageTracker(
      std::function<std::optional<ProcessUsage>()> read_usage = ReadProcessUsage)
      : read_usage_(std::move(read_usage)) {}

  /// Start tracking a task. Every FinishTask must have a StartTask before it.
  void StartTask() ABSL_LOCKS_EXCLUDED(mutex_);

  /// Start measuring the running task again, leaving out what it used so far. Does
  /// nothing unless exactly one task is running.
  void RestartTask() ABSL_LOCKS_EXCLUDED(mutex_);

  /// Record the current usage if exactly one task is running. Between tasks, read it
  /// until it shows whether the process uses the CPU in this pause.
  void Sample() ABSL_LOCKS_EXCLUDED(mutex_);

  /**
    Add the GPU usage that the worker's language runtime measured for the running task,
    which FinishTask reports with the rest. Does nothing unless exactly one task is
    running.
  */
  void SetGpuUsage(double utilization_percent,
                   int64_t start_memory_bytes,
                   int64_t peak_memory_bytes) ABSL_LOCKS_EXCLUDED(mutex_);

  /**
    Stop tracking the task.

    \return The task's usage, with the GPU usage if SetGpuUsage was called. Nullopt if
    the task ran for less than kSampleIntervalMs, if no sample was taken while it ran,
    if another task ran at the same time, or if the process used more than
    kMaxCoresBetweenTasks cores in the last pause between tasks that Sample checked and
    its threads other than the one that ran the task used that much while it ran.
    Only the GPU usage, or nullopt without it, if the usage couldn't be read at the
    end or if child processes were running when the task started or finished. Without the
    peaks and memory if the task ran child processes, which the samples don't cover.
    Without the CPU peak if two readings were more than 250 ms apart, and without the
    memory if more than a second apart, because a peak could have been missed between
    them.
  */
  std::optional<rpc::TaskResourceUsage> FinishTask() ABSL_LOCKS_EXCLUDED(mutex_);

 private:
  /// Start measuring a task from this reading.
  void Reset(const std::optional<ProcessUsage> &start)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  void AddReading(const ProcessUsage &usage) ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  /// Read the usage between tasks, and once it covers enough time, set
  /// busy_between_tasks_.
  void CheckPause() ABSL_EXCLUSIVE_LOCKS_REQUIRED(mutex_);

  const std::function<std::optional<ProcessUsage>()> read_usage_;

  absl::Mutex mutex_;
  /// The number of tasks that started and haven't finished.
  int num_running_ ABSL_GUARDED_BY(mutex_) = 0;
  /// Whether no task is running, and Sample has yet to check this pause between tasks.
  bool checking_pause_ ABSL_GUARDED_BY(mutex_) = false;
  /// The reading that the pause is measured from: the end of the last task, or the first
  /// sample after it if that wasn't read.
  std::optional<ProcessUsage> pause_start_ ABSL_GUARDED_BY(mutex_);
  /// Whether the process used more than kMaxCoresBetweenTasks cores in the last pause
  /// that Sample checked.
  bool busy_between_tasks_ ABSL_GUARDED_BY(mutex_) = false;
  /// The reading when the running task started. Nullopt if no task is running, if the
  /// usage couldn't be read then, or if tasks overlap.
  std::optional<ProcessUsage> start_ ABSL_GUARDED_BY(mutex_);
  /// The running task's GPU usage, if SetGpuUsage was called. Has only the GPU fields.
  rpc::TaskResourceUsage gpu_usage_ ABSL_GUARDED_BY(mutex_);
  /// The readings of about the last second, to compute peak_cpu_cores_.
  std::deque<ProcessUsage> recent_ ABSL_GUARDED_BY(mutex_);
  int64_t num_samples_ ABSL_GUARDED_BY(mutex_) = 0;
  int64_t peak_memory_bytes_ ABSL_GUARDED_BY(mutex_) = 0;
  /// The highest average over a second that ended with a reading.
  double peak_cpu_cores_ ABSL_GUARDED_BY(mutex_) = 0;
  /// Whether a sample saw a child process that the readings don't account for.
  bool saw_children_ ABSL_GUARDED_BY(mutex_) = false;
  /// The longest time between two consecutive readings.
  absl::Duration longest_gap_ ABSL_GUARDED_BY(mutex_);
};

}  // namespace core
}  // namespace ray
