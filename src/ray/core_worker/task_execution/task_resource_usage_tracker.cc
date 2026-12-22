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

#include "ray/core_worker/task_execution/task_resource_usage_tracker.h"

#include <algorithm>
#include <optional>
#include <utility>

#ifdef __linux__
#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#endif

namespace ray {
namespace core {

namespace {

/// The window that peak_cpu_cores is averaged over.
constexpr absl::Duration kCpuWindow = absl::Seconds(1);

/// If sampling paused for longer than this, e.g. because the sampling thread was busy,
/// a memory peak could have been missed.
constexpr absl::Duration kMaxSampleGap = absl::Seconds(1);

/// The busiest second is found among the windows that end with a reading, and a window
/// that starts between two readings counts the CPU time between them as if it were spread
/// evenly. Readings further apart than this could hide the busiest second, or make that
/// guess too rough.
constexpr absl::Duration kMaxCpuWindowGap = absl::Milliseconds(250);

}  // namespace

#ifdef __linux__

namespace {

absl::Duration CpuTime(const struct rusage &usage) {
  return absl::DurationFromTimeval(usage.ru_utime) +
         absl::DurationFromTimeval(usage.ru_stime);
}

bool HasUnaccountedChildren() {
  struct sigaction action;
  if (sigaction(SIGCHLD, nullptr, &action) != 0 || action.sa_handler == SIG_IGN ||
      (action.sa_flags & SA_NOCLDWAIT) != 0) {
    // The kernel discards the usage of exited children, so there's no way to know.
    return true;
  }
  // WNOWAIT leaves an exited child for its owner to wait for.
  siginfo_t info;
  return waitid(P_ALL, 0, &info, WEXITED | WNOHANG | WNOWAIT) == 0 || errno != ECHILD;
}

/// \return Resident minus shared memory, or nullopt if it's not available.
std::optional<int64_t> ReadMemoryBytes() {
  // Kept open because opening it every time nearly doubles the cost of a usage reading.
  static const int fd = open("/proc/self/statm", O_RDONLY | O_CLOEXEC);
  char buffer[128];
  // Reading from the start makes the kernel generate the contents again.
  const ssize_t size = pread(fd, buffer, sizeof(buffer) - 1, 0);
  if (size <= 0) {
    return std::nullopt;
  }
  buffer[size] = '\0';
  long long resident_pages = 0;  // NOLINT(runtime/int): matches the format below.
  long long shared_pages = 0;    // NOLINT(runtime/int)
  // A real process has some of both, but some container runtimes report zeros.
  if (sscanf(buffer, "%*s %lld %lld", &resident_pages, &shared_pages) != 2 ||
      resident_pages == 0 || shared_pages == 0) {
    return std::nullopt;
  }
  static const int64_t page_size = sysconf(_SC_PAGESIZE);
  return (resident_pages - shared_pages) * page_size;
}

}  // namespace

std::optional<ProcessUsage> ReadProcessUsage() {
  struct timespec now;
  struct rusage self;
  struct rusage exited_children;
  // Before reading the children's usage. Otherwise another thread could wait for a child
  // in between, and its usage would be in neither.
  const bool has_unaccounted_children = HasUnaccountedChildren();
  const auto memory_bytes = ReadMemoryBytes();
  if (!memory_bytes.has_value() || clock_gettime(CLOCK_MONOTONIC, &now) != 0 ||
      getrusage(RUSAGE_SELF, &self) != 0 ||
      getrusage(RUSAGE_CHILDREN, &exited_children) != 0) {
    return std::nullopt;
  }
  ProcessUsage usage;
  usage.time = absl::DurationFromTimespec(now);
  usage.cpu = CpuTime(self);
  usage.exited_children_cpu = CpuTime(exited_children);
  usage.exited_children_page_faults = exited_children.ru_minflt;
  // Linux counts in units of 512 bytes, whatever the block size of the disk.
  usage.disk_read_bytes = (self.ru_inblock + exited_children.ru_inblock) * 512;
  usage.disk_write_bytes = (self.ru_oublock + exited_children.ru_oublock) * 512;
  usage.has_unaccounted_children = has_unaccounted_children;
  usage.memory_bytes = *memory_bytes;
  return usage;
}

#else

std::optional<ProcessUsage> ReadProcessUsage() { return std::nullopt; }

#endif

void TaskResourceUsageTracker::StartTask() {
  const auto usage = read_usage_();
  absl::MutexLock lock(&mutex_);
  Reset(usage);
}

void TaskResourceUsageTracker::RestartTask() {
  const auto usage = read_usage_();
  absl::MutexLock lock(&mutex_);
  if (start_.has_value()) {
    Reset(usage);
  }
}

void TaskResourceUsageTracker::Reset(const std::optional<ProcessUsage> &start) {
  start_ = start;
  gpu_usage_.reset();
  recent_.clear();
  num_samples_ = 0;
  peak_memory_bytes_ = 0;
  peak_cpu_cores_ = 0;
  saw_children_ = false;
  longest_gap_ = absl::ZeroDuration();
  if (start.has_value()) {
    AddReading(*start);
  }
}

void TaskResourceUsageTracker::Sample() {
  absl::MutexLock lock(&mutex_);
  if (!start_.has_value()) {
    return;
  }
  // Read while holding the lock, so that the reading belongs to the running task.
  if (const auto usage = read_usage_(); usage.has_value()) {
    AddReading(*usage);
    saw_children_ |= usage->has_unaccounted_children;
    num_samples_++;
  }
}

void TaskResourceUsageTracker::SetGpuUsage(double utilization_percent,
                                           int64_t start_memory_bytes,
                                           int64_t peak_memory_bytes) {
  absl::MutexLock lock(&mutex_);
  if (start_.has_value()) {
    gpu_usage_ = GpuUsage{utilization_percent, start_memory_bytes, peak_memory_bytes};
  }
}

std::optional<rpc::TaskResourceUsage> TaskResourceUsageTracker::FinishTask() {
  absl::MutexLock lock(&mutex_);
  const auto start = std::exchange(start_, std::nullopt);
  const auto gpu_usage = std::exchange(gpu_usage_, std::nullopt);
  if (!start.has_value() || num_samples_ == 0) {
    return std::nullopt;
  }
  const auto end = read_usage_();
  if (!end.has_value() || start->has_unaccounted_children ||
      end->has_unaccounted_children) {
    // The GPU readings cover whole devices, so child processes don't affect them.
    if (!gpu_usage.has_value()) {
      return std::nullopt;
    }
    rpc::TaskResourceUsage result;
    SetGpuUsageFields(*gpu_usage, result);
    return result;
  }
  // A sample can land in a shorter task by chance. Reporting those would favor the
  // longest runs of a short task.
  const absl::Duration duration = end->time - start->time;
  if (duration < absl::Milliseconds(kSampleIntervalMs)) {
    return std::nullopt;
  }
  AddReading(*end);

  rpc::TaskResourceUsage result;
  const double avg_cpu_cores = absl::FDivDuration(
      end->cpu - start->cpu + end->exited_children_cpu - start->exited_children_cpu,
      duration);
  result.set_avg_cpu_cores(avg_cpu_cores);
  result.set_disk_read_bytes(end->disk_read_bytes - start->disk_read_bytes);
  result.set_disk_write_bytes(end->disk_write_bytes - start->disk_write_bytes);
  if (gpu_usage.has_value()) {
    SetGpuUsageFields(*gpu_usage, result);
  }

  // The samples don't cover child processes, so the peaks would be too low.
  if (saw_children_ ||
      end->exited_children_page_faults != start->exited_children_page_faults ||
      end->exited_children_cpu != start->exited_children_cpu) {
    return result;
  }
  if (duration < kCpuWindow) {
    // No whole window, so the average is the only value.
    result.set_peak_cpu_cores(avg_cpu_cores);
  } else if (longest_gap_ <= kMaxCpuWindowGap) {
    result.set_peak_cpu_cores(peak_cpu_cores_);
  }
  if (longest_gap_ <= kMaxSampleGap) {
    result.set_start_memory_bytes(start->memory_bytes);
    result.set_peak_memory_bytes(peak_memory_bytes_);
  }
  return result;
}

void TaskResourceUsageTracker::SetGpuUsageFields(const GpuUsage &gpu_usage,
                                                 rpc::TaskResourceUsage &result) {
  result.set_gpu_utilization_percent(gpu_usage.utilization_percent);
  result.set_start_gpu_memory_bytes(gpu_usage.start_memory_bytes);
  result.set_peak_gpu_memory_bytes(gpu_usage.peak_memory_bytes);
}

void TaskResourceUsageTracker::AddReading(const ProcessUsage &usage) {
  if (!recent_.empty()) {
    longest_gap_ = std::max(longest_gap_, usage.time - recent_.back().time);
  }
  recent_.push_back(usage);
  peak_memory_bytes_ = std::max(peak_memory_bytes_, usage.memory_bytes);

  // The window that ends with this reading. Keep the latest reading at or before its
  // start, and those after it.
  const absl::Duration window_start = usage.time - kCpuWindow;
  while (recent_.size() > 1 && recent_[1].time <= window_start) {
    recent_.pop_front();
  }
  if (recent_.front().time > window_start) {
    return;  // The task hasn't run for a whole window yet.
  }
  const ProcessUsage &before = recent_[0];
  const ProcessUsage &after = recent_[1];
  if (after.time - before.time > kMaxCpuWindowGap) {
    return;  // FinishTask leaves out the peak then.
  }
  const absl::Duration cpu_at_window_start =
      before.cpu +
      (after.cpu - before.cpu) *
          absl::FDivDuration(window_start - before.time, after.time - before.time);
  peak_cpu_cores_ = std::max(
      peak_cpu_cores_, absl::FDivDuration(usage.cpu - cpu_at_window_start, kCpuWindow));
}

}  // namespace core
}  // namespace ray
