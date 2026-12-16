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

/// If sampling paused for longer than this, e.g. because the sampling thread waited for
/// the GIL, a peak could have been missed.
constexpr absl::Duration kMaxSampleGap = absl::Seconds(1);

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
  usage.has_unaccounted_children = HasUnaccountedChildren();
  usage.memory_bytes = *memory_bytes;
  return usage;
}

#else

std::optional<ProcessUsage> ReadProcessUsage() { return std::nullopt; }

#endif

void TaskResourceUsageTracker::StartTask() {
  const auto usage = read_usage_();
  absl::MutexLock lock(&mutex_);
  start_ = usage;
  recent_.clear();
  num_samples_ = 0;
  peak_memory_bytes_ = 0;
  peak_cpu_cores_ = 0;
  longest_gap_ = absl::ZeroDuration();
  if (usage.has_value()) {
    AddReading(*usage);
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
    num_samples_++;
  }
}

std::optional<rpc::TaskResourceUsage> TaskResourceUsageTracker::FinishTask() {
  absl::MutexLock lock(&mutex_);
  const auto start = std::exchange(start_, std::nullopt);
  if (!start.has_value() || num_samples_ == 0) {
    return std::nullopt;
  }
  const auto end = read_usage_();
  if (!end.has_value() || start->has_unaccounted_children ||
      end->has_unaccounted_children) {
    return std::nullopt;
  }
  // A sample can land in a shorter task by chance. Reporting those would favor the
  // longest runs of a short task.
  if (end->time - start->time < absl::Milliseconds(kSampleIntervalMs)) {
    return std::nullopt;
  }
  AddReading(*end);

  rpc::TaskResourceUsage result;
  const double avg_cpu_cores = absl::FDivDuration(
      end->cpu - start->cpu + end->exited_children_cpu - start->exited_children_cpu,
      end->time - start->time);
  result.set_avg_cpu_cores(avg_cpu_cores);
  result.set_disk_read_bytes(end->disk_read_bytes - start->disk_read_bytes);
  result.set_disk_write_bytes(end->disk_write_bytes - start->disk_write_bytes);

  const bool ran_children =
      end->exited_children_page_faults != start->exited_children_page_faults;
  // The samples don't cover child processes, so they'd be too low if there were any.
  if (!ran_children && longest_gap_ <= kMaxSampleGap) {
    // Tasks shorter than the window have no other value.
    result.set_peak_cpu_cores(std::max(peak_cpu_cores_, avg_cpu_cores));
    result.set_start_memory_bytes(start->memory_bytes);
    result.set_peak_memory_bytes(peak_memory_bytes_);
  }
  return result;
}

void TaskResourceUsageTracker::AddReading(const ProcessUsage &usage) {
  if (!recent_.empty()) {
    longest_gap_ = std::max(longest_gap_, usage.time - recent_.back().time);
  }
  recent_.push_back(usage);
  // Keep the latest reading that is at least one window old, and those after it.
  while (recent_.size() > 1 && usage.time - recent_[1].time >= kCpuWindow) {
    recent_.pop_front();
  }
  const ProcessUsage &window_start = recent_.front();
  if (usage.time - window_start.time >= kCpuWindow) {
    peak_cpu_cores_ = std::max(
        peak_cpu_cores_,
        absl::FDivDuration(usage.cpu - window_start.cpu, usage.time - window_start.time));
  }
  peak_memory_bytes_ = std::max(peak_memory_bytes_, usage.memory_bytes);
}

}  // namespace core
}  // namespace ray
