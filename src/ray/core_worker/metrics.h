// Copyright 2025 The Ray Authors.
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

#include <cmath>
#include <memory>
#include <vector>

#include "ray/stats/metric.h"
#include "ray/stats/percentile_metric.h"

namespace ray {
namespace core {

inline ray::stats::Gauge GetTaskByStateGaugeMetric() {
  /// Tracks tasks by state, including pending, running, and finished tasks.
  /// This metric may be recorded from multiple components processing the task in Ray,
  /// including the submitting core worker, executor core worker, and pull manager.
  ///
  /// To avoid metric collection conflicts between components reporting on the same task,
  /// we use the "Source" required label.
  return ray::stats::Gauge{
      /*name=*/"tasks",
      /*description=*/"Current number of tasks currently in a particular state.",
      /*unit=*/"",
      // Expected tags:
      // - State: the task state, as described by rpc::TaskState proto in common.proto
      // - Name: the name of the function called (Keep this tag name in sync with the
      // TASK_OR_ACTOR_NAME_TAG_KEY in
      // python/ray/_private/telemetry/metric_cardinality.py)
      // - IsRetry: whether the task is a retry
      // - Source: component reporting, e.g., "core_worker", "executor", or "pull_manager"
      /*tag_keys=*/{"State", "Name", "Source", "IsRetry", "JobId"},
  };
}
inline ray::stats::Gauge GetOwnedObjectsByStateGaugeMetric() {
  return ray::stats::Gauge{
      /*name=*/"owned_objects",
      /*description=*/"Current number of objects owned by this worker grouped by state.",
      /*unit=*/"count",
      // Expected tags:
      // - State: Spilled, InMemory, InPlasma, PendingCreation
      /*tag_keys=*/{"State", "JobId"},
  };
}

inline ray::stats::Gauge GetSizeOfOwnedObjectsByStateGaugeMetric() {
  return ray::stats::Gauge{
      /*name=*/"owned_objects_size",
      /*description=*/"Current size of objects owned by this worker grouped by state.",
      /*unit=*/"bytes",
      // Expected tags:
      // - State: Spilled, InMemory, InPlasma, PendingCreation
      /*tag_keys=*/{"State", "JobId"},
  };
}

inline ray::stats::Gauge GetTotalLineageBytesGaugeMetric() {
  return ray::stats::Gauge{
      /*name=*/"total_lineage_bytes",
      /*description=*/
      "Total amount of memory used to store task specs for lineage reconstruction.",
      /*unit=*/"",
      /*tag_keys=*/{},
  };
}

/// @brief Counter of attempts to recover lost objects owned by this worker.
/// @return The `object_recovery_attempts` counter, tagged by recovery Type.
inline ray::stats::Count GetObjectRecoveryAttemptsCountMetric() {
  return ray::stats::Count{
      /*name=*/"object_recovery_attempts",
      /*description=*/
      "Total number of recovery attempts for lost objects owned by this worker. A lost "
      "object can contribute one Pin attempt if recoverable via secondary copy. ",
      "It can also contribute a reconstruct attempt if no copy could be found."
      /*unit=*/"",
      // Expected tags:
      // - Type: "Pin" (promote a secondary copy to primary) or "Reconstruct"
      //   (resubmit the task that created the object).
      /*tag_keys=*/{"Type"},
  };
}

/// @brief Counter of task retries scheduled by this worker as the task owner.
/// @return The `task_retry_submissions` counter, tagged by Reason and Name.
inline ray::stats::Count GetTaskRetrySubmissionsCountMetric() {
  return ray::stats::Count{
      /*name=*/"task_retry_submissions",
      /*description=*/
      "Total number of times this worker resubmitted a task it owns, either to retry "
      "a failed attempt or to reconstruct a lost object.",
      /*unit=*/"",
      // Expected tags:
      // - Reason: the rpc::ErrorType name of the failed attempt (e.g. OUT_OF_MEMORY,
      //   WORKER_DIED, NODE_DIED), or LINEAGE_RECONSTRUCTION.
      // - Name: the name of the function called (Keep this tag name in sync with the
      // TASK_OR_ACTOR_NAME_TAG_KEY in
      // python/ray/_private/telemetry/metric_cardinality.py)
      /*tag_keys=*/{"Reason", "Name"},
  };
}

inline std::unique_ptr<ray::stats::PercentileMetric>
GetSchedulerPlacementTimePercentileMsMetric() {
  return std::make_unique<ray::stats::PercentileMetric>(
      /*name=*/"scheduler_placement_time_ms",
      /*description=*/
      "The time it takes for a workload (task, actor, placement group) to be placed. "
      "This is the time from when the tasks dependencies are resolved to when it "
      "actually reserves resources on a node to run.",
      /*unit=*/"ms",
      /*max_expected_value=*/10000.0,
      /*num_buckets=*/128);
}

// The histograms of the resources that tasks use, which the task's owner records by task
// name when RAY_enable_task_resource_usage is on. Keep their names in sync with
// TASK_RESOURCE_USAGE_METRICS in python/ray/_private/telemetry/metric_cardinality.py, so
// that the metrics agent merges the series of all workers on a node.

/// Slightly above the usual core counts, because a task that keeps one core busy uses a
/// bit more than one in total. With a bound at 1, it would look like it needs 1.5.
inline std::vector<double> GetTaskCpuCoresBoundaries() {
  return {
      0.1, 0.25, 0.5, 0.75, 1.1, 1.5, 2.2, 3.3, 4.4, 6.6, 8.8, 13, 17.6, 26, 35, 50, 70};
}

/// 64 MiB to 512 GiB. Each is 1.41 times the previous one, which limits how far off a
/// percentile computed from the buckets can be.
inline std::vector<double> GetTaskMemoryBytesBoundaries() {
  std::vector<double> boundaries;
  for (int i = 0; i <= 26; i++) {
    boundaries.push_back(std::round(64.0 * 1024 * 1024 * std::pow(2, i / 2.0)));
  }
  return boundaries;
}

inline ray::stats::Histogram GetTaskCpuCoresAvgHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"task_cpu_cores_avg",
      /*description=*/
      "Average number of CPU cores that a task used, including its child processes.",
      /*unit=*/"",
      /*boundaries=*/GetTaskCpuCoresBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

inline ray::stats::Histogram GetTaskCpuCoresPeakHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"task_cpu_cores_peak",
      /*description=*/"Number of CPU cores that a task used in its busiest second.",
      /*unit=*/"",
      /*boundaries=*/GetTaskCpuCoresBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

inline ray::stats::Histogram GetTaskMemoryGrowthBytesHistogramMetric() {
  // Many tasks grow the worker's memory by nothing or by a few MiB. Without buckets
  // below 64 MiB, a percentile of such growth would come out near 61 MiB, because
  // Prometheus places values evenly within a bucket.
  std::vector<double> boundaries = {0};
  for (int mib = 1; mib < 64; mib *= 2) {
    boundaries.push_back(mib * 1024.0 * 1024);
  }
  const std::vector<double> memory_boundaries = GetTaskMemoryBytesBoundaries();
  boundaries.insert(boundaries.end(), memory_boundaries.begin(), memory_boundaries.end());
  return ray::stats::Histogram{
      /*name=*/"task_memory_growth_bytes",
      /*description=*/
      "How far the worker's memory, excluding the object store, rose above its level "
      "at the start of a task.",
      /*unit=*/"bytes",
      /*boundaries=*/boundaries,
      /*tag_keys=*/{"Name"},
  };
}

inline ray::stats::Histogram GetTaskMemoryPeakBytesHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"task_memory_peak_bytes",
      /*description=*/
      "Peak memory of the worker, excluding the object store, while a task ran.",
      /*unit=*/"bytes",
      /*boundaries=*/GetTaskMemoryBytesBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

inline ray::stats::Histogram GetTaskGpuUtilizationPercentHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"task_gpu_utilization_percent",
      /*description=*/
      "Average utilization of the whole GPUs that a task requested, over the task.",
      /*unit=*/"percent",
      // With buckets at 0 and 1, a percentile of idle GPUs comes out near 0.
      /*boundaries=*/{0, 1, 5, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100},
      /*tag_keys=*/{"Name"},
  };
}

inline ray::stats::Histogram GetTaskGpuMemoryPeakBytesHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"task_gpu_memory_peak_bytes",
      /*description=*/
      "Peak GPU memory in use on the whole GPUs that a task requested, summed over "
      "the GPUs and including other processes on them.",
      /*unit=*/"bytes",
      /*boundaries=*/GetTaskMemoryBytesBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

// The histograms of the resources that actors use, which the actor's own worker records
// by class name, one value per window of up to a minute. Keep their names in sync with
// ACTOR_RESOURCE_USAGE_METRICS in python/ray/_private/telemetry/metric_cardinality.py.

inline ray::stats::Histogram GetActorCpuCoresAvgHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"actor_cpu_cores_avg",
      /*description=*/
      "Average number of CPU cores that an actor used in each window of up to a minute, "
      "including its child processes.",
      /*unit=*/"",
      /*boundaries=*/GetTaskCpuCoresBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

inline ray::stats::Histogram GetActorCpuCoresPeakHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"actor_cpu_cores_peak",
      /*description=*/
      "Number of CPU cores that an actor used in the busiest second of each window of up to a minute.",
      /*unit=*/"",
      /*boundaries=*/GetTaskCpuCoresBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

inline ray::stats::Histogram GetActorMemoryPeakBytesHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"actor_memory_peak_bytes",
      /*description=*/
      "Peak memory of an actor, excluding the object store, in each window of up to a minute.",
      /*unit=*/"bytes",
      /*boundaries=*/GetTaskMemoryBytesBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

/// Recorded by the raylet, because a worker that's killed can't. A metric of its own, not
/// part of actor_memory_peak_bytes, because the raylet reads the process's private pages
/// rather than its resident pages that aren't shared.
inline ray::stats::Histogram GetActorMemoryAtOomKillBytesHistogramMetric() {
  return ray::stats::Histogram{
      /*name=*/"actor_memory_at_oom_kill_bytes",
      /*description=*/
      "Memory of an actor, excluding the object store, when Ray killed it because its "
      "node ran low on memory.",
      /*unit=*/"bytes",
      /*boundaries=*/GetTaskMemoryBytesBoundaries(),
      /*tag_keys=*/{"Name"},
  };
}

}  // namespace core
}  // namespace ray
