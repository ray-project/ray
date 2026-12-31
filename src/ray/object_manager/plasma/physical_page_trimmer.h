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
#include <sstream>
#include <string>
#include <unordered_map>

#include "ray/object_manager/metrics.h"
#include "ray/object_manager/plasma/allocator.h"
#include "ray/object_manager/plasma/page_state_ledger.h"
#include "ray/object_manager/plasma/physical_backing_system.h"

namespace plasma {

/// State machine for Plasma primary-arena physical page reclamation.
enum class PhysicalTrimmerState : uint8_t {
  kDisabled = 0,
  kIdle = 1,
  kTrimming = 2,
  kSuspendedOom = 3,
  kNoProgress = 4,
};

const char *PhysicalTrimmerStateName(PhysicalTrimmerState state);

/// Scheduling directive returned by controller methods so PlasmaStore (or a unit
/// test harness) can manage at most one deduplicated callback at a time.
enum class TrimScheduleAction : uint8_t {
  /// Leave any existing scheduled callback untouched.
  kKeep = 0,
  /// Cancel any scheduled callback and do not post a new one.
  kCancel = 1,
  /// Replace any scheduled callback with a new one after `delay_ms`.
  kSchedule = 2,
  /// Replace any scheduled callback with a zero-delay separate-turn OOM resume
  /// callback (`OnOomResumeCallback()`).
  kScheduleOomResume = 3,
};

struct TrimScheduleDirective {
  TrimScheduleAction action = TrimScheduleAction::kKeep;
  int64_t delay_ms = 0;
};

/// Cumulative and point-in-time telemetry snapshot for observability & tests.
struct PhysicalTrimTelemetry {
  PhysicalTrimmerState state = PhysicalTrimmerState::kDisabled;
  std::string disabled_reason;

  // Primary arena accounting inputs.
  int64_t primary_logical_bytes = 0;
  int64_t primary_backing_bytes = 0;
  double logical_to_backing_ratio = 0.0;

  // Ledger state truth.
  PageStateCounts ledger_counts;

  // Scan / cursor / pass progress.
  size_t cursor_page = 0;
  uint64_t scanned_pages_total = 0;
  uint64_t scanned_words_total = 0;
  uint64_t last_quantum_scanned_pages = 0;
  uint64_t last_quantum_scanned_words = 0;
  uint64_t full_ledger_passes_total = 0;
  uint64_t no_progress_entries_total = 0;

  // Advised vs observed-reclaimed bytes (kept strictly separate).
  uint64_t advised_bytes_total = 0;
  uint64_t observed_reclaimed_bytes_total = 0;

  // Quantum & MADV_REMOVE syscall execution.
  uint64_t quantums_total = 0;
  uint64_t remove_calls_total = 0;
  uint64_t remove_ranges_total = 0;
  uint64_t remove_eintr_retries_total = 0;
  uint64_t remove_eagain_total = 0;
  uint64_t remove_permanent_errors_total = 0;
  uint64_t remove_total_duration_ns = 0;
  uint64_t remove_max_duration_ns = 0;
  uint64_t quantum_total_duration_ns = 0;
  uint64_t quantum_max_duration_ns = 0;
  int last_remove_errno = 0;
  std::unordered_map<int, uint64_t> remove_errors_by_errno;

  // Backing admission telemetry from allocator.
  BackingAdmissionMetrics admission_metrics;
};

/// Synchronous controller for bounded Linux tmpfs physical page reclamation.
///
/// Runs strictly inside the PlasmaStore serialization gate (`PlasmaStore::mutex_`),
/// mutating neither allocator topology nor spawning background threads. Each
/// scheduled callback runs at most one bounded quantum and returns a single
/// `TrimScheduleDirective` for the Store's deduplicated timer/callback slot.
class PhysicalPageTrimmer {
 public:
  PhysicalPageTrimmer(IAllocator &allocator,
                      std::function<bool()> has_pending_primary_create);

  /// Initial schedule directive when PlasmaStore starts.
  TrimScheduleDirective Start();

  /// Permanently stops the controller for shutdown (prevents new quantums).
  TrimScheduleDirective Stop();

  /// Main controller callback invoked by PlasmaStore's deduplicated timer.
  TrimScheduleDirective OnTimerCallback();

  /// Separate zero-delay callback invoked after primary allocation pressure
  /// clears in SUSPENDED_OOM. Transitions to IDLE without sampling usage or
  /// reclaiming pages and schedules the first usage sample after
  /// `check_interval_ms`.
  TrimScheduleDirective OnOomResumeCallback();

  /// Notifies the controller that primary-arena allocation pressure occurred
  /// (pending primary Create or observed primary allocation OOM, even if
  /// recovered via eviction or fallback). Device-selection errors (`device_num != 0`)
  /// must NOT call this.
  TrimScheduleDirective OnPrimaryAllocationPressure();

  /// Notifies the controller that pending primary Create requests have drained
  /// (via completion or client disconnect). If currently in SUSPENDED_OOM and
  /// no primary Create remains pending, requests a separate zero-delay
  /// `OnOomResumeCallback`.
  TrimScheduleDirective OnPrimaryCreatePressureCleared();

  /// Notifies the controller of a foreground Create/Get/Seal request.
  /// While in TRIMMING (and when `foreground_max_defer_ms > 0`), replaces an
  /// ordinary continuation with a fixed non-extending eligibility check after
  /// `foreground_max_defer_ms`, preserving any existing controller-interval
  /// backoff (including EAGAIN retry backoff and post-foreground-quantum backoff).
  TrimScheduleDirective OnForegroundRequest();

  /// Publishes current policy inputs, ledger truth, scan progress, reclaim,
  /// and admission metrics to Ray's metrics subsystem.
  void RecordMetrics() const;

  /// Appends human-readable trimmer and ledger state to `buffer`.
  void GetDebugDump(std::stringstream &buffer) const;

  /// Accessors for state and telemetry.
  PhysicalTrimmerState state() const { return state_; }
  bool is_stopped() const { return stopped_; }
  bool is_foreground_deferred() const { return foreground_defer_active_; }
  int64_t foreground_defer_deadline_ns() const { return foreground_defer_deadline_ns_; }
  bool is_retry_backoff_active() const { return retry_backoff_active_; }
  bool is_check_interval_backoff_active() const {
    return retry_backoff_active_ || post_foreground_backoff_active_;
  }
  PhysicalTrimTelemetry GetTelemetry() const;

 private:
  struct UsageSample {
    int64_t logical_bytes = 0;
    int64_t backing_bytes = 0;
    double ratio = 0.0;
    bool ok = false;
    int err = 0;
  };

  UsageSample SamplePrimaryUsage();
  void FuseOff(const std::string &reason);
  TrimScheduleDirective RunTrimQuantum(const UsageSample &before_sample);

  IAllocator &allocator_;
  std::function<bool()> has_pending_primary_create_;
  PhysicalPageTrimConfig config_;
  std::shared_ptr<PhysicalBackingSystemInterface> backing_system_;
  PrimaryArenaInfo arena_;

  PhysicalTrimmerState state_ = PhysicalTrimmerState::kDisabled;
  bool stopped_ = false;
  std::string disabled_reason_;

  // Continuous low-ratio grace tracking in IDLE.
  std::optional<int64_t> low_ratio_since_ns_;

  // Free generation snapshot captured when entering NO_PROGRESS.
  uint64_t no_progress_free_generation_ = 0;

  // True when an OOM-resume zero-delay callback has already been requested.
  bool oom_resume_pending_ = false;

  // Foreground non-extending deferral state while TRIMMING.
  bool foreground_defer_active_ = false;
  int64_t foreground_defer_deadline_ns_ = 0;

  // True while waiting out an EAGAIN retry backoff (`check_interval_ms`).
  bool retry_backoff_active_ = false;

  // True while waiting out the mandatory `check_interval_ms` cooldown after a
  // foreground-deferred eligibility check ran a quantum and trimming continues.
  bool post_foreground_backoff_active_ = false;

  // Telemetry state.
  PhysicalTrimTelemetry telemetry_;
  uint64_t last_recorded_advised_bytes_ = 0;
  uint64_t last_recorded_reclaimed_bytes_ = 0;

  // Ray stats metrics (low-cardinality labels only).
  mutable ray::stats::Gauge primary_bytes_gauge_{
      ray::GetPlasmaPhysicalTrimPrimaryBytesGaugeMetric()};
  mutable ray::stats::Gauge primary_ratio_gauge_{
      ray::GetPlasmaPhysicalTrimRatioGaugeMetric()};
  mutable ray::stats::Gauge ledger_pages_gauge_{
      ray::GetPlasmaPhysicalTrimLedgerPagesGaugeMetric()};
  mutable ray::stats::Gauge ledger_bytes_gauge_{
      ray::GetPlasmaPhysicalTrimLedgerBytesGaugeMetric()};
  mutable ray::stats::Gauge in_flight_claim_gauge_{
      ray::GetPlasmaPhysicalTrimInFlightClaimGaugeMetric()};
  mutable ray::stats::Gauge scan_progress_gauge_{
      ray::GetPlasmaPhysicalTrimScanProgressGaugeMetric()};
  mutable ray::stats::Sum advised_bytes_sum_{
      ray::GetPlasmaPhysicalTrimAdvisedBytesSumMetric()};
  mutable ray::stats::Sum observed_reclaimed_bytes_sum_{
      ray::GetPlasmaPhysicalTrimObservedReclaimedBytesSumMetric()};
  mutable ray::stats::Count remove_calls_count_{
      ray::GetPlasmaPhysicalTrimRemoveCallsCountMetric()};
  mutable ray::stats::Histogram remove_duration_ms_hist_{
      ray::GetPlasmaPhysicalTrimRemoveDurationMsHistogramMetric()};
  mutable ray::stats::Histogram quantum_duration_ms_hist_{
      ray::GetPlasmaPhysicalTrimQuantumDurationMsHistogramMetric()};
  mutable ray::stats::Gauge duration_max_ms_gauge_{
      ray::GetPlasmaPhysicalTrimMaxDurationMsGaugeMetric()};
};

}  // namespace plasma
