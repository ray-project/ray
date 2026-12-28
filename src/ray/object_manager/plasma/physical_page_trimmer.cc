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

#include "ray/object_manager/plasma/physical_page_trimmer.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <string>
#include <utility>

#include "absl/strings/str_cat.h"
#include "ray/util/logging.h"

namespace plasma {

namespace {

constexpr int64_t kNanosPerMs = 1000LL * 1000LL;
constexpr double kNanosPerMsDouble = 1e6;

}  // namespace

const char *PhysicalTrimmerStateName(PhysicalTrimmerState state) {
  switch (state) {
  case PhysicalTrimmerState::kDisabled:
    return "DISABLED";
  case PhysicalTrimmerState::kIdle:
    return "IDLE";
  case PhysicalTrimmerState::kTrimming:
    return "TRIMMING";
  case PhysicalTrimmerState::kSuspendedOom:
    return "SUSPENDED_OOM";
  case PhysicalTrimmerState::kNoProgress:
    return "NO_PROGRESS";
  }
  return "UNKNOWN";
}

PhysicalPageTrimmer::PhysicalPageTrimmer(
    IAllocator &allocator, std::function<bool()> has_pending_primary_create)
    : allocator_(allocator),
      has_pending_primary_create_(std::move(has_pending_primary_create)),
      config_(allocator.GetPhysicalTrimConfig()),
      backing_system_(allocator.GetBackingSystem()),
      arena_(allocator.GetPrimaryArenaInfo()) {
  if (!backing_system_) {
    backing_system_ = GetDefaultPhysicalBackingSystem();
  }

  if (!allocator_.IsPhysicalTrimEnabled()) {
    state_ = PhysicalTrimmerState::kDisabled;
    disabled_reason_ = "disabled by allocator config or preflight";
  } else if (allocator_.GetPageStateLedger() == nullptr || !arena_.Valid()) {
    state_ = PhysicalTrimmerState::kDisabled;
    disabled_reason_ = "primary arena descriptor or page ledger unavailable";
  } else {
    std::string reason;
    if (!ValidatePhysicalPageTrimConfig(config_, arena_.page_size, &reason)) {
      state_ = PhysicalTrimmerState::kDisabled;
      disabled_reason_ = reason;
    } else {
      state_ = PhysicalTrimmerState::kIdle;
    }
  }
  telemetry_.state = state_;
  telemetry_.disabled_reason = disabled_reason_;
}

TrimScheduleDirective PhysicalPageTrimmer::Start() {
  if (stopped_ || state_ == PhysicalTrimmerState::kDisabled) {
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }
  return TrimScheduleDirective{TrimScheduleAction::kSchedule, config_.check_interval_ms};
}

TrimScheduleDirective PhysicalPageTrimmer::Stop() {
  stopped_ = true;
  oom_resume_pending_ = false;
  foreground_defer_active_ = false;
  retry_backoff_active_ = false;
  return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
}

PhysicalPageTrimmer::UsageSample PhysicalPageTrimmer::SamplePrimaryUsage() {
  UsageSample sample;
  const int64_t allocated = allocator_.Allocated();
  const int64_t fallback = allocator_.FallbackAllocated();
  sample.logical_bytes = std::max<int64_t>(0, allocated - fallback);

  const BackingBytesResult res = backing_system_->GetBackingBytes(arena_.fd);
  if (!res.ok()) {
    sample.ok = false;
    sample.err = res.err;
    return sample;
  }

  sample.backing_bytes = std::max<int64_t>(0, res.bytes);
  sample.ratio = sample.backing_bytes > 0
                     ? static_cast<double>(sample.logical_bytes) /
                           static_cast<double>(sample.backing_bytes)
                     : 0.0;
  sample.ok = true;

  telemetry_.primary_logical_bytes = sample.logical_bytes;
  telemetry_.primary_backing_bytes = sample.backing_bytes;
  telemetry_.logical_to_backing_ratio = sample.ratio;
  return sample;
}

void PhysicalPageTrimmer::FuseOff(const std::string &reason) {
  state_ = PhysicalTrimmerState::kDisabled;
  disabled_reason_ = reason;
  low_ratio_since_ns_.reset();
  oom_resume_pending_ = false;
  foreground_defer_active_ = false;
  retry_backoff_active_ = false;
  telemetry_.state = state_;
  telemetry_.disabled_reason = disabled_reason_;
  // Disable new removal in the allocator while keeping the page ledger and
  // pre-write backing admission active for the lifetime of the arena.
  allocator_.FuseOffPhysicalTrim(reason);
}

TrimScheduleDirective PhysicalPageTrimmer::OnPrimaryAllocationPressure() {
  if (stopped_ || state_ == PhysicalTrimmerState::kDisabled) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }
  state_ = PhysicalTrimmerState::kSuspendedOom;
  telemetry_.state = state_;
  low_ratio_since_ns_.reset();
  oom_resume_pending_ = false;
  foreground_defer_active_ = false;
  retry_backoff_active_ = false;
  post_foreground_backoff_active_ = false;
  return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
}

TrimScheduleDirective PhysicalPageTrimmer::OnPrimaryCreatePressureCleared() {
  if (stopped_ || state_ != PhysicalTrimmerState::kSuspendedOom) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }
  if (has_pending_primary_create_ && has_pending_primary_create_()) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }
  if (oom_resume_pending_) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }
  oom_resume_pending_ = true;
  // Return to IDLE in a separate zero-delay callback without sampling or
  // reclaiming pages synchronously here.
  return TrimScheduleDirective{TrimScheduleAction::kScheduleOomResume, 0};
}

TrimScheduleDirective PhysicalPageTrimmer::OnOomResumeCallback() {
  oom_resume_pending_ = false;
  if (stopped_ || state_ == PhysicalTrimmerState::kDisabled) {
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }
  if (allocator_.IsPhysicalTrimFusedOff()) {
    FuseOff("allocator fused off physical trim");
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }
  if (state_ != PhysicalTrimmerState::kSuspendedOom) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }
  if (has_pending_primary_create_ && has_pending_primary_create_()) {
    // New Create pressure arrived before the resume callback ran.
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }

  // Transition to IDLE without sampling usage or reclaiming pages.
  // First usage sample waits for check_interval_ms, and trimming requires a
  // fresh low_ratio_grace_ms window.
  state_ = PhysicalTrimmerState::kIdle;
  telemetry_.state = state_;
  low_ratio_since_ns_.reset();
  foreground_defer_active_ = false;
  retry_backoff_active_ = false;
  post_foreground_backoff_active_ = false;
  return TrimScheduleDirective{TrimScheduleAction::kSchedule, config_.check_interval_ms};
}

TrimScheduleDirective PhysicalPageTrimmer::OnForegroundRequest() {
  if (stopped_ || state_ != PhysicalTrimmerState::kTrimming) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }
  if (config_.foreground_max_defer_ms == 0) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }
  // Preserve existing controller-interval backoff (`check_interval_ms`, both from
  // EAGAIN retry backoff and from the mandatory cooldown after a foreground-
  // deferred quantum) and do not extend an already active fixed foreground
  // eligibility deadline.
  if (retry_backoff_active_ || post_foreground_backoff_active_ ||
      foreground_defer_active_) {
    return TrimScheduleDirective{TrimScheduleAction::kKeep, 0};
  }

  foreground_defer_active_ = true;
  foreground_defer_deadline_ns_ =
      backing_system_->NowNanos() + config_.foreground_max_defer_ms * kNanosPerMs;
  return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                               config_.foreground_max_defer_ms};
}

TrimScheduleDirective PhysicalPageTrimmer::OnTimerCallback() {
  if (stopped_ || state_ == PhysicalTrimmerState::kDisabled) {
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }

  if (allocator_.IsPhysicalTrimFusedOff()) {
    FuseOff("allocator fused off physical trim");
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }

  // Check queued primary Create pressure before sampling or trimming.
  if (has_pending_primary_create_ && has_pending_primary_create_()) {
    return OnPrimaryAllocationPressure();
  }

  if (state_ == PhysicalTrimmerState::kSuspendedOom) {
    return OnPrimaryCreatePressureCleared();
  }

  PageStateLedger *ledger = allocator_.GetPageStateLedger();
  if (ledger == nullptr) {
    FuseOff("page state ledger missing");
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }

  const bool triggered_by_foreground_defer = foreground_defer_active_;
  foreground_defer_active_ = false;
  retry_backoff_active_ = false;
  post_foreground_backoff_active_ = false;

  if (state_ == PhysicalTrimmerState::kNoProgress) {
    // Perform zero page scans while free_generation is unchanged.
    const bool new_candidates =
        (ledger->free_generation() != no_progress_free_generation_) &&
        (ledger->reclaimable_count() > 0);
    const UsageSample sample = SamplePrimaryUsage();
    if (!sample.ok) {
      FuseOff(absl::StrCat("fstat failed in NO_PROGRESS: errno=",
                           sample.err,
                           " (",
                           std::strerror(sample.err),
                           ")"));
      return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
    }
    const bool reached_stop =
        (sample.backing_bytes == 0) || (sample.ratio >= config_.stop_ratio);
    if (new_candidates || reached_stop) {
      state_ = PhysicalTrimmerState::kIdle;
      telemetry_.state = state_;
      low_ratio_since_ns_.reset();
    }
    return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                 config_.check_interval_ms};
  }

  const UsageSample sample = SamplePrimaryUsage();
  if (!sample.ok) {
    FuseOff(absl::StrCat("fstat failed on primary arena fd: errno=",
                         sample.err,
                         " (",
                         std::strerror(sample.err),
                         ")"));
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }

  if (state_ == PhysicalTrimmerState::kIdle) {
    const int64_t now_ns = backing_system_->NowNanos();
    const bool below_start =
        (sample.backing_bytes > 0) && (sample.ratio < config_.start_ratio);
    if (!below_start) {
      low_ratio_since_ns_.reset();
      return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                   config_.check_interval_ms};
    }

    if (!low_ratio_since_ns_.has_value()) {
      low_ratio_since_ns_ = now_ns;
    }

    const int64_t grace_ns = config_.low_ratio_grace_ms * kNanosPerMs;
    if (now_ns - *low_ratio_since_ns_ < grace_ns) {
      return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                   config_.check_interval_ms};
    }

    // Continuous low-ratio grace period satisfied: transition to TRIMMING.
    state_ = PhysicalTrimmerState::kTrimming;
    telemetry_.state = state_;
    low_ratio_since_ns_.reset();
  }

  RAY_CHECK(state_ == PhysicalTrimmerState::kTrimming);

  // Stop condition: P == 0 or L/P >= stop_ratio.
  if (sample.backing_bytes == 0 || sample.ratio >= config_.stop_ratio) {
    state_ = PhysicalTrimmerState::kIdle;
    telemetry_.state = state_;
    low_ratio_since_ns_.reset();
    return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                 config_.check_interval_ms};
  }

  // NO_PROGRESS check without requiring a full scan.
  if (ledger->reclaimable_count() == 0) {
    state_ = PhysicalTrimmerState::kNoProgress;
    telemetry_.state = state_;
    no_progress_free_generation_ = ledger->free_generation();
    ++telemetry_.no_progress_entries_total;
    return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                 config_.check_interval_ms};
  }

  TrimScheduleDirective next = RunTrimQuantum(sample);
  // Per REP: when a foreground-deferred eligibility check actually runs a
  // quantum and trimming continues, the next ordinary continuation waits at
  // least one controller-check interval, and subsequent foreground requests
  // preserve that check-interval wait instead of shortening it.
  if (triggered_by_foreground_defer && state_ == PhysicalTrimmerState::kTrimming &&
      next.action == TrimScheduleAction::kSchedule) {
    next.delay_ms = std::max(next.delay_ms, config_.check_interval_ms);
    post_foreground_backoff_active_ = true;
  }
  return next;
}

TrimScheduleDirective PhysicalPageTrimmer::RunTrimQuantum(
    const UsageSample &before_sample) {
  PageStateLedger *ledger = allocator_.GetPageStateLedger();
  RAY_CHECK(ledger != nullptr);

  const size_t max_scan_pages =
      static_cast<size_t>(config_.quantum_bytes / static_cast<int64_t>(arena_.page_size));
  const size_t max_claim_pages =
      static_cast<size_t>(config_.syscall_bytes / static_cast<int64_t>(arena_.page_size));
  const int64_t quantum_start_ns = backing_system_->NowNanos();
  const int64_t soft_deadline_ns =
      quantum_start_ns + config_.quantum_time_ms * kNanosPerMs;

  size_t pages_scanned_this_quantum = 0;
  size_t words_scanned_this_quantum = 0;
  bool hit_eagain = false;
  bool hit_permanent_error = false;
  bool hit_arena_end = false;

  while (pages_scanned_this_quantum < max_scan_pages) {
    // Check soft wall-clock deadline before starting another claim.
    if (pages_scanned_this_quantum > 0 &&
        backing_system_->NowNanos() >= soft_deadline_ns) {
      break;
    }

    const size_t remaining_budget = max_scan_pages - pages_scanned_this_quantum;
    const ScanClaimResult scan =
        ledger->ScanAndClaimNextRange(remaining_budget, max_claim_pages);
    pages_scanned_this_quantum += scan.pages_scanned;
    words_scanned_this_quantum += scan.words_scanned;
    if (scan.wrapped_arena_end) {
      ++telemetry_.full_ledger_passes_total;
      hit_arena_end = true;
    }

    if (!scan.claim.has_value()) {
      // Exhausted scan budget or reached the end of the arena.
      break;
    }

    const RemoveClaim &claim = *scan.claim;
    ++telemetry_.remove_ranges_total;

    // A claimed range is ALWAYS finalized even if scanning it crossed the
    // soft deadline.
    RemoveOutcome outcome = RemoveOutcome::kNotAttempted;
    for (;;) {
      const int64_t call_start_ns = backing_system_->NowNanos();
      const SyscallResult res =
          backing_system_->MadviseRemove(claim.address, claim.byte_length);
      const int64_t call_end_ns = backing_system_->NowNanos();
      const uint64_t call_dur_ns =
          call_end_ns > call_start_ns ? static_cast<uint64_t>(call_end_ns - call_start_ns)
                                      : 0ULL;

      ++telemetry_.remove_calls_total;
      telemetry_.remove_total_duration_ns += call_dur_ns;
      telemetry_.remove_max_duration_ns =
          std::max(telemetry_.remove_max_duration_ns, call_dur_ns);
      remove_duration_ms_hist_.Record(static_cast<double>(call_dur_ns) /
                                      kNanosPerMsDouble);

      if (res.ok()) {
        outcome = RemoveOutcome::kSucceeded;
        telemetry_.advised_bytes_total += static_cast<uint64_t>(claim.byte_length);
        remove_calls_count_.Record(1.0, {{"Outcome", "OK"}, {"Errno", "0"}});
        break;
      }

      if (res.err == EINTR) {
        ++telemetry_.remove_eintr_retries_total;
        telemetry_.last_remove_errno = EINTR;
        ++telemetry_.remove_errors_by_errno[EINTR];
        remove_calls_count_.Record(1.0, {{"Outcome", "EINTR"}, {"Errno", "EINTR"}});
        if (backing_system_->NowNanos() >= soft_deadline_ns) {
          // Soft deadline expired on interrupted call -> treat as EAGAIN.
          outcome = RemoveOutcome::kRetryableError;
          hit_eagain = true;
          ++telemetry_.remove_eagain_total;
          break;
        }
        continue;
      }

      if (res.err == EAGAIN) {
        outcome = RemoveOutcome::kRetryableError;
        hit_eagain = true;
        ++telemetry_.remove_eagain_total;
        telemetry_.last_remove_errno = EAGAIN;
        ++telemetry_.remove_errors_by_errno[EAGAIN];
        remove_calls_count_.Record(1.0, {{"Outcome", "EAGAIN"}, {"Errno", "EAGAIN"}});
        break;
      }

      // Permanent error: keep recommit_required set, clear reclaimable, and fuse
      // off new trimming while keeping backing admission active.
      outcome = RemoveOutcome::kPermanentError;
      hit_permanent_error = true;
      ++telemetry_.remove_permanent_errors_total;
      telemetry_.last_remove_errno = res.err;
      ++telemetry_.remove_errors_by_errno[res.err];
      remove_calls_count_.Record(
          1.0, {{"Outcome", "ERROR"}, {"Errno", PhysicalTrimErrnoLabel(res.err)}});
      break;
    }

    ledger->FinalizeClaim(claim, outcome);

    if (hit_permanent_error) {
      FuseOff(absl::StrCat("madvise(MADV_REMOVE) failed permanently: errno=",
                           telemetry_.last_remove_errno,
                           " (",
                           std::strerror(telemetry_.last_remove_errno),
                           ")"));
      break;
    }

    if (hit_eagain) {
      // EAGAIN ends the current quantum; cursor has already advanced past the
      // failed range and will wrap around to revisit RETRY_PENDING pages.
      break;
    }

    if (hit_arena_end) {
      // Stop at the end of the arena; next quantum starts at page 0.
      break;
    }
  }

  const int64_t quantum_end_ns = backing_system_->NowNanos();
  const uint64_t quantum_dur_ns =
      quantum_end_ns > quantum_start_ns
          ? static_cast<uint64_t>(quantum_end_ns - quantum_start_ns)
          : 0ULL;

  ++telemetry_.quantums_total;
  telemetry_.scanned_pages_total += pages_scanned_this_quantum;
  telemetry_.scanned_words_total += words_scanned_this_quantum;
  telemetry_.last_quantum_scanned_pages = pages_scanned_this_quantum;
  telemetry_.last_quantum_scanned_words = words_scanned_this_quantum;
  telemetry_.cursor_page = ledger->cursor_page();
  telemetry_.quantum_total_duration_ns += quantum_dur_ns;
  telemetry_.quantum_max_duration_ns =
      std::max(telemetry_.quantum_max_duration_ns, quantum_dur_ns);
  quantum_duration_ms_hist_.Record(static_cast<double>(quantum_dur_ns) /
                                   kNanosPerMsDouble);

  // Resample primary usage after the quantum so observed_reclaimed_bytes and
  // stop_ratio decisions reflect post-quantum backing.
  const UsageSample after_sample = SamplePrimaryUsage();
  if (after_sample.ok && after_sample.backing_bytes < before_sample.backing_bytes) {
    telemetry_.observed_reclaimed_bytes_total +=
        static_cast<uint64_t>(before_sample.backing_bytes - after_sample.backing_bytes);
  }

  if (hit_permanent_error) {
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }

  if (!after_sample.ok) {
    FuseOff(absl::StrCat("post-quantum fstat failed: errno=",
                         after_sample.err,
                         " (",
                         std::strerror(after_sample.err),
                         ")"));
    return TrimScheduleDirective{TrimScheduleAction::kCancel, 0};
  }

  // Stop condition check after resampling.
  if (after_sample.backing_bytes == 0 || after_sample.ratio >= config_.stop_ratio) {
    state_ = PhysicalTrimmerState::kIdle;
    telemetry_.state = state_;
    low_ratio_since_ns_.reset();
    return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                 config_.check_interval_ms};
  }

  // If no reclaimable pages remain (neither CANDIDATE nor RETRY_PENDING), enter
  // NO_PROGRESS immediately without spinning.
  if (ledger->reclaimable_count() == 0) {
    state_ = PhysicalTrimmerState::kNoProgress;
    telemetry_.state = state_;
    no_progress_free_generation_ = ledger->free_generation();
    ++telemetry_.no_progress_entries_total;
    return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                 config_.check_interval_ms};
  }

  // If EAGAIN ended the quantum, stay in TRIMMING and back off for
  // check_interval_ms without requiring a new Free.
  if (hit_eagain) {
    retry_backoff_active_ = true;
    return TrimScheduleDirective{TrimScheduleAction::kSchedule,
                                 config_.check_interval_ms};
  }

  // Ordinary continuation in TRIMMING waits `min_yield_ms`.
  return TrimScheduleDirective{TrimScheduleAction::kSchedule, config_.min_yield_ms};
}

PhysicalTrimTelemetry PhysicalPageTrimmer::GetTelemetry() const {
  PhysicalTrimTelemetry copy = telemetry_;
  copy.state = state_;
  copy.disabled_reason = disabled_reason_;
  copy.admission_metrics = allocator_.GetBackingAdmissionMetrics();
  if (const PageStateLedger *ledger = allocator_.GetPageStateLedger()) {
    copy.ledger_counts = ledger->GetCounts();
    copy.cursor_page = ledger->cursor_page();
  }
  return copy;
}

void PhysicalPageTrimmer::RecordMetrics() const {
  const PhysicalTrimTelemetry snap = GetTelemetry();

  primary_bytes_gauge_.Record(static_cast<double>(snap.primary_logical_bytes),
                              {{"Kind", "Logical"}});
  primary_bytes_gauge_.Record(static_cast<double>(snap.primary_backing_bytes),
                              {{"Kind", "Backing"}});
  primary_ratio_gauge_.Record(snap.logical_to_backing_ratio);

  ledger_pages_gauge_.Record(static_cast<double>(snap.ledger_counts.committed),
                             {{"State", "COMMITTED"}});
  ledger_pages_gauge_.Record(static_cast<double>(snap.ledger_counts.candidate),
                             {{"State", "CANDIDATE"}});
  ledger_pages_gauge_.Record(static_cast<double>(snap.ledger_counts.needs_recommit),
                             {{"State", "NEEDS_RECOMMIT"}});
  ledger_pages_gauge_.Record(static_cast<double>(snap.ledger_counts.retry_pending),
                             {{"State", "RETRY_PENDING"}});
  ledger_bytes_gauge_.Record(static_cast<double>(snap.ledger_counts.bitmap_bytes));
  in_flight_claim_gauge_.Record(snap.ledger_counts.has_in_flight_claim ? 1.0 : 0.0);

  scan_progress_gauge_.Record(static_cast<double>(snap.scanned_pages_total),
                              {{"Metric", "ScannedPagesTotal"}});
  scan_progress_gauge_.Record(static_cast<double>(snap.scanned_words_total),
                              {{"Metric", "ScannedWordsTotal"}});
  scan_progress_gauge_.Record(static_cast<double>(snap.last_quantum_scanned_pages),
                              {{"Metric", "LastQuantumScannedPages"}});
  scan_progress_gauge_.Record(static_cast<double>(snap.cursor_page),
                              {{"Metric", "CursorPage"}});
  scan_progress_gauge_.Record(static_cast<double>(snap.full_ledger_passes_total),
                              {{"Metric", "FullPassesTotal"}});
  scan_progress_gauge_.Record(static_cast<double>(snap.no_progress_entries_total),
                              {{"Metric", "NoProgressEntriesTotal"}});
  scan_progress_gauge_.Record(static_cast<double>(snap.quantums_total),
                              {{"Metric", "QuantumsTotal"}});

  // Publish deltas for monotonic Sum/Count metrics.
  auto *self = const_cast<PhysicalPageTrimmer *>(this);
  if (snap.advised_bytes_total > self->last_recorded_advised_bytes_) {
    advised_bytes_sum_.Record(
        static_cast<double>(snap.advised_bytes_total - self->last_recorded_advised_bytes_));
    self->last_recorded_advised_bytes_ = snap.advised_bytes_total;
  }
  if (snap.observed_reclaimed_bytes_total > self->last_recorded_reclaimed_bytes_) {
    observed_reclaimed_bytes_sum_.Record(static_cast<double>(
        snap.observed_reclaimed_bytes_total - self->last_recorded_reclaimed_bytes_));
    self->last_recorded_reclaimed_bytes_ = snap.observed_reclaimed_bytes_total;
  }

  duration_max_ms_gauge_.Record(
      static_cast<double>(snap.remove_max_duration_ns) / kNanosPerMsDouble,
      {{"Op", "RemoveCall"}});
  duration_max_ms_gauge_.Record(
      static_cast<double>(snap.quantum_max_duration_ns) / kNanosPerMsDouble,
      {{"Op", "TrimQuantum"}});
  duration_max_ms_gauge_.Record(
      static_cast<double>(snap.admission_metrics.max_duration_ns) / kNanosPerMsDouble,
      {{"Op", "AdmissionFallocate"}});
}

void PhysicalPageTrimmer::GetDebugDump(std::stringstream &buffer) const {
  const PhysicalTrimTelemetry snap = GetTelemetry();
  buffer << "Physical page trimmer:\n";
  buffer << "- state: " << PhysicalTrimmerStateName(snap.state);
  if (!snap.disabled_reason.empty()) {
    buffer << " (" << snap.disabled_reason << ")";
  }
  buffer << "\n";
  buffer << "- primary_logical_bytes: " << snap.primary_logical_bytes
         << ", primary_backing_bytes: " << snap.primary_backing_bytes
         << ", L/P: " << snap.logical_to_backing_ratio << "\n";
  buffer << "- ledger pages: COMMITTED=" << snap.ledger_counts.committed
         << ", CANDIDATE=" << snap.ledger_counts.candidate
         << ", NEEDS_RECOMMIT=" << snap.ledger_counts.needs_recommit
         << ", RETRY_PENDING=" << snap.ledger_counts.retry_pending
         << ", bitmap_bytes=" << snap.ledger_counts.bitmap_bytes
         << ", in_flight_claim=" << (snap.ledger_counts.has_in_flight_claim ? 1 : 0)
         << "\n";
  buffer << "- scan: cursor=" << snap.cursor_page
         << ", scanned_pages_total=" << snap.scanned_pages_total
         << ", scanned_words_total=" << snap.scanned_words_total
         << ", full_passes=" << snap.full_ledger_passes_total
         << ", no_progress_entries=" << snap.no_progress_entries_total << "\n";
  buffer << "- reclaim: quantums=" << snap.quantums_total
         << ", remove_calls=" << snap.remove_calls_total
         << ", remove_ranges=" << snap.remove_ranges_total
         << ", advised_bytes=" << snap.advised_bytes_total
         << ", observed_reclaimed_bytes=" << snap.observed_reclaimed_bytes_total
         << ", eintr_retries=" << snap.remove_eintr_retries_total
         << ", eagain=" << snap.remove_eagain_total
         << ", permanent_errors=" << snap.remove_permanent_errors_total << "\n";
  buffer << "- admission: calls=" << snap.admission_metrics.calls_total
         << ", ok_calls=" << snap.admission_metrics.ok_calls_total
         << ", bytes=" << snap.admission_metrics.bytes_total
         << ", repeated_prepares=" << snap.admission_metrics.repeated_prepares_total
         << ", eintr_retries=" << snap.admission_metrics.eintr_retries_total
         << ", failures=" << snap.admission_metrics.failures_total << "\n";
}

}  // namespace plasma
