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
#include <cmath>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"

namespace plasma {
namespace {

constexpr size_t kPageSize = 4096;
constexpr int64_t kMsToNs = 1000LL * 1000LL;

uint8_t *FakeArenaBase() {
  return reinterpret_cast<uint8_t *>(static_cast<uintptr_t>(0x20000000ULL));
}

class FakeBackingSystem : public PhysicalBackingSystemInterface {
 public:
  bool IsPlatformSupported() const override { return platform_supported; }
  size_t GetPageSize() const override { return page_size; }
  int CheckIsTmpfs(MEMFD_TYPE_NON_UNIQUE, bool *is_tmpfs) const override {
    if (check_tmpfs_errno != 0) {
      return check_tmpfs_errno;
    }
    *is_tmpfs = tmpfs;
    return 0;
  }
  int64_t NowNanos() const override { return now_ns; }

  BackingBytesResult GetBackingBytes(MEMFD_TYPE_NON_UNIQUE) const override {
    if (fstat_errno != 0) {
      return BackingBytesResult{0, fstat_errno};
    }
    return BackingBytesResult{backing_bytes, 0};
  }

  SyscallResult FallocateKeepSize(MEMFD_TYPE_NON_UNIQUE,
                                  int64_t,
                                  int64_t) const override {
    return SyscallResult{0};
  }

  SyscallResult MadviseRemove(void *addr, size_t length) const override {
    remove_calls.push_back({addr, length});
    if (madvise_hook) {
      return madvise_hook(addr, length);
    }
    int err = 0;
    if (!remove_errnos.empty()) {
      err = remove_errnos.front();
      remove_errnos.pop_front();
    }
    now_ns += remove_call_cost_ns;
    if (err == 0 && auto_subtract_backing) {
      backing_bytes = std::max<int64_t>(0, backing_bytes - static_cast<int64_t>(length));
    }
    return SyscallResult{err};
  }

  bool ProbeCapabilities(const std::string &,
                         size_t,
                         std::string *reason) const override {
    if (!probe_ok && reason != nullptr) {
      *reason = "fake probe failure";
    }
    return probe_ok;
  }

  void AdvanceMs(int64_t ms) { now_ns += ms * kMsToNs; }

  bool platform_supported = true;
  size_t page_size = kPageSize;
  bool tmpfs = true;
  int check_tmpfs_errno = 0;
  bool probe_ok = true;
  int fstat_errno = 0;
  mutable int64_t now_ns = 1000 * kMsToNs;
  mutable int64_t backing_bytes = 0;
  bool auto_subtract_backing = true;
  int64_t remove_call_cost_ns = 0;
  mutable std::deque<int> remove_errnos;
  mutable std::vector<std::pair<void *, size_t>> remove_calls;
  std::function<SyscallResult(void *, size_t)> madvise_hook;
};

class FakeTrimmerAllocator : public IAllocator {
 public:
  FakeTrimmerAllocator(size_t num_pages,
                       PhysicalPageTrimConfig config,
                       std::shared_ptr<FakeBackingSystem> backing)
      : config_(config),
        backing_(std::move(backing)),
        ledger_(std::make_unique<PageStateLedger>(FakeArenaBase(),
                                                  num_pages * kPageSize,
                                                  kPageSize,
                                                  /*initial_sparse_unknown=*/false)) {
    arena_.base = FakeArenaBase();
    arena_.size = num_pages * kPageSize;
    arena_.fd = INT2FD(42);
    arena_.unique_fd_id = 1;
    arena_.page_size = kPageSize;
  }

  std::optional<Allocation> Allocate(size_t) override { return std::nullopt; }
  std::optional<Allocation> FallbackAllocate(size_t) override { return std::nullopt; }
  void Free(Allocation) override {}
  int64_t GetFootprintLimit() const override {
    return static_cast<int64_t>(arena_.size);
  }
  int64_t Allocated() const override { return allocated_bytes; }
  int64_t FallbackAllocated() const override { return fallback_bytes; }

  bool IsPhysicalTrimEnabled() const override { return trim_enabled && !fused_off; }
  PrimaryArenaInfo GetPrimaryArenaInfo() const override { return arena_; }
  PageStateLedger *GetPageStateLedger() override { return ledger_.get(); }
  const PageStateLedger *GetPageStateLedger() const override { return ledger_.get(); }
  BackingAdmissionMetrics GetBackingAdmissionMetrics() const override {
    return admission_metrics;
  }
  PhysicalPageTrimConfig GetPhysicalTrimConfig() const override { return config_; }
  std::shared_ptr<PhysicalBackingSystemInterface> GetBackingSystem() const override {
    return backing_;
  }
  void FuseOffPhysicalTrim(const std::string &reason) override {
    fused_off = true;
    fused_reason = reason;
  }
  bool IsPhysicalTrimFusedOff() const override { return fused_off; }

  PhysicalPageTrimConfig config_;
  std::shared_ptr<FakeBackingSystem> backing_;
  PrimaryArenaInfo arena_;
  std::unique_ptr<PageStateLedger> ledger_;
  int64_t allocated_bytes = 0;
  int64_t fallback_bytes = 0;
  bool trim_enabled = true;
  bool fused_off = false;
  std::string fused_reason;
  BackingAdmissionMetrics admission_metrics;
};

PhysicalPageTrimConfig MakeTestConfig() {
  PhysicalPageTrimConfig cfg;
  cfg.enabled = true;
  cfg.start_ratio = 0.50;
  cfg.stop_ratio = 0.60;
  cfg.low_ratio_grace_ms = 30000;
  cfg.check_interval_ms = 1000;
  cfg.quantum_bytes = 64 * static_cast<int64_t>(kPageSize);  // 256 KiB = 64 pages
  cfg.syscall_bytes = 16 * static_cast<int64_t>(kPageSize);  // 64 KiB = 16 pages
  cfg.quantum_time_ms = 10;
  cfg.min_yield_ms = 0;
  cfg.foreground_max_defer_ms = 1000;
  return cfg;
}

TEST(PhysicalPageTrimConfigTest, ValidationRejectsInvalidParameters) {
  std::string reason;
  PhysicalPageTrimConfig valid = MakeTestConfig();
  EXPECT_TRUE(ValidatePhysicalPageTrimConfig(valid, kPageSize, &reason));

  // Non-4 KiB page size rejected in proposed scope.
  EXPECT_FALSE(ValidatePhysicalPageTrimConfig(valid, 65536, &reason));

  // Ratio constraints: 0 < start_ratio < stop_ratio <= 1.0.
  {
    auto bad = valid;
    bad.start_ratio = 0.0;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.start_ratio = 0.60;
    bad.stop_ratio = 0.60;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.stop_ratio = 1.01;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.start_ratio = std::numeric_limits<double>::quiet_NaN();
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }

  // Page alignment and ordering of syscall_bytes / quantum_bytes.
  {
    auto bad = valid;
    bad.syscall_bytes = 2048;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.syscall_bytes = 6000;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.quantum_bytes = bad.syscall_bytes - kPageSize;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.quantum_bytes = bad.syscall_bytes + 123;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }

  // Timings: negative or overflowing ms rejected; zero check_interval or quantum_time rejected.
  {
    auto bad = valid;
    bad.low_ratio_grace_ms = -1;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.check_interval_ms = 0;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.quantum_time_ms = 0;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.min_yield_ms = -5;
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
  {
    auto bad = valid;
    bad.foreground_max_defer_ms = std::numeric_limits<int64_t>::max();
    EXPECT_FALSE(ValidatePhysicalPageTrimConfig(bad, kPageSize, &reason));
  }
}

TEST(PhysicalPageTrimmerTest, RatioHysteresisAndFallbackExclusion) {
  auto backing = std::make_shared<FakeBackingSystem>();
  PhysicalPageTrimConfig cfg = MakeTestConfig();
  cfg.low_ratio_grace_ms = 3000;
  cfg.check_interval_ms = 1000;
  FakeTrimmerAllocator alloc(256, cfg, backing);

  // Logical primary L = Allocated - FallbackAllocated = 40 pages (fallback = 100 pages).
  // Backing P = 100 pages -> L/P = 0.40 (< 0.50 start_ratio).
  alloc.allocated_bytes = 140 * static_cast<int64_t>(kPageSize);
  alloc.fallback_bytes = 100 * static_cast<int64_t>(kPageSize);
  backing->backing_bytes = 100 * static_cast<int64_t>(kPageSize);
  alloc.ledger_->MarkFreeSafeWindow(0, 60);

  bool pending_create = false;
  PhysicalPageTrimmer trimmer(alloc, [&]() { return pending_create; });
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  auto d = trimmer.Start();
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, 1000);

  // First low-ratio observation starts grace timer, stays IDLE.
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  EXPECT_EQ(d.delay_ms, 1000);

  // 2s later: still under 3s grace.
  backing->AdvanceMs(2000);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);

  // Ratio bounces above start_ratio (0.55) -> resets grace window!
  alloc.allocated_bytes = 155 * static_cast<int64_t>(kPageSize);
  backing->AdvanceMs(1500);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);

  // Drop back to 0.40 -> requires a full fresh 3s grace period.
  alloc.allocated_bytes = 140 * static_cast<int64_t>(kPageSize);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  backing->AdvanceMs(2500);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  EXPECT_TRUE(backing->remove_calls.empty());

  // At 3s continuous low ratio -> enters TRIMMING, reclaims up to stop_ratio (0.60).
  // Reclaiming 60 pages reduces P from 100 to 40 -> L/P = 40/40 = 1.0 >= 0.60 -> IDLE.
  backing->AdvanceMs(500);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, cfg.check_interval_ms);
  const auto snap = trimmer.GetTelemetry();
  EXPECT_EQ(snap.advised_bytes_total, 60U * kPageSize);
  EXPECT_EQ(snap.observed_reclaimed_bytes_total, 60U * kPageSize);
  EXPECT_EQ(snap.ledger_counts.candidate, 0U);
  EXPECT_EQ(snap.ledger_counts.needs_recommit, 60U);
}

TEST(PhysicalPageTrimmerTest, NoProgressZeroScanUntilNewFreeOrStopRatio) {
  auto backing = std::make_shared<FakeBackingSystem>();
  PhysicalPageTrimConfig cfg = MakeTestConfig();
  cfg.low_ratio_grace_ms = 0;
  FakeTrimmerAllocator alloc(128, cfg, backing);
  alloc.allocated_bytes = 20 * static_cast<int64_t>(kPageSize);
  backing->backing_bytes = 100 * static_cast<int64_t>(kPageSize);
  // Zero CANDIDATE/RETRY_PENDING pages in ledger.

  PhysicalPageTrimmer trimmer(alloc, []() { return false; });
  auto d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kNoProgress);
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, cfg.check_interval_ms);

  const auto snap1 = trimmer.GetTelemetry();
  EXPECT_EQ(snap1.scanned_pages_total, 0U);
  EXPECT_EQ(snap1.no_progress_entries_total, 1U);

  // Subsequent ticks in NO_PROGRESS perform ZERO page scans while free_generation
  // is unchanged.
  for (int i = 0; i < 5; ++i) {
    backing->AdvanceMs(1000);
    d = trimmer.OnTimerCallback();
    EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kNoProgress);
  }
  EXPECT_EQ(trimmer.GetTelemetry().scanned_pages_total, 0U);

  // Certifying a new free page bumps free_generation -> exits NO_PROGRESS to IDLE.
  alloc.ledger_->MarkFreeSafeWindow(10, 12);
  backing->AdvanceMs(1000);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  EXPECT_EQ(d.delay_ms, cfg.check_interval_ms);

  // Also verify exiting NO_PROGRESS when L/P reaches stop_ratio without a new Free.
  alloc.ledger_->MarkCommitted(10, 12);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kNoProgress);
  alloc.allocated_bytes = 70 * static_cast<int64_t>(kPageSize);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
}

TEST(PhysicalPageTrimmerTest, OomSuspensionAndSeparateCallbackResumeWithFreshGrace) {
  auto backing = std::make_shared<FakeBackingSystem>();
  PhysicalPageTrimConfig cfg = MakeTestConfig();
  cfg.low_ratio_grace_ms = 5000;
  cfg.check_interval_ms = 1000;
  FakeTrimmerAllocator alloc(256, cfg, backing);
  alloc.allocated_bytes = 20 * static_cast<int64_t>(kPageSize);
  backing->backing_bytes = 200 * static_cast<int64_t>(kPageSize);
  alloc.ledger_->MarkFreeSafeWindow(0, 180);

  bool pending_create = false;
  PhysicalPageTrimmer trimmer(alloc, [&]() { return pending_create; });

  // Accumulate 4s of low ratio (just short of 5s grace).
  trimmer.OnTimerCallback();
  backing->AdvanceMs(4000);
  trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);

  // Primary allocation pressure -> SUSPENDED_OOM, cancels timer.
  pending_create = true;
  auto d = trimmer.OnPrimaryAllocationPressure();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kSuspendedOom);
  EXPECT_EQ(d.action, TrimScheduleAction::kCancel);

  // While pending_create is still true, cleared notification does nothing.
  d = trimmer.OnPrimaryCreatePressureCleared();
  EXPECT_EQ(d.action, TrimScheduleAction::kKeep);
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kSuspendedOom);

  // Pending create drains -> requests separate zero-delay OOM resume callback
  // WITHOUT transitioning synchronously or sampling usage.
  pending_create = false;
  d = trimmer.OnPrimaryCreatePressureCleared();
  EXPECT_EQ(d.action, TrimScheduleAction::kScheduleOomResume);
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kSuspendedOom);
  // Duplicate call is deduplicated.
  EXPECT_EQ(trimmer.OnPrimaryCreatePressureCleared().action, TrimScheduleAction::kKeep);

  // Execute the separate resume callback: transitions to IDLE, does NOT sample or
  // reclaim, and schedules first sample after check_interval_ms.
  const size_t calls_before = backing->remove_calls.size();
  d = trimmer.OnOomResumeCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, cfg.check_interval_ms);
  EXPECT_EQ(backing->remove_calls.size(), calls_before);

  // Fresh low_ratio_grace_ms (5s) is required after resume.
  backing->AdvanceMs(1000);
  trimmer.OnTimerCallback();  // t = +1s: first sample starts fresh grace
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  backing->AdvanceMs(4000);
  trimmer.OnTimerCallback();  // only 4s elapsed since fresh grace start
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kIdle);
  EXPECT_TRUE(backing->remove_calls.empty());
  backing->AdvanceMs(1000);
  trimmer.OnTimerCallback();  // 5s elapsed -> now enters TRIMMING and runs 1 quantum
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
  EXPECT_FALSE(backing->remove_calls.empty());
}

TEST(PhysicalPageTrimmerTest, NonExtendingForegroundDeferralAndContinuationBackoff) {
  auto backing = std::make_shared<FakeBackingSystem>();
  PhysicalPageTrimConfig cfg = MakeTestConfig();
  cfg.low_ratio_grace_ms = 0;
  cfg.check_interval_ms = 1000;
  cfg.foreground_max_defer_ms = 750;
  cfg.min_yield_ms = 0;
  cfg.quantum_bytes = 16 * static_cast<int64_t>(kPageSize);
  cfg.syscall_bytes = 16 * static_cast<int64_t>(kPageSize);
  FakeTrimmerAllocator alloc(256, cfg, backing);
  alloc.allocated_bytes = 10 * static_cast<int64_t>(kPageSize);
  backing->backing_bytes = 200 * static_cast<int64_t>(kPageSize);
  alloc.ledger_->MarkFreeSafeWindow(0, 180);

  PhysicalPageTrimmer trimmer(alloc, []() { return false; });
  // Enter TRIMMING and run first 16-page quantum.
  auto d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, 0);

  // Foreground request replaces ordinary continuation with fixed 750 ms deadline.
  d = trimmer.OnForegroundRequest();
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, 750);
  EXPECT_TRUE(trimmer.is_foreground_deferred());
  const int64_t first_deadline = trimmer.foreground_defer_deadline_ns();

  // Subsequent foreground requests must NOT extend the deadline.
  backing->AdvanceMs(300);
  d = trimmer.OnForegroundRequest();
  EXPECT_EQ(d.action, TrimScheduleAction::kKeep);
  EXPECT_EQ(trimmer.foreground_defer_deadline_ns(), first_deadline);

  // When the deferred eligibility check fires and runs a quantum while trimming
  // continues, the next ordinary continuation must wait >= check_interval_ms,
  // and an immediate foreground request must preserve that check_interval_ms
  // cooldown instead of shortening it back to foreground_max_defer_ms (750 ms).
  backing->AdvanceMs(450);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_GE(d.delay_ms, cfg.check_interval_ms);
  EXPECT_FALSE(trimmer.is_foreground_deferred());
  EXPECT_TRUE(trimmer.is_check_interval_backoff_active());

  d = trimmer.OnForegroundRequest();
  EXPECT_EQ(d.action, TrimScheduleAction::kKeep);
  EXPECT_FALSE(trimmer.is_foreground_deferred());
  EXPECT_TRUE(trimmer.is_check_interval_backoff_active());

  // After the check_interval_ms cooldown fires and runs an ordinary quantum,
  // normal foreground deferral works again.
  backing->AdvanceMs(cfg.check_interval_ms);
  d = trimmer.OnTimerCallback();
  EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, cfg.min_yield_ms);
  EXPECT_FALSE(trimmer.is_check_interval_backoff_active());
  d = trimmer.OnForegroundRequest();
  EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
  EXPECT_EQ(d.delay_ms, cfg.foreground_max_defer_ms);
  EXPECT_TRUE(trimmer.is_foreground_deferred());
}

TEST(PhysicalPageTrimmerTest, RemoveFaultsEintrEagainFinalCandidateAndPermanentFuseOff) {
  // Part A: EINTR retry (succeeding before deadline), EINTR hitting soft deadline
  // (treated as EAGAIN), and EAGAIN on the FINAL candidate staying scheduled and
  // retrying after wraparound WITHOUT any intervening Allocate or Free.
  {
    auto backing = std::make_shared<FakeBackingSystem>();
    PhysicalPageTrimConfig cfg = MakeTestConfig();
    cfg.low_ratio_grace_ms = 0;
    cfg.check_interval_ms = 1000;
    cfg.quantum_time_ms = 10;
    cfg.quantum_bytes = 64 * static_cast<int64_t>(kPageSize);
    cfg.syscall_bytes = 8 * static_cast<int64_t>(kPageSize);
    FakeTrimmerAllocator alloc(128, cfg, backing);
    alloc.allocated_bytes = 10 * static_cast<int64_t>(kPageSize);
    backing->backing_bytes = 100 * static_cast<int64_t>(kPageSize);
    // Two disjoint candidates: [4, 12) and final candidate [120, 128).
    alloc.ledger_->MarkFreeSafeWindow(4, 12);
    alloc.ledger_->MarkFreeSafeWindow(120, 128);

    // First range [4, 12): EINTR (2ms) then OK (2ms).
    backing->remove_call_cost_ns = 2 * kMsToNs;
    backing->remove_errnos = {EINTR, 0};

    PhysicalPageTrimmer trimmer(alloc, []() { return false; });
    auto d = trimmer.OnTimerCallback();
    EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
    EXPECT_EQ(trimmer.GetTelemetry().remove_eintr_retries_total, 1U);
    EXPECT_EQ(alloc.ledger_->GetPageState(4), PageState::kNeedsRecommit);
    EXPECT_EQ(alloc.ledger_->GetPageState(120), PageState::kCandidate);

    // Next quantum reaches final candidate [120, 128) and gets EAGAIN.
    // Cursor wraps to 0, [120, 128) becomes RETRY_PENDING, controller stays
    // TRIMMING with check_interval_ms backoff (preserving backoff against
    // foreground deferral!).
    backing->remove_errnos = {EAGAIN};
    d = trimmer.OnTimerCallback();
    EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
    EXPECT_EQ(d.action, TrimScheduleAction::kSchedule);
    EXPECT_EQ(d.delay_ms, cfg.check_interval_ms);
    EXPECT_TRUE(trimmer.is_retry_backoff_active());
    EXPECT_EQ(alloc.ledger_->cursor_page(), 0U);
    for (size_t p = 120; p < 128; ++p) {
      EXPECT_EQ(alloc.ledger_->GetPageState(p), PageState::kRetryPending);
    }
    // Foreground request must preserve EAGAIN retry backoff.
    EXPECT_EQ(trimmer.OnForegroundRequest().action, TrimScheduleAction::kKeep);

    // Overlapping partial allocation commits [122, 125) while preserving
    // non-overlapping RETRY_PENDING tails [120, 122) and [125, 128) with zero
    // dynamic retry metadata.
    const size_t bitmap_bytes_before = alloc.ledger_->bitmap_bytes();
    alloc.ledger_->MarkCommitted(122, 125);
    EXPECT_EQ(alloc.ledger_->bitmap_bytes(), bitmap_bytes_before);
    EXPECT_EQ(alloc.ledger_->GetPageState(120), PageState::kRetryPending);
    EXPECT_EQ(alloc.ledger_->GetPageState(121), PageState::kRetryPending);
    EXPECT_EQ(alloc.ledger_->GetPageState(122), PageState::kCommitted);
    EXPECT_EQ(alloc.ledger_->GetPageState(125), PageState::kRetryPending);

    // Without ANY intervening Allocate or Free, subsequent quantums scan from
    // cursor 0 across [0, 64), then [64, 128) and retry both remaining tails!
    d = trimmer.OnTimerCallback();  // scans [0, 64)
    EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
    EXPECT_EQ(alloc.ledger_->cursor_page(), 64U);

    // Next quantum scans [64, 128), retries [120, 122) and [125, 128) -> succeeds ->
    // reclaimable_count reaches 0 -> NO_PROGRESS.
    d = trimmer.OnTimerCallback();
    EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kNoProgress);
    EXPECT_EQ(alloc.ledger_->reclaimable_count(), 0U);
    EXPECT_EQ(alloc.ledger_->GetPageState(120), PageState::kNeedsRecommit);
    EXPECT_EQ(alloc.ledger_->GetPageState(125), PageState::kNeedsRecommit);
    alloc.ledger_->CheckInvariants();
  }

  // Part B: EINTR crossing soft quantum deadline is treated as EAGAIN.
  {
    auto backing = std::make_shared<FakeBackingSystem>();
    PhysicalPageTrimConfig cfg = MakeTestConfig();
    cfg.low_ratio_grace_ms = 0;
    cfg.quantum_time_ms = 10;
    FakeTrimmerAllocator alloc(64, cfg, backing);
    alloc.allocated_bytes = 5 * static_cast<int64_t>(kPageSize);
    backing->backing_bytes = 50 * static_cast<int64_t>(kPageSize);
    alloc.ledger_->MarkFreeSafeWindow(0, 16);
    backing->remove_call_cost_ns = 15 * kMsToNs;  // exceeds 10 ms soft deadline
    backing->remove_errnos = {EINTR};

    PhysicalPageTrimmer trimmer(alloc, []() { return false; });
    auto d = trimmer.OnTimerCallback();
    EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kTrimming);
    EXPECT_EQ(d.delay_ms, cfg.check_interval_ms);
    EXPECT_EQ(trimmer.GetTelemetry().remove_eintr_retries_total, 1U);
    EXPECT_EQ(trimmer.GetTelemetry().remove_eagain_total, 1U);
    EXPECT_EQ(alloc.ledger_->GetPageState(0), PageState::kRetryPending);
  }

  // Part C: Permanent error (e.g., EINVAL / EOPNOTSUPP) marks range NEEDS_RECOMMIT
  // and fuses off trimming while keeping ledger and admission active.
  {
    auto backing = std::make_shared<FakeBackingSystem>();
    PhysicalPageTrimConfig cfg = MakeTestConfig();
    cfg.low_ratio_grace_ms = 0;
    FakeTrimmerAllocator alloc(64, cfg, backing);
    alloc.allocated_bytes = 5 * static_cast<int64_t>(kPageSize);
    backing->backing_bytes = 50 * static_cast<int64_t>(kPageSize);
    alloc.ledger_->MarkFreeSafeWindow(8, 16);
    backing->remove_errnos = {EOPNOTSUPP};

    PhysicalPageTrimmer trimmer(alloc, []() { return false; });
    auto d = trimmer.OnTimerCallback();
    EXPECT_EQ(trimmer.state(), PhysicalTrimmerState::kDisabled);
    EXPECT_EQ(d.action, TrimScheduleAction::kCancel);
    EXPECT_TRUE(alloc.fused_off);
    EXPECT_EQ(alloc.ledger_->GetPageState(8), PageState::kNeedsRecommit);
    EXPECT_TRUE(alloc.ledger_->AnyNeedsRecommit(8, 16));
    const auto snap = trimmer.GetTelemetry();
    EXPECT_EQ(snap.remove_permanent_errors_total, 1U);
    EXPECT_EQ(snap.last_remove_errno, EOPNOTSUPP);
    EXPECT_EQ(snap.remove_errors_by_errno.at(EOPNOTSUPP), 1U);
    // Advised bytes must NOT count failed REMOVE calls.
    EXPECT_EQ(snap.advised_bytes_total, 0U);
  }
}

TEST(PhysicalPageTrimmerTest, BoundedProgressAcrossCadence1HighObjectCountLayouts) {
  // Category 6: Model the REP's 200K / 500K / 1M live-object cadence-1 layouts
  // where a single page per chunk is live/pinned interleaved with free pages
  // and mutations occur on every quantum. Prove every full bitmap pass completes
  // strictly within theoretical page/word scan budgets with zero cursor resets.
  const std::vector<size_t> object_counts = {200000, 500000, 1000000};
  for (size_t num_objects : object_counts) {
    // 2 pages per object slot: even pages live (COMMITTED), odd pages free (CANDIDATE)
    // -> N = 2 * num_objects pages, high fragmentation.
    const size_t num_pages = num_objects * 2;
    auto backing = std::make_shared<FakeBackingSystem>();
    PhysicalPageTrimConfig cfg = MakeTestConfig();
    cfg.low_ratio_grace_ms = 0;
    cfg.quantum_bytes = 128LL * 1024 * 1024;  // 32,768 pages per quantum
    cfg.syscall_bytes = 4LL * 1024 * 1024;    // 1,024 pages per call
    cfg.quantum_time_ms = 60000;              // don't trip wall-clock during unit test
    FakeTrimmerAllocator alloc(num_pages, cfg, backing);
    alloc.allocated_bytes = static_cast<int64_t>(num_objects / 4 * kPageSize);
    backing->backing_bytes = static_cast<int64_t>(num_pages * kPageSize);
    backing->auto_subtract_backing = false;  // force full pass to wrap

    // Populate a sparse scattered set of reclaimable pages at the end of every
    // 1024-page block so each pass touches every bitmap word without creating
    // 1M individual syscalls in a unit test, while still simulating cadence-1
    // Allocate/Free mutations on every single quantum!
    for (size_t p = 1023; p < num_pages; p += 1024) {
      alloc.ledger_->MarkFreeSafeWindow(p, p + 1);
    }

    PhysicalPageTrimmer trimmer(alloc, []() { return false; });
    const size_t quantum_pages =
        static_cast<size_t>(cfg.quantum_bytes / static_cast<int64_t>(kPageSize));
    const size_t expected_quantums_per_pass =
        (num_pages + quantum_pages - 1) / quantum_pages;

    size_t quantums_run = 0;
    size_t prev_cursor = 0;
    while (trimmer.GetTelemetry().full_ledger_passes_total == 0) {
      // Simulate cadence-1 live allocation + free churn at the arena front on
      // every quantum: must NEVER reset the persistent page cursor!
      const size_t churn_page = (quantums_run * 2) % 1000;
      alloc.ledger_->MarkCommitted(churn_page, churn_page + 1);
      alloc.ledger_->MarkFreeSafeWindow(churn_page, churn_page + 1);

      trimmer.OnTimerCallback();
      ++quantums_run;
      const auto snap = trimmer.GetTelemetry();
      EXPECT_LE(snap.last_quantum_scanned_pages, quantum_pages);
      if (snap.full_ledger_passes_total == 0) {
        EXPECT_GT(snap.cursor_page, prev_cursor);
        prev_cursor = snap.cursor_page;
      }
      ASSERT_LE(quantums_run, expected_quantums_per_pass + 1);
    }

    const auto snap = trimmer.GetTelemetry();
    EXPECT_EQ(snap.full_ledger_passes_total, 1U);
    EXPECT_EQ(snap.scanned_pages_total, num_pages);
    // Theoretical word bound: num_words plus at most one boundary word re-read
    // per quantum / claimed range.
    const size_t num_words = alloc.ledger_->num_words();
    EXPECT_LE(snap.scanned_words_total, num_words + quantums_run + snap.remove_ranges_total);
    EXPECT_EQ(quantums_run, expected_quantums_per_pass);
    alloc.ledger_->CheckInvariants();
  }
}

TEST(PhysicalPageTrimmerTest, AdvisedVsObservedBytesSeparatedAndMetricsDumpWork) {
  auto backing = std::make_shared<FakeBackingSystem>();
  PhysicalPageTrimConfig cfg = MakeTestConfig();
  cfg.low_ratio_grace_ms = 0;
  FakeTrimmerAllocator alloc(128, cfg, backing);
  alloc.allocated_bytes = 10 * static_cast<int64_t>(kPageSize);
  backing->backing_bytes = 100 * static_cast<int64_t>(kPageSize);
  // Simulate kernel reclaiming only half of advised bytes (e.g., partial COW/pin).
  backing->auto_subtract_backing = false;
  backing->madvise_hook = [&](void *, size_t length) {
    backing->backing_bytes -= static_cast<int64_t>(length / 2);
    return SyscallResult{0};
  };
  alloc.ledger_->MarkFreeSafeWindow(0, 32);

  PhysicalPageTrimmer trimmer(alloc, []() { return false; });
  trimmer.OnTimerCallback();
  const auto snap = trimmer.GetTelemetry();
  EXPECT_EQ(snap.advised_bytes_total, 32U * kPageSize);
  EXPECT_EQ(snap.observed_reclaimed_bytes_total, 16U * kPageSize);

  // Exercise metrics publication and debug dump formatting.
  trimmer.RecordMetrics();
  std::stringstream dump;
  trimmer.GetDebugDump(dump);
  const std::string text = dump.str();
  EXPECT_NE(text.find("Physical page trimmer:"), std::string::npos);
  EXPECT_NE(text.find("advised_bytes="), std::string::npos);
  EXPECT_NE(text.find("observed_reclaimed_bytes="), std::string::npos);
  EXPECT_NE(text.find("ok_calls="), std::string::npos);
}

}  // namespace
}  // namespace plasma
