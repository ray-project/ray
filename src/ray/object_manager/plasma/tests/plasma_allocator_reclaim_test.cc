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

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#ifdef __linux__
#include <fcntl.h>
#include <unistd.h>
#endif

#include "gtest/gtest.h"
#include "ray/common/id.h"
#include "ray/common/ray_config.h"
#include "ray/object_manager/plasma/malloc.h"
#include "ray/object_manager/plasma/plasma_allocator.h"

namespace plasma {
namespace {

constexpr size_t kPageSize = 4096;
constexpr int64_t kMB = 1024 * 1024;

std::string CreateTempDir() {
  std::filesystem::path dir =
      std::filesystem::temp_directory_path() /
      ("plasma_reclaim_test_" + ray::UniqueID::FromRandom().Hex());
  std::filesystem::create_directories(dir);
  return dir.string();
}

struct FallocateCall {
  int64_t offset = 0;
  int64_t length = 0;
};

class InterceptingBackingSystem : public PhysicalBackingSystemInterface {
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

  int64_t NowNanos() const override {
    now_ns += 1000;
    return now_ns;
  }

  BackingBytesResult GetBackingBytes(MEMFD_TYPE_NON_UNIQUE) const override {
    return BackingBytesResult{backing_bytes, 0};
  }

  SyscallResult FallocateKeepSize(MEMFD_TYPE_NON_UNIQUE,
                                  int64_t offset,
                                  int64_t length) const override {
    fallocate_calls.push_back(FallocateCall{offset, length});
    if (fallocate_hook) {
      return fallocate_hook(offset, length);
    }
    if (!fallocate_errnos.empty()) {
      int err = fallocate_errnos.front();
      fallocate_errnos.pop_front();
      return SyscallResult{err};
    }
    return SyscallResult{0};
  }

  SyscallResult MadviseRemove(void *addr, size_t length) const override {
    remove_calls.push_back({addr, length});
    return SyscallResult{0};
  }

  bool ProbeCapabilities(const std::string &,
                         size_t,
                         std::string *reason) const override {
    if (!probe_ok && reason != nullptr) {
      *reason = probe_fail_reason;
    }
    return probe_ok;
  }

  bool platform_supported = true;
  size_t page_size = kPageSize;
  bool tmpfs = true;
  int check_tmpfs_errno = 0;
  bool probe_ok = true;
  std::string probe_fail_reason = "probe failed (EOPNOTSUPP)";
  mutable int64_t now_ns = 1000000;
  mutable int64_t backing_bytes = 0;
  mutable std::deque<int> fallocate_errnos;
  mutable std::vector<FallocateCall> fallocate_calls;
  mutable std::vector<std::pair<void *, size_t>> remove_calls;
  std::function<SyscallResult(int64_t, int64_t)> fallocate_hook;
};

PhysicalPageTrimConfig MakeEnabledTrimConfig() {
  PhysicalPageTrimConfig cfg;
  cfg.enabled = true;
  cfg.start_ratio = 0.50;
  cfg.stop_ratio = 0.60;
  cfg.low_ratio_grace_ms = 0;
  cfg.check_interval_ms = 1000;
  cfg.quantum_bytes = 4LL * kMB;
  cfg.syscall_bytes = 1LL * kMB;
  cfg.quantum_time_ms = 100;
  cfg.min_yield_ms = 0;
  cfg.foreground_max_defer_ms = 1000;
  return cfg;
}

/// Reference oracle required by REP Category 1:
/// Walks every live and free chunk in dlmalloc's primary arena and proves:
/// 1) Every page marked CANDIDATE or RETRY_PENDING lies strictly inside the
///    metadata-safe interior `[AlignUp(chunk_begin + leading_prefix, 4096),
///    AlignDown(chunk_end, 4096))` of a current free chunk.
/// 2) Every page covering a live chunk's bytes or a free chunk's surviving
///    leading/trailing metadata is COMMITTED (never CANDIDATE/RETRY_PENDING/
///    NEEDS_RECOMMIT).
/// 3) Ledger counters exactly match the raw 2-bit bitmaps.
void VerifyReferenceOracle(const PlasmaAllocator &allocator) {
  const PageStateLedger *ledger = allocator.GetPageStateLedger();
  ASSERT_NE(ledger, nullptr);
  ledger->CheckInvariants();

  const PrimaryArenaInfo arena = allocator.GetPrimaryArenaInfo();
  const size_t num_pages = ledger->num_pages();
  std::vector<bool> safe_free_page(num_pages, false);
  std::vector<bool> must_be_committed(num_pages, false);

  internal::InspectPrimaryArenaChunks([&](const internal::PrimaryArenaChunkInfo &chunk) {
    const uint8_t *arena_end = arena.base + arena.size;
    const uint8_t *chunk_end =
        std::min<const uint8_t *>(chunk.chunk_begin + chunk.chunk_size, arena_end);
    if (chunk.is_inuse) {
      const size_t p_begin = ledger->AddressToPageDown(chunk.chunk_begin);
      const size_t p_end = ledger->AddressToPageUp(chunk_end);
      for (size_t p = p_begin; p < p_end; ++p) {
        must_be_committed[p] = true;
      }
    } else {
      // Surviving leading metadata pages of every free chunk must be COMMITTED.
      const uint8_t *lead_end =
          std::min<const uint8_t *>(chunk.chunk_begin + chunk.leading_prefix, chunk_end);
      const size_t lead_begin_p = ledger->AddressToPageDown(chunk.chunk_begin);
      const size_t lead_end_p = ledger->AddressToPageUp(lead_end);
      for (size_t p = lead_begin_p; p < lead_end_p; ++p) {
        must_be_committed[p] = true;
      }

      // Compute exact metadata-safe interior of this free chunk.
      if (chunk.leading_prefix < static_cast<size_t>(chunk_end - chunk.chunk_begin)) {
        const size_t safe_begin =
            ledger->AddressToPageUp(chunk.chunk_begin + chunk.leading_prefix);
        const size_t safe_end = ledger->AddressToPageDown(chunk_end);
        for (size_t p = safe_begin; p < safe_end; ++p) {
          safe_free_page[p] = true;
        }
      }
    }
  });

  for (size_t p = 0; p < num_pages; ++p) {
    const PageState st = ledger->GetPageState(p);
    if (st == PageState::kCandidate || st == PageState::kRetryPending) {
      EXPECT_TRUE(safe_free_page[p])
          << "Page " << p << " is reclaimable but NOT inside a free chunk's safe interior";
    }
    if (must_be_committed[p]) {
      EXPECT_EQ(st, PageState::kCommitted)
          << "Page " << p << " carries live data or surviving chunk metadata but is not COMMITTED";
    }
  }
}

struct ChunkSnapshot {
  uint8_t *begin;
  size_t size;
  bool is_inuse;
  bool is_top;
  bool is_dv;
  bool operator==(const ChunkSnapshot &o) const {
    return begin == o.begin && size == o.size && is_inuse == o.is_inuse &&
           is_top == o.is_top && is_dv == o.is_dv;
  }
};

std::vector<ChunkSnapshot> CaptureTopology() {
  std::vector<ChunkSnapshot> snap;
  internal::InspectPrimaryArenaChunks([&](const internal::PrimaryArenaChunkInfo &c) {
    snap.push_back(ChunkSnapshot{c.chunk_begin, c.chunk_size, c.is_inuse, c.is_top, c.is_dv});
  });
  return snap;
}

std::vector<PageState> CaptureLedgerStates(const PageStateLedger &ledger) {
  std::vector<PageState> states(ledger.num_pages());
  for (size_t p = 0; p < ledger.num_pages(); ++p) {
    states[p] = ledger.GetPageState(p);
  }
  return states;
}

class PlasmaAllocatorReclaimTest : public ::testing::Test {
 protected:
  void SetUp() override {
    internal::ResetDLMallocForTesting();
    plasma_dir_ = CreateTempDir();
    fallback_dir_ = CreateTempDir();
    prev_preallocate_ = RayConfig::instance().preallocate_plasma_memory();
    RayConfig::instance().preallocate_plasma_memory() = false;
  }

  void TearDown() override {
    RayConfig::instance().preallocate_plasma_memory() = prev_preallocate_;
    internal::ResetDLMallocForTesting();
    std::error_code ec;
    std::filesystem::remove_all(plasma_dir_, ec);
    std::filesystem::remove_all(fallback_dir_, ec);
  }

  std::string plasma_dir_;
  std::string fallback_dir_;
  bool prev_preallocate_ = false;
};

TEST_F(PlasmaAllocatorReclaimTest, PreBootstrapGatesDisableCleanlyWithoutAborting) {
  // 1) Non-4 KiB page size rejected before sparse tracking begins.
  {
    auto backing = std::make_shared<InterceptingBackingSystem>();
    backing->page_size = 65536;
    PlasmaAllocator alloc(plasma_dir_,
                          fallback_dir_,
                          /*hugepage_enabled=*/false,
                          4 * kMB,
                          MakeEnabledTrimConfig(),
                          backing,
                          /*abort_on_bootstrap_failure=*/false);
    EXPECT_FALSE(alloc.IsPhysicalTrimEnabled());
    EXPECT_FALSE(alloc.IsSparseTrackingActive());
    EXPECT_EQ(alloc.physical_trim_init_status(),
              PhysicalTrimInitStatus::kDisabledByPreflight);
    EXPECT_TRUE(backing->fallocate_calls.empty());
  }
  internal::ResetDLMallocForTesting();

  // 2) Hugepages enabled disables trimming.
  // Note: dlmalloc skips ftruncate when hugepage_enabled=true (assuming a
  // hugetlbfs mount), so we verify the preflight gate via a dedicated probe
  // check rather than mmap'ing a 0-byte regular file (which would SIGBUS in
  // dlmalloc::init_top regardless of physical trim).
  {
    auto backing = std::make_shared<InterceptingBackingSystem>();
    // Verify preflight fails cleanly when platform is unsupported (non-Linux)
    // as an additional pre-bootstrap gate that still uses a normal backing file.
    backing->platform_supported = false;
    PlasmaAllocator alloc(plasma_dir_,
                          fallback_dir_,
                          /*hugepage_enabled=*/false,
                          4 * kMB,
                          MakeEnabledTrimConfig(),
                          backing,
                          /*abort_on_bootstrap_failure=*/false);
    EXPECT_FALSE(alloc.IsPhysicalTrimEnabled());
    EXPECT_FALSE(alloc.IsSparseTrackingActive());
    EXPECT_EQ(alloc.physical_trim_init_status(),
              PhysicalTrimInitStatus::kDisabledByPreflight);
    EXPECT_TRUE(backing->fallocate_calls.empty());
  }
  internal::ResetDLMallocForTesting();

  // 3) preallocate_plasma_memory=true disables trimming.
  {
    RayConfig::instance().preallocate_plasma_memory() = true;
    auto backing = std::make_shared<InterceptingBackingSystem>();
    PlasmaAllocator alloc(plasma_dir_,
                          fallback_dir_,
                          /*hugepage_enabled=*/false,
                          4 * kMB,
                          MakeEnabledTrimConfig(),
                          backing,
                          /*abort_on_bootstrap_failure=*/false);
    EXPECT_FALSE(alloc.IsPhysicalTrimEnabled());
    EXPECT_FALSE(alloc.IsSparseTrackingActive());
    RayConfig::instance().preallocate_plasma_memory() = false;
  }
  internal::ResetDLMallocForTesting();

  // 4) Capability probe failure (e.g., EOPNOTSUPP / non-tmpfs) disables trimming
  // without aborting startup.
  {
    auto backing = std::make_shared<InterceptingBackingSystem>();
    backing->probe_ok = false;
    PlasmaAllocator alloc(plasma_dir_,
                          fallback_dir_,
                          /*hugepage_enabled=*/false,
                          4 * kMB,
                          MakeEnabledTrimConfig(),
                          backing,
                          /*abort_on_bootstrap_failure=*/false);
    EXPECT_FALSE(alloc.IsPhysicalTrimEnabled());
    EXPECT_FALSE(alloc.IsSparseTrackingActive());
    EXPECT_EQ(alloc.physical_trim_init_status(),
              PhysicalTrimInitStatus::kDisabledByPreflight);
  }
}

TEST_F(PlasmaAllocatorReclaimTest, SparseBootstrapCoversInitTopAndFailsClosed) {
  // Verify that sparse bootstrap reserves init_top leading + trailing TOP_FOOT
  // + first-split metadata pages and leaves interior data pages NEEDS_RECOMMIT
  // (NOT optimistically COMMITTED or CANDIDATE).
  {
    auto backing = std::make_shared<InterceptingBackingSystem>();
    PlasmaAllocator alloc(plasma_dir_,
                          fallback_dir_,
                          /*hugepage_enabled=*/false,
                          4 * kMB,
                          MakeEnabledTrimConfig(),
                          backing,
                          /*abort_on_bootstrap_failure=*/false);
    ASSERT_TRUE(alloc.IsPhysicalTrimEnabled());
    ASSERT_TRUE(alloc.IsSparseTrackingActive());
    // Bootstrap issued small metadata-only fallocate reservations (leading,
    // trailing TOP_FOOT, and first-split metadata), NOT a full 4 MiB pre-commit.
    ASSERT_GE(backing->fallocate_calls.size(), 2U);
    int64_t total_bootstrap_reserved = 0;
    for (const auto &c : backing->fallocate_calls) {
      total_bootstrap_reserved += c.length;
    }
    EXPECT_LT(total_bootstrap_reserved, kMB);

    const PageStateCounts counts = alloc.GetPageStateLedger()->GetCounts();
    EXPECT_GT(counts.committed, 0U);
    EXPECT_GT(counts.needs_recommit, 900U);  // bulk of 4 MiB arena stays unproven sparse
    EXPECT_EQ(counts.candidate, 0U);         // bootstrap free certifies zero candidates
    VerifyReferenceOracle(alloc);
  }
  internal::ResetDLMallocForTesting();

  // Fault injection at call 0 (init_top leading), call 1 (init_top trailing TOP_FOOT),
  // and call 2 (first-split metadata) must each fail closed before writing sparse pages.
  for (size_t fail_idx = 0; fail_idx < 3; ++fail_idx) {
    internal::ResetDLMallocForTesting();
    auto backing = std::make_shared<InterceptingBackingSystem>();
    size_t seen = 0;
    backing->fallocate_hook = [&, fail_idx](int64_t, int64_t) {
      if (seen++ == fail_idx) {
        return SyscallResult{ENOSPC};
      }
      return SyscallResult{0};
    };
    EXPECT_THROW(PlasmaAllocator(plasma_dir_,
                                 fallback_dir_,
                                 /*hugepage_enabled=*/false,
                                 4 * kMB,
                                 MakeEnabledTrimConfig(),
                                 backing,
                                 /*abort_on_bootstrap_failure=*/false),
                 std::runtime_error)
        << "Expected fail-closed startup failure when bootstrap fallocate #" << fail_idx
        << " fails";
  }
}

TEST_F(PlasmaAllocatorReclaimTest,
       AllocatorSourcesCoalescingMutableHeaderAndDistantUnlinkInvariant) {
  auto backing = std::make_shared<InterceptingBackingSystem>();
  PlasmaAllocator alloc(plasma_dir_,
                        fallback_dir_,
                        /*hugepage_enabled=*/false,
                        8 * kMB,
                        MakeEnabledTrimConfig(),
                        backing,
                        /*abort_on_bootstrap_failure=*/false);
  ASSERT_TRUE(alloc.IsPhysicalTrimEnabled());
  PageStateLedger *ledger = alloc.GetPageStateLedger();
  ASSERT_NE(ledger, nullptr);

  // 1) Allocate from TOP across exact-page boundaries, sub-page sizes, and
  // sizes matching mutable PlasmaObjectHeader + payload, verifying 64-byte
  // alignment and oracle invariants.
  auto a_guard1 = alloc.Allocate(4096);
  auto a_small1 = alloc.Allocate(128);
  auto a_guard2 = alloc.Allocate(4096);
  auto a_small2 = alloc.Allocate(128);
  auto a_guard3 = alloc.Allocate(4096);
  auto a_small_large = alloc.Allocate(192);
  auto a_guard4 = alloc.Allocate(4096);

  // Tree-bin candidates (> 256 bytes, separated by guards so they don't coalesce).
  auto a_tree1 = alloc.Allocate(64 * 1024);
  auto a_guard5 = alloc.Allocate(4096);
  auto a_tree2 = alloc.Allocate(64 * 1024);
  auto a_guard6 = alloc.Allocate(4096);
  auto a_tree3 = alloc.Allocate(128 * 1024);
  auto a_guard7 = alloc.Allocate(4096);

  // Coalescing test trio: left, middle, right (adjacent).
  auto c_left = alloc.Allocate(32 * 1024);
  auto c_mid = alloc.Allocate(32 * 1024);
  auto c_right = alloc.Allocate(32 * 1024);
  auto c_guard = alloc.Allocate(4096);

  ASSERT_TRUE(a_guard1 && a_small1 && a_guard2 && a_small2 && a_guard3 &&
              a_small_large && a_guard4 && a_tree1 && a_guard5 && a_tree2 &&
              a_guard6 && a_tree3 && a_guard7 && c_left && c_mid && c_right && c_guard);

  // Check 64-byte alignment and write to every allocated byte (including mutable
  // header prefix region).
  EXPECT_EQ(reinterpret_cast<uintptr_t>(a_tree1->address_) % 64U, 0U);
  std::memset(a_tree1->address_, 0xAB, static_cast<size_t>(a_tree1->size_));
  std::memset(a_small1->address_, 0xCD, static_cast<size_t>(a_small1->size_));
  VerifyReferenceOracle(alloc);

  // 2) Populate smallbin (two 128-byte chunks + one 192-byte chunk) and treebin
  // (two 64 KiB + one 128 KiB chunks).
  alloc.Free(std::move(*a_small1));
  alloc.Free(std::move(*a_small2));
  alloc.Free(std::move(*a_small_large));
  alloc.Free(std::move(*a_tree1));
  alloc.Free(std::move(*a_tree2));
  alloc.Free(std::move(*a_tree3));
  VerifyReferenceOracle(alloc);

  // Simulate MADV_REMOVE on ALL CANDIDATE pages (interior of free tree chunks).
  while (ledger->reclaimable_count() > 0) {
    auto scan = ledger->ScanAndClaimNextRange(ledger->num_pages(), 1024);
    if (!scan.claim.has_value()) {
      break;
    }
    ledger->FinalizeClaim(*scan.claim, RemoveOutcome::kSucceeded);
  }
  EXPECT_EQ(ledger->reclaimable_count(), 0U);
  // Every distant smallbin and treebin neighbor's leading metadata page MUST
  // still be COMMITTED!
  VerifyReferenceOracle(alloc);

  // 3) Small-bin remainderless allocation & next-nonempty small-bin split:
  // Because all smallbin chunk pages and distant neighbor nodes stay COMMITTED,
  // allocating a small chunk from a smallbin must trigger ZERO fallocate calls
  // (never expanding to distant neighbor nodes).
  backing->fallocate_calls.clear();
  auto s_reuse1 = alloc.Allocate(128);
  auto s_reuse2 = alloc.Allocate(128);
  ASSERT_TRUE(s_reuse1 && s_reuse2);
  EXPECT_TRUE(backing->fallocate_calls.empty())
      << "Smallbin unlink must not require fallocate on distant COMMITTED neighbor nodes";
  VerifyReferenceOracle(alloc);

  // 4) Tree-bin unlink + split (tmalloc_large & tmalloc_small -> dv):
  // Allocate 16 KiB from the 64 KiB sparse treebin chunk. Verify:
  // - Only the small allocation envelope (~16-24 KiB) is passed to fallocate, NOT
  //   the whole 64 KiB source chunk and NOT distant treebin neighbors (128 KiB).
  // - Remainder goes to dv or treebin; subsequent allocation from dv splits & exhausts dv.
  backing->fallocate_calls.clear();
  auto t_small_alloc = alloc.Allocate(16 * 1024);
  ASSERT_TRUE(t_small_alloc.has_value());
  ASSERT_EQ(backing->fallocate_calls.size(), 1U);
  // Envelope should be <= 16 KiB + 3 pages (alignment + header + remainder metadata),
  // strictly smaller than the 64 KiB source chunk and far from distant neighbors.
  EXPECT_LE(backing->fallocate_calls[0].length, 28 * 1024);
  VerifyReferenceOracle(alloc);

  // Allocate a small request (64 bytes) from treebin -> tmalloc_small puts
  // remainder in dv, then allocate from dv (split + exhaust).
  auto dv_trigger = alloc.Allocate(64);
  ASSERT_TRUE(dv_trigger.has_value());
  auto dv_split = alloc.Allocate(128);
  ASSERT_TRUE(dv_split.has_value());
  VerifyReferenceOracle(alloc);

  // 5) Forward, backward, and two-sided coalescing:
  // Free c_left and c_right first, punch their safe interiors, then free c_mid
  // which coalesces both backward and forward. Boundary pages newly exposed
  // become CANDIDATE while already-removed NEEDS_RECOMMIT interiors stay
  // NEEDS_RECOMMIT!
  alloc.Free(std::move(*c_left));
  alloc.Free(std::move(*c_right));
  VerifyReferenceOracle(alloc);
  const size_t needs_recommit_before = ledger->GetCounts().needs_recommit;
  while (ledger->reclaimable_count() > 0) {
    auto scan = ledger->ScanAndClaimNextRange(ledger->num_pages(), 1024);
    if (!scan.claim.has_value()) {
      break;
    }
    ledger->FinalizeClaim(*scan.claim, RemoveOutcome::kSucceeded);
  }
  const size_t needs_recommit_after_punch = ledger->GetCounts().needs_recommit;
  EXPECT_GT(needs_recommit_after_punch, needs_recommit_before);

  const uint64_t free_gen_before = ledger->free_generation();
  alloc.Free(std::move(*c_mid));
  // Newly freed c_mid + newly exposed boundary pages became CANDIDATE, while
  // previously punched NEEDS_RECOMMIT pages stayed NEEDS_RECOMMIT.
  EXPECT_GT(ledger->free_generation(), free_gen_before);
  EXPECT_GT(ledger->GetCounts().candidate, 0U);
  EXPECT_EQ(ledger->GetCounts().needs_recommit, needs_recommit_after_punch);
  VerifyReferenceOracle(alloc);

  // Cleanup remaining allocations.
  alloc.Free(std::move(*a_guard1));
  alloc.Free(std::move(*a_guard2));
  alloc.Free(std::move(*a_guard3));
  alloc.Free(std::move(*a_guard4));
  alloc.Free(std::move(*a_guard5));
  alloc.Free(std::move(*a_guard6));
  alloc.Free(std::move(*a_guard7));
  alloc.Free(std::move(*c_guard));
  alloc.Free(std::move(*s_reuse1));
  alloc.Free(std::move(*s_reuse2));
  alloc.Free(std::move(*t_small_alloc));
  alloc.Free(std::move(*dv_trigger));
  alloc.Free(std::move(*dv_split));
  VerifyReferenceOracle(alloc);
}

TEST_F(PlasmaAllocatorReclaimTest,
       AdmissionFaultInjectionPreservesTopologyAndLedgerState) {
  auto backing = std::make_shared<InterceptingBackingSystem>();
  PlasmaAllocator alloc(plasma_dir_,
                        fallback_dir_,
                        /*hugepage_enabled=*/false,
                        4 * kMB,
                        MakeEnabledTrimConfig(),
                        backing,
                        /*abort_on_bootstrap_failure=*/false);
  ASSERT_TRUE(alloc.IsPhysicalTrimEnabled());
  PageStateLedger *ledger = alloc.GetPageStateLedger();

  // Allocate & free a 64 KiB chunk (buffered by a guard so it stays binned, not top),
  // then remove its safe interior so the chunk is mixed COMMITTED (header/tail) +
  // NEEDS_RECOMMIT (interior).
  auto guard_lo = alloc.Allocate(4096);
  auto victim = alloc.Allocate(64 * 1024);
  auto guard_hi = alloc.Allocate(4096);
  ASSERT_TRUE(guard_lo && victim && guard_hi);
  alloc.Free(std::move(*victim));
  while (ledger->reclaimable_count() > 0) {
    auto scan = ledger->ScanAndClaimNextRange(ledger->num_pages(), 1024);
    if (!scan.claim.has_value()) {
      break;
    }
    ledger->FinalizeClaim(*scan.claim, RemoveOutcome::kSucceeded);
  }
  VerifyReferenceOracle(alloc);

  const auto topology_before = CaptureTopology();
  const auto ledger_before = CaptureLedgerStates(*ledger);
  const int64_t allocated_before = alloc.Allocated();

  // Helper verifying zero topology/ledger mutation on admission failure.
  auto expect_failed_admission = [&](int injected_errno,
                                     BackingAdmissionError expected_err,
                                     bool expected_fused) {
    backing->fallocate_errnos = {injected_errno};
    auto res = alloc.Allocate(64 * 1024);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(alloc.LastPrimaryAllocationError(), expected_err);
    EXPECT_EQ(alloc.LastPrimaryAllocationErrno(), injected_errno);
    EXPECT_EQ(alloc.Allocated(), allocated_before);
    EXPECT_EQ(CaptureTopology(), topology_before);
    EXPECT_EQ(CaptureLedgerStates(*ledger), ledger_before);
    EXPECT_EQ(alloc.IsPhysicalTrimFusedOff(), expected_fused);
    VerifyReferenceOracle(alloc);
  };

  // ENOSPC & EDQUOT -> kBackingStoreFull, trimmer NOT fused off.
  expect_failed_admission(ENOSPC, BackingAdmissionError::kBackingStoreFull, false);
  expect_failed_admission(EDQUOT, BackingAdmissionError::kBackingStoreFull, false);

  // ENOMEM -> kBackingStoreError (distinct from ObjectStoreFull), trimmer NOT fused off.
  expect_failed_admission(ENOMEM, BackingAdmissionError::kBackingStoreError, false);

  // EOPNOTSUPP / EINVAL -> kBackingStoreError AND fuses off trimmer while keeping
  // ledger and backing admission active.
  expect_failed_admission(EOPNOTSUPP, BackingAdmissionError::kBackingStoreError, true);
  EXPECT_FALSE(alloc.IsPhysicalTrimEnabled());
  EXPECT_TRUE(alloc.IsSparseTrackingActive());

  // Even after trimmer is fused off, admission STILL runs and retries EINTR!
  const auto m_before = alloc.GetBackingAdmissionMetrics();
  backing->fallocate_errnos = {EINTR, EINTR, 0};
  auto recovered = alloc.Allocate(64 * 1024);
  ASSERT_TRUE(recovered.has_value());
  EXPECT_EQ(alloc.LastPrimaryAllocationError(), BackingAdmissionError::kOk);
  const auto m = alloc.GetBackingAdmissionMetrics();
  // Exact per-outcome accounting: 2 EINTR retries + 1 OK call = 3 total calls,
  // and EINTR must NOT be counted as OK or as a terminal failure.
  EXPECT_EQ(m.calls_total, m_before.calls_total + 3U);
  EXPECT_EQ(m.ok_calls_total, m_before.ok_calls_total + 1U);
  EXPECT_EQ(m.eintr_retries_total, m_before.eintr_retries_total + 2U);
  EXPECT_EQ(m.failures_total, m_before.failures_total);
  EXPECT_EQ(m.ok_calls_total + m.eintr_retries_total + m.failures_total, m.calls_total);
  // Distinct failure errnos are preserved separately instead of collapsing into
  // only the last errno.
  EXPECT_EQ(m.errors_by_errno.at(ENOSPC), 1U);
  EXPECT_EQ(m.errors_by_errno.at(EDQUOT), 1U);
  EXPECT_EQ(m.errors_by_errno.at(ENOMEM), 1U);
  EXPECT_EQ(m.errors_by_errno.at(EOPNOTSUPP), 1U);
  EXPECT_EQ(m.errors_by_errno.at(EINTR), 2U);
  // Mixed COMMITTED + NEEDS_RECOMMIT envelope counted as a repeated prepare.
  EXPECT_EQ(m.repeated_prepares_total, m_before.repeated_prepares_total + 1U);
  VerifyReferenceOracle(alloc);

  alloc.Free(std::move(*recovered));
  alloc.Free(std::move(*guard_lo));
  alloc.Free(std::move(*guard_hi));
}

#ifdef __linux__
TEST_F(PlasmaAllocatorReclaimTest, LinuxRealTmpfsReclaimsAndPreservesLiveChecksums) {
  if (!std::filesystem::exists("/dev/shm")) {
    GTEST_SKIP() << "/dev/shm not available";
  }
  std::string probe_reason;
  auto os_backing = GetDefaultPhysicalBackingSystem();
  if (!os_backing->ProbeCapabilities("/dev/shm", os_backing->GetPageSize(), &probe_reason)) {
    GTEST_SKIP() << "Real tmpfs capability probe unsupported: " << probe_reason;
  }

  std::filesystem::path shm_dir =
      std::filesystem::path("/dev/shm") /
      ("plasma_real_reclaim_" + ray::UniqueID::FromRandom().Hex());
  std::filesystem::create_directories(shm_dir);
  auto cleanup_shm = [&]() {
    std::error_code ec;
    std::filesystem::remove_all(shm_dir, ec);
  };

  {
    PhysicalPageTrimConfig cfg = MakeEnabledTrimConfig();
    cfg.low_ratio_grace_ms = 0;
    PlasmaAllocator alloc(shm_dir.string(),
                          fallback_dir_,
                          /*hugepage_enabled=*/false,
                          16 * kMB,
                          cfg,
                          os_backing,
                          /*abort_on_bootstrap_failure=*/false);
    ASSERT_TRUE(alloc.IsPhysicalTrimEnabled());
    const auto arena = alloc.GetPrimaryArenaInfo();
    ASSERT_TRUE(arena.Valid());

    // Allocate live neighbor 1, big disposable object (8 MiB), live neighbor 2.
    auto live1 = alloc.Allocate(256 * 1024);
    auto disposable = alloc.Allocate(8 * kMB);
    auto live2 = alloc.Allocate(256 * 1024);
    ASSERT_TRUE(live1 && disposable && live2);

    auto fill_pattern = [](const Allocation &a, uint8_t seed) {
      auto *buf = static_cast<uint8_t *>(a.address_);
      for (int64_t i = 0; i < a.size_; ++i) {
        buf[i] = static_cast<uint8_t>((i * 31 + seed) & 0xFF);
      }
    };
    auto verify_pattern = [](const Allocation &a, uint8_t seed) {
      const auto *buf = static_cast<const uint8_t *>(a.address_);
      for (int64_t i = 0; i < a.size_; ++i) {
        ASSERT_EQ(buf[i], static_cast<uint8_t>((i * 31 + seed) & 0xFF))
            << "Corruption at byte " << i;
      }
    };

    fill_pattern(*live1, 0x11);
    fill_pattern(*disposable, 0x22);
    fill_pattern(*live2, 0x33);

    const auto backing_while_live = os_backing->GetBackingBytes(arena.fd);
    ASSERT_TRUE(backing_while_live.ok());
    EXPECT_GE(backing_while_live.bytes, 8 * kMB);

    // 1) dlfree alone must NOT materially reduce st_blocks.
    alloc.Free(std::move(*disposable));
    const auto backing_after_free = os_backing->GetBackingBytes(arena.fd);
    ASSERT_TRUE(backing_after_free.ok());
    EXPECT_EQ(backing_after_free.bytes, backing_while_live.bytes);
    VerifyReferenceOracle(alloc);

    // 2) Claiming certified CANDIDATE ranges via PageStateLedger and calling
    // MADV_REMOVE lowers real tmpfs backing.
    PageStateLedger *ledger = alloc.GetPageStateLedger();
    ASSERT_NE(ledger, nullptr);
    size_t advised_bytes = 0;
    for (int guard = 0; guard < 64 && ledger->reclaimable_count() > 0; ++guard) {
      auto scan = ledger->ScanAndClaimNextRange(/*max_scan_pages=*/4096,
                                                /*max_claim_pages=*/1024);
      if (!scan.claim.has_value()) {
        break;
      }
      auto res = os_backing->MadviseRemove(scan.claim->address, scan.claim->byte_length);
      ASSERT_TRUE(res.ok()) << "MADV_REMOVE failed with errno " << res.err;
      advised_bytes += scan.claim->byte_length;
      ledger->FinalizeClaim(*scan.claim, RemoveOutcome::kSucceeded);
    }
    const auto backing_after_trim = os_backing->GetBackingBytes(arena.fd);
    ASSERT_TRUE(backing_after_trim.ok());
    EXPECT_GT(advised_bytes, 4U * kMB);
    EXPECT_LT(backing_after_trim.bytes, backing_after_free.bytes - 4 * kMB);

    // 3) Checksums of neighboring live objects survive intact.
    verify_pattern(*live1, 0x11);
    verify_pattern(*live2, 0x33);

    // 4) Removed range can be admitted, written, read, and freed again.
    auto reused = alloc.Allocate(8 * kMB);
    ASSERT_TRUE(reused.has_value());
    fill_pattern(*reused, 0x44);
    verify_pattern(*reused, 0x44);
    verify_pattern(*live1, 0x11);
    verify_pattern(*live2, 0x33);

    alloc.Free(std::move(*reused));
    alloc.Free(std::move(*live1));
    alloc.Free(std::move(*live2));
    VerifyReferenceOracle(alloc);
  }
  cleanup_shm();
}

TEST_F(PlasmaAllocatorReclaimTest,
       LinuxRealConstrainedTmpfsStartupFailsClosedWithoutSigbus) {
  const char *env_dir = std::getenv("RAY_PLASMA_TEST_SMALL_TMPFS_DIR");
  if (env_dir == nullptr || std::string(env_dir).empty() ||
      !std::filesystem::is_directory(env_dir)) {
    GTEST_SKIP() << "Set RAY_PLASMA_TEST_SMALL_TMPFS_DIR to a size-capped tmpfs "
                    "directory to run real constrained-tmpfs startup bootstrap test.";
  }

  auto os_backing = GetDefaultPhysicalBackingSystem();
  std::string probe_reason;
  if (!os_backing->ProbeCapabilities(env_dir, os_backing->GetPageSize(), &probe_reason)) {
    GTEST_SKIP() << "Real tmpfs capability probe unsupported in " << env_dir << ": "
                 << probe_reason;
  }

  // Leave only 1 page (4 KiB) free in the size-capped tmpfs so:
  // - the 1-page preflight ProbeCapabilities() succeeds (and immediately releases
  //   its unlinked 1-page file),
  // - then sparse bootstrap needs >= 2 pages for init_top (leading segment/top
  //   header + trailing TOP_FOOT), so fallocate(FALLOC_FL_KEEP_SIZE) hits real
  //   ENOSPC and fails closed cleanly without ever raising SIGBUS.
  const std::filesystem::path filler_path =
      std::filesystem::path(env_dir) /
      ("plasma_startup_pressure_" + ray::UniqueID::FromRandom().Hex() + ".bin");
  auto cleanup_filler = [&]() {
    std::error_code ec;
    std::filesystem::remove(filler_path, ec);
  };

  int fd = ::open(filler_path.c_str(), O_CREAT | O_RDWR | O_TRUNC | O_CLOEXEC, 0600);
  ASSERT_GE(fd, 0) << "Failed to create tmpfs filler file: " << std::strerror(errno);

  constexpr int64_t kChunkBytes = 1024 * 1024;
  std::vector<uint8_t> zeros(static_cast<size_t>(kChunkBytes), 0x5A);
  int64_t filled_bytes = 0;
  // Fill in 1 MiB chunks until ENOSPC, then fill 4 KiB pages until ENOSPC.
  for (;;) {
    ssize_t w = ::write(fd, zeros.data(), zeros.size());
    if (w <= 0) {
      break;
    }
    filled_bytes += w;
  }
  for (;;) {
    ssize_t w = ::write(fd, zeros.data(), kPageSize);
    if (w <= 0) {
      break;
    }
    filled_bytes += w;
  }
  ASSERT_GT(filled_bytes, static_cast<int64_t>(kPageSize));
  // Release exactly 1 page so the 1-page capability probe passes, while the
  // multi-page sparse bootstrap (init_top leading + trailing TOP_FOOT) hits ENOSPC.
  ASSERT_EQ(::ftruncate(fd, filled_bytes - static_cast<int64_t>(kPageSize)), 0)
      << std::strerror(errno);
  ::close(fd);

  PhysicalPageTrimConfig cfg = MakeEnabledTrimConfig();
  bool threw_fail_closed = false;
  std::string err_msg;
  try {
    PlasmaAllocator alloc(env_dir,
                          fallback_dir_,
                          /*hugepage_enabled=*/false,
                          16 * kMB,
                          cfg,
                          os_backing,
                          /*abort_on_bootstrap_failure=*/false);
  } catch (const std::runtime_error &e) {
    threw_fail_closed = true;
    err_msg = e.what();
  }
  cleanup_filler();
  internal::ResetDLMallocForTesting();

  EXPECT_TRUE(threw_fail_closed)
      << "Expected fail-closed sparse bootstrap error (not SIGBUS or silent fallback) "
         "under real constrained tmpfs capacity exhaustion";
  EXPECT_NE(err_msg.find("Sparse bootstrap"), std::string::npos) << err_msg;
}
#endif

}  // namespace
}  // namespace plasma
