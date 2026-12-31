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

#include "ray/object_manager/plasma/page_state_ledger.h"

#include <cstdint>
#include <vector>

#include "gtest/gtest.h"

namespace plasma {
namespace {

constexpr size_t kPageSize = 4096;

uint8_t *FakeAlignedArenaBase() {
  return reinterpret_cast<uint8_t *>(static_cast<uintptr_t>(0x10000000ULL));
}

TEST(PageStateLedgerTest, InitialStatesAndBitmapSizing) {
  // Non-multiple of 64 pages to exercise tail-bit masking.
  constexpr size_t kNumPages = 130;
  PageStateLedger sparse_ledger(FakeAlignedArenaBase(),
                                kNumPages * kPageSize,
                                kPageSize,
                                /*initial_sparse_unknown=*/true);
  EXPECT_EQ(sparse_ledger.num_pages(), kNumPages);
  EXPECT_EQ(sparse_ledger.num_words(), 3U);
  EXPECT_EQ(sparse_ledger.bitmap_bytes(), 3U * 2U * sizeof(uint64_t));
  EXPECT_EQ(sparse_ledger.reclaimable_count(), 0U);
  EXPECT_EQ(sparse_ledger.free_generation(), 0U);
  EXPECT_EQ(sparse_ledger.cursor_page(), 0U);
  EXPECT_FALSE(sparse_ledger.HasInFlightClaim());

  const PageStateCounts sparse_counts = sparse_ledger.GetCounts();
  EXPECT_EQ(sparse_counts.committed, 0U);
  EXPECT_EQ(sparse_counts.candidate, 0U);
  EXPECT_EQ(sparse_counts.needs_recommit, kNumPages);
  EXPECT_EQ(sparse_counts.retry_pending, 0U);
  EXPECT_EQ(sparse_counts.Total(), kNumPages);
  EXPECT_TRUE(sparse_ledger.AnyNeedsRecommit(0, kNumPages));
  for (size_t p = 0; p < kNumPages; ++p) {
    EXPECT_EQ(sparse_ledger.GetPageState(p), PageState::kNeedsRecommit);
  }
  sparse_ledger.CheckInvariants();

  PageStateLedger committed_ledger(FakeAlignedArenaBase(),
                                   kNumPages * kPageSize,
                                   kPageSize,
                                   /*initial_sparse_unknown=*/false);
  const PageStateCounts committed_counts = committed_ledger.GetCounts();
  EXPECT_EQ(committed_counts.committed, kNumPages);
  EXPECT_EQ(committed_counts.needs_recommit, 0U);
  EXPECT_FALSE(committed_ledger.AnyNeedsRecommit(0, kNumPages));
  committed_ledger.CheckInvariants();
}

TEST(PageStateLedgerTest, PackedWordBoundariesAndAllFourStates) {
  // 200 pages spans 4 packed 64-bit words: [0,64), [64,128), [128,192), [192,200).
  constexpr size_t kNumPages = 200;
  PageStateLedger ledger(FakeAlignedArenaBase(),
                         kNumPages * kPageSize,
                         kPageSize,
                         /*initial_sparse_unknown=*/true);

  // Commit pages [60, 132) across two word boundaries (64 and 128).
  ledger.MarkCommitted(60, 132);
  EXPECT_TRUE(ledger.AnyNeedsRecommit(0, 60));
  EXPECT_FALSE(ledger.AnyNeedsRecommit(60, 132));
  EXPECT_TRUE(ledger.AnyNeedsRecommit(132, kNumPages));
  EXPECT_TRUE(ledger.AnyNeedsRecommit(59, 61));
  EXPECT_TRUE(ledger.AnyNeedsRecommit(131, 133));
  ledger.CheckInvariants();

  // MarkFreeSafeWindow over [50, 140) must ONLY transition COMMITTED pages [60, 132)
  // to CANDIDATE and must NEVER clear recommit_required on [50, 60) or [132, 140).
  const size_t certified = ledger.MarkFreeSafeWindow(50, 140);
  EXPECT_EQ(certified, 72U);
  EXPECT_EQ(ledger.free_generation(), 1U);
  for (size_t p = 50; p < 60; ++p) {
    EXPECT_EQ(ledger.GetPageState(p), PageState::kNeedsRecommit);
  }
  for (size_t p = 60; p < 132; ++p) {
    EXPECT_EQ(ledger.GetPageState(p), PageState::kCandidate);
  }
  for (size_t p = 132; p < 140; ++p) {
    EXPECT_EQ(ledger.GetPageState(p), PageState::kNeedsRecommit);
  }
  ledger.CheckInvariants();

  // Re-certifying the same range does not bump free_generation.
  EXPECT_EQ(ledger.MarkFreeSafeWindow(50, 140), 0U);
  EXPECT_EQ(ledger.free_generation(), 1U);

  // Claim [60, 66) (crosses 63->64 word boundary) and finalize as kRetryableError ->
  // kRetryPending (1, 1).
  ScanClaimResult scan1 = ledger.ScanAndClaimNextRange(100, 6);
  ASSERT_TRUE(scan1.claim.has_value());
  EXPECT_EQ(scan1.claim->begin_page, 60U);
  EXPECT_EQ(scan1.claim->end_page, 66U);
  EXPECT_EQ(scan1.claim->byte_length, 6U * kPageSize);
  EXPECT_EQ(scan1.claim->address, FakeAlignedArenaBase() + 60U * kPageSize);
  EXPECT_TRUE(ledger.HasInFlightClaim());
  EXPECT_EQ(ledger.cursor_page(), 66U);

  ledger.FinalizeClaim(*scan1.claim, RemoveOutcome::kRetryableError);
  EXPECT_FALSE(ledger.HasInFlightClaim());
  for (size_t p = 60; p < 66; ++p) {
    EXPECT_EQ(ledger.GetPageState(p), PageState::kRetryPending);
  }
  EXPECT_TRUE(ledger.AnyNeedsRecommit(60, 66));
  ledger.CheckInvariants();

  // Claim [66, 70) and finalize as kNotAttempted -> preserves kCandidate.
  ScanClaimResult scan2 = ledger.ScanAndClaimNextRange(100, 4);
  ASSERT_TRUE(scan2.claim.has_value());
  EXPECT_EQ(scan2.claim->begin_page, 66U);
  EXPECT_EQ(scan2.claim->end_page, 70U);
  ledger.FinalizeClaim(*scan2.claim, RemoveOutcome::kNotAttempted);
  for (size_t p = 66; p < 70; ++p) {
    EXPECT_EQ(ledger.GetPageState(p), PageState::kCandidate);
  }
  EXPECT_FALSE(ledger.AnyNeedsRecommit(66, 70));

  // Claim [70, 80) and finalize as kSucceeded -> kNeedsRecommit (0, 1).
  ScanClaimResult scan3 = ledger.ScanAndClaimNextRange(100, 10);
  ASSERT_TRUE(scan3.claim.has_value());
  EXPECT_EQ(scan3.claim->begin_page, 70U);
  EXPECT_EQ(scan3.claim->end_page, 80U);
  ledger.FinalizeClaim(*scan3.claim, RemoveOutcome::kSucceeded);
  for (size_t p = 70; p < 80; ++p) {
    EXPECT_EQ(ledger.GetPageState(p), PageState::kNeedsRecommit);
  }
  EXPECT_TRUE(ledger.AnyNeedsRecommit(70, 80));

  // Claim [80, 90) and finalize as kPermanentError -> kNeedsRecommit (0, 1).
  ScanClaimResult scan4 = ledger.ScanAndClaimNextRange(100, 10);
  ASSERT_TRUE(scan4.claim.has_value());
  EXPECT_EQ(scan4.claim->begin_page, 80U);
  EXPECT_EQ(scan4.claim->end_page, 90U);
  ledger.FinalizeClaim(*scan4.claim, RemoveOutcome::kPermanentError);
  for (size_t p = 80; p < 90; ++p) {
    EXPECT_EQ(ledger.GetPageState(p), PageState::kNeedsRecommit);
  }

  // MarkCommitted over [62, 64) partially overlaps RETRY_PENDING [60, 66):
  // [62, 64) becomes COMMITTED while non-overlapping tails [60, 62) and [64, 66)
  // remain RETRY_PENDING.
  ledger.MarkCommitted(62, 64);
  EXPECT_EQ(ledger.GetPageState(60), PageState::kRetryPending);
  EXPECT_EQ(ledger.GetPageState(61), PageState::kRetryPending);
  EXPECT_EQ(ledger.GetPageState(62), PageState::kCommitted);
  EXPECT_EQ(ledger.GetPageState(63), PageState::kCommitted);
  EXPECT_EQ(ledger.GetPageState(64), PageState::kRetryPending);
  EXPECT_EQ(ledger.GetPageState(65), PageState::kRetryPending);

  // MarkFreeSafeWindow over [60, 66) must leave RETRY_PENDING tails intact while
  // certifying the committed middle [62, 64) back to CANDIDATE.
  EXPECT_EQ(ledger.MarkFreeSafeWindow(60, 66), 2U);
  EXPECT_EQ(ledger.GetPageState(60), PageState::kRetryPending);
  EXPECT_EQ(ledger.GetPageState(62), PageState::kCandidate);
  EXPECT_EQ(ledger.GetPageState(64), PageState::kRetryPending);
  ledger.CheckInvariants();
}

TEST(PageStateLedgerTest, CursorWrapAndExactScanAccounting) {
  constexpr size_t kNumPages = 150;
  PageStateLedger ledger(FakeAlignedArenaBase(),
                         kNumPages * kPageSize,
                         kPageSize,
                         /*initial_sparse_unknown=*/false);
  // Certify two separated ranges: [10, 14) and [148, 150).
  ledger.MarkFreeSafeWindow(10, 14);
  ledger.MarkFreeSafeWindow(148, 150);

  // First scan with small budget (8 pages) finds nothing and advances cursor to 8.
  ScanClaimResult s0 = ledger.ScanAndClaimNextRange(/*max_scan_pages=*/8,
                                                    /*max_claim_pages=*/16);
  EXPECT_FALSE(s0.claim.has_value());
  EXPECT_EQ(s0.pages_scanned, 8U);
  EXPECT_EQ(s0.words_scanned, 1U);
  EXPECT_FALSE(s0.wrapped_arena_end);
  EXPECT_EQ(ledger.cursor_page(), 8U);

  // Next scan finds [10, 14) within budget and advances cursor to 14.
  ScanClaimResult s1 = ledger.ScanAndClaimNextRange(/*max_scan_pages=*/10,
                                                    /*max_claim_pages=*/16);
  ASSERT_TRUE(s1.claim.has_value());
  EXPECT_EQ(s1.claim->begin_page, 10U);
  EXPECT_EQ(s1.claim->end_page, 14U);
  EXPECT_EQ(s1.pages_scanned, 6U);  // [8, 14)
  EXPECT_FALSE(s1.wrapped_arena_end);
  EXPECT_EQ(ledger.cursor_page(), 14U);
  ledger.FinalizeClaim(*s1.claim, RemoveOutcome::kRetryableError);

  // Scan up to arena end reaches [148, 150) and wraps cursor to 0.
  ScanClaimResult s2 = ledger.ScanAndClaimNextRange(/*max_scan_pages=*/200,
                                                    /*max_claim_pages=*/16);
  ASSERT_TRUE(s2.claim.has_value());
  EXPECT_EQ(s2.claim->begin_page, 148U);
  EXPECT_EQ(s2.claim->end_page, 150U);
  EXPECT_EQ(s2.pages_scanned, 136U);  // [14, 150)
  EXPECT_TRUE(s2.wrapped_arena_end);
  EXPECT_EQ(ledger.cursor_page(), 0U);
  ledger.FinalizeClaim(*s2.claim, RemoveOutcome::kSucceeded);

  // After wraparound, cursor revisits [10, 14) which is RETRY_PENDING.
  ScanClaimResult s3 = ledger.ScanAndClaimNextRange(/*max_scan_pages=*/64,
                                                    /*max_claim_pages=*/16);
  ASSERT_TRUE(s3.claim.has_value());
  EXPECT_EQ(s3.claim->begin_page, 10U);
  EXPECT_EQ(s3.claim->end_page, 14U);
  ledger.FinalizeClaim(*s3.claim, RemoveOutcome::kSucceeded);
  EXPECT_EQ(ledger.reclaimable_count(), 0U);
  ledger.CheckInvariants();
}

TEST(PageStateLedgerTest, AddressConversionAlignment) {
  uint8_t *base = FakeAlignedArenaBase();
  PageStateLedger ledger(base, 10 * kPageSize, kPageSize, false);
  EXPECT_EQ(ledger.AddressToPageDown(base), 0U);
  EXPECT_EQ(ledger.AddressToPageUp(base), 0U);
  EXPECT_EQ(ledger.AddressToPageDown(base + 1), 0U);
  EXPECT_EQ(ledger.AddressToPageUp(base + 1), 1U);
  EXPECT_EQ(ledger.AddressToPageDown(base + kPageSize), 1U);
  EXPECT_EQ(ledger.AddressToPageUp(base + kPageSize), 1U);
  EXPECT_EQ(ledger.AddressToPageDown(base + 10 * kPageSize), 10U);
  EXPECT_EQ(ledger.AddressToPageUp(base + 10 * kPageSize), 10U);
}

}  // namespace
}  // namespace plasma
