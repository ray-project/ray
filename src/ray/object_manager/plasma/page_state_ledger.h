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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

namespace plasma {

/// Persistent per-page state encoded by the two 1-bit bitmaps
/// `(reclaimable, recommit_required)` in PageStateLedger.
enum class PageState : uint8_t {
  /// Bits (0, 0): backed; no known hole risk.
  kCommitted = 0,
  /// Bits (1, 0): backed; certified metadata-safe interior of a current free chunk.
  kCandidate = 1,
  /// Bits (0, 1): initially sparse or possibly removed; requires admission before
  /// write, no REMOVE pending.
  kNeedsRecommit = 2,
  /// Bits (1, 1): metadata-safe free page whose REMOVE returned a retryable error;
  /// remains eligible for REMOVE and requires admission before reuse.
  kRetryPending = 3,
};

/// Outcome of an in-flight MADV_REMOVE claim passed to FinalizeClaim().
enum class RemoveOutcome : uint8_t {
  /// MADV_REMOVE was never attempted; preserve prior states.
  kNotAttempted = 0,
  /// MADV_REMOVE returned 0; transition claimed pages to kNeedsRecommit.
  kSucceeded = 1,
  /// MADV_REMOVE returned a retryable error (EAGAIN or EINTR after soft deadline);
  /// transition claimed pages to kRetryPending.
  kRetryableError = 2,
  /// MADV_REMOVE returned a permanent error (or unknown partial effect);
  /// transition claimed pages to kNeedsRecommit.
  kPermanentError = 3,
};

/// Transient ownership token for a single synchronous in-flight MADV_REMOVE call.
/// Represented separately from the 2-bit persistent state encoding.
struct RemoveClaim {
  /// Virtual address corresponding to `begin_page`.
  uint8_t *address = nullptr;
  /// Inclusive starting page index in the primary arena.
  size_t begin_page = 0;
  /// Exclusive ending page index in the primary arena.
  size_t end_page = 0;
  /// Byte length `(end_page - begin_page) * page_size`.
  size_t byte_length = 0;
};

/// Result of a single ScanAndClaimNextRange() call.
struct ScanClaimResult {
  /// Claimed range, if a contiguous reclaimable run was found within budget.
  std::optional<RemoveClaim> claim;
  /// Number of ledger pages inspected during this call.
  size_t pages_scanned = 0;
  /// Number of 64-bit bitmap words touched during this call.
  size_t words_scanned = 0;
  /// True if the cursor reached `num_pages()` and wrapped to 0 during this call.
  bool wrapped_arena_end = false;
};

/// Snapshot of persistent page state counts and ledger memory usage.
struct PageStateCounts {
  size_t committed = 0;
  size_t candidate = 0;
  size_t needs_recommit = 0;
  size_t retry_pending = 0;
  size_t bitmap_bytes = 0;
  bool has_in_flight_claim = false;

  size_t Reclaimable() const { return candidate + retry_pending; }
  size_t Total() const { return committed + candidate + needs_recommit + retry_pending; }
};

/// Fixed 2-bit per-page state ledger for the primary Plasma arena.
///
/// Tracks two packed `uint64_t` bitmaps (`reclaimable_` and `recommit_required_`)
/// with one bit per arena page, exact persistent state counters, a monotonic
/// `free_generation_` incremented whenever Free certifies new reclaimable pages,
/// and a single optional transient `RemoveClaim`.
///
/// Not internally locked; callers must hold the allocator serialization gate
/// (`PlasmaStore::mutex_` in production).
class PageStateLedger {
 public:
  /// Constructs a ledger covering `[arena_base, arena_base + arena_size)` with
  /// `page_size` bytes per page.
  ///
  /// When `initial_sparse_unknown` is true (sparse bootstrap), every page starts
  /// in `kNeedsRecommit` `(0, 1)` until bootstrap reserves and marks control pages
  /// `kCommitted`. When false (unit tests), every page starts in `kCommitted`.
  PageStateLedger(uint8_t *arena_base,
                  size_t arena_size,
                  size_t page_size,
                  bool initial_sparse_unknown = true);

  /// Arena geometry.
  uint8_t *arena_base() const { return arena_base_; }
  size_t arena_size() const { return arena_size_; }
  size_t page_size() const { return page_size_; }
  size_t num_pages() const { return num_pages_; }
  size_t num_words() const { return reclaimable_.size(); }
  size_t bitmap_bytes() const {
    return (reclaimable_.size() + recommit_required_.size()) * sizeof(uint64_t);
  }

  /// Persistent state and cursor queries.
  PageState GetPageState(size_t page_index) const;
  PageStateCounts GetCounts() const;
  size_t reclaimable_count() const { return candidate_count_ + retry_pending_count_; }
  uint64_t free_generation() const { return free_generation_; }
  size_t cursor_page() const { return cursor_page_; }
  bool HasInFlightClaim() const { return in_flight_claim_.has_value(); }
  const std::optional<RemoveClaim> &in_flight_claim() const { return in_flight_claim_; }

  /// Converts an address inside `[arena_base, arena_base + arena_size]` into a
  /// page index. `AlignDown` rounds down to the containing page; `AlignUp` rounds
  /// up to the next page boundary (clamped to `num_pages_`).
  size_t AddressToPageDown(const void *addr) const;
  size_t AddressToPageUp(const void *addr) const;

  /// Returns true if any page in `[begin_page, end_page)` has `recommit_required` set.
  bool AnyNeedsRecommit(size_t begin_page, size_t end_page) const;

  /// Marks every page in `[begin_page, end_page)` as `kCommitted` `(0, 0)`,
  /// canceling any `kCandidate`, `kNeedsRecommit`, or `kRetryPending` state there.
  /// Must not be called while a `RemoveClaim` is in flight.
  void MarkCommitted(size_t begin_page, size_t end_page);

  /// Certifies newly exposed metadata-safe free pages in `[begin_page, end_page)`.
  /// Transitions `kCommitted` -> `kCandidate` while leaving `kNeedsRecommit` and
  /// `kRetryPending` untouched (never clears `recommit_required`).
  /// Increments `free_generation_` if at least one page transitioned to `kCandidate`.
  /// Returns the number of pages newly certified as `kCandidate`.
  /// Must not be called while a `RemoveClaim` is in flight.
  size_t MarkFreeSafeWindow(size_t begin_page, size_t end_page);

  /// Scans `reclaimable_` starting at the persistent `cursor_page_` for at most
  /// `max_scan_pages` pages (stopping early at arena end without wrapping within
  /// the same scan; if the arena end is reached, wraps `cursor_page_` to 0 and
  /// sets `wrapped_arena_end = true`).
  ///
  /// When a set bit is found, claims the contiguous run of set bits capped by
  /// `max_claim_pages`, the remaining scan budget, and arena end. Advances
  /// `cursor_page_` immediately past the claimed/inspected range so that
  /// subsequent scans never stall on a failed range.
  ///
  /// Must not be called while another `RemoveClaim` is already in flight.
  ScanClaimResult ScanAndClaimNextRange(size_t max_scan_pages, size_t max_claim_pages);

  /// Finalizes the active `RemoveClaim` according to `outcome`, updating the two
  /// bitmaps and state counters and clearing `in_flight_claim_`.
  void FinalizeClaim(const RemoveClaim &claim, RemoveOutcome outcome);

  /// Debug/test verification that cached counters exactly match the raw bitmaps.
  void CheckInvariants() const;

 private:
  static constexpr size_t kBitsPerWord = 64;

  static uint64_t WordRangeMask(size_t start_bit, size_t end_bit);
  static size_t PopCount64(uint64_t word);
  static size_t CountTrailingZeros64(uint64_t word);

  void TransitionWordRange(size_t word_idx,
                           uint64_t mask,
                           bool set_reclaimable,
                           bool set_recommit);

  uint8_t *const arena_base_;
  const size_t arena_size_;
  const size_t page_size_;
  const size_t num_pages_;

  std::vector<uint64_t> reclaimable_;
  std::vector<uint64_t> recommit_required_;

  size_t committed_count_ = 0;
  size_t candidate_count_ = 0;
  size_t needs_recommit_count_ = 0;
  size_t retry_pending_count_ = 0;

  uint64_t free_generation_ = 0;
  size_t cursor_page_ = 0;
  std::optional<RemoveClaim> in_flight_claim_;
};

}  // namespace plasma
