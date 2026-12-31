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

#include <algorithm>
#include <cstdint>

#include "absl/numeric/bits.h"
#include "ray/util/logging.h"

namespace plasma {

namespace {

inline bool IsPowerOfTwo(size_t x) { return x != 0 && (x & (x - 1)) == 0; }

}  // namespace

PageStateLedger::PageStateLedger(uint8_t *arena_base,
                                 size_t arena_size,
                                 size_t page_size,
                                 bool initial_sparse_unknown)
    : arena_base_(arena_base),
      arena_size_(arena_size),
      page_size_(page_size),
      num_pages_(page_size > 0 ? (arena_size + page_size - 1) / page_size : 0) {
  RAY_CHECK(arena_base_ != nullptr);
  RAY_CHECK(arena_size_ > 0);
  RAY_CHECK(IsPowerOfTwo(page_size_));
  RAY_CHECK(reinterpret_cast<uintptr_t>(arena_base_) % page_size_ == 0)
      << "Primary arena base must be page-aligned";

  const size_t num_words = (num_pages_ + kBitsPerWord - 1) / kBitsPerWord;
  reclaimable_.assign(num_words, 0ULL);
  recommit_required_.assign(num_words, 0ULL);

  if (initial_sparse_unknown) {
    for (size_t w = 0; w < num_words; ++w) {
      const size_t word_begin = w * kBitsPerWord;
      const size_t word_bits = std::min(kBitsPerWord, num_pages_ - word_begin);
      recommit_required_[w] = WordRangeMask(0, word_bits);
    }
    needs_recommit_count_ = num_pages_;
  } else {
    committed_count_ = num_pages_;
  }
}

uint64_t PageStateLedger::WordRangeMask(size_t start_bit, size_t end_bit) {
  RAY_DCHECK(start_bit <= end_bit && end_bit <= kBitsPerWord);
  const size_t width = end_bit - start_bit;
  if (width == 0) {
    return 0ULL;
  }
  if (width == kBitsPerWord) {
    return ~0ULL;
  }
  return ((1ULL << width) - 1ULL) << start_bit;
}

size_t PageStateLedger::PopCount64(uint64_t word) {
  return static_cast<size_t>(absl::popcount(word));
}

size_t PageStateLedger::CountTrailingZeros64(uint64_t word) {
  RAY_DCHECK(word != 0);
  return static_cast<size_t>(absl::countr_zero(word));
}

PageState PageStateLedger::GetPageState(size_t page_index) const {
  RAY_CHECK(page_index < num_pages_)
      << "page_index=" << page_index << " out of bounds (num_pages=" << num_pages_ << ")";
  const size_t w = page_index / kBitsPerWord;
  const uint64_t bit = 1ULL << (page_index % kBitsPerWord);
  const bool rec = (reclaimable_[w] & bit) != 0;
  const bool req = (recommit_required_[w] & bit) != 0;
  if (!rec && !req) {
    return PageState::kCommitted;
  }
  if (rec && !req) {
    return PageState::kCandidate;
  }
  if (!rec && req) {
    return PageState::kNeedsRecommit;
  }
  return PageState::kRetryPending;
}

PageStateCounts PageStateLedger::GetCounts() const {
  PageStateCounts counts;
  counts.committed = committed_count_;
  counts.candidate = candidate_count_;
  counts.needs_recommit = needs_recommit_count_;
  counts.retry_pending = retry_pending_count_;
  counts.bitmap_bytes = bitmap_bytes();
  counts.has_in_flight_claim = in_flight_claim_.has_value();
  return counts;
}

size_t PageStateLedger::AddressToPageDown(const void *addr) const {
  const auto ptr = reinterpret_cast<uintptr_t>(addr);
  const auto base = reinterpret_cast<uintptr_t>(arena_base_);
  RAY_CHECK(ptr >= base && ptr <= base + arena_size_)
      << "Address out of primary arena bounds";
  const size_t offset = static_cast<size_t>(ptr - base);
  return std::min(offset / page_size_, num_pages_);
}

size_t PageStateLedger::AddressToPageUp(const void *addr) const {
  const auto ptr = reinterpret_cast<uintptr_t>(addr);
  const auto base = reinterpret_cast<uintptr_t>(arena_base_);
  RAY_CHECK(ptr >= base && ptr <= base + arena_size_)
      << "Address out of primary arena bounds";
  const size_t offset = static_cast<size_t>(ptr - base);
  return std::min((offset + page_size_ - 1) / page_size_, num_pages_);
}

bool PageStateLedger::AnyNeedsRecommit(size_t begin_page, size_t end_page) const {
  RAY_CHECK(begin_page <= end_page && end_page <= num_pages_);
  if (begin_page == end_page) {
    return false;
  }
  const size_t first_word = begin_page / kBitsPerWord;
  const size_t last_word = (end_page - 1) / kBitsPerWord;
  for (size_t w = first_word; w <= last_word; ++w) {
    const size_t start_bit = (w == first_word) ? (begin_page % kBitsPerWord) : 0;
    const size_t end_bit = (w == last_word) ? ((end_page - 1) % kBitsPerWord) + 1
                                            : kBitsPerWord;
    const uint64_t mask = WordRangeMask(start_bit, end_bit);
    if ((recommit_required_[w] & mask) != 0) {
      return true;
    }
  }
  return false;
}

void PageStateLedger::TransitionWordRange(size_t word_idx,
                                          uint64_t mask,
                                          bool set_reclaimable,
                                          bool set_recommit) {
  if (mask == 0) {
    return;
  }
  const uint64_t old_rec = reclaimable_[word_idx] & mask;
  const uint64_t old_req = recommit_required_[word_idx] & mask;

  const size_t old_committed = PopCount64((~old_rec & ~old_req) & mask);
  const size_t old_candidate = PopCount64(old_rec & ~old_req);
  const size_t old_needs_recommit = PopCount64(~old_rec & old_req);
  const size_t old_retry_pending = PopCount64(old_rec & old_req);

  committed_count_ -= old_committed;
  candidate_count_ -= old_candidate;
  needs_recommit_count_ -= old_needs_recommit;
  retry_pending_count_ -= old_retry_pending;

  if (set_reclaimable) {
    reclaimable_[word_idx] |= mask;
  } else {
    reclaimable_[word_idx] &= ~mask;
  }

  if (set_recommit) {
    recommit_required_[word_idx] |= mask;
  } else {
    recommit_required_[word_idx] &= ~mask;
  }

  const size_t total_in_mask = PopCount64(mask);
  if (!set_reclaimable && !set_recommit) {
    committed_count_ += total_in_mask;
  } else if (set_reclaimable && !set_recommit) {
    candidate_count_ += total_in_mask;
  } else if (!set_reclaimable && set_recommit) {
    needs_recommit_count_ += total_in_mask;
  } else {
    retry_pending_count_ += total_in_mask;
  }
}

void PageStateLedger::MarkCommitted(size_t begin_page, size_t end_page) {
  RAY_CHECK(!in_flight_claim_.has_value())
      << "Cannot mutate ledger during an in-flight MADV_REMOVE claim";
  RAY_CHECK(begin_page <= end_page && end_page <= num_pages_);
  if (begin_page == end_page) {
    return;
  }

  const size_t first_word = begin_page / kBitsPerWord;
  const size_t last_word = (end_page - 1) / kBitsPerWord;
  for (size_t w = first_word; w <= last_word; ++w) {
    const size_t start_bit = (w == first_word) ? (begin_page % kBitsPerWord) : 0;
    const size_t end_bit = (w == last_word) ? ((end_page - 1) % kBitsPerWord) + 1
                                            : kBitsPerWord;
    const uint64_t mask = WordRangeMask(start_bit, end_bit);
    TransitionWordRange(
        w, mask, /*set_reclaimable=*/false, /*set_recommit=*/false);
  }
}

size_t PageStateLedger::MarkFreeSafeWindow(size_t begin_page, size_t end_page) {
  RAY_CHECK(!in_flight_claim_.has_value())
      << "Cannot certify free candidates during an in-flight MADV_REMOVE claim";
  RAY_CHECK(begin_page <= end_page && end_page <= num_pages_);
  if (begin_page == end_page) {
    return 0;
  }

  size_t newly_certified = 0;
  const size_t first_word = begin_page / kBitsPerWord;
  const size_t last_word = (end_page - 1) / kBitsPerWord;
  for (size_t w = first_word; w <= last_word; ++w) {
    const size_t start_bit = (w == first_word) ? (begin_page % kBitsPerWord) : 0;
    const size_t end_bit = (w == last_word) ? ((end_page - 1) % kBitsPerWord) + 1
                                            : kBitsPerWord;
    const uint64_t mask = WordRangeMask(start_bit, end_bit);
    // Only kCommitted (0, 0) pages transition to kCandidate (1, 0).
    // kNeedsRecommit (0, 1) and kRetryPending (1, 1) keep their states because
    // freeing never proves that a previously sparse/removed page has backing.
    const uint64_t committed_mask = (~reclaimable_[w] & ~recommit_required_[w]) & mask;
    if (committed_mask != 0) {
      const size_t delta = PopCount64(committed_mask);
      reclaimable_[w] |= committed_mask;
      committed_count_ -= delta;
      candidate_count_ += delta;
      newly_certified += delta;
    }
  }

  if (newly_certified > 0) {
    ++free_generation_;
  }
  return newly_certified;
}

ScanClaimResult PageStateLedger::ScanAndClaimNextRange(size_t max_scan_pages,
                                                       size_t max_claim_pages) {
  RAY_CHECK(!in_flight_claim_.has_value())
      << "Cannot start a new MADV_REMOVE claim while another claim is in flight";
  RAY_CHECK(max_claim_pages > 0);

  ScanClaimResult result;
  if (max_scan_pages == 0 || num_pages_ == 0) {
    return result;
  }
  if (cursor_page_ >= num_pages_) {
    cursor_page_ = 0;
  }

  const size_t scan_start = cursor_page_;
  const size_t scan_limit = std::min(num_pages_, scan_start + max_scan_pages);

  // Step 1: Locate the first set bit in `reclaimable_` inside `[scan_start, scan_limit)`.
  size_t page = scan_start;
  size_t found_begin = scan_limit;
  while (page < scan_limit) {
    const size_t w = page / kBitsPerWord;
    const size_t start_bit = page % kBitsPerWord;
    const size_t word_end_page = std::min(scan_limit, (w + 1) * kBitsPerWord);
    const size_t end_bit = ((word_end_page - 1) % kBitsPerWord) + 1;
    const uint64_t mask = WordRangeMask(start_bit, end_bit);
    ++result.words_scanned;
    const uint64_t bits = reclaimable_[w] & mask;
    if (bits != 0) {
      found_begin = w * kBitsPerWord + CountTrailingZeros64(bits);
      break;
    }
    page = word_end_page;
  }

  if (found_begin >= scan_limit) {
    // No reclaimable page found in this scan slice.
    result.pages_scanned = scan_limit - scan_start;
    if (scan_limit == num_pages_) {
      cursor_page_ = 0;
      result.wrapped_arena_end = true;
    } else {
      cursor_page_ = scan_limit;
    }
    return result;
  }

  // Step 2: Extend contiguous set bits from `found_begin` up to
  // `min(scan_limit, found_begin + max_claim_pages)`.
  const size_t claim_limit = std::min(scan_limit, found_begin + max_claim_pages);
  size_t found_end = found_begin;
  size_t prev_word = found_begin / kBitsPerWord;
  while (found_end < claim_limit) {
    const size_t w = found_end / kBitsPerWord;
    if (w != prev_word) {
      ++result.words_scanned;
      prev_word = w;
    }
    const size_t start_bit = found_end % kBitsPerWord;
    const size_t word_end_page = std::min(claim_limit, (w + 1) * kBitsPerWord);
    const size_t end_bit = ((word_end_page - 1) % kBitsPerWord) + 1;
    const uint64_t mask = WordRangeMask(start_bit, end_bit);
    const uint64_t zero_bits = (~reclaimable_[w]) & mask;
    if (zero_bits != 0) {
      found_end = w * kBitsPerWord + CountTrailingZeros64(zero_bits);
      break;
    }
    found_end = word_end_page;
  }

  RAY_CHECK(found_end > found_begin);
  RemoveClaim claim;
  claim.begin_page = found_begin;
  claim.end_page = found_end;
  claim.address = arena_base_ + found_begin * page_size_;
  claim.byte_length = (found_end - found_begin) * page_size_;
  in_flight_claim_ = claim;
  result.claim = claim;
  result.pages_scanned = found_end - scan_start;

  if (found_end == num_pages_) {
    cursor_page_ = 0;
    result.wrapped_arena_end = true;
  } else {
    cursor_page_ = found_end;
  }
  return result;
}

void PageStateLedger::FinalizeClaim(const RemoveClaim &claim, RemoveOutcome outcome) {
  RAY_CHECK(in_flight_claim_.has_value()) << "No in-flight MADV_REMOVE claim to finalize";
  RAY_CHECK(in_flight_claim_->begin_page == claim.begin_page &&
            in_flight_claim_->end_page == claim.end_page &&
            in_flight_claim_->address == claim.address &&
            in_flight_claim_->byte_length == claim.byte_length)
      << "Finalizing mismatched MADV_REMOVE claim";

  if (outcome != RemoveOutcome::kNotAttempted) {
    const bool keep_reclaimable = (outcome == RemoveOutcome::kRetryableError);
    // Any issued REMOVE sets recommit_required on every page in the range, even
    // if the kernel call failed with partial or unknown effect.
    const bool set_recommit = true;
    const size_t first_word = claim.begin_page / kBitsPerWord;
    const size_t last_word = (claim.end_page - 1) / kBitsPerWord;
    for (size_t w = first_word; w <= last_word; ++w) {
      const size_t start_bit = (w == first_word) ? (claim.begin_page % kBitsPerWord) : 0;
      const size_t end_bit =
          (w == last_word) ? ((claim.end_page - 1) % kBitsPerWord) + 1 : kBitsPerWord;
      const uint64_t mask = WordRangeMask(start_bit, end_bit);
      TransitionWordRange(w, mask, keep_reclaimable, set_recommit);
    }
  }

  in_flight_claim_.reset();
}

void PageStateLedger::CheckInvariants() const {
  size_t committed = 0;
  size_t candidate = 0;
  size_t needs_recommit = 0;
  size_t retry_pending = 0;

  for (size_t p = 0; p < num_pages_; ++p) {
    switch (GetPageState(p)) {
    case PageState::kCommitted:
      ++committed;
      break;
    case PageState::kCandidate:
      ++candidate;
      break;
    case PageState::kNeedsRecommit:
      ++needs_recommit;
      break;
    case PageState::kRetryPending:
      ++retry_pending;
      break;
    }
  }

  // Ensure unused tail bits beyond num_pages_ stay zero.
  if (!reclaimable_.empty() && (num_pages_ % kBitsPerWord) != 0) {
    const uint64_t tail_mask = ~WordRangeMask(0, num_pages_ % kBitsPerWord);
    RAY_CHECK_EQ(reclaimable_.back() & tail_mask, 0ULL);
    RAY_CHECK_EQ(recommit_required_.back() & tail_mask, 0ULL);
  }

  RAY_CHECK_EQ(committed, committed_count_);
  RAY_CHECK_EQ(candidate, candidate_count_);
  RAY_CHECK_EQ(needs_recommit, needs_recommit_count_);
  RAY_CHECK_EQ(retry_pending, retry_pending_count_);
  RAY_CHECK_EQ(committed + candidate + needs_recommit + retry_pending, num_pages_);
}

}  // namespace plasma
