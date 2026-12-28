// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "ray/object_manager/plasma/plasma_allocator.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>

#include "absl/strings/str_cat.h"
#include "ray/common/ray_config.h"
#include "ray/object_manager/plasma/malloc.h"
#include "ray/util/logging.h"

namespace plasma {
namespace internal {
bool IsOutsideInitialAllocation(void *ptr);

void SetDLMallocConfig(const std::string &plasma_directory,
                       const std::string &fallback_directory,
                       bool hugepage_enabled,
                       bool fallback_enabled);
}  // namespace internal

extern "C" {
void *dlmemalign(size_t alignment, size_t bytes);
void dlfree(void *mem);
int dlmallopt(int param_number, int value);
}

namespace {
/* Copied from dlmalloc.c; make sure to keep in sync */
size_t MAX_SIZE_T = static_cast<size_t>(-1);
const int M_MMAP_THRESHOLD = -3;

// We align the allocated region to a 64-byte boundary. This is not
// strictly necessary, but it is an optimization that could speed up the
// computation of a hash of the data (see compute_object_hash_parallel in
// plasma_client.cc). Note that even though this pointer is 64-byte aligned,
// it is not guaranteed that the corresponding pointer in the client will be
// 64-byte aligned, but in practice it often will be.
const size_t kAllocationAlignment = 64;

// We are using a single memory-mapped file by mallocing and freeing a single
// large amount of space up front. According to the documentation,
// dlmalloc might need up to 128*sizeof(size_t) bytes for internal
// bookkeeping.
const int64_t kDlMallocReserved = 256 * sizeof(size_t);

}  // namespace

PlasmaAllocator::PlasmaAllocator(const std::string &plasma_directory,
                                 const std::string &fallback_directory,
                                 bool hugepage_enabled,
                                 int64_t footprint_limit)
    : PlasmaAllocator(plasma_directory,
                      fallback_directory,
                      hugepage_enabled,
                      footprint_limit,
                      PhysicalPageTrimConfig::FromRayConfig(),
                      GetDefaultPhysicalBackingSystem(),
                      /*abort_on_bootstrap_failure=*/true) {}

PlasmaAllocator::PlasmaAllocator(
    const std::string &plasma_directory,
    const std::string &fallback_directory,
    bool hugepage_enabled,
    int64_t footprint_limit,
    PhysicalPageTrimConfig trim_config,
    std::shared_ptr<PhysicalBackingSystemInterface> backing_system,
    bool abort_on_bootstrap_failure)
    : kFootprintLimit(footprint_limit),
      kAlignment(kAllocationAlignment),
      allocated_(0),
      fallback_allocated_(0),
      trim_config_(trim_config),
      backing_system_(backing_system ? std::move(backing_system)
                                     : GetDefaultPhysicalBackingSystem()),
      abort_on_bootstrap_failure_(abort_on_bootstrap_failure) {
  internal::ClearDLMallocPhysicalTrimHooks();
  internal::SetDLMallocConfig(plasma_directory,
                              fallback_directory,
                              hugepage_enabled,
                              /*fallback_enabled=*/true);
  RAY_CHECK(kFootprintLimit > kDlMallocReserved)
      << "Footprint limit has to be greater than " << kDlMallocReserved;

  bool should_bootstrap_sparse = false;
  if (!trim_config_.enabled) {
    trim_init_status_ = PhysicalTrimInitStatus::kDisabledByConfig;
    trim_disabled_reason_ = "plasma_physical_trim_enabled=false";
  } else {
    std::string disable_reason;
    if (RunPreBootstrapGates(plasma_directory, hugepage_enabled, &disable_reason)) {
      should_bootstrap_sparse = true;
    } else {
      trim_init_status_ = PhysicalTrimInitStatus::kDisabledByPreflight;
      trim_disabled_reason_ = disable_reason;
      RAY_LOG(WARNING) << "Plasma physical page reclamation disabled during preflight: "
                       << trim_disabled_reason_;
    }
  }

  if (should_bootstrap_sparse) {
    sparse_bootstrap_in_progress_ = true;
    internal::DLMallocPhysicalTrimHooks hooks;
    hooks.on_init_top = [this](void *top_chunk,
                               size_t top_size,
                               size_t top_foot_size,
                               size_t leading_prefix) {
      return OnInitTopHook(top_chunk, top_size, top_foot_size, leading_prefix);
    };
    hooks.before_allocate_write = [this](void *chunk_begin,
                                         size_t source_size,
                                         size_t alloc_size,
                                         size_t remainder_bookkeeping,
                                         bool is_top_split) {
      return BeforeAllocateWriteHook(
          chunk_begin, source_size, alloc_size, remainder_bookkeeping, is_top_split);
    };
    hooks.has_admission_failure = [this]() {
      return last_primary_admission_error_ != BackingAdmissionError::kOk;
    };
    hooks.after_free = [this](void *orig_chunk,
                              size_t orig_size,
                              void *final_chunk,
                              size_t final_size,
                              size_t leading_prefix) {
      AfterFreeHook(orig_chunk, orig_size, final_chunk, final_size, leading_prefix);
    };
    internal::SetDLMallocPhysicalTrimHooks(std::move(hooks));
  }

  auto allocation = Allocate(kFootprintLimit - kDlMallocReserved);
  if (sparse_bootstrap_failed_) {
    internal::ClearDLMallocPhysicalTrimHooks();
    FailBootstrap(sparse_bootstrap_error_);
    return;
  }

  if (!allocation.has_value()) {
    if (should_bootstrap_sparse && sparse_bootstrap_started_) {
      internal::ClearDLMallocPhysicalTrimHooks();
      FailBootstrap(absl::StrCat("Initial sparse bootstrap allocation failed in ",
                                 plasma_directory,
                                 " (errno=",
                                 last_primary_admission_errno_,
                                 ": ",
                                 std::strerror(last_primary_admission_errno_),
                                 ")"));
      return;
    }
    RAY_CHECK(allocation.has_value())
        << "PlasmaAllocator initialization failed."
        << " It's likely we don't have enough space in " << plasma_directory;
  }

  // Verify the initial probe allocation stayed inside the primary arena;
  // during sparse bootstrap it must never spill to fallback.
  if (should_bootstrap_sparse &&
      internal::IsOutsideInitialAllocation(allocation->address_)) {
    Free(std::move(allocation.value()));
    internal::ClearDLMallocPhysicalTrimHooks();
    FailBootstrap("Initial sparse bootstrap allocation unexpectedly used fallback");
    return;
  }

  // Free the initial probe allocation so dlmalloc holds the full primary arena
  // as its top chunk. During sparse bootstrap, AfterFreeHook ignores this free
  // so initially-sparse data pages remain NEEDS_RECOMMIT rather than CANDIDATE
  // (sparse bootstrap reports no reclaimed bytes and performs no steady-state trim).
  Free(std::move(allocation.value()));

  if (should_bootstrap_sparse) {
    sparse_bootstrap_in_progress_ = false;
    if (!ledger_ || !primary_arena_.Valid()) {
      internal::ClearDLMallocPhysicalTrimHooks();
      FailBootstrap("Sparse bootstrap did not establish primary arena ledger");
      return;
    }
    // Re-verify the actual primary arena fd is tmpfs.
    bool is_tmpfs = false;
    int fs_err = backing_system_->CheckIsTmpfs(primary_arena_.fd, &is_tmpfs);
    if (fs_err != 0 || !is_tmpfs) {
      internal::ClearDLMallocPhysicalTrimHooks();
      FailBootstrap(fs_err != 0
                        ? absl::StrCat("Primary arena fstatfs failed during bootstrap: ",
                                       std::strerror(fs_err))
                        : "Primary arena fd is not backed by tmpfs");
      return;
    }

    // Enable trimming only after the sparse ledger and pre-write admission hook
    // cover every primary allocation source path.
    trim_init_status_ = PhysicalTrimInitStatus::kEnabled;
    RAY_LOG(INFO) << "Plasma physical page reclamation enabled on primary arena: "
                  << "size=" << primary_arena_.size
                  << " bytes, pages=" << ledger_->num_pages()
                  << ", page_size=" << primary_arena_.page_size
                  << ", ledger_bytes=" << ledger_->bitmap_bytes()
                  << ", start_ratio=" << trim_config_.start_ratio
                  << ", stop_ratio=" << trim_config_.stop_ratio;
  } else {
    primary_arena_ = internal::GetPrimaryArenaInfo();
    primary_arena_.page_size = backing_system_->GetPageSize();
  }
}

PlasmaAllocator::~PlasmaAllocator() { internal::ClearDLMallocPhysicalTrimHooks(); }

bool PlasmaAllocator::RunPreBootstrapGates(const std::string &plasma_directory,
                                           bool hugepage_enabled,
                                           std::string *disable_reason) {
  if (!backing_system_->IsPlatformSupported()) {
    *disable_reason = "platform is not Linux";
    return false;
  }
  if (hugepage_enabled) {
    *disable_reason = "hugepages are enabled";
    return false;
  }
  if (RayConfig::instance().preallocate_plasma_memory()) {
    *disable_reason = "preallocate_plasma_memory=true is incompatible with trimming";
    return false;
  }
  const size_t page_size = backing_system_->GetPageSize();
  if (page_size != kPlasmaPhysicalTrimSupportedPageSize) {
    *disable_reason = absl::StrCat("unsupported system page size ",
                                   page_size,
                                   " (only ",
                                   kPlasmaPhysicalTrimSupportedPageSize,
                                   " byte pages are supported)");
    return false;
  }
  if (!ValidatePhysicalPageTrimConfig(trim_config_, page_size, disable_reason)) {
    return false;
  }
  if (!backing_system_->ProbeCapabilities(plasma_directory, page_size, disable_reason)) {
    return false;
  }
  return true;
}

bool PlasmaAllocator::OnInitTopHook(void *top_chunk,
                                    size_t top_size,
                                    size_t top_foot_size,
                                    size_t leading_prefix) {
  if (!sparse_bootstrap_in_progress_) {
    return true;
  }

  primary_arena_ = internal::GetPrimaryArenaInfo();
  primary_arena_.page_size = backing_system_->GetPageSize();
  if (!primary_arena_.Valid()) {
    sparse_bootstrap_failed_ = true;
    sparse_bootstrap_error_ = "Primary arena info unavailable during init_top";
    return false;
  }

  // Once we establish the sparse ledger and begin reserving the bootstrap write
  // set, any failure must abort Store startup (fail-closed).
  sparse_bootstrap_started_ = true;
  ledger_ = std::make_unique<PageStateLedger>(primary_arena_.base,
                                              primary_arena_.size,
                                              primary_arena_.page_size,
                                              /*initial_sparse_unknown=*/true);

  // Reserve the complete dlmalloc init_top write set:
  // 1) Initial segment header and aligned top chunk leading bookkeeping
  //    [arena_base, top_chunk + leading_prefix).
  const auto *top_ptr = static_cast<const uint8_t *>(top_chunk);
  const auto *arena_end = primary_arena_.base + primary_arena_.size;
  const uint8_t *lead_end = std::min(top_ptr + leading_prefix, arena_end);
  const size_t lead_begin_page = 0;
  const size_t lead_end_page = ledger_->AddressToPageUp(lead_end);
  if (!ReservePageRange(lead_begin_page, lead_end_page, /*is_bootstrap=*/true)) {
    return false;
  }
  ledger_->MarkCommitted(lead_begin_page, lead_end_page);

  // 2) Actual init_top trailing fake header and TOP_FOOT segment tail
  //    [top_chunk + top_size, arena_end).
  const uint8_t *tail_begin = std::min(top_ptr + top_size, arena_end);
  const uint8_t *tail_end =
      std::min(std::max(tail_begin + top_foot_size, arena_end), arena_end);
  const size_t tail_begin_page = ledger_->AddressToPageDown(tail_begin);
  const size_t tail_end_page = ledger_->AddressToPageUp(tail_end);
  if (tail_begin_page < tail_end_page) {
    if (!ReservePageRange(tail_begin_page, tail_end_page, /*is_bootstrap=*/true)) {
      return false;
    }
    ledger_->MarkCommitted(tail_begin_page, tail_end_page);
  }

  return true;
}

bool PlasmaAllocator::BeforeAllocateWriteHook(void *chunk_begin,
                                              size_t source_size,
                                              size_t alloc_size,
                                              size_t remainder_bookkeeping,
                                              bool is_top_split) {
  if (!ledger_) {
    return true;
  }
  RAY_CHECK(!ledger_->HasInFlightClaim())
      << "Primary allocation entered while an MADV_REMOVE claim is in flight";

  const auto *p = static_cast<const uint8_t *>(chunk_begin);
  const auto *arena_base = primary_arena_.base;
  const auto *arena_end = primary_arena_.base + primary_arena_.size;
  if (p < arena_base || p >= arena_end) {
    return true;
  }

  const size_t chunk_offset = static_cast<size_t>(p - arena_base);
  const size_t max_remaining = primary_arena_.size - chunk_offset;
  if (alloc_size == 0 || source_size == 0 || alloc_size > source_size ||
      source_size > max_remaining) {
    last_primary_admission_errno_ = EINVAL;
    last_primary_admission_error_ = BackingAdmissionError::kBackingStoreError;
    FuseOffPhysicalTrim("invalid chunk bounds in pre-write admission hook");
    return false;
  }

  // During sparse bootstrap, the initial constructor probe allocates
  // (kFootprintLimit - kDlMallocReserved) and immediately frees it without ever
  // exposing the buffer to any client. Reserve only the allocator metadata pages
  // written by the first split (chunk header + split top remainder header +
  // trailing boundary word) so the data interior stays unproven NEEDS_RECOMMIT
  // instead of pre-committing the entire arena at startup.
  if (sparse_bootstrap_in_progress_) {
    const size_t header_bytes = internal::GetDLMallocTreeChunkBookkeepingSize();
    const uint8_t *head_end = std::min(p + header_bytes, arena_end);
    const size_t head_begin_page = ledger_->AddressToPageDown(p);
    const size_t head_end_page = ledger_->AddressToPageUp(head_end);
    if (!ReservePageRange(head_begin_page, head_end_page, /*is_bootstrap=*/true)) {
      return false;
    }
    ledger_->MarkCommitted(head_begin_page, head_end_page);

    const uint8_t *split_begin = p + alloc_size;
    const size_t split_meta_bytes =
        std::max(remainder_bookkeeping, internal::GetDLMallocChunkHeaderOffset());
    const uint8_t *split_end = std::min(split_begin + split_meta_bytes, arena_end);
    const size_t split_begin_page = ledger_->AddressToPageDown(split_begin);
    const size_t split_end_page = ledger_->AddressToPageUp(split_end);
    if (split_begin_page < split_end_page) {
      if (!ReservePageRange(split_begin_page, split_end_page, /*is_bootstrap=*/true)) {
        return false;
      }
      ledger_->MarkCommitted(split_begin_page, split_end_page);
    }
    return true;
  }

  // Steady-state sparse-capable allocation envelope:
  // Covers:
  // - Allocated chunk header + user payload + mutable PlasmaObjectHeader + alignment
  //   padding: [p, p + alloc_size)
  // - Split remainder leading bookkeeping (head/fd/bk/tree fields) or next chunk's
  //   head/prev_foot boundary word written by set_inuse_and_pinuse /
  //   set_size_and_pinuse_of_free_chunk: [p + alloc_size, p + alloc_size + trailing_meta)
  // Excludes untouched tail bytes of a large split remainder and never expands
  // to distant smallbin/treebin neighbors (whose metadata pages remain COMMITTED).
  size_t envelope_bytes = alloc_size;
  if (remainder_bookkeeping > 0) {
    envelope_bytes += remainder_bookkeeping;
  } else {
    // Exhausted source chunk: set_inuse_and_pinuse writes next_chunk->head at
    // (p + alloc_size) + sizeof(size_t). Include the next chunk header words.
    envelope_bytes += internal::GetDLMallocChunkHeaderOffset();
  }

  const uint8_t *env_end = std::min(p + envelope_bytes, arena_end);
  const size_t begin_page = ledger_->AddressToPageDown(p);
  const size_t end_page = ledger_->AddressToPageUp(env_end);

  // When splitting a non-top source chunk, set_size_and_pinuse_of_free_chunk
  // writes `set_foot(r, rsize)` at `(p + source_size)` (next->prev_foot), and
  // in steady state that boundary page is already COMMITTED (excluded by
  // safe_end = AlignDown(chunk_end, page_size)). We still check it
  // conservatively so even a newly split initially-sparse chunk never touches
  // an unreserved footer page. When both the envelope and footer require
  // admission, reserve the single contiguous span `[begin_page, footer_page + 1)`
  // when adjacent or reserve the extra footer page only after verifying no
  // partial ledger mutation occurs on failure.
  std::optional<size_t> extra_footer_page;
  if (remainder_bookkeeping > 0 && !is_top_split) {
    const uint8_t *source_end = p + source_size;
    if (source_end < arena_end) {
      const size_t footer_page = ledger_->AddressToPageDown(source_end);
      if (footer_page >= end_page &&
          ledger_->AnyNeedsRecommit(footer_page, footer_page + 1)) {
        extra_footer_page = footer_page;
      }
    }
  }

  // Reserve the extra footer page first (if needed) without mutating the ledger
  // until BOTH reservations succeed, preserving transactional failure semantics.
  if (extra_footer_page.has_value()) {
    const size_t fp = *extra_footer_page;
    if (!ReservePageRange(fp, fp + 1, /*is_bootstrap=*/false)) {
      return false;
    }
  }

  if (ledger_->AnyNeedsRecommit(begin_page, end_page)) {
    // Count repeated prepares when the envelope also contains already-committed
    // pages alongside sparse ones (whole-envelope fallocate).
    bool has_committed_page = false;
    for (size_t pg = begin_page; pg < end_page; ++pg) {
      const PageState st = ledger_->GetPageState(pg);
      if (st == PageState::kCommitted || st == PageState::kCandidate) {
        has_committed_page = true;
        break;
      }
    }

    if (!ReservePageRange(begin_page, end_page, /*is_bootstrap=*/false)) {
      // Leave ledger and allocator topology completely unchanged.
      return false;
    }

    if (has_committed_page) {
      ++admission_metrics_.repeated_prepares_total;
      admission_calls_count_.Record(1.0,
                                    {{"Outcome", "REPEATED_PREPARE"}, {"Errno", "0"}});
    }
  }

  // Preparation succeeded: commit both the envelope and any reserved footer page.
  if (extra_footer_page.has_value()) {
    ledger_->MarkCommitted(*extra_footer_page, *extra_footer_page + 1);
  }
  ledger_->MarkCommitted(begin_page, end_page);
  return true;
}

void PlasmaAllocator::AfterFreeHook(void *orig_chunk,
                                    size_t orig_size,
                                    void *final_chunk,
                                    size_t final_size,
                                    size_t leading_prefix) {
  if (!ledger_ || sparse_bootstrap_in_progress_) {
    return;
  }
  RAY_CHECK(!ledger_->HasInFlightClaim())
      << "Primary free entered while an MADV_REMOVE claim is in flight";

  const auto *arena_base = primary_arena_.base;
  const auto *arena_end = primary_arena_.base + primary_arena_.size;
  const auto *orig_p = static_cast<const uint8_t *>(orig_chunk);
  const auto *final_p = static_cast<const uint8_t *>(final_chunk);
  if (final_p < arena_base || final_p >= arena_end || final_size == 0) {
    return;
  }

  // Outer safety bounds for the final coalesced chunk:
  // safe_begin = AlignUp(final_p + k, page_size)
  // safe_end   = AlignDown(final_p + final_size, page_size)
  const uint8_t *final_end = std::min(final_p + final_size, arena_end);
  if (leading_prefix >= static_cast<size_t>(final_end - final_p)) {
    return;
  }
  const size_t safe_begin_page = ledger_->AddressToPageUp(final_p + leading_prefix);
  const size_t safe_end_page = ledger_->AddressToPageDown(final_end);
  if (safe_begin_page >= safe_end_page) {
    return;
  }

  // Newly exposed window: the released chunk [orig_p, orig_p + orig_size)
  // expanded outward by old adjacent bookkeeping boundaries (up to one tree-chunk
  // prefix on the left if coalesced backward, and up to one tree-chunk prefix on
  // the right if coalesced forward), rounded outward to complete pages and
  // intersected with [safe_begin_page, safe_end_page).
  //
  // Existing free neighbors retain their prior ledger states without rescanning
  // their entire interiors.
  const size_t max_old_bookkeeping = internal::GetDLMallocTreeChunkBookkeepingSize();
  const uint8_t *orig_begin = std::max(orig_p, final_p);
  const uint8_t *orig_end = std::min(orig_p + orig_size, final_end);

  const uint8_t *window_begin_ptr = orig_begin;
  if (final_p < orig_begin) {
    // Coalesced backward: the boundary page containing orig_p's old header (and
    // possibly the previous chunk's trailing partial page) is now interior.
    const size_t back_avail = static_cast<size_t>(orig_begin - final_p);
    window_begin_ptr = orig_begin - std::min(back_avail, primary_arena_.page_size);
  }

  const uint8_t *window_end_ptr = orig_end;
  if (orig_end < final_end) {
    // Coalesced forward: the next free chunk's old leading header/links
    // [orig_end, orig_end + max_old_bookkeeping) are no longer metadata and may
    // now complete a whole page.
    const size_t fwd_avail = static_cast<size_t>(final_end - orig_end);
    window_end_ptr =
        orig_end + std::min(fwd_avail, max_old_bookkeeping + primary_arena_.page_size);
  }

  const size_t window_begin_page =
      std::max(safe_begin_page, ledger_->AddressToPageDown(window_begin_ptr));
  const size_t window_end_page =
      std::min(safe_end_page, ledger_->AddressToPageUp(window_end_ptr));
  if (window_begin_page < window_end_page) {
    ledger_->MarkFreeSafeWindow(window_begin_page, window_end_page);
  }
}

bool PlasmaAllocator::ReservePageRange(size_t begin_page,
                                       size_t end_page,
                                       bool is_bootstrap) {
  if (begin_page >= end_page) {
    return true;
  }

  const int64_t offset = static_cast<int64_t>(begin_page * primary_arena_.page_size);
  const int64_t length =
      static_cast<int64_t>((end_page - begin_page) * primary_arena_.page_size);

  constexpr double kNanosPerMsDouble = 1000000.0;

  // Synchronous whole-envelope admission loop: EINTR retries indefinitely with
  // no configured cap on attempts or time.
  for (;;) {
    const int64_t start_ns = backing_system_->NowNanos();
    const SyscallResult res =
        backing_system_->FallocateKeepSize(primary_arena_.fd, offset, length);
    const int64_t end_ns = backing_system_->NowNanos();
    const uint64_t dur_ns =
        end_ns > start_ns ? static_cast<uint64_t>(end_ns - start_ns) : 0ULL;

    ++admission_metrics_.calls_total;
    admission_metrics_.total_duration_ns += dur_ns;
    admission_metrics_.max_duration_ns =
        std::max(admission_metrics_.max_duration_ns, dur_ns);
    admission_duration_ms_hist_.Record(static_cast<double>(dur_ns) / kNanosPerMsDouble);

    if (res.ok()) {
      ++admission_metrics_.ok_calls_total;
      admission_metrics_.bytes_total += static_cast<uint64_t>(length);
      admission_calls_count_.Record(1.0, {{"Outcome", "OK"}, {"Errno", "0"}});
      admission_bytes_sum_.Record(static_cast<double>(length));
      return true;
    }

    if (res.err == EINTR) {
      ++admission_metrics_.eintr_retries_total;
      ++admission_metrics_.errors_by_errno[EINTR];
      admission_calls_count_.Record(1.0, {{"Outcome", "EINTR"}, {"Errno", "EINTR"}});
      continue;
    }

    ++admission_metrics_.failures_total;
    admission_metrics_.last_errno = res.err;
    ++admission_metrics_.errors_by_errno[res.err];
    admission_calls_count_.Record(
        1.0, {{"Outcome", "ERROR"}, {"Errno", PhysicalTrimErrnoLabel(res.err)}});
    last_primary_admission_errno_ = res.err;
    last_primary_admission_error_ = ClassifyAdmissionErrno(res.err);

    if (is_bootstrap) {
      sparse_bootstrap_failed_ = true;
      sparse_bootstrap_error_ =
          absl::StrCat("Sparse bootstrap fallocate(FALLOC_FL_KEEP_SIZE) failed at ",
                       "offset=",
                       offset,
                       ", length=",
                       length,
                       ", errno=",
                       res.err,
                       " (",
                       std::strerror(res.err),
                       ")");
      return false;
    }

    if (IsInvariantOrFdErrno(res.err)) {
      FuseOffPhysicalTrim(absl::StrCat("backing admission hit invariant/fd error errno=",
                                       res.err,
                                       " (",
                                       std::strerror(res.err),
                                       ")"));
    }

    RAY_LOG(WARNING) << "Primary arena backing admission failed: offset=" << offset
                     << ", length=" << length << ", errno=" << res.err << " ("
                     << std::strerror(res.err) << ")";
    return false;
  }
}

void PlasmaAllocator::FailBootstrap(const std::string &message) {
  if (abort_on_bootstrap_failure_) {
    RAY_LOG(FATAL) << "Aborting PlasmaStore startup after sparse bootstrap failure: "
                   << message;
  }
  throw std::runtime_error(message);
}

void PlasmaAllocator::FuseOffPhysicalTrim(const std::string &reason) {
  if (trim_fused_off_) {
    return;
  }
  trim_fused_off_ = true;
  trim_disabled_reason_ = reason;
  RAY_LOG(ERROR) << "Fusing off Plasma physical page trimmer (keeping ledger and "
                    "pre-write admission active): "
                 << reason;
}

BackingAdmissionError PlasmaAllocator::ClassifyAdmissionErrno(int err) {
  if (err == ENOSPC || err == EDQUOT) {
    return BackingAdmissionError::kBackingStoreFull;
  }
  return BackingAdmissionError::kBackingStoreError;
}

bool PlasmaAllocator::IsInvariantOrFdErrno(int err) {
  return err == EINVAL || err == EBADF || err == EFBIG || err == EOPNOTSUPP ||
         err == ENOSYS;
}

std::optional<Allocation> PlasmaAllocator::Allocate(size_t bytes) {
  if (ledger_) {
    RAY_CHECK(!ledger_->HasInFlightClaim())
        << "PlasmaAllocator::Allocate rejected an outstanding MADV_REMOVE claim";
  }
  last_primary_admission_error_ = BackingAdmissionError::kOk;
  last_primary_admission_errno_ = 0;

  RAY_LOG(DEBUG) << "allocating " << bytes;
  void *mem = dlmemalign(kAlignment, bytes);
  RAY_LOG(DEBUG) << "allocated " << bytes << " at " << mem;
  if (!mem) {
    return absl::nullopt;
  }
  allocated_ += bytes;
  return BuildAllocation(mem, bytes, /* is_fallback_allocated */ false);
}

std::optional<Allocation> PlasmaAllocator::FallbackAllocate(size_t bytes) {
  if (ledger_) {
    RAY_CHECK(!ledger_->HasInFlightClaim())
        << "PlasmaAllocator::FallbackAllocate rejected an outstanding MADV_REMOVE claim";
  }
  bool is_fallback_allocated = false;

  // Forces allocation as a separate file.
  RAY_CHECK(dlmallopt(M_MMAP_THRESHOLD, 0));
  RAY_LOG(DEBUG) << "fallback allocating " << bytes;
  void *mem = dlmemalign(kAlignment, bytes);
  RAY_LOG(DEBUG) << "allocated " << bytes << " at " << mem;
  // Reset to the default value.
  RAY_CHECK(dlmallopt(M_MMAP_THRESHOLD, MAX_SIZE_T));

  if (!mem) {
    return absl::nullopt;
  }

  allocated_ += bytes;
  // The allocation was servicable using the initial region, no need to fallback.
  if (internal::IsOutsideInitialAllocation(mem)) {
    is_fallback_allocated = true;
    fallback_allocated_ += bytes;
  }
  return BuildAllocation(mem, bytes, is_fallback_allocated);
}

void PlasmaAllocator::Free(Allocation allocation) {
  if (ledger_) {
    RAY_CHECK(!ledger_->HasInFlightClaim())
        << "PlasmaAllocator::Free rejected an outstanding MADV_REMOVE claim";
  }
  RAY_CHECK(allocation.address_ != nullptr) << "Cannot free the nullptr";
  RAY_LOG(DEBUG) << "deallocating " << allocation.size_ << " at " << allocation.address_;
  dlfree(allocation.address_);
  allocated_ -= allocation.size_;
  if (internal::IsOutsideInitialAllocation(allocation.address_)) {
    fallback_allocated_ -= allocation.size_;
  }
}

int64_t PlasmaAllocator::GetFootprintLimit() const { return kFootprintLimit; }

int64_t PlasmaAllocator::Allocated() const { return allocated_; }

int64_t PlasmaAllocator::FallbackAllocated() const { return fallback_allocated_; }

std::optional<Allocation> PlasmaAllocator::BuildAllocation(void *addr,
                                                           size_t size,
                                                           bool is_fallback_allocated) {
  if (addr == nullptr) {
    return absl::nullopt;
  }
  MEMFD_TYPE fd;
  int64_t mmap_size;
  ptrdiff_t offset;

  if (internal::GetMallocMapinfo(addr, &fd, &mmap_size, &offset)) {
    return Allocation(addr,
                      static_cast<int64_t>(size),
                      std::move(fd),
                      offset,
                      0 /* device_number*/,
                      mmap_size,
                      is_fallback_allocated);
  }
  return absl::nullopt;
}
}  // namespace plasma
