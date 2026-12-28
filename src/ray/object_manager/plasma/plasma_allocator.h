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

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "absl/types/optional.h"
#include "ray/object_manager/metrics.h"
#include "ray/object_manager/plasma/allocator.h"
#include "ray/object_manager/plasma/common.h"
#include "ray/object_manager/plasma/page_state_ledger.h"
#include "ray/object_manager/plasma/physical_backing_system.h"

namespace plasma {

// PlasmaAllocator that allocates memory from mmaped file to
// enable memory sharing between processes. It's not thread
// safe and can only be created once per process.
//
// PlasmaAllocator is optimized for linux. On linux,
// the Allocate call allocates memory from a pre-mmap file
// from /dev/shm. On other system, it allocates memory from
// a pre-mmap file on disk.
//
// The FallbackAllocate always allocates memory from a disk
// based mmapped file.
class PlasmaAllocator : public IAllocator {
 public:
  PlasmaAllocator(const std::string &plasma_directory,
                  const std::string &fallback_directory,
                  bool hugepage_enabled,
                  int64_t footprint_limit);

  /// Constructor allowing explicit trim configuration and injectable OS backing
  /// system for deterministic unit and fault-injection tests.
  ///
  /// When `abort_on_bootstrap_failure` is false (test-only), a sparse bootstrap
  /// failure after establishing sparse state records `bootstrap_failed()` and
  /// throws `std::runtime_error` instead of invoking `RAY_LOG(FATAL)` so tests
  /// can assert fail-closed startup rejection in-process.
  PlasmaAllocator(const std::string &plasma_directory,
                  const std::string &fallback_directory,
                  bool hugepage_enabled,
                  int64_t footprint_limit,
                  PhysicalPageTrimConfig trim_config,
                  std::shared_ptr<PhysicalBackingSystemInterface> backing_system,
                  bool abort_on_bootstrap_failure = true);

  ~PlasmaAllocator() override;

  /// On linux, it allocates memory from a pre-mmapped file from /dev/shm.
  /// On other system, it allocates memory from a pre-mmap file on disk.
  /// NOTE: due to fragmentation, there is a possibility that the
  /// allocator has the capacity but fails to fulfill the allocation
  /// request.
  ///
  /// \param bytes Number of bytes.
  /// \return allocated memory. returns empty if not enough space.
  std::optional<Allocation> Allocate(size_t bytes) override;

  /// Fallback allocate memory from disk mmaped file. This is useful
  /// when we running out of memory but still want to allocate memory
  /// with sub-optimal performance.
  ///
  /// On linux with fallocate support, it returns null if running out of
  /// space; On linux without fallocate it raises SIGBUS interrupt.
  /// TODO(scv119): On other system the behavior of running out of space is
  /// undefined.
  ///
  /// \param bytes Number of bytes.
  /// \return allocated memory. returns empty if not enough space.
  std::optional<Allocation> FallbackAllocate(size_t bytes) override;

  /// Frees the memory space pointed to by mem, which must have been returned by
  /// a previous call to Allocate/FallbackAllocate or it yields undefined behavior.
  ///
  /// \param allocation allocation to free.
  void Free(Allocation allocation) override;

  /// Get the memory footprint limit for this allocator.
  int64_t GetFootprintLimit() const override;

  /// Get the number of bytes allocated so far.
  int64_t Allocated() const override;

  /// Get the number of bytes fallback allocated so far.
  int64_t FallbackAllocated() const override;

  BackingAdmissionError LastPrimaryAllocationError() const override {
    return last_primary_admission_error_;
  }

  int LastPrimaryAllocationErrno() const override {
    return last_primary_admission_errno_;
  }

  bool IsPhysicalTrimEnabled() const override {
    return trim_init_status_ == PhysicalTrimInitStatus::kEnabled && !trim_fused_off_;
  }

  PhysicalTrimInitStatus physical_trim_init_status() const { return trim_init_status_; }
  const std::string &physical_trim_disabled_reason() const {
    return trim_disabled_reason_;
  }

  PrimaryArenaInfo GetPrimaryArenaInfo() const override { return primary_arena_; }

  PageStateLedger *GetPageStateLedger() override { return ledger_.get(); }
  const PageStateLedger *GetPageStateLedger() const override { return ledger_.get(); }

  BackingAdmissionMetrics GetBackingAdmissionMetrics() const override {
    return admission_metrics_;
  }

  PhysicalPageTrimConfig GetPhysicalTrimConfig() const override { return trim_config_; }

  std::shared_ptr<PhysicalBackingSystemInterface> GetBackingSystem() const override {
    return backing_system_;
  }

  void FuseOffPhysicalTrim(const std::string &reason) override;

  bool IsPhysicalTrimFusedOff() const override { return trim_fused_off_; }

  /// Test/observability helper: returns whether sparse admission tracking is active.
  bool IsSparseTrackingActive() const { return ledger_ != nullptr; }

  /// Test helper: resets per-allocation admission error state.
  void ClearLastPrimaryAllocationErrorForTesting() {
    last_primary_admission_error_ = BackingAdmissionError::kOk;
    last_primary_admission_errno_ = 0;
  }

 private:
  std::optional<Allocation> BuildAllocation(void *addr,
                                            size_t size,
                                            bool is_fallback_allocated);

  bool RunPreBootstrapGates(const std::string &plasma_directory,
                            bool hugepage_enabled,
                            std::string *disable_reason);

  bool OnInitTopHook(void *top_chunk,
                     size_t top_size,
                     size_t top_foot_size,
                     size_t leading_prefix);

  bool BeforeAllocateWriteHook(void *chunk_begin,
                               size_t source_size,
                               size_t alloc_size,
                               size_t remainder_bookkeeping,
                               bool is_top_split);

  void AfterFreeHook(void *orig_chunk,
                     size_t orig_size,
                     void *final_chunk,
                     size_t final_size,
                     size_t leading_prefix);

  bool ReservePageRange(size_t begin_page, size_t end_page, bool is_bootstrap);

  void FailBootstrap(const std::string &message);

  static BackingAdmissionError ClassifyAdmissionErrno(int err);
  static bool IsInvariantOrFdErrno(int err);

 private:
  const int64_t kFootprintLimit;
  const size_t kAlignment;
  int64_t allocated_;
  // TODO(scv119): once we refactor object_manager this no longer
  // need to be atomic.
  std::atomic<int64_t> fallback_allocated_;

  PhysicalPageTrimConfig trim_config_;
  std::shared_ptr<PhysicalBackingSystemInterface> backing_system_;
  const bool abort_on_bootstrap_failure_;

  PhysicalTrimInitStatus trim_init_status_ = PhysicalTrimInitStatus::kDisabledByConfig;
  std::string trim_disabled_reason_;
  bool sparse_bootstrap_in_progress_ = false;
  bool sparse_bootstrap_started_ = false;
  bool sparse_bootstrap_failed_ = false;
  std::string sparse_bootstrap_error_;
  bool trim_fused_off_ = false;

  PrimaryArenaInfo primary_arena_;
  std::unique_ptr<PageStateLedger> ledger_;

  BackingAdmissionError last_primary_admission_error_ = BackingAdmissionError::kOk;
  int last_primary_admission_errno_ = 0;
  BackingAdmissionMetrics admission_metrics_;

  // Direct per-syscall admission metrics (exact outcome/errno and per-call duration).
  mutable ray::stats::Count admission_calls_count_{
      ray::GetPlasmaPhysicalTrimAdmissionCallsCountMetric()};
  mutable ray::stats::Sum admission_bytes_sum_{
      ray::GetPlasmaPhysicalTrimAdmissionBytesSumMetric()};
  mutable ray::stats::Histogram admission_duration_ms_hist_{
      ray::GetPlasmaPhysicalTrimAdmissionDurationMsHistogramMetric()};
};

}  // namespace plasma
