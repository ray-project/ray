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
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>

#include "ray/util/compat.h"

namespace plasma {

/// Supported normal page size for experimental Plasma physical page reclamation.
inline constexpr size_t kPlasmaPhysicalTrimSupportedPageSize = 4096;

/// Validated configuration for Plasma physical page reclamation.
struct PhysicalPageTrimConfig {
  bool enabled = false;
  double start_ratio = 0.50;
  double stop_ratio = 0.60;
  int64_t low_ratio_grace_ms = 30000;
  int64_t check_interval_ms = 1000;
  int64_t quantum_bytes = 128LL * 1024 * 1024;
  int64_t syscall_bytes = 4LL * 1024 * 1024;
  int64_t quantum_time_ms = 10;
  int64_t min_yield_ms = 0;
  int64_t foreground_max_defer_ms = 1000;

  /// Loads configuration values from RayConfig::instance().
  static PhysicalPageTrimConfig FromRayConfig();
};

/// Validates PhysicalPageTrimConfig for a given page size.
/// Returns true if valid; otherwise writes a human-readable explanation to
/// `reason` (if non-null) and returns false.
bool ValidatePhysicalPageTrimConfig(const PhysicalPageTrimConfig &config,
                                    size_t page_size,
                                    std::string *reason = nullptr);

/// Result of a syscall wrapped by PhysicalBackingSystemInterface.
struct SyscallResult {
  int err = 0;
  bool ok() const { return err == 0; }
};

/// Result of sampling physical backing bytes (`st_blocks * 512`) for an fd.
struct BackingBytesResult {
  int64_t bytes = 0;
  int err = 0;
  bool ok() const { return err == 0; }
};

/// Injectable OS syscall and clock abstraction for PlasmaAllocator sparse
/// bootstrap/admission and PhysicalPageTrimmer hole punching.
///
/// The default implementation delegates directly to POSIX/Linux syscalls
/// (`sysconf`, `fstat`, `fstatfs`, `fallocate(FALLOC_FL_KEEP_SIZE)`,
/// `madvise(MADV_REMOVE)`, `std::chrono::steady_clock`). Tests inject fakes to
/// deterministically simulate `EINTR`, `EAGAIN`, `ENOSPC`, `EDQUOT`, `ENOMEM`,
/// `EOPNOTSUPP`, invariant errors, non-4 KiB page sizes, and bounded time.
class PhysicalBackingSystemInterface {
 public:
  virtual ~PhysicalBackingSystemInterface() = default;

  /// Returns whether the platform supports physical page reclamation.
  virtual bool IsPlatformSupported() const = 0;

  /// Returns the host page size in bytes, or 0 on error.
  virtual size_t GetPageSize() const = 0;

  /// Checks whether `fd` is backed by tmpfs (`TMPFS_MAGIC` on Linux).
  /// Returns 0 on success (`*is_tmpfs` populated), or an errno value on error.
  virtual int CheckIsTmpfs(MEMFD_TYPE_NON_UNIQUE fd, bool *is_tmpfs) const = 0;

  /// Returns current monotonic time in nanoseconds.
  virtual int64_t NowNanos() const = 0;

  /// Queries `fstat(fd).st_blocks * 512`.
  virtual BackingBytesResult GetBackingBytes(MEMFD_TYPE_NON_UNIQUE fd) const = 0;

  /// Calls `fallocate(fd, FALLOC_FL_KEEP_SIZE, offset, length)`.
  /// Returns `SyscallResult{0}` on success, or `SyscallResult{errno}` on error.
  virtual SyscallResult FallocateKeepSize(MEMFD_TYPE_NON_UNIQUE fd,
                                          int64_t offset,
                                          int64_t length) const = 0;

  /// Calls `madvise(addr, length, MADV_REMOVE)`.
  /// Returns `SyscallResult{0}` on success, or `SyscallResult{errno}` on error.
  virtual SyscallResult MadviseRemove(void *addr, size_t length) const = 0;

  /// Performs a non-destructive pre-bootstrap capability probe for both
  /// `fallocate(FALLOC_FL_KEEP_SIZE)` and `madvise(MADV_REMOVE)` on a small
  /// disposable tmpfs mapping in `directory`.
  /// Returns true if supported; otherwise writes the reason to `reason`.
  virtual bool ProbeCapabilities(const std::string &directory,
                                 size_t page_size,
                                 std::string *reason) const = 0;
};

/// Returns the default OS-backed PhysicalBackingSystemInterface singleton.
std::shared_ptr<PhysicalBackingSystemInterface> GetDefaultPhysicalBackingSystem();

/// Classification of backing admission failures during primary allocation.
enum class BackingAdmissionError : uint8_t {
  kOk = 0,
  /// Capacity exhaustion (`ENOSPC` / `EDQUOT`), surfaced as ObjectStoreFull.
  kBackingStoreFull = 1,
  /// Any other backing error (including `ENOMEM`), surfaced as UnknownError.
  kBackingStoreError = 2,
};

/// Diagnostic status of pre-bootstrap validation and sparse bootstrap.
enum class PhysicalTrimInitStatus : uint8_t {
  kDisabledByConfig = 0,
  kDisabledByPreflight = 1,
  kEnabled = 2,
};

/// Read-only descriptor of the primary Plasma mmap arena.
struct PrimaryArenaInfo {
  /// Raw mmap base pointer (page-aligned, before kMmapRegionsGap).
  uint8_t *base = nullptr;
  /// Total raw mmap size in bytes (including kMmapRegionsGap).
  size_t size = 0;
  /// Raw OS file descriptor for the unlinked primary arena file.
  MEMFD_TYPE_NON_UNIQUE fd = INVALID_FD;
  /// Unique fd id assigned by dlmalloc.cc.
  int64_t unique_fd_id = INVALID_UNIQUE_FD_ID;
  /// Offset from `base` where dlmalloc's segment begins (kMmapRegionsGap).
  size_t mmap_gap = 0;
  /// Page size validated at bootstrap.
  size_t page_size = kPlasmaPhysicalTrimSupportedPageSize;

  bool Valid() const {
    return base != nullptr && size > 0 && fd != INVALID_FD && page_size > 0;
  }
};

/// Low-cardinality string label for an errno value used in physical trim metrics.
std::string PhysicalTrimErrnoLabel(int err);

/// Cumulative telemetry for backing admission (`fallocate(FALLOC_FL_KEEP_SIZE)`).
struct BackingAdmissionMetrics {
  uint64_t calls_total = 0;
  uint64_t ok_calls_total = 0;
  uint64_t bytes_total = 0;
  uint64_t eintr_retries_total = 0;
  uint64_t repeated_prepares_total = 0;
  uint64_t failures_total = 0;
  uint64_t total_duration_ns = 0;
  uint64_t max_duration_ns = 0;
  int last_errno = 0;
  std::unordered_map<int, uint64_t> errors_by_errno;
};

}  // namespace plasma
