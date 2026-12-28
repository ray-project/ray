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

#include "ray/object_manager/plasma/physical_backing_system.h"

#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstring>
#include <limits>
#include <string>
#include <vector>

#include "absl/strings/str_cat.h"
#include "ray/common/ray_config.h"

#ifndef _WIN32
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#ifdef __linux__
#include <linux/falloc.h>
#include <linux/magic.h>
#include <sys/vfs.h>
#endif

namespace plasma {
namespace {

constexpr int64_t kMaxSafeDurationMs =
    std::numeric_limits<int64_t>::max() / (1000LL * 1000LL);

bool IsValidNonNegativeMs(int64_t ms) { return ms >= 0 && ms <= kMaxSafeDurationMs; }

bool IsValidPositiveMs(int64_t ms) { return ms > 0 && ms <= kMaxSafeDurationMs; }

class DefaultPhysicalBackingSystem final : public PhysicalBackingSystemInterface {
 public:
  bool IsPlatformSupported() const override {
#ifdef __linux__
    return true;
#else
    return false;
#endif
  }

  size_t GetPageSize() const override {
#ifndef _WIN32
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) {
      return 0;
    }
    return static_cast<size_t>(page_size);
#else
    return 0;
#endif
  }

  int CheckIsTmpfs(MEMFD_TYPE_NON_UNIQUE fd, bool *is_tmpfs) const override {
    if (is_tmpfs == nullptr) {
      return EINVAL;
    }
    *is_tmpfs = false;
#ifdef __linux__
    struct statfs fs_stat {};
    if (fstatfs(fd, &fs_stat) != 0) {
      return errno;
    }
    *is_tmpfs = (static_cast<uint64_t>(fs_stat.f_type) ==
                 static_cast<uint64_t>(TMPFS_MAGIC));
    return 0;
#else
    (void)fd;
    return ENOSYS;
#endif
  }

  int64_t NowNanos() const override {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }

  BackingBytesResult GetBackingBytes(MEMFD_TYPE_NON_UNIQUE fd) const override {
#ifndef _WIN32
    struct stat st {};
    if (fstat(fd, &st) != 0) {
      return BackingBytesResult{0, errno};
    }
    if (st.st_blocks < 0) {
      return BackingBytesResult{0, EINVAL};
    }
    constexpr int64_t kStatBlockBytes = 512;
    if (static_cast<uint64_t>(st.st_blocks) >
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / kStatBlockBytes)) {
      return BackingBytesResult{0, EOVERFLOW};
    }
    return BackingBytesResult{static_cast<int64_t>(st.st_blocks) * kStatBlockBytes, 0};
#else
    (void)fd;
    return BackingBytesResult{0, ENOSYS};
#endif
  }

  SyscallResult FallocateKeepSize(MEMFD_TYPE_NON_UNIQUE fd,
                                  int64_t offset,
                                  int64_t length) const override {
#ifdef __linux__
    if (offset < 0 || length <= 0) {
      return SyscallResult{EINVAL};
    }
    if (fallocate(fd, FALLOC_FL_KEEP_SIZE, static_cast<off_t>(offset),
                  static_cast<off_t>(length)) != 0) {
      return SyscallResult{errno};
    }
    return SyscallResult{0};
#else
    (void)fd;
    (void)offset;
    (void)length;
    return SyscallResult{ENOSYS};
#endif
  }

  SyscallResult MadviseRemove(void *addr, size_t length) const override {
#if defined(__linux__) && defined(MADV_REMOVE)
    if (addr == nullptr || length == 0) {
      return SyscallResult{EINVAL};
    }
    if (madvise(addr, length, MADV_REMOVE) != 0) {
      return SyscallResult{errno};
    }
    return SyscallResult{0};
#else
    (void)addr;
    (void)length;
    return SyscallResult{ENOSYS};
#endif
  }

  bool ProbeCapabilities(const std::string &directory,
                         size_t page_size,
                         std::string *reason) const override {
#if defined(__linux__) && defined(MADV_REMOVE)
    if (page_size != kPlasmaPhysicalTrimSupportedPageSize) {
      if (reason != nullptr) {
        *reason = absl::StrCat("Unsupported page size for capability probe: ", page_size);
      }
      return false;
    }

    std::string file_template = absl::StrCat(directory, "/plasma_trim_probe_XXXXXX");
    std::vector<char> path_buf(file_template.begin(), file_template.end());
    path_buf.push_back('\0');
    int fd = mkostemp(path_buf.data(), O_CLOEXEC);
    if (fd < 0) {
      if (reason != nullptr) {
        *reason = absl::StrCat("Capability probe mkostemp failed in ",
                               directory,
                               ": ",
                               std::strerror(errno));
      }
      return false;
    }
    // Always unlink immediately so probe files never leak on disk/tmpfs.
    (void)unlink(path_buf.data());

    auto cleanup = [&](void *mapped) {
      if (mapped != nullptr && mapped != MAP_FAILED) {
        (void)munmap(mapped, page_size);
      }
      (void)close(fd);
    };

    bool is_tmpfs = false;
    int fs_err = CheckIsTmpfs(fd, &is_tmpfs);
    if (fs_err != 0 || !is_tmpfs) {
      if (reason != nullptr) {
        *reason = fs_err != 0
                      ? absl::StrCat("Capability probe fstatfs failed: ",
                                     std::strerror(fs_err))
                      : absl::StrCat("Directory ", directory, " is not backed by tmpfs");
      }
      cleanup(nullptr);
      return false;
    }

    if (ftruncate(fd, static_cast<off_t>(page_size)) != 0) {
      if (reason != nullptr) {
        *reason =
            absl::StrCat("Capability probe ftruncate failed: ", std::strerror(errno));
      }
      cleanup(nullptr);
      return false;
    }

    void *mapped = mmap(nullptr, page_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mapped == MAP_FAILED) {
      if (reason != nullptr) {
        *reason = absl::StrCat("Capability probe mmap failed: ", std::strerror(errno));
      }
      cleanup(nullptr);
      return false;
    }

    // Probe fallocate(FALLOC_FL_KEEP_SIZE) first, retrying EINTR.
    SyscallResult alloc_res;
    do {
      alloc_res = FallocateKeepSize(fd, 0, static_cast<int64_t>(page_size));
    } while (alloc_res.err == EINTR);
    if (!alloc_res.ok()) {
      if (reason != nullptr) {
        *reason = absl::StrCat("fallocate(FALLOC_FL_KEEP_SIZE) probe failed: ",
                               std::strerror(alloc_res.err));
      }
      cleanup(mapped);
      return false;
    }

    // Verify FALLOC_FL_KEEP_SIZE did not alter the file size.
    struct stat st {};
    if (fstat(fd, &st) != 0 || static_cast<size_t>(st.st_size) != page_size) {
      if (reason != nullptr) {
        *reason = "fallocate(FALLOC_FL_KEEP_SIZE) probe observed unexpected file size";
      }
      cleanup(mapped);
      return false;
    }

    // Touch the page, then probe MADV_REMOVE, retrying EINTR.
    static_cast<volatile uint8_t *>(mapped)[0] = 0x5A;
    SyscallResult remove_res;
    do {
      remove_res = MadviseRemove(mapped, page_size);
    } while (remove_res.err == EINTR);
    if (!remove_res.ok()) {
      if (reason != nullptr) {
        *reason = absl::StrCat("madvise(MADV_REMOVE) probe failed: ",
                               std::strerror(remove_res.err));
      }
      cleanup(mapped);
      return false;
    }

    // Verify file length remained intact after MADV_REMOVE.
    if (fstat(fd, &st) != 0 || static_cast<size_t>(st.st_size) != page_size) {
      if (reason != nullptr) {
        *reason = "madvise(MADV_REMOVE) probe altered file size unexpectedly";
      }
      cleanup(mapped);
      return false;
    }

    cleanup(mapped);
    return true;
#else
    (void)directory;
    (void)page_size;
    if (reason != nullptr) {
      *reason = "Plasma physical page reclamation is only supported on Linux";
    }
    return false;
#endif
  }
};

}  // namespace

PhysicalPageTrimConfig PhysicalPageTrimConfig::FromRayConfig() {
  auto &cfg = RayConfig::instance();
  PhysicalPageTrimConfig out;
  out.enabled = cfg.plasma_physical_trim_enabled();
  out.start_ratio = cfg.plasma_physical_trim_start_ratio();
  out.stop_ratio = cfg.plasma_physical_trim_stop_ratio();
  out.low_ratio_grace_ms = cfg.plasma_physical_trim_low_ratio_grace_ms();
  out.check_interval_ms = cfg.plasma_physical_trim_check_interval_ms();
  out.quantum_bytes = cfg.plasma_physical_trim_quantum_bytes();
  out.syscall_bytes = cfg.plasma_physical_trim_syscall_bytes();
  out.quantum_time_ms = cfg.plasma_physical_trim_quantum_time_ms();
  out.min_yield_ms = cfg.plasma_physical_trim_min_yield_ms();
  out.foreground_max_defer_ms = cfg.plasma_physical_trim_foreground_max_defer_ms();
  return out;
}

std::string PhysicalTrimErrnoLabel(int err) {
  switch (err) {
  case 0:
    return "0";
  case EAGAIN:
    return "EAGAIN";
  case EINTR:
    return "EINTR";
  case ENOSPC:
    return "ENOSPC";
  case EDQUOT:
    return "EDQUOT";
  case ENOMEM:
    return "ENOMEM";
  case EINVAL:
    return "EINVAL";
  case EBADF:
    return "EBADF";
  case EFBIG:
    return "EFBIG";
  case EOPNOTSUPP:
    return "EOPNOTSUPP";
  case ENOSYS:
    return "ENOSYS";
  default:
    return "OTHER";
  }
}

bool ValidatePhysicalPageTrimConfig(const PhysicalPageTrimConfig &config,
                                    size_t page_size,
                                    std::string *reason) {
  auto fail = [&](const std::string &msg) {
    if (reason != nullptr) {
      *reason = msg;
    }
    return false;
  };

  if (page_size != kPlasmaPhysicalTrimSupportedPageSize) {
    return fail(absl::StrCat("Unsupported system page size: ",
                             page_size,
                             " (expected ",
                             kPlasmaPhysicalTrimSupportedPageSize,
                             ")"));
  }

  if (!std::isfinite(config.start_ratio) || !std::isfinite(config.stop_ratio)) {
    return fail("plasma_physical_trim start/stop ratios must be finite");
  }
  if (!(config.start_ratio > 0.0 && config.start_ratio < config.stop_ratio &&
        config.stop_ratio <= 1.0)) {
    return fail(absl::StrCat("Invalid trim ratio thresholds: require 0 < start_ratio (",
                             config.start_ratio,
                             ") < stop_ratio (",
                             config.stop_ratio,
                             ") <= 1.0"));
  }

  const int64_t page_bytes = static_cast<int64_t>(page_size);
  if (config.syscall_bytes < page_bytes) {
    return fail(absl::StrCat("plasma_physical_trim_syscall_bytes (",
                             config.syscall_bytes,
                             ") must be >= page_size (",
                             page_bytes,
                             ")"));
  }
  if (config.quantum_bytes < config.syscall_bytes) {
    return fail(absl::StrCat("plasma_physical_trim_quantum_bytes (",
                             config.quantum_bytes,
                             ") must be >= plasma_physical_trim_syscall_bytes (",
                             config.syscall_bytes,
                             ")"));
  }
  if (config.syscall_bytes % page_bytes != 0) {
    return fail(absl::StrCat("plasma_physical_trim_syscall_bytes (",
                             config.syscall_bytes,
                             ") must be a multiple of page_size (",
                             page_bytes,
                             ")"));
  }
  if (config.quantum_bytes % page_bytes != 0) {
    return fail(absl::StrCat("plasma_physical_trim_quantum_bytes (",
                             config.quantum_bytes,
                             ") must be a multiple of page_size (",
                             page_bytes,
                             ")"));
  }

  if (!IsValidNonNegativeMs(config.low_ratio_grace_ms)) {
    return fail(absl::StrCat("Invalid plasma_physical_trim_low_ratio_grace_ms: ",
                             config.low_ratio_grace_ms));
  }
  if (!IsValidPositiveMs(config.check_interval_ms)) {
    return fail(absl::StrCat("Invalid plasma_physical_trim_check_interval_ms: ",
                             config.check_interval_ms));
  }
  if (!IsValidPositiveMs(config.quantum_time_ms)) {
    return fail(absl::StrCat("Invalid plasma_physical_trim_quantum_time_ms: ",
                             config.quantum_time_ms));
  }
  if (!IsValidNonNegativeMs(config.min_yield_ms)) {
    return fail(absl::StrCat("Invalid plasma_physical_trim_min_yield_ms: ",
                             config.min_yield_ms));
  }
  if (!IsValidNonNegativeMs(config.foreground_max_defer_ms)) {
    return fail(absl::StrCat("Invalid plasma_physical_trim_foreground_max_defer_ms: ",
                             config.foreground_max_defer_ms));
  }

  return true;
}

std::shared_ptr<PhysicalBackingSystemInterface> GetDefaultPhysicalBackingSystem() {
  static const auto kDefault = std::make_shared<DefaultPhysicalBackingSystem>();
  return kDefault;
}

}  // namespace plasma
