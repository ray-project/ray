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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <assert.h>

#include "ray/object_manager/plasma/malloc.h"

#ifdef __linux__
#ifndef _GNU_SOURCE
#define _GNU_SOURCE /* Turns on fallocate() definition */
#endif              /* _GNU_SOURCE */
#include <fcntl.h>
#endif /* __linux__ */

#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef _WIN32
#include <sys/mman.h>
#include <unistd.h>
#endif
#include <cerrno>
#include <cstring>
#include <string>
#include <utility>
#include <vector>

#include "ray/common/ray_config.h"
#include "ray/object_manager/plasma/plasma.h"

namespace plasma {

void *fake_mmap(size_t);
int fake_munmap(void *, int64_t);

namespace internal {
bool InvokeOnInitTopHook(void *top_chunk,
                         size_t top_size,
                         size_t top_foot_size,
                         size_t leading_prefix);
bool InvokeBeforeAllocateWriteHook(void *chunk_begin,
                                   size_t source_size,
                                   size_t alloc_size,
                                   size_t remainder_bookkeeping,
                                   bool is_top_split);
bool InvokeHasAdmissionFailureHook();
void InvokeAfterFreeHook(void *orig_chunk,
                         size_t orig_size,
                         void *final_chunk,
                         size_t final_size,
                         size_t leading_prefix);
}  // namespace internal

#define MMAP(s) fake_mmap(s)
#define MUNMAP(a, s) fake_munmap(a, s)
#define DIRECT_MMAP(s) fake_mmap(s)
#define DIRECT_MUNMAP(a, s) fake_munmap(a, s)
#define USE_DL_PREFIX
#define HAVE_MORECORE 0
#define DEFAULT_MMAP_THRESHOLD MAX_SIZE_T
#define DEFAULT_GRANULARITY ((size_t)128U * 1024U)
// Copied from plasma_allocator.cc variable kAllocationAlignment,
// make sure to keep in sync. This for reduce memory fragmentation.
// See https://github.com/ray-project/ray/issues/21310 for details.
#define MALLOC_ALIGNMENT 64

#define PLASMA_DLMALLOC_ON_INIT_TOP(top_p, top_sz, top_foot_sz, lead_k) \
  ::plasma::internal::InvokeOnInitTopHook((top_p), (top_sz), (top_foot_sz), (lead_k))
#define PLASMA_DLMALLOC_BEFORE_ALLOCATE_WRITE(p, src_sz, nb, rem_bk, is_top) \
  ::plasma::internal::InvokeBeforeAllocateWriteHook(                         \
      (p), (src_sz), (nb), (rem_bk), (is_top) != 0)
#define PLASMA_DLMALLOC_HAS_ADMISSION_FAILURE() \
  ::plasma::internal::InvokeHasAdmissionFailureHook()
#define PLASMA_DLMALLOC_AFTER_FREE(orig_p, orig_sz, final_p, final_sz, lead_k) \
  ::plasma::internal::InvokeAfterFreeHook(                                     \
      (orig_p), (orig_sz), (final_p), (final_sz), (lead_k))

#include "ray/thirdparty/dlmalloc.c"  // NOLINT

#undef PLASMA_DLMALLOC_ON_INIT_TOP
#undef PLASMA_DLMALLOC_BEFORE_ALLOCATE_WRITE
#undef PLASMA_DLMALLOC_HAS_ADMISSION_FAILURE
#undef PLASMA_DLMALLOC_AFTER_FREE
#undef MMAP
#undef MUNMAP
#undef DIRECT_MMAP
#undef DIRECT_MUNMAP
#undef USE_DL_PREFIX
#undef HAVE_MORECORE
#undef DEFAULT_GRANULARITY

// dlmalloc.c defined DEBUG which will conflict with RAY_LOG(DEBUG).
#ifdef DEBUG
#undef DEBUG
#endif

#ifndef MAP_POPULATE
#define MAP_POPULATE 0
#endif

constexpr int GRANULARITY_MULTIPLIER = 2;

namespace {
// Ray allocates all plasma memory up-front at once to avoid runtime allocations.
// Combined with MAP_POPULATE, this can guarantee we never run into SIGBUS errors.
bool allocated_once = false;

// Give each mmap record a unique id, so we can disambiguate fd reuse.
int64_t next_mmap_unique_id = INVALID_UNIQUE_FD_ID + 1;

// Populated on the first allocation so we can track which allocations fall within
// the initial region vs outside.
char *initial_region_ptr = nullptr;
size_t initial_region_size = 0;
MEMFD_TYPE initial_region_fd = {INVALID_FD, INVALID_UNIQUE_FD_ID};

internal::DLMallocPhysicalTrimHooks physical_trim_hooks;

void *pointer_advance(void *p, ptrdiff_t n) { return (unsigned char *)p + n; }

void *pointer_retreat(void *p, ptrdiff_t n) { return (unsigned char *)p - n; }

struct DLMallocConfig {
  /// Boolean flag indicating whether to start the object store with hugepages
  /// support enabled. Huge pages are substantially larger than normal memory
  /// pages (e.g. 2MB or 1GB instead of 4KB) and using them can reduce
  /// bookkeeping overhead from the OS.
  bool hugepages_enabled = false;
  /// A (platform-dependent) directory where to create the memory-backed file.
  std::string directory = "";
  /// A (platform-dependent) directory where to create fallback files. This
  /// should NOT be in /dev/shm.
  std::string fallback_directory = "";
  /// Boolean flag indicating whether fallback allocation is enabled.
  bool fallback_enabled = false;
};

DLMallocConfig dlmalloc_config;
}  // namespace

#ifdef _WIN32
void create_and_mmap_buffer(int64_t size, void **pointer, HANDLE *handle) {
  *handle = CreateFileMapping(
      INVALID_HANDLE_VALUE,
      NULL,
      PAGE_READWRITE,
      (DWORD)(static_cast<uint64_t>(size) >> (CHAR_BIT * sizeof(DWORD))),
      (DWORD)(static_cast<uint64_t>(size)),
      NULL);
  RAY_CHECK(*handle != nullptr)
      << "CreateFileMapping() failed. GetLastError() = " << GetLastError();
  *pointer = MapViewOfFile(*handle, FILE_MAP_ALL_ACCESS, 0, 0, static_cast<size_t>(size));
  if (*pointer == nullptr) {
    RAY_LOG(ERROR) << "MapViewOfFile() failed. GetLastError() = " << GetLastError();
  }
  if (!allocated_once) {
    initial_region_ptr = static_cast<char *>(*pointer);
    initial_region_size = size;
  }
}
#else
void create_and_mmap_buffer(int64_t size, void **pointer, int *fd) {
  // Create a buffer. This is creating a temporary file and then
  // immediately unlinking it so we do not leave traces in the system.
  std::string file_template = dlmalloc_config.directory;

  // In never-OOM mode, fallback to allocating from the filesystem. Note that these
  // allocations will be run with dlmallopt(M_MMAP_THRESHOLD, 0) set by
  // plasma_allocator.cc.
  if (allocated_once && dlmalloc_config.fallback_enabled) {
    file_template = dlmalloc_config.fallback_directory;
  }

  file_template += "/plasmaXXXXXX";
  RAY_LOG(INFO) << "create_and_mmap_buffer(" << size << ", " << file_template << ")";
  std::vector<char> file_name(file_template.begin(), file_template.end());
  file_name.push_back('\0');
  // O_CLOEXEC will ensure the fd for plasma store memory backed by shm or fallback
  // is closed when the process is forked. The core and IO worker processes are
  // are forked from raylet which can cause memory leaks.
  *fd = mkostemp(&file_name[0], O_CLOEXEC);
  if (*fd < 0) {
    RAY_LOG(FATAL) << "create_buffer failed to open file " << &file_name[0] << ", error"
                   << std::strerror(errno);
  }
  // Immediately unlink the file so we do not leave traces in the system.
  if (unlink(&file_name[0]) != 0) {
    RAY_LOG(FATAL) << "failed to unlink file " << &file_name[0] << ", error"
                   << std::strerror(errno);
  }
  if (!dlmalloc_config.hugepages_enabled) {
    // Increase the size of the file to the desired size. This seems not to be
    // needed for files that are backed by the huge page fs, see also
    // http://www.mail-archive.com/kvm-devel@lists.sourceforge.net/msg14737.html
    if (ftruncate(*fd, (off_t)size) != 0) {
      RAY_LOG(FATAL) << "failed to ftruncate file " << &file_name[0] << ", error"
                     << std::strerror(errno);
    }
  }

  // MAP_POPULATE can be used to pre-populate the page tables for this memory region
  // which avoids work when accessing the pages later. However it causes long pauses
  // when mmapping the files. Only supported on Linux.
  auto flags = MAP_SHARED;
  if (RayConfig::instance().preallocate_plasma_memory()) {
    if (!MAP_POPULATE) {
      RAY_LOG(FATAL) << "MAP_POPULATE is not supported on this platform.";
    }
    RAY_LOG(INFO) << "Preallocating all plasma memory using MAP_POPULATE.";
    flags |= MAP_POPULATE;
  }

#ifdef __linux__
  // For fallback allocation, use fallocate to ensure follow up access to this
  // mmaped file doesn't cause SIGBUS. Only supported on Linux.
  if (allocated_once && dlmalloc_config.fallback_enabled) {
    RAY_LOG(DEBUG) << "Preallocating fallback allocation using fallocate";
    int ret = fallocate(*fd, /*mode*/ 0, /*offset*/ 0, size);
    if (ret != 0) {
      if (errno == EOPNOTSUPP || errno == ENOSYS) {
        // in case that fallocate is not supported by current filesystem or kernel,
        // we continue to mmap
        RAY_LOG(DEBUG) << "fallocate is not supported: " << std::strerror(errno);
      } else {
        // otherwise we short circuit the allocation with OOM error.
        RAY_LOG(ERROR) << "Out of disk space with fallocate error: "
                       << std::strerror(errno);
        *pointer = MFAIL;
        return;
      }
    }
  }
#endif /* __linux__ */

  *pointer = mmap(NULL, size, PROT_READ | PROT_WRITE, flags, *fd, 0);
  if (*pointer == MAP_FAILED) {
    RAY_LOG(ERROR) << "mmap failed with error: " << std::strerror(errno);
    if (errno == ENOMEM && dlmalloc_config.hugepages_enabled) {
      RAY_LOG(ERROR)
          << "  (this probably means you have to increase /proc/sys/vm/nr_hugepages)";
    }
  } else if (!allocated_once) {
    initial_region_ptr = static_cast<char *>(*pointer);
    initial_region_size = size;
  }

#ifdef __linux__
  if (RayConfig::instance().raylet_core_dump_exclude_plasma_store()) {
    int rval = madvise(initial_region_ptr, initial_region_size, MADV_DONTDUMP);
    if (rval) {
      RAY_LOG(WARNING) << "madvise(MADV_DONTDUMP) call failed: " << rval << ", "
                       << strerror(errno);
    } else {
      RAY_LOG(DEBUG) << "madvise(MADV_DONTDUMP) call succeeded.";
    }
  } else {
    RAY_LOG(DEBUG) << "worker_core_dump_exclude_plasma_store disabled, raylet coredumps "
                      "will contain the object store mappings.";
  }
#endif /* __linux__ */
}

#endif

void *fake_mmap(size_t size) {
  // In unlimited allocation mode, fail allocations done by PlasmaAllocator::Allocate()
  // after the initial allocation. Allow allocations done by
  // PlasmaAllocator::FallbackAllocate(), which sets mmap_threshold to zero prior to
  // calling dlmemalign().
  if (dlmalloc_config.fallback_enabled && allocated_once && mparams.mmap_threshold > 0) {
    RAY_LOG(DEBUG) << "fake_mmap called once already, refusing to overcommit: " << size;
    return MFAIL;
  }

  // Add kMmapRegionsGap so that the returned pointer is deliberately not
  // page-aligned. This ensures that the segments of memory returned by
  // fake_mmap are never contiguous.
  size += kMmapRegionsGap;

  void *pointer;
  MEMFD_TYPE_NON_UNIQUE fd;
  create_and_mmap_buffer(size, &pointer, &fd);
  if (pointer == MFAIL) {
    return MFAIL;
  }
  const bool is_initial_region = !allocated_once;
  allocated_once = true;

  // Increase dlmalloc's allocation granularity directly.
  mparams.granularity *= GRANULARITY_MULTIPLIER;

  MmapRecord &record = mmap_records[pointer];
  record.fd = {fd, next_mmap_unique_id++};
  record.size = size;
  if (is_initial_region) {
    initial_region_fd = record.fd;
  }

  // We lie to dlmalloc about where mapped memory actually lives.
  pointer = pointer_advance(pointer, kMmapRegionsGap);
  RAY_LOG(DEBUG) << pointer << " = fake_mmap(" << size << ")";
  return pointer;
}

int fake_munmap(void *addr, int64_t size) {
  addr = pointer_retreat(addr, kMmapRegionsGap);
  size += kMmapRegionsGap;

  auto entry = mmap_records.find(addr);

  if (entry == mmap_records.end() || entry->second.size != size) {
    // Reject requests to munmap that don't directly match previous
    // calls to mmap, to prevent dlmalloc from trimming.
    return -1;
  }
  RAY_LOG(INFO) << "fake_munmap(" << addr << ", " << size << ")";

  int r;
#ifdef _WIN32
  r = UnmapViewOfFile(addr) ? 0 : -1;
  if (r == 0) {
    CloseHandle(entry->second.fd.first);
  }
#else
  r = munmap(addr, size);
  if (r == 0) {
    close(entry->second.fd.first);
  }
#endif

  mmap_records.erase(entry);
  return r;
}

namespace internal {
bool InvokeOnInitTopHook(void *top_chunk,
                         size_t top_size,
                         size_t top_foot_size,
                         size_t leading_prefix) {
  if (!physical_trim_hooks.on_init_top || !IsInPrimaryArena(top_chunk)) {
    return true;
  }
  return physical_trim_hooks.on_init_top(
      top_chunk, top_size, top_foot_size, leading_prefix);
}

bool InvokeBeforeAllocateWriteHook(void *chunk_begin,
                                   size_t source_size,
                                   size_t alloc_size,
                                   size_t remainder_bookkeeping,
                                   bool is_top_split) {
  if (!physical_trim_hooks.before_allocate_write || !IsInPrimaryArena(chunk_begin)) {
    return true;
  }
  return physical_trim_hooks.before_allocate_write(
      chunk_begin, source_size, alloc_size, remainder_bookkeeping, is_top_split);
}

bool InvokeHasAdmissionFailureHook() {
  if (!physical_trim_hooks.has_admission_failure) {
    return false;
  }
  return physical_trim_hooks.has_admission_failure();
}

void InvokeAfterFreeHook(void *orig_chunk,
                         size_t orig_size,
                         void *final_chunk,
                         size_t final_size,
                         size_t leading_prefix) {
  if (!physical_trim_hooks.after_free || !IsInPrimaryArena(final_chunk)) {
    return;
  }
  physical_trim_hooks.after_free(
      orig_chunk, orig_size, final_chunk, final_size, leading_prefix);
}

void SetDLMallocPhysicalTrimHooks(DLMallocPhysicalTrimHooks hooks) {
  physical_trim_hooks = std::move(hooks);
}

void ClearDLMallocPhysicalTrimHooks() {
  physical_trim_hooks = DLMallocPhysicalTrimHooks{};
}

PrimaryArenaInfo GetPrimaryArenaInfo() {
  PrimaryArenaInfo info;
  info.base = reinterpret_cast<uint8_t *>(initial_region_ptr);
  info.size = initial_region_size;
  info.fd = initial_region_fd.first;
  info.unique_fd_id = initial_region_fd.second;
  info.mmap_gap = static_cast<size_t>(kMmapRegionsGap);
  return info;
}

bool IsInPrimaryArena(const void *ptr) {
  if (initial_region_ptr == nullptr || ptr == nullptr) {
    return false;
  }
  const auto p = reinterpret_cast<uintptr_t>(ptr);
  const auto base = reinterpret_cast<uintptr_t>(initial_region_ptr);
  return p >= base && p < base + initial_region_size;
}

void InspectPrimaryArenaChunks(
    const std::function<void(const PrimaryArenaChunkInfo &)> &visitor) {
  if (!visitor || initial_region_ptr == nullptr || !is_initialized(gm)) {
    return;
  }
  msegmentptr seg = &gm->seg;
  while (seg != nullptr && !IsInPrimaryArena(seg->base)) {
    seg = seg->next;
  }
  if (seg == nullptr) {
    return;
  }

  mchunkptr q = align_as_chunk(seg->base);
  while (segment_holds(seg, q) && q->head != FENCEPOST_HEAD) {
    const size_t sz = chunksize(q);
    if (sz == 0) {
      break;
    }
    PrimaryArenaChunkInfo info;
    info.chunk_begin = reinterpret_cast<uint8_t *>(q);
    info.chunk_size = sz;
    info.is_top = (q == gm->top);
    info.is_dv = (q == gm->dv);
    info.is_inuse = !info.is_top && !info.is_dv && is_inuse(q);
    if (!info.is_inuse) {
      if (info.is_top) {
        info.leading_prefix = sizeof(struct malloc_tree_chunk);
      } else if (info.is_dv) {
        info.leading_prefix = is_small(sz) ? sizeof(struct malloc_chunk)
                                           : sizeof(struct malloc_tree_chunk);
      } else {
        info.leading_prefix = is_small(sz) ? sizeof(struct malloc_chunk)
                                           : sizeof(struct malloc_tree_chunk);
      }
    }
    visitor(info);
    if (q == gm->top) {
      break;
    }
    q = chunk_plus_offset(q, sz);
  }
}

void ResetDLMallocForTesting() {
  ClearDLMallocPhysicalTrimHooks();
  for (const auto &[addr, record] : mmap_records) {
#ifdef _WIN32
    UnmapViewOfFile(addr);
    CloseHandle(record.fd.first);
#else
    munmap(addr, static_cast<size_t>(record.size));
    close(record.fd.first);
#endif
  }
  mmap_records.clear();
  allocated_once = false;
  initial_region_ptr = nullptr;
  initial_region_size = 0;
  initial_region_fd = {INVALID_FD, INVALID_UNIQUE_FD_ID};
  std::memset(gm, 0, sizeof(struct malloc_state));
  std::memset(&mparams, 0, sizeof(struct malloc_params));
}

size_t GetDLMallocSmallChunkBookkeepingSize() { return sizeof(struct malloc_chunk); }
size_t GetDLMallocTreeChunkBookkeepingSize() { return sizeof(struct malloc_tree_chunk); }
size_t GetDLMallocTopFootSize() { return TOP_FOOT_SIZE; }
size_t GetDLMallocMinChunkSize() { return MIN_CHUNK_SIZE; }
size_t GetDLMallocChunkHeaderOffset() { return TWO_SIZE_T_SIZES; }

void SetMallocGranularity(int value) { change_mparam(M_GRANULARITY, value); }

// Returns whether the given pointer is outside the initially allocated region.
bool IsOutsideInitialAllocation(void *p) {
  if (initial_region_ptr == nullptr) {
    return false;
  }
  return (p < initial_region_ptr) || (p >= (initial_region_ptr + initial_region_size));
}

void SetDLMallocConfig(const std::string &plasma_directory,
                       const std::string &fallback_directory,
                       bool hugepage_enabled,
                       bool fallback_enabled) {
  RAY_LOG(INFO) << "Setting dlmalloc config: "
                << "plasma_directory=" << plasma_directory
                << ", fallback_directory=" << fallback_directory
                << ", hugepage_enabled=" << hugepage_enabled
                << ", fallback_enabled=" << fallback_enabled;
  dlmalloc_config.hugepages_enabled = hugepage_enabled;
  dlmalloc_config.directory = plasma_directory;
  dlmalloc_config.fallback_directory = fallback_directory;
  dlmalloc_config.fallback_enabled = fallback_enabled;
}
}  // namespace internal
}  // namespace plasma
