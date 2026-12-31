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

#pragma once

#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <functional>

#include "absl/container/flat_hash_map.h"
#include "ray/object_manager/plasma/physical_backing_system.h"
#include "ray/util/compat.h"

namespace plasma {

/// Gap between two consecutive mmap regions allocated by fake_mmap.
/// This ensures that the segments of memory returned by
/// fake_mmap are never contiguous and dlmalloc does not coalesce it
/// (in the client we cannot guarantee that these mmaps are contiguous).
constexpr int64_t kMmapRegionsGap = sizeof(size_t);

struct MmapRecord {
  MEMFD_TYPE fd;
  int64_t size;
};

/// Hashtable that contains one entry per segment that we got from the OS
/// via mmap. Associates the address of that segment with its file descriptor
/// and size.
extern absl::flat_hash_map<void *, MmapRecord> mmap_records;

/// private function, only used by PlasmaAllocator
namespace internal {
bool GetMallocMapinfo(const void *const addr,
                      MEMFD_TYPE *fd,
                      int64_t *map_length,
                      ptrdiff_t *offset);

/// Hooks installed by PlasmaAllocator into dlmalloc's primary-arena paths.
struct DLMallocPhysicalTrimHooks {
  /// Invoked from init_top() before dlmalloc writes the top header and
  /// trailing fake TOP_FOOT header. Returning false aborts init_top writes.
  std::function<bool(void *top_chunk,
                     size_t top_size,
                     size_t top_foot_size,
                     size_t leading_prefix)>
      on_init_top;

  /// Invoked from every primary allocation source path before dlmalloc's first
  /// metadata mutation. Returning false aborts allocation with zero topology
  /// mutation.
  std::function<bool(void *chunk_begin,
                     size_t source_size,
                     size_t alloc_size,
                     size_t remainder_bookkeeping,
                     bool is_top_split)>
      before_allocate_write;

  /// Returns true if the most recent before_allocate_write hook rejected an
  /// allocation due to a backing admission failure, preventing dlmalloc from
  /// falling through to secondary sources (dv/top/sys_alloc).
  std::function<bool()> has_admission_failure;

  /// Invoked on every non-mmapped primary free exit path after dlmalloc has
  /// determined the final coalesced chunk and its leading bookkeeping prefix.
  std::function<void(void *orig_chunk,
                     size_t orig_size,
                     void *final_chunk,
                     size_t final_size,
                     size_t leading_prefix)>
      after_free;
};

/// Description of one dlmalloc chunk yielded by InspectPrimaryArenaChunks().
struct PrimaryArenaChunkInfo {
  uint8_t *chunk_begin = nullptr;
  size_t chunk_size = 0;
  size_t leading_prefix = 0;
  bool is_inuse = false;
  bool is_top = false;
  bool is_dv = false;
};

/// Installs or clears dlmalloc physical-trim hooks.
void SetDLMallocPhysicalTrimHooks(DLMallocPhysicalTrimHooks hooks);
void ClearDLMallocPhysicalTrimHooks();

/// Returns primary arena descriptor if the initial segment has been mapped.
PrimaryArenaInfo GetPrimaryArenaInfo();

/// Returns true iff `ptr` lies within `[initial_region_ptr, initial_region_ptr + size)`.
bool IsInPrimaryArena(const void *ptr);

/// Walks live dlmalloc chunks in the primary arena segment for reference oracle
/// verification in tests.
void InspectPrimaryArenaChunks(
    const std::function<void(const PrimaryArenaChunkInfo &)> &visitor);

/// Resets process-global dlmalloc state and unmaps all tracked segments.
/// Test-only: allows multiple isolated PlasmaAllocator instances within one
/// test binary.
void ResetDLMallocForTesting();

/// Returns sizes of dlmalloc internal bookkeeping structures for assertions/tests.
size_t GetDLMallocSmallChunkBookkeepingSize();
size_t GetDLMallocTreeChunkBookkeepingSize();
size_t GetDLMallocTopFootSize();
size_t GetDLMallocMinChunkSize();
size_t GetDLMallocChunkHeaderOffset();
}  // namespace internal
}  // namespace plasma
