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

#include <optional>
#include <string>

#include "absl/types/optional.h"
#include "ray/object_manager/plasma/common.h"
#include "ray/object_manager/plasma/physical_backing_system.h"
#include "ray/util/compat.h"

namespace plasma {

class PageStateLedger;

// IAllocator is responsible for allocating/deallocating memories.
// This class is not thread safe.
class IAllocator {
 public:
  virtual ~IAllocator() = default;

  /// Allocates size bytes and returns allocated memory.
  ///
  /// \param bytes Number of bytes.
  /// \return allocated memory. returns empty if not enough space.
  virtual std::optional<Allocation> Allocate(size_t bytes) = 0;

  // Same as Allocate, but allocates pages from the filesystem. The footprint limit
  // is not enforced for these allocations, but allocations here are still tracked
  // and count towards the limit.
  //
  // TODO(scv119) ideally we should have mem/disk allocator implementations
  // so we don't need FallbackAllocate. However the dlmalloc has some limitation
  // prevents us from doing so.
  virtual std::optional<Allocation> FallbackAllocate(size_t bytes) = 0;

  /// Frees the memory space pointed to by mem, which must have been returned by
  /// a previous call to Allocate/FallbackAllocate or it yield undefined behavior.
  ///
  /// \param allocation allocation to free.
  virtual void Free(Allocation allocation) = 0;

  /// Get the memory footprint limit for this allocator.
  ///
  /// \return memory footprint limit in bytes.
  virtual int64_t GetFootprintLimit() const = 0;

  /// Get the number of bytes allocated so far.
  virtual int64_t Allocated() const = 0;

  /// Get the number of bytes fallback allocated so far.
  virtual int64_t FallbackAllocated() const = 0;

  /// Returns the backing admission failure classification from the most recent
  /// primary Allocate() call (`kOk` when Allocate succeeded or failed due to
  /// normal logical OOM / fragmentation).
  virtual BackingAdmissionError LastPrimaryAllocationError() const {
    return BackingAdmissionError::kOk;
  }

  /// Returns the last raw errno observed during a primary backing admission
  /// failure (0 if none).
  virtual int LastPrimaryAllocationErrno() const { return 0; }

  /// Returns whether physical page reclamation is enabled on this allocator's
  /// primary arena (after passing preflight and sparse bootstrap).
  virtual bool IsPhysicalTrimEnabled() const { return false; }

  /// Returns the primary arena descriptor (invalid when unavailable).
  virtual PrimaryArenaInfo GetPrimaryArenaInfo() const { return {}; }

  /// Returns the page-state ledger when sparse tracking/reclamation is active,
  /// or nullptr when disabled.
  virtual PageStateLedger *GetPageStateLedger() { return nullptr; }
  virtual const PageStateLedger *GetPageStateLedger() const { return nullptr; }

  /// Returns cumulative backing admission telemetry.
  virtual BackingAdmissionMetrics GetBackingAdmissionMetrics() const { return {}; }

  /// Returns the validated trim configuration used by this allocator.
  virtual PhysicalPageTrimConfig GetPhysicalTrimConfig() const { return {}; }

  /// Returns the backing system interface bound to this allocator.
  virtual std::shared_ptr<PhysicalBackingSystemInterface> GetBackingSystem() const {
    return GetDefaultPhysicalBackingSystem();
  }

  /// Fuses off physical page trimming while keeping ledger tracking and pre-write
  /// backing admission active for the lifetime of the arena.
  virtual void FuseOffPhysicalTrim(const std::string &reason) { (void)reason; }

  /// Returns true if trimming has been permanently fused off on this arena.
  virtual bool IsPhysicalTrimFusedOff() const { return false; }
};

}  // namespace plasma
