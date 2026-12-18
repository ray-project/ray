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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "ray/common/id.h"
#include "ray/common/status.h"
#include "ray/util/clock.h"
#include "ray/util/process.h"
#include "ray/util/process_interface.h"

namespace ray::raylet {

/// Client for requesting forked Python workers from a local ForkServer Unix socket.
///
/// Tracks per-socket cooldowns keyed by (st_dev, st_ino) so a failed or timed-out
/// server falls back immediately without blocking subsequent launches, while replacing
/// the socket file clears cooldown immediately.
class ForkServerClient {
 public:
  using ForkResult = StatusSetOr<std::unique_ptr<ProcessInterface>,
                                 StatusT::NotFound,
                                 StatusT::InvalidArgument,
                                 StatusT::IOError,
                                 StatusT::TimedOut>;

  explicit ForkServerClient(ClockInterface &clock);

  /// Requests a forked worker from `socket_path` within `timeout_ms`.
  ///
  /// Returns NotFound or InvalidArgument when bypassed before touching the socket
  /// (missing socket, active cooldown, invalid path, or non-UTF-8/oversized payload).
  /// Returns IOError or TimedOut when the socket exchange fails, in which case the
  /// caller should mint a fresh WorkerID before falling back to execvpe.
  ForkResult RequestFork(const std::string &socket_path,
                         const std::vector<std::string> &worker_args,
                         const ProcessEnvironment &env,
                         const ProcessEnvironment &runtime_env_vars,
                         const WorkerID &worker_id,
                         int64_t timeout_ms);

 private:
  struct UnhealthySocket {
    int64_t until_ms = 0;
    uint64_t st_dev = 0;
    uint64_t st_ino = 0;
  };

  [[maybe_unused]] ClockInterface &clock_;
  absl::flat_hash_map<std::string, UnhealthySocket> unhealthy_sockets_;
};

}  // namespace ray::raylet
