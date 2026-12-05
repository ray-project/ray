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

#include <functional>
#include <memory>
#include <thread>

#include "ray/gcs/store_client/redis_async_context.h"
#include "ray/gcs/store_client/redis_auth.h"

namespace ray::gcs {

/// Owned by one RedisContext across physical reconnects. Public methods run on its
/// single-threaded event loop, or before/after that loop runs. Stop before freeing
/// the connection or clock. Only GetCredentials/Cancel cross the worker boundary.
class RedisAuthRenewal : public std::enable_shared_from_this<RedisAuthRenewal> {
 public:
  RedisAuthRenewal(instrumented_io_context &io,
                   ClockInterface &clock,
                   RedisAsyncContext &connection,
                   std::unique_ptr<RedisAuthProvider> provider,
                   int64_t auth_timeout_ms,
                   std::function<void(Status)> failure);
  ~RedisAuthRenewal();

  /// Called after startup or reconnect AUTH has been acknowledged.
  void Start(RedisCredentials credentials);
  /// Suspend timers and discard old re-AUTH completions when the socket drops.
  void Pause();
  /// Acquire on the worker, reusing an in-flight acquisition rather than overlapping it.
  void AcquireForReconnect(std::function<void(StatusOr<RedisCredentials>)> callback);
  void Stop();

 private:
  void ScheduleRefresh(absl::Duration delay);
  void ArmExpiry();
  void Refresh();
  void Acquire();
  void Acquired(StatusOr<RedisCredentials> credentials);
  void Retry();
  void CheckExpiry();
  void Fail(Status status);

  instrumented_io_context &io_;
  ClockInterface &clock_;
  RedisAsyncContext &connection_;
  std::unique_ptr<RedisAuthProvider> provider_;
  const int64_t auth_timeout_ms_;
  std::function<void(Status)> failure_;
  boost::asio::steady_timer refresh_timer_;
  boost::asio::steady_timer expiry_timer_;
  std::thread acquisition_;
  std::function<void(StatusOr<RedisCredentials>)> reconnect_callback_;
  RedisCredentials current_;
  bool stopped_ = false;
  bool started_ = false;
  bool in_flight_ = false;
  int retry_seconds_ = 1;
  uint64_t generation_ = 0;
  uint64_t auth_epoch_ = 0;

  friend class RedisAuthRenewalTest;
};

}  // namespace ray::gcs
