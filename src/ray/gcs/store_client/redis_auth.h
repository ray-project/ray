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

#include <string>
#include <utility>
#include <vector>

#include "absl/time/time.h"
#include "ray/common/status_or.h"
#include "ray/util/clock.h"

struct redisReply;

namespace ray::gcs {

// Start refreshing this many seconds before expiry.
inline constexpr int64_t kRedisAuthRefreshAheadSeconds = 300;

struct RedisCredentials {
  std::string username;
  // Static Redis password or access token.
  std::string secret;
  absl::Time expires_at = absl::InfiniteFuture();
};

/// Private storage-layer boundary, not a public provider/plugin API.
class RedisAuthProvider {
 public:
  virtual ~RedisAuthProvider() = default;

  /// Called during synchronous setup or on the owned renewal worker, never from
  /// a renewal I/O callback. Return failures as Status, not exceptions.
  virtual StatusOr<RedisCredentials> GetCredentials() = 0;

  /// Stop an in-flight acquisition. Blocking implementations must support this
  /// concurrently with GetCredentials() and return promptly when cancelled.
  virtual void Cancel() {}
};

class StaticRedisAuthProvider final : public RedisAuthProvider {
 public:
  StaticRedisAuthProvider(std::string username, std::string password)
      : credentials_{std::move(username), std::move(password)} {}

  StatusOr<RedisCredentials> GetCredentials() override { return credentials_; }

 private:
  const RedisCredentials credentials_;
};

Status ValidateRedisCredentials(const RedisCredentials &credentials, absl::Time now);
StatusOr<RedisCredentials> AcquireRedisCredentials(RedisAuthProvider &provider,
                                                   ClockInterface &clock);

/// AUTH arguments must never go through RedisRequestContext's diagnostic/retry path.
std::vector<std::string> RedisAuthArgs(const RedisCredentials &credentials);
Status RedisAuthReplyStatus(const redisReply *reply);

}  // namespace ray::gcs
