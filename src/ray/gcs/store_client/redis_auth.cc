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

#include "ray/gcs/store_client/redis_auth.h"

#include <string_view>
#include <utility>

#include "hiredis/hiredis.h"

namespace ray::gcs {

Status ValidateRedisCredentials(const RedisCredentials &credentials, absl::Time now) {
  if (credentials.secret.empty() && (!credentials.username.empty() ||
                                     credentials.expires_at != absl::InfiniteFuture())) {
    return Status::InvalidArgument(
        "Redis credentials require a secret when a username or expiry is supplied");
  }
  if (credentials.expires_at <= now) {
    return Status::InvalidArgument("Redis credentials have expired");
  }
  return Status::OK();
}

StatusOr<RedisCredentials> AcquireRedisCredentials(RedisAuthProvider &provider,
                                                   ClockInterface &clock) {
  auto credentials = provider.GetCredentials();
  if (!credentials.ok()) {
    // Providers may wrap sensitive SDK responses. Do not propagate their payloads.
    return Status(credentials.code(), "Redis credential acquisition failed");
  }
  RAY_RETURN_NOT_OK(ValidateRedisCredentials(*credentials, clock.Now()));
  return std::move(credentials).value();
}

std::vector<std::string> RedisAuthArgs(const RedisCredentials &credentials) {
  if (credentials.secret.empty()) {
    return {};
  }
  if (credentials.username.empty()) {
    return {"AUTH", credentials.secret};
  }
  return {"AUTH", credentials.username, credentials.secret};
}

Status RedisAuthReplyStatus(const redisReply *reply) {
  if (reply == nullptr) {
    return Status::Disconnected("Redis connection lost while awaiting AUTH");
  }
  if (reply->type == REDIS_REPLY_ERROR) {
    return Status::RedisError("Redis authentication rejected");
  }
  if (reply->type != REDIS_REPLY_STATUS || reply->str == nullptr ||
      std::string_view(reply->str, reply->len) != "OK") {
    return Status::RedisError("Unexpected Redis AUTH response");
  }
  return Status::OK();
}

}  // namespace ray::gcs
