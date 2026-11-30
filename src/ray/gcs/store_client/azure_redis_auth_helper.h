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

#include <atomic>
#include <optional>
#include <string>
#include <utility>

#include "ray/gcs/store_client/redis_auth.h"

namespace ray::gcs {

/// Simple Azure Entra helper for connection setup and background token renewal.
/// Fetches credentials from an isolated SDK process over a private pipe.
class AzureRedisAuthHelper final : public RedisAuthProvider {
 public:
  AzureRedisAuthHelper(std::string executable,
                       std::string username,
                       ClockInterface &clock)
      : executable_(std::move(executable)),
        username_(std::move(username)),
        clock_(clock) {}

  StatusOr<RedisCredentials> GetCredentials() override;
  void Cancel() override { cancelled_.store(true); }

 private:
  const std::string executable_;
  const std::string username_;
  ClockInterface &clock_;
  std::optional<RedisCredentials> cached_;
  std::atomic<bool> cancelled_{false};
};

}  // namespace ray::gcs
