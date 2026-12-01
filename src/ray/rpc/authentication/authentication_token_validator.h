// Copyright 2025 The Ray Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions
// and limitations under the License.

#pragma once

#include <memory>
#include <string_view>
#include <unordered_map>

#include "ray/rpc/authentication/authentication_token.h"
#include "ray/rpc/authentication/authentication_token_loader.h"

namespace ray {
namespace rpc {

constexpr char kClusterTokenOnlyErrorMessage[] =
    "The GCS, raylets, and workers accept only the cluster's own token over gRPC, "
    "so Ray processes and drivers must use it. Additional tokens from "
    "RAY_AUTH_ADDITIONAL_TOKENS_PATH are only for HTTP and ray:// clients.";

enum class TokenValidationResult {
  kValid,
  /// Missing, malformed or unknown token.
  kUnauthenticated,
  /// A known token whose scope doesn't cover the endpoint.
  kPermissionDenied,
};

class AuthenticationTokenValidator {
 public:
  static AuthenticationTokenValidator &instance();
  /// Validate the provided authentication metadata.
  /// When auth_mode=token, compares in constant time against the expected token, which
  /// has full access, and the RAY_AUTH_ADDITIONAL_TOKENS_PATH tokens, which have their
  /// configured scope. When auth_mode=k8s, provided_metadata is validated against the
  /// Kubernetes API and required_scope is ignored.
  /// \param expected_token The expected token (nullptr if auth disabled or K8S mode).
  /// \param provided_metadata The authorization header value (e.g., "Bearer <token>").
  /// \param required_scope The scope the endpoint requires.
  /// \param endpoint Names the endpoint in the warning logged for kPermissionDenied.
  TokenValidationResult ValidateToken(
      const std::shared_ptr<const AuthenticationToken> &expected_token,
      std::string_view provided_metadata,
      AuthenticationScope required_scope,
      std::string_view endpoint);

 private:
  // Cache for K8s tokens.
  struct K8sCacheEntry {
    bool allowed;
    std::chrono::steady_clock::time_point expiration;
  };
  std::mutex k8s_token_cache_mutex_;
  std::unordered_map<AuthenticationToken, K8sCacheEntry, AuthenticationTokenHash>
      k8s_token_cache_;
};

}  // namespace rpc
}  // namespace ray
