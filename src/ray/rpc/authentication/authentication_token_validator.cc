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

#include "ray/rpc/authentication/authentication_token_validator.h"

#include <memory>
#include <string>

#include "absl/strings/escaping.h"
#include "ray/rpc/authentication/authentication_mode.h"
#include "ray/rpc/authentication/k8s_util.h"
#include "ray/util/logging.h"

namespace ray {
namespace rpc {

const std::chrono::minutes kCacheTTL(5);

AuthenticationTokenValidator &AuthenticationTokenValidator::instance() {
  static AuthenticationTokenValidator instance;
  return instance;
}

TokenValidationResult AuthenticationTokenValidator::ValidateToken(
    const std::shared_ptr<const AuthenticationToken> &expected_token,
    std::string_view provided_metadata,
    AuthenticationScope required_scope,
    std::string_view endpoint) {
  if (GetAuthenticationMode() == AuthenticationMode::TOKEN) {
    if (!IsK8sTokenAuthEnabled()) {
      RAY_CHECK(expected_token && !expected_token->empty())
          << "Ray token authentication is enabled but expected token is empty";

      // Use constant-time comparison directly on metadata without constructing object
      if (expected_token->CompareWithMetadata(provided_metadata)) {
        return TokenValidationResult::kValid;
      }
      auto additional_tokens =
          AuthenticationTokenLoader::instance().GetAdditionalTokens();
      constexpr std::string_view bearer_prefix(kBearerPrefix);
      // The empty-token check backs up ParseAdditionalTokens, which already rejects
      // an entry holding the hash of an empty token, so no test reaches it.
      if (additional_tokens->tokens.empty() ||
          provided_metadata.size() <= bearer_prefix.size() ||
          provided_metadata.substr(0, bearer_prefix.size()) != bearer_prefix) {
        return TokenValidationResult::kUnauthenticated;
      }
      const std::string provided_digest =
          TokenSha256(provided_metadata.substr(bearer_prefix.size()));
      for (const AdditionalToken &additional : additional_tokens->tokens) {
        if (!additional.MatchesDigest(provided_digest)) {
          continue;
        }
        const bool scope_covers_endpoint =
            required_scope == AuthenticationScope::kMetrics ||
            (required_scope == AuthenticationScope::kFullAccess &&
             additional.scope == AuthenticationScope::kFullAccess);
        if (!scope_covers_endpoint) {
          // Throttled: a scraper polling the wrong path would log on every request.
          // Escaped: HTTP paths are client-controlled and could forge log lines.
          RAY_LOG_EVERY_MS(WARNING, 60000)
              << "Rejected additional token \"" << absl::CEscape(additional.name)
              << "\" for " << absl::CEscape(endpoint) << ", which "
              << (required_scope == AuthenticationScope::kClusterToken
                      ? "accepts only the cluster's own token."
                      : "needs a full-access token.");
          return TokenValidationResult::kPermissionDenied;
        }
        return TokenValidationResult::kValid;
      }
      return TokenValidationResult::kUnauthenticated;
    }

    std::call_once(k8s::k8s_client_config_flag, k8s::InitK8sClientConfig);
    if (!k8s::k8s_client_initialized) {
      RAY_LOG(WARNING) << "Kubernetes client not initialized, K8s authentication failed.";
      return TokenValidationResult::kUnauthenticated;
    }

    // Parse metadata into token for K8S validation (needed for cache and API call)
    AuthenticationToken provided_token =
        AuthenticationToken::FromMetadata(provided_metadata);
    if (provided_token.empty()) {
      return TokenValidationResult::kUnauthenticated;
    }

    // Check cache first.
    {
      std::lock_guard<std::mutex> lock(k8s_token_cache_mutex_);
      auto it = k8s_token_cache_.find(provided_token);
      if (it != k8s_token_cache_.end()) {
        if (std::chrono::steady_clock::now() < it->second.expiration) {
          RAY_LOG(DEBUG) << "K8s token found in cache and is valid.";
          return it->second.allowed ? TokenValidationResult::kValid
                                    : TokenValidationResult::kUnauthenticated;
        } else {
          RAY_LOG(DEBUG) << "K8s token in cache expired, removing from cache.";
          k8s_token_cache_.erase(it);
        }
      }
    }

    bool is_allowed = false;
    is_allowed = k8s::ValidateToken(provided_token);

    // Only cache validated tokens for now. We don't want to invalidate a token
    // due to unrelated errors from Kubernetes API server. This has the downside of
    // causing more load if an unauthenticated client continues to make calls.
    // TODO(andrewsykim): cache invalid tokens once k8s::ValidateToken can distinguish
    // between invalid token errors and server errors.
    if (is_allowed) {
      std::lock_guard<std::mutex> lock(k8s_token_cache_mutex_);
      k8s_token_cache_[provided_token] = {is_allowed,
                                          std::chrono::steady_clock::now() + kCacheTTL};
      RAY_LOG(DEBUG) << "K8s token validated and saved to cache.";
    }

    return is_allowed ? TokenValidationResult::kValid
                      : TokenValidationResult::kUnauthenticated;
  }

  RAY_LOG(DEBUG) << "Authentication mode is disabled, token considered valid.";
  return TokenValidationResult::kValid;
}

}  // namespace rpc
}  // namespace ray
