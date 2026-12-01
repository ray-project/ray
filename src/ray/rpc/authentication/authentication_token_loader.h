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

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "absl/synchronization/mutex.h"
#include "ray/rpc/authentication/authentication_token.h"

namespace ray {
namespace rpc {

/// Result of attempting to load a token.
/// Contains either a token or an error message (not both).
struct TokenLoadResult {
  std::optional<AuthenticationToken> token;
  std::string error_message;

  /// Returns true if an error occurred.
  bool hasError() const { return !error_message.empty(); }
};

/// What a token may reach. The cluster's own token always has kFullAccess.
enum class AuthenticationScope {
  /// Every HTTP endpoint. The "kuberay" role in the additional tokens file.
  kFullAccess,
  /// Only the dedicated metrics HTTP servers. The "metrics" role.
  kMetrics,
  /// Never a token's scope, only an endpoint's requirement: gRPC services, which every
  /// Ray process and driver calls, accept no additional token. A driver holding one
  /// would reject the cluster-token calls workers make back into it.
  kClusterToken,
};

/// SHA-256 digest (32 raw bytes) of a raw token value.
std::string TokenSha256(std::string_view token);

/// A token from the additional tokens file, accepted on top of the
/// cluster's own token but never sent. The file holds only the token's SHA-256, so
/// job code, which can read the file, can't recover a token that opens other clusters.
struct AdditionalToken {
  /// Identifies the token in logs, which never show its value.
  std::string name;
  AuthenticationScope scope;
  /// 32 raw bytes.
  std::string sha256;

  /// Constant-time comparison against a TokenSha256() result.
  bool MatchesDigest(const std::string &digest) const;
};

/// Either the additional tokens or an error message (not both).
struct AdditionalTokensLoadResult {
  std::vector<AdditionalToken> tokens;
  std::string error_message;

  bool hasError() const { return !error_message.empty(); }
};

/// Parse the additional tokens file content:
/// {"tokens": [{"name": str, "role": "kuberay"|"metrics",
///              "token_sha256": <64 lowercase hex chars>}, ...]}.
/// Every field is required, and unknown or repeated keys, duplicate names or hashes,
/// the hash of an empty token, and the hash of cluster_token are errors.
AdditionalTokensLoadResult ParseAdditionalTokens(
    const std::string &json_text, const AuthenticationToken &cluster_token);

/// Singleton class for loading and caching authentication tokens.
/// Supports loading tokens from multiple sources with precedence:
/// 1. RAY_AUTH_TOKEN environment variable
/// 2. RAY_AUTH_TOKEN_PATH environment variable (path to token file)
/// 3. Default token path: ~/.ray/auth_token (Unix) or %USERPROFILE%\.ray\auth_token
///
/// Thread-safe with internal caching to avoid repeated file I/O.
class AuthenticationTokenLoader {
 public:
  static AuthenticationTokenLoader &instance();

  /// Get the authentication token as shared_ptr.
  /// If token authentication is enabled but no token is found, fails with RAY_CHECK.
  /// Callers should cache this pointer instead of calling repeatedly.
  /// \param ignore_auth_mode If true, bypass auth mode check and attempt to load token
  ///                         regardless of RAY_AUTH_MODE setting.
  /// \return Shared pointer to the authentication token, or nullptr if auth is disabled.
  std::shared_ptr<const AuthenticationToken> GetToken(bool ignore_auth_mode = false);

  /// Create the default token file (~/.ray/auth_token) with a new random token,
  /// unless a token source already holds a token. A file whose first non-blank line
  /// holds a token is never overwritten; a missing file, or one with no token, is
  /// written in place. Ignores RAY_AUTH_MODE: callers decide whether they need a token.
  /// \return An error message, or an empty string on success.
  std::string CreateTokenIfMissing();

  /// Try to load a token, returning error message instead of crashing.
  /// Use this for Python entry points where we want to raise AuthenticationError.
  /// \param ignore_auth_mode If true, bypass auth mode check.
  /// \return TokenLoadResult with token or error_message.
  TokenLoadResult TryLoadToken(bool ignore_auth_mode = false);

  /// Load the additional tokens file once and cache the result, error included, with
  /// no tokens on error. The file is RAY_AUTH_ADDITIONAL_TOKENS_PATH, else
  /// ~/.ray/additional_auth_tokens.json if it exists, whose mode is restricted to its
  /// owner like ~/.ray/auth_token's. Returns no tokens when neither exists, or when auth
  /// isn't static token mode (disabled or Kubernetes token auth).
  std::shared_ptr<const AdditionalTokensLoadResult> GetAdditionalTokens();

  void ResetCache() {
    {
      absl::MutexLock lock(&token_mutex_);
      cached_token_ = nullptr;
      cached_token_expiration_time_ = std::nullopt;
    }
    absl::MutexLock lock(&additional_tokens_mutex_);
    cached_additional_tokens_ = nullptr;
  }

  AuthenticationTokenLoader(const AuthenticationTokenLoader &) = delete;
  AuthenticationTokenLoader &operator=(const AuthenticationTokenLoader &) = delete;

 private:
  AuthenticationTokenLoader() = default;
  ~AuthenticationTokenLoader() = default;

  /// Read the first non-blank line of the token file.
  std::string ReadTokenFromFile(const std::string &file_path);

  /// Try to load token from environment or file, returning error instead of crashing.
  TokenLoadResult TryLoadTokenFromSources();

  /// Default token file path (~/.ray/auth_token or %USERPROFILE%\.ray\auth_token).
  std::string GetDefaultTokenPath();

  /// ~/.ray/additional_auth_tokens.json, next to the default token file.
  std::string GetDefaultAdditionalTokensPath();

  /// Trim whitespace from the beginning and end of the string.
  std::string TrimWhitespace(const std::string &str);

  /// Extract expiration time from a JWT token.
  /// \param token The JWT token string.
  /// \return The expiration time, or std::nullopt if not a valid JWT or no exp claim.
  std::optional<std::chrono::system_clock::time_point> GetJWTTokenExpiration(
      const std::string &token);

  absl::Mutex token_mutex_;
  std::shared_ptr<const AuthenticationToken> cached_token_;
  std::optional<std::chrono::system_clock::time_point> cached_token_expiration_time_;

  AdditionalTokensLoadResult LoadAdditionalTokens();

  absl::Mutex additional_tokens_mutex_;
  std::shared_ptr<const AdditionalTokensLoadResult> cached_additional_tokens_;
};

/// Stop the process when the additional tokens file is invalid. Only the
/// GCS and the raylet call it, so `ray start` reports a bad file; every other process
/// loads the file lazily and treats a bad one as empty, so an edit to the file on a
/// running cluster can't crash workers.
void ExitIfAdditionalTokensFileInvalid();

/// For a driver that starts its own cluster with `ray start --head`, which never
/// creates a token: when token auth is enabled, create a missing token first.
/// \return An error message, or an empty string on success.
std::string CreateTokenIfMissingForOwnCluster();

}  // namespace rpc
}  // namespace ray
