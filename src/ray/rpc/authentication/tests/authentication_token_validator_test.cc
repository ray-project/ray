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

#include "ray/rpc/authentication/authentication_token_validator.h"

#include <cstdio>
#include <fstream>
#include <memory>
#include <string>

#include "gtest/gtest.h"
#include "ray/common/ray_config.h"
#include "ray/rpc/authentication/authentication_token_loader.h"
#include "ray/util/env.h"

namespace ray {
namespace rpc {

class AuthenticationTokenValidatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    RayConfig::instance().initialize(R"({"AUTH_MODE": "token"})");
    ray::SetEnv("RAY_AUTH_TOKEN", "cluster-token");
    const char *tmpdir = std::getenv("TEST_TMPDIR");
    tokens_path_ = std::string(tmpdir != nullptr ? tmpdir : "/tmp") +
                   "/ray_additional_tokens_validator_test.json";
    // SHA-256 hex digests of "operator-token" and "metrics-token".
    std::ofstream(tokens_path_) << R"({"tokens": [
        {"name": "operator", "scope": "full-access", "token_sha256":
         "0850123315d21ab90f4f7236408a52ef6dbd6a02a6550e5c10dc73f4d993680e"},
        {"name": "podmonitor", "scope": "metrics", "token_sha256":
         "eb5a63e42b6b498364b3f10d5c3bb71cd8c7a7a9ad16524875557fa2e52f5d41"}]})";
    ray::SetEnv("RAY_AUTH_ADDITIONAL_TOKENS_PATH", tokens_path_);
    AuthenticationTokenLoader::instance().ResetCache();
    cluster_token_ = AuthenticationTokenLoader::instance().GetToken();
  }

  void TearDown() override {
    ray::UnsetEnv("RAY_AUTH_TOKEN");
    ray::UnsetEnv("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
    std::remove(tokens_path_.c_str());
    AuthenticationTokenLoader::instance().ResetCache();
    RayConfig::instance().initialize(R"({"AUTH_MODE": "disabled"})");
  }

  TokenValidationResult Validate(const std::string &header,
                                 AuthenticationScope required_scope) {
    return AuthenticationTokenValidator::instance().ValidateToken(
        cluster_token_, header, required_scope, "test");
  }

  std::string tokens_path_;
  std::shared_ptr<const AuthenticationToken> cluster_token_;
};

TEST_F(AuthenticationTokenValidatorTest, ClusterTokenHasFullAccess) {
  EXPECT_EQ(Validate("Bearer cluster-token", AuthenticationScope::kFullAccess),
            TokenValidationResult::kValid);
  EXPECT_EQ(Validate("Bearer cluster-token", AuthenticationScope::kMetrics),
            TokenValidationResult::kValid);
}

TEST_F(AuthenticationTokenValidatorTest, FullAccessAdditionalTokenWorksEverywhere) {
  EXPECT_EQ(Validate("Bearer operator-token", AuthenticationScope::kFullAccess),
            TokenValidationResult::kValid);
  EXPECT_EQ(Validate("Bearer operator-token", AuthenticationScope::kMetrics),
            TokenValidationResult::kValid);
}

TEST_F(AuthenticationTokenValidatorTest, MetricsTokenOnlyReachesMetrics) {
  EXPECT_EQ(Validate("Bearer metrics-token", AuthenticationScope::kMetrics),
            TokenValidationResult::kValid);
  EXPECT_EQ(Validate("Bearer metrics-token", AuthenticationScope::kFullAccess),
            TokenValidationResult::kPermissionDenied);
}

TEST_F(AuthenticationTokenValidatorTest, ClusterTokenScopeRejectsEveryAdditionalToken) {
  EXPECT_EQ(Validate("Bearer cluster-token", AuthenticationScope::kClusterToken),
            TokenValidationResult::kValid);
  EXPECT_EQ(Validate("Bearer operator-token", AuthenticationScope::kClusterToken),
            TokenValidationResult::kPermissionDenied);
  EXPECT_EQ(Validate("Bearer metrics-token", AuthenticationScope::kClusterToken),
            TokenValidationResult::kPermissionDenied);
}

TEST_F(AuthenticationTokenValidatorTest, WithoutTheFileOnlyTheClusterTokenWorks) {
  ray::UnsetEnv("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
  AuthenticationTokenLoader::instance().ResetCache();
  auto additional = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  EXPECT_FALSE(additional->hasError());
  EXPECT_TRUE(additional->tokens.empty());
  EXPECT_EQ(Validate("Bearer cluster-token", AuthenticationScope::kFullAccess),
            TokenValidationResult::kValid);
  EXPECT_EQ(Validate("Bearer operator-token", AuthenticationScope::kFullAccess),
            TokenValidationResult::kUnauthenticated);
}

TEST_F(AuthenticationTokenValidatorTest, FileWithEmptyTokenHashAcceptsNoToken) {
  // The parser rejects this entry, so the file loads as empty and `Bearer ` is
  // rejected.
  std::ofstream(tokens_path_) << R"({"tokens": [
      {"name": "empty", "scope": "full-access", "token_sha256":
       "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}]})";
  AuthenticationTokenLoader::instance().ResetCache();
  for (auto scope : {AuthenticationScope::kFullAccess, AuthenticationScope::kMetrics}) {
    EXPECT_EQ(Validate("Bearer ", scope), TokenValidationResult::kUnauthenticated);
  }
}

TEST_F(AuthenticationTokenValidatorTest, UnknownOrMalformedTokenIsUnauthenticated) {
  for (auto scope : {AuthenticationScope::kFullAccess,
                     AuthenticationScope::kMetrics,
                     AuthenticationScope::kClusterToken}) {
    EXPECT_EQ(Validate("Bearer wrong-token", scope),
              TokenValidationResult::kUnauthenticated);
    EXPECT_EQ(Validate("metrics-token", scope), TokenValidationResult::kUnauthenticated);
    EXPECT_EQ(Validate("", scope), TokenValidationResult::kUnauthenticated);
  }
}

TEST_F(AuthenticationTokenValidatorTest, AuthDisabledAcceptsAnything) {
  RayConfig::instance().initialize(R"({"AUTH_MODE": "disabled"})");
  AuthenticationTokenLoader::instance().ResetCache();
  EXPECT_EQ(AuthenticationTokenValidator::instance().ValidateToken(
                nullptr, "", AuthenticationScope::kFullAccess, "test"),
            TokenValidationResult::kValid);
}

}  // namespace rpc
}  // namespace ray
