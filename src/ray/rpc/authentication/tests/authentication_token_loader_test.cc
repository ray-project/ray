// Copyright 2025 The Ray Authors.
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

#include "ray/rpc/authentication/authentication_token_loader.h"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <fstream>
#include <iterator>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "absl/strings/ascii.h"
#include "absl/strings/escaping.h"
#include "gtest/gtest.h"
#include "ray/common/ray_config.h"
#include "ray/util/env.h"

#if defined(__APPLE__) || defined(__linux__)
#include <sys/stat.h>
#include <unistd.h>
#endif

#ifdef _WIN32
#include <Windows.h>  // Force inclusion of WinGDI here to resolve name conflict
#include <direct.h>   // For _mkdir on Windows
#include <process.h>  // For _getpid on Windows
#endif

namespace ray {
namespace rpc {

class AuthenticationTokenLoaderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Enable token authentication for tests
    RayConfig::instance().initialize(R"({"AUTH_MODE": "token"})");

    // If HOME is not set (e.g., in Bazel sandbox), set it to a test directory
    // This ensures tests work in environments where HOME isn't provided
#ifdef _WIN32
    if (std::getenv("USERPROFILE") == nullptr) {
      const char *test_tmpdir = std::getenv("TEST_TMPDIR");
      if (test_tmpdir != nullptr) {
        test_home_dir_ = std::string(test_tmpdir) + "\\ray_test_home";
      } else {
        test_home_dir_ = "C:\\Windows\\Temp\\ray_test_home";
      }
      _putenv(("USERPROFILE=" + test_home_dir_).c_str());
    }
    const char *home_dir = std::getenv("USERPROFILE");
    default_token_path_ = std::string(home_dir) + "\\.ray\\auth_token";
#else
    if (std::getenv("HOME") == nullptr) {
      const char *test_tmpdir = std::getenv("TEST_TMPDIR");
      if (test_tmpdir != nullptr) {
        test_home_dir_ = std::string(test_tmpdir) + "/ray_test_home";
      } else {
        test_home_dir_ = "/tmp/ray_test_home";
      }
      setenv("HOME", test_home_dir_.c_str(), 1);
    }
    const char *home_dir = std::getenv("HOME");
    if (home_dir != nullptr) {
      default_token_path_ = std::string(home_dir) + "/.ray/auth_token";
      test_home_dir_ = home_dir;
    } else {
      default_token_path_ = ".ray/auth_token";
    }
#endif
#ifndef _WIN32
    struct stat dir_stat;
    if (!test_home_dir_.empty() &&
        stat((test_home_dir_ + "/.ray").c_str(), &dir_stat) == 0) {
      ray_dir_mode_ = dir_stat.st_mode & 07777;
    }
#endif
    cleanup_env();
    // Reset the singleton's cached state for test isolation
    AuthenticationTokenLoader::instance().ResetCache();
  }

  void TearDown() override {
#ifndef _WIN32
    // Tests change the mode of ~/.ray, which is the real one when HOME is set.
    // 0700 is the mode ensure_ray_dir_exists creates a missing ~/.ray with.
    if (!test_home_dir_.empty()) {
      chmod((test_home_dir_ + "/.ray").c_str(), ray_dir_mode_.value_or(0700));
    }
#endif
    // Clean up after test
    cleanup_env();
    // Reset the singleton's cached state for test isolation
    AuthenticationTokenLoader::instance().ResetCache();
    // Disable token auth after tests
    RayConfig::instance().initialize(R"({"AUTH_MODE": "disabled"})");
  }

  void cleanup_env() {
    unset_env_var("RAY_AUTH_TOKEN");
    unset_env_var("RAY_AUTH_TOKEN_PATH");
    unset_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
    remove(default_token_path_.c_str());
    remove(default_additional_tokens_path().c_str());
  }

  std::string get_temp_token_path() {
#ifdef _WIN32
    return "C:\\Windows\\Temp\\ray_test_token_" + std::to_string(_getpid());
#else
    return "/tmp/ray_test_token_" + std::to_string(getpid());
#endif
  }

  void set_env_var(const char *name, const char *value) { ray::SetEnv(name, value); }

  void unset_env_var(const char *name) { ray::UnsetEnv(name); }

  void ensure_ray_dir_exists() {
#ifdef _WIN32
    const char *home_dir = std::getenv("USERPROFILE");
    _mkdir(home_dir);  // Create parent directory
    std::string ray_dir = std::string(home_dir) + "\\.ray";
    _mkdir(ray_dir.c_str());
#else
    // Always ensure the home directory exists (it might be a test temp dir we created)
    if (!test_home_dir_.empty()) {
      mkdir(test_home_dir_.c_str(),
            0700);  // Create if it doesn't exist (ignore error if it does)
    }

    const char *home_dir = std::getenv("HOME");
    if (home_dir != nullptr) {
      std::string ray_dir = std::string(home_dir) + "/.ray";
      mkdir(ray_dir.c_str(), 0700);
    }
#endif
  }

  std::string default_additional_tokens_path() {
    return default_token_path_.substr(
               0, default_token_path_.size() - std::string("auth_token").size()) +
           "additional_auth_tokens.json";
  }

  void write_token_file(const std::string &path, const std::string &content) {
    std::ofstream token_file(path);
    token_file << content;
    token_file.close();
  }

  std::string default_token_path_;
  std::string test_home_dir_;  // Fallback home directory for tests
#ifndef _WIN32
  std::optional<mode_t> ray_dir_mode_;
#endif
};

TEST_F(AuthenticationTokenLoaderTest, TestLoadFromEnvVariable) {
  // Set token in environment variable
  set_env_var("RAY_AUTH_TOKEN", "test-token-from-env");

  // Create a new instance to avoid cached state
  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt = loader.GetToken();

  ASSERT_TRUE(token_opt != nullptr);
  AuthenticationToken expected("test-token-from-env");
  EXPECT_TRUE(token_opt->Equals(expected));
  EXPECT_TRUE(loader.GetToken() != nullptr);
}

TEST_F(AuthenticationTokenLoaderTest, TestLoadFromEnvPath) {
  // Create a temporary token file
  std::string temp_token_path = get_temp_token_path();
  write_token_file(temp_token_path, "test-token-from-file");

  // Set path in environment variable
  set_env_var("RAY_AUTH_TOKEN_PATH", temp_token_path.c_str());

  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt = loader.GetToken();

  ASSERT_TRUE(token_opt != nullptr);
  AuthenticationToken expected("test-token-from-file");
  EXPECT_TRUE(token_opt->Equals(expected));
  EXPECT_TRUE(loader.GetToken() != nullptr);

  // Clean up
  remove(temp_token_path.c_str());
}

TEST_F(AuthenticationTokenLoaderTest, TestLoadFromDefaultPath) {
  // Create directory and token file in default location
  ensure_ray_dir_exists();
  write_token_file(default_token_path_, "test-token-from-default");

  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt = loader.GetToken();

  ASSERT_TRUE(token_opt != nullptr);
  AuthenticationToken expected("test-token-from-default");
  EXPECT_TRUE(token_opt->Equals(expected));
  EXPECT_TRUE(loader.GetToken() != nullptr);
}

// Parametrized test for token loading precedence: env var > user-specified file > default
// file

struct TokenSourceConfig {
  bool set_env = false;
  bool set_file = false;
  bool set_default = false;
  std::string expected_token;
  std::string env_token = "token-from-env";
  std::string file_token = "token-from-path";
  std::string default_token = "token-from-default";
};

class AuthenticationTokenLoaderPrecedenceTest
    : public AuthenticationTokenLoaderTest,
      public ::testing::WithParamInterface<TokenSourceConfig> {};

INSTANTIATE_TEST_SUITE_P(TokenPrecedenceCases,
                         AuthenticationTokenLoaderPrecedenceTest,
                         ::testing::Values(
                             // All set: env should win
                             TokenSourceConfig{true, true, true, "token-from-env"},
                             // File and default file set: file should win
                             TokenSourceConfig{false, true, true, "token-from-path"},
                             // Only default file set
                             TokenSourceConfig{
                                 false, false, true, "token-from-default"}));

TEST_P(AuthenticationTokenLoaderPrecedenceTest, Precedence) {
  const auto &param = GetParam();

  // Optionally set environment variable
  if (param.set_env) {
    set_env_var("RAY_AUTH_TOKEN", param.env_token.c_str());
  } else {
    unset_env_var("RAY_AUTH_TOKEN");
  }

  // Optionally create file and set path
  std::string temp_token_path = get_temp_token_path();
  if (param.set_file) {
    write_token_file(temp_token_path, param.file_token);
    set_env_var("RAY_AUTH_TOKEN_PATH", temp_token_path.c_str());
  } else {
    unset_env_var("RAY_AUTH_TOKEN_PATH");
  }

  // Optionally create default file
  ensure_ray_dir_exists();
  if (param.set_default) {
    write_token_file(default_token_path_, param.default_token);
  } else {
    remove(default_token_path_.c_str());
  }

  // Always create a new instance to avoid cached state
  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt = loader.GetToken();

  ASSERT_TRUE(token_opt != nullptr);
  AuthenticationToken expected(param.expected_token);
  EXPECT_TRUE(token_opt->Equals(expected));

  // Clean up token file if it was written
  if (param.set_file) {
    remove(temp_token_path.c_str());
  }
  // Clean up default file if it was written
  if (param.set_default) {
    remove(default_token_path_.c_str());
  }
}

TEST_F(AuthenticationTokenLoaderTest, TestNoTokenFoundWhenAuthDisabled) {
  // Disable auth for this specific test
  RayConfig::instance().initialize(R"({"AUTH_MODE": "disabled"})");
  AuthenticationTokenLoader::instance().ResetCache();

  // No token set anywhere, but auth is disabled
  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt = loader.GetToken();

  EXPECT_TRUE(token_opt == nullptr);
  EXPECT_TRUE(loader.GetToken() == nullptr);

  // Re-enable for other tests
  RayConfig::instance().initialize(R"({"AUTH_MODE": "token"})");
}

TEST_F(AuthenticationTokenLoaderTest, TestErrorWhenAuthEnabledButNoToken) {
  // Token auth is already enabled in SetUp()
  // No token exists, should trigger RAY_CHECK failure
  EXPECT_DEATH(
      {
        auto &loader = AuthenticationTokenLoader::instance();
        loader.GetToken();
      },
      "it has no token or the cluster has token authentication disabled.*run `ray "
      "get-auth-token` on the head node.*set RAY_AUTH_MODE=disabled");
}

TEST_F(AuthenticationTokenLoaderTest, TestCaching) {
  // Set token in environment
  set_env_var("RAY_AUTH_TOKEN", "cached-token");

  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt1 = loader.GetToken();

  // Change environment variable (shouldn't affect cached value)
  set_env_var("RAY_AUTH_TOKEN", "new-token");
  auto token_opt2 = loader.GetToken();

  // Should still return the cached token
  ASSERT_TRUE(token_opt1 != nullptr);
  ASSERT_TRUE(token_opt2 != nullptr);
  EXPECT_TRUE(token_opt1->Equals(*token_opt2));
  AuthenticationToken expected("cached-token");
  EXPECT_TRUE(token_opt2->Equals(expected));
}

TEST_F(AuthenticationTokenLoaderTest, TestWhitespaceHandling) {
  // Create token file with whitespace
  ensure_ray_dir_exists();
  write_token_file(default_token_path_, "  token-with-spaces  \n\t");

  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt = loader.GetToken();

  // Whitespace should be trimmed
  ASSERT_TRUE(token_opt != nullptr);
  AuthenticationToken expected("token-with-spaces");
  EXPECT_TRUE(token_opt->Equals(expected));
}

std::string ReadWholeFile(const std::string &path) {
  std::ifstream file(path);
  return std::string(std::istreambuf_iterator<char>(file),
                     std::istreambuf_iterator<char>());
}

TEST_F(AuthenticationTokenLoaderTest, TestCreateTokenIfMissingWritesOwnerOnlyToken) {
  ensure_ray_dir_exists();

  EXPECT_EQ(AuthenticationTokenLoader::instance().CreateTokenIfMissing(), "");

  std::string token = ReadWholeFile(default_token_path_);
  EXPECT_EQ(token.size(), 64);
  EXPECT_TRUE(std::all_of(token.begin(), token.end(), [](char c) {
    return std::isdigit(static_cast<unsigned char>(c)) || (c >= 'a' && c <= 'f');
  }));
#ifndef _WIN32
  struct stat file_stat;
  ASSERT_EQ(stat(default_token_path_.c_str(), &file_stat), 0);
  EXPECT_EQ(file_stat.st_mode & 0777, 0600);
#endif
  auto loaded = AuthenticationTokenLoader::instance().GetToken(/*ignore_auth_mode=*/true);
  ASSERT_TRUE(loaded != nullptr);
  EXPECT_TRUE(loaded->Equals(AuthenticationToken(token)));
}

TEST_F(AuthenticationTokenLoaderTest, TestCreateTokenIfMissingKeepsExistingToken) {
  ensure_ray_dir_exists();
  const std::string content = "\n  \nexisting-token\n";
  write_token_file(default_token_path_, content);

  EXPECT_EQ(AuthenticationTokenLoader::instance().CreateTokenIfMissing(), "");

  EXPECT_EQ(ReadWholeFile(default_token_path_), content);
}

#ifndef _WIN32
TEST_F(AuthenticationTokenLoaderTest, TestLoadRestrictsWorldReadableDefaultToken) {
  ensure_ray_dir_exists();
  write_token_file(default_token_path_, "existing-token");
  ASSERT_EQ(chmod(default_token_path_.c_str(), 0644), 0);

  auto loaded = AuthenticationTokenLoader::instance().GetToken();

  ASSERT_TRUE(loaded != nullptr);
  EXPECT_TRUE(loaded->Equals(AuthenticationToken("existing-token")));
  struct stat file_stat;
  ASSERT_EQ(stat(default_token_path_.c_str(), &file_stat), 0);
  EXPECT_EQ(file_stat.st_mode & 0777, 0600);
}

TEST_F(AuthenticationTokenLoaderTest, TestLoadRestrictsWorldReadableRayDir) {
  ensure_ray_dir_exists();
  write_token_file(default_token_path_, "existing-token");
  const std::string ray_dir = test_home_dir_ + "/.ray";
  ASSERT_EQ(chmod(ray_dir.c_str(), 0755), 0);

  ASSERT_TRUE(AuthenticationTokenLoader::instance().GetToken() != nullptr);

  struct stat dir_stat;
  ASSERT_EQ(stat(ray_dir.c_str(), &dir_stat), 0);
  EXPECT_EQ(dir_stat.st_mode & 0777, 0700);
}

TEST_F(AuthenticationTokenLoaderTest, TestLoadLeavesRayDirAloneWithoutToken) {
  ensure_ray_dir_exists();
  const std::string ray_dir = test_home_dir_ + "/.ray";
  ASSERT_EQ(chmod(ray_dir.c_str(), 0755), 0);

  EXPECT_TRUE(AuthenticationTokenLoader::instance().GetToken(/*ignore_auth_mode=*/true) ==
              nullptr);

  struct stat dir_stat;
  ASSERT_EQ(stat(ray_dir.c_str(), &dir_stat), 0);
  EXPECT_EQ(dir_stat.st_mode & 0777, 0755);
}

TEST_F(AuthenticationTokenLoaderTest, TestLoadLeavesDefaultTokenAloneWithEnvToken) {
  ensure_ray_dir_exists();
  write_token_file(default_token_path_, "default-token");
  ASSERT_EQ(chmod(default_token_path_.c_str(), 0644), 0);
  set_env_var("RAY_AUTH_TOKEN", "test-token-from-env");

  ASSERT_TRUE(AuthenticationTokenLoader::instance().GetToken() != nullptr);

  struct stat file_stat;
  ASSERT_EQ(stat(default_token_path_.c_str(), &file_stat), 0);
  EXPECT_EQ(file_stat.st_mode & 0777, 0644);
}

TEST_F(AuthenticationTokenLoaderTest, TestLoadLeavesTokenPathFileModeAlone) {
  ensure_ray_dir_exists();
  const std::string ray_dir = test_home_dir_ + "/.ray";
  ASSERT_EQ(chmod(ray_dir.c_str(), 0755), 0);
  std::string temp_token_path = get_temp_token_path();
  write_token_file(temp_token_path, "test-token-from-file");
  ASSERT_EQ(chmod(temp_token_path.c_str(), 0644), 0);
  set_env_var("RAY_AUTH_TOKEN_PATH", temp_token_path.c_str());

  ASSERT_TRUE(AuthenticationTokenLoader::instance().GetToken() != nullptr);

  struct stat file_stat;
  ASSERT_EQ(stat(temp_token_path.c_str(), &file_stat), 0);
  EXPECT_EQ(file_stat.st_mode & 0777, 0644);
  ASSERT_EQ(stat(ray_dir.c_str(), &file_stat), 0);
  EXPECT_EQ(file_stat.st_mode & 0777, 0755);
  remove(temp_token_path.c_str());
}
#endif

TEST_F(AuthenticationTokenLoaderTest, TestCreateTokenIfMissingReplacesBlankFile) {
  ensure_ray_dir_exists();
  write_token_file(default_token_path_, " \n\t\n");

  EXPECT_EQ(AuthenticationTokenLoader::instance().CreateTokenIfMissing(), "");

  EXPECT_EQ(ReadWholeFile(default_token_path_).size(), 64);
}

TEST_F(AuthenticationTokenLoaderTest, TestCreateTokenIfMissingReportsBadTokenPath) {
  set_env_var("RAY_AUTH_TOKEN_PATH", "/nonexistent/ray_test_token");

  EXPECT_NE(AuthenticationTokenLoader::instance().CreateTokenIfMissing().find(
                "/nonexistent/ray_test_token"),
            std::string::npos);
  EXPECT_FALSE(std::ifstream(default_token_path_).good());
}

TEST_F(AuthenticationTokenLoaderTest, TestFirstNonBlankLine) {
  ensure_ray_dir_exists();
  write_token_file(default_token_path_, "\n  \n token-after-blank-lines \nsecond-line\n");

  auto &loader = AuthenticationTokenLoader::instance();
  auto token_opt = loader.GetToken();

  ASSERT_TRUE(token_opt != nullptr);
  AuthenticationToken expected("token-after-blank-lines");
  EXPECT_TRUE(token_opt->Equals(expected));
}

TEST_F(AuthenticationTokenLoaderTest, TestIgnoreAuthModeGetToken) {
  // Disable auth mode
  RayConfig::instance().initialize(R"({"AUTH_MODE": "disabled"})");
  AuthenticationTokenLoader::instance().ResetCache();

  // Set token in environment
  set_env_var("RAY_AUTH_TOKEN", "test-token-ignore-auth");

  auto &loader = AuthenticationTokenLoader::instance();

  // Without ignore_auth_mode, should return nullptr (auth is disabled)
  auto token_opt_no_ignore = loader.GetToken();
  EXPECT_TRUE(token_opt_no_ignore == nullptr);

  // Reset cache to test ignore_auth_mode
  loader.ResetCache();

  // With ignore_auth_mode=true, should load token despite auth being disabled
  auto token_opt_ignore = loader.GetToken(true);
  ASSERT_TRUE(token_opt_ignore != nullptr);
  AuthenticationToken expected("test-token-ignore-auth");
  EXPECT_TRUE(token_opt_ignore->Equals(expected));

  // Re-enable auth for other tests
  RayConfig::instance().initialize(R"({"AUTH_MODE": "token"})");
}

TEST_F(AuthenticationTokenLoaderTest, TestJWTExpiration) {
  // Enable K8s token auth
  RayConfig::instance().initialize(
      R"({"AUTH_MODE": "token", "ENABLE_K8S_TOKEN_AUTH": true})");
  AuthenticationTokenLoader::instance().ResetCache();

  // Create a JWT with expiration time buffer (300) + 1 seconds
  auto now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  int64_t exp = now + 301;

  std::string header =
      "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0";  // {"alg":"none","typ":"JWT"}
  std::string payload_json = "{\"exp\":" + std::to_string(exp) + "}";
  std::string payload;
  absl::Base64Escape(payload_json, &payload);
  std::replace(payload.begin(), payload.end(), '+', '-');
  std::replace(payload.begin(), payload.end(), '/', '_');
  payload.erase(std::remove(payload.begin(), payload.end(), '='), payload.end());

  std::string jwt = header + "." + payload + ".signature";

  set_env_var("RAY_AUTH_TOKEN", jwt.c_str());

  auto &loader = AuthenticationTokenLoader::instance();
  auto token1 = loader.GetToken();
  ASSERT_TRUE(token1 != nullptr);
  EXPECT_EQ(token1->GetRawValue(), jwt);

  // Wait for it to expire
  std::this_thread::sleep_for(std::chrono::seconds(2));

  // Next call should revoke and reload. Change the env var to verify it reloads.
  set_env_var("RAY_AUTH_TOKEN", "new-token");

  auto token2 = loader.GetToken();
  ASSERT_TRUE(token2 != nullptr);
  EXPECT_EQ(token2->GetRawValue(), "new-token");

  // Re-enable auth for other tests
  RayConfig::instance().initialize(
      R"({"AUTH_MODE": "token", "ENABLE_K8S_TOKEN_AUTH": false})");
}

TEST_F(AuthenticationTokenLoaderTest, TestK8sTokenAuthWithAuthDisabledFails) {
  RayConfig::instance().initialize(
      R"({"AUTH_MODE": "disabled", "ENABLE_K8S_TOKEN_AUTH": true})");
  AuthenticationTokenLoader::instance().ResetCache();

  EXPECT_DEATH(AuthenticationTokenLoader::instance().GetToken(),
               "Kubernetes token authentication \\(ENABLE_K8S_TOKEN_AUTH\\) requires "
               "RAY_AUTH_MODE=token");

  RayConfig::instance().initialize(
      R"({"AUTH_MODE": "token", "ENABLE_K8S_TOKEN_AUTH": false})");
}

// SHA-256 hex digests of "tok-a", "tok-b" and "cluster-token".
constexpr char kTokASha256[] =
    "4f66a4283f8bc9768c3cb97fd06d267b79315aee941c9c1727b9354509242ffe";
constexpr char kTokBSha256[] =
    "efa1cd32d437a4dd30463a379503cadfb2b13481660f6345110f3bde01f2e773";
constexpr char kClusterTokenSha256[] =
    "3d2cc85c4b0476e14576a3969f154bd5524b15286f396e35ed94910c26dd1815";

std::string Entry(const std::string &name,
                  const std::string &role,
                  const std::string &sha256) {
  return R"({"name": ")" + name + R"(", "role": ")" + role + R"(", "token_sha256": ")" +
         sha256 + R"("})";
}

std::string File(const std::string &entries) {
  return R"({"tokens": [)" + entries + "]}";
}

TEST(ParseAdditionalTokensTest, MapsEachRoleToItsScope) {
  auto result =
      ParseAdditionalTokens(File(Entry("operator", "kuberay", kTokASha256) + "," +
                                 Entry("podmonitor", "metrics", kTokBSha256)),
                            AuthenticationToken("cluster-token"));

  ASSERT_FALSE(result.hasError()) << result.error_message;
  ASSERT_EQ(result.tokens.size(), 2);
  EXPECT_EQ(result.tokens[0].name, "operator");
  EXPECT_EQ(result.tokens[0].scope, AuthenticationScope::kFullAccess);
  EXPECT_TRUE(result.tokens[0].MatchesDigest(TokenSha256("tok-a")));
  EXPECT_FALSE(result.tokens[0].MatchesDigest(TokenSha256("tok-b")));
  EXPECT_EQ(result.tokens[1].name, "podmonitor");
  EXPECT_EQ(result.tokens[1].scope, AuthenticationScope::kMetrics);
  EXPECT_TRUE(result.tokens[1].MatchesDigest(TokenSha256("tok-b")));
}

TEST(ParseAdditionalTokensTest, RejectsInvalidConfig) {
  struct Case {
    std::string json;
    std::string expected_error_substring;
  };
  const std::string upper_hex = absl::AsciiStrToUpper(kTokASha256);
  const std::vector<Case> cases = {
      {"not json", "not valid JSON"},
      {R"([])", "must be a JSON object"},
      {R"({})", "\"tokens\""},
      {R"({"tokens": {}})", "\"tokens\""},
      {R"({"tokens": []})", "no tokens"},
      {R"({"tokens": [], "extra": 1})", "unknown key"},
      {R"({"tokens": ["x"]})", "\"token_sha256\""},
      {File(R"({"role": "metrics", "token_sha256": ")" + std::string(kTokASha256) +
            R"("})"),
       "\"name\""},
      {File(R"({"name": "a", "token_sha256": ")" + std::string(kTokASha256) + R"("})"),
       "\"role\""},
      {File(R"({"name": "a", "role": "metrics"})"), "\"token_sha256\""},
      {File(R"({"name": "a", "role": "metrics", "token": "tok-a"})"),
       "unknown key \"token\""},
      {File(Entry("", "metrics", kTokASha256)), "\"name\""},
      {File(Entry("a", "metrics", "abc")), "64 lowercase hex"},
      {File(Entry("a", "metrics", upper_hex)), "64 lowercase hex"},
      {File(Entry("a", "metric", kTokASha256)), "\"a\") has an unknown role"},
      {File(Entry("a", "full-access", kTokASha256)), "\"a\") has an unknown role"},
      {File(R"({"name": "a", "scope": "metrics", "token_sha256": ")" +
            std::string(kTokASha256) + R"("})"),
       "an unknown key"},
      {File(Entry("a", "metrics", kTokASha256) + "," +
            Entry("a", "metrics", kTokBSha256)),
       "duplicate name \"a\""},
      {File(Entry("a", "metrics", kTokASha256) + "," +
            Entry("b", "metrics", kTokASha256)),
       "same token as \"a\""},
      {File(Entry("a", "metrics", kClusterTokenSha256)),
       "\"a\" matches this process's own token"},
  };
  for (const auto &c : cases) {
    auto result = ParseAdditionalTokens(c.json, AuthenticationToken("cluster-token"));
    EXPECT_TRUE(result.hasError()) << c.json;
    EXPECT_TRUE(result.tokens.empty()) << c.json;
    EXPECT_NE(result.error_message.find(c.expected_error_substring), std::string::npos)
        << c.json << " -> " << result.error_message;
    EXPECT_EQ(result.error_message.find("cluster-token"), std::string::npos)
        << c.json << " -> " << result.error_message;
  }
}

TEST(ParseAdditionalTokensTest, RejectsTheHashOfAnEmptyToken) {
  // SHA-256 of "", which `printf %s "$TOKEN" | sha256sum` prints for an empty $TOKEN.
  auto result = ParseAdditionalTokens(
      File(Entry("a",
                 "kuberay",
                 "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")),
      AuthenticationToken("cluster-token"));
  EXPECT_TRUE(result.hasError());
  EXPECT_NE(result.error_message.find("\"a\""), std::string::npos)
      << result.error_message;
  EXPECT_NE(result.error_message.find("empty token"), std::string::npos)
      << result.error_message;
}

TEST(ParseAdditionalTokensTest, RejectsDuplicateKeys) {
  const std::vector<std::string> files = {
      File(R"({"name": "a", "role": "metrics", "role": "kuberay", "token_sha256": ")" +
           std::string(kTokASha256) + R"("})"),
      R"({"tokens": [], "tokens": [)" + Entry("a", "metrics", kTokASha256) + "]}",
  };
  for (const auto &file : files) {
    auto result = ParseAdditionalTokens(file, AuthenticationToken("cluster-token"));
    EXPECT_TRUE(result.hasError()) << file;
    EXPECT_NE(result.error_message.find("duplicate key"), std::string::npos)
        << result.error_message;
  }
}

TEST(ParseAdditionalTokensTest, ErrorsNeverEchoUserSuppliedValues) {
  const std::string secret = "raw-token-pasted-by-mistake";
  const std::vector<std::string> files = {
      File(Entry("a", secret, kTokASha256)),
      File(R"({"name": "a", "role": "metrics", ")" + secret +
           R"(": "x", "token_sha256": ")" + std::string(kTokASha256) + R"("})"),
      R"({"tokens": [], ")" + secret + R"(": 1})",
  };
  for (const auto &file : files) {
    auto result = ParseAdditionalTokens(file, AuthenticationToken("cluster-token"));
    EXPECT_TRUE(result.hasError()) << file;
    EXPECT_EQ(result.error_message.find(secret), std::string::npos)
        << result.error_message;
  }
}

TEST(ParseAdditionalTokensTest, RawTokenKeyErrorPointsToTokenSha256) {
  auto result =
      ParseAdditionalTokens(File(R"({"name": "a", "role": "metrics", "token": "tok-a"})"),
                            AuthenticationToken("cluster-token"));
  EXPECT_NE(result.error_message.find("token_sha256"), std::string::npos)
      << result.error_message;
  EXPECT_EQ(result.error_message.find("tok-a"), std::string::npos)
      << result.error_message;
}

TEST_F(AuthenticationTokenLoaderTest, AdditionalTokensUnsetMeansNone) {
  set_env_var("RAY_AUTH_TOKEN", "cluster-token");
  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  ASSERT_FALSE(result->hasError());
  EXPECT_TRUE(result->tokens.empty());
}

TEST_F(AuthenticationTokenLoaderTest, AdditionalTokensLoadFromFile) {
  set_env_var("RAY_AUTH_TOKEN", "cluster-token");
  const std::string path = get_temp_token_path() + "_additional.json";
  write_token_file(path, File(Entry("pm", "metrics", kTokBSha256)));
  set_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH", path.c_str());

  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  ASSERT_FALSE(result->hasError()) << result->error_message;
  ASSERT_EQ(result->tokens.size(), 1);
  EXPECT_EQ(result->tokens[0].name, "pm");

  unset_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
  remove(path.c_str());
}

TEST_F(AuthenticationTokenLoaderTest, AdditionalTokensLoadFromDefaultPath) {
  set_env_var("RAY_AUTH_TOKEN", "cluster-token");
  ensure_ray_dir_exists();
  write_token_file(default_additional_tokens_path(),
                   File(Entry("operator", "kuberay", kTokASha256)));

  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  ASSERT_FALSE(result->hasError()) << result->error_message;
  ASSERT_EQ(result->tokens.size(), 1);
  EXPECT_EQ(result->tokens[0].name, "operator");
}

TEST_F(AuthenticationTokenLoaderTest, AdditionalTokensPathOverridesDefaultPath) {
  set_env_var("RAY_AUTH_TOKEN", "cluster-token");
  ensure_ray_dir_exists();
  write_token_file(default_additional_tokens_path(),
                   File(Entry("from-default", "kuberay", kTokASha256)));
  const std::string path = get_temp_token_path() + "_additional.json";
  write_token_file(path, File(Entry("from-env", "metrics", kTokBSha256)));
  set_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH", path.c_str());

  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  ASSERT_FALSE(result->hasError()) << result->error_message;
  ASSERT_EQ(result->tokens.size(), 1);
  EXPECT_EQ(result->tokens[0].name, "from-env");
  remove(path.c_str());
}

TEST_F(AuthenticationTokenLoaderTest, InvalidDefaultAdditionalTokensFileIsAnError) {
  set_env_var("RAY_AUTH_TOKEN", "cluster-token");
  ensure_ray_dir_exists();
  write_token_file(default_additional_tokens_path(), "not json");

  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  EXPECT_TRUE(result->hasError());
  EXPECT_NE(result->error_message.find(default_additional_tokens_path()),
            std::string::npos)
      << result->error_message;
}

#ifndef _WIN32
TEST_F(AuthenticationTokenLoaderTest, DefaultAdditionalTokensFileIsRestrictedToOwner) {
  set_env_var("RAY_AUTH_TOKEN", "cluster-token");
  ensure_ray_dir_exists();
  const std::string path = default_additional_tokens_path();
  write_token_file(path, File(Entry("operator", "kuberay", kTokASha256)));
  chmod(path.c_str(), 0644);

  ASSERT_FALSE(AuthenticationTokenLoader::instance().GetAdditionalTokens()->hasError());
  struct stat file_stat;
  ASSERT_EQ(stat(path.c_str(), &file_stat), 0);
  EXPECT_EQ(file_stat.st_mode & 0777, 0600);
}
#endif

TEST_F(AuthenticationTokenLoaderTest, AdditionalTokensUnreadableFileIsAnError) {
  set_env_var("RAY_AUTH_TOKEN", "cluster-token");
  set_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH", "/nonexistent/ray_additional.json");

  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  EXPECT_TRUE(result->hasError());
  EXPECT_NE(result->error_message.find("RAY_AUTH_ADDITIONAL_TOKENS_PATH"),
            std::string::npos);

  unset_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
}

TEST_F(AuthenticationTokenLoaderTest, AdditionalTokensIgnoredWithK8sTokenAuth) {
  RayConfig::instance().initialize(
      R"({"AUTH_MODE": "token", "ENABLE_K8S_TOKEN_AUTH": true})");
  set_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH", "/nonexistent/ray_additional.json");

  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  EXPECT_FALSE(result->hasError());
  EXPECT_TRUE(result->tokens.empty());

  unset_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
  RayConfig::instance().initialize(
      R"({"AUTH_MODE": "token", "ENABLE_K8S_TOKEN_AUTH": false})");
}

TEST_F(AuthenticationTokenLoaderTest, AdditionalTokensIgnoredWhenAuthDisabled) {
  RayConfig::instance().initialize(R"({"AUTH_MODE": "disabled"})");
  set_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH", "/nonexistent/ray_additional.json");

  auto result = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  EXPECT_FALSE(result->hasError());
  EXPECT_TRUE(result->tokens.empty());

  unset_env_var("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
}

}  // namespace rpc
}  // namespace ray
