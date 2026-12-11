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
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "absl/strings/ascii.h"
#include "absl/strings/escaping.h"
#include "absl/strings/str_split.h"
#include "nlohmann/json.hpp"
#include "openssl/mem.h"
#include "openssl/rand.h"
#include "openssl/sha.h"
#include "ray/common/constants.h"
#include "ray/common/ray_config.h"
#include "ray/rpc/authentication/authentication_mode.h"
#include "ray/rpc/authentication/k8s_constants.h"
#include "ray/util/logging.h"

#ifdef _WIN32
#include <Windows.h>  // Force inclusion of WinGDI here to resolve name conflict
#else
#include <fcntl.h>
#include <pwd.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#endif

namespace ray {
namespace rpc {

namespace {

#ifndef _WIN32
// fchmod on the opened fd, not chmod on the path, so a swapped path can't redirect it.
// Leaves alone a path owned by another user, e.g. a root-owned home in a container.
void RestrictToOwner(int fd,
                     const std::string &path,
                     mode_t owner_mode,
                     const std::string &consequence) {
  struct stat path_stat;
  if (fstat(fd, &path_stat) != 0 || path_stat.st_uid != getuid() ||
      (path_stat.st_mode & 0077) == 0) {
    return;
  }
  char old_mode[8];
  std::snprintf(old_mode,
                sizeof(old_mode),
                "%04o",
                static_cast<unsigned int>(path_stat.st_mode & 0777));
  char new_mode[8];
  std::snprintf(
      new_mode, sizeof(new_mode), "%04o", static_cast<unsigned int>(owner_mode));
  std::string failure;
  if (fchmod(fd, owner_mode) != 0) {
    failure = std::strerror(errno);
  } else if (fstat(fd, &path_stat) != 0 || (path_stat.st_mode & 0077) != 0) {
    // Some filesystems (WSL /mnt/c, CIFS, FAT mounted with `quiet`) accept fchmod
    // without changing the mode.
    failure = "the filesystem kept the old mode";
  }
  if (failure.empty()) {
    RAY_LOG(WARNING) << "Changed the mode of " << path << " from " << old_mode << " to "
                     << new_mode << " because other users could access it."
                     << consequence;
  } else {
    RAY_LOG(WARNING) << path << " has mode " << old_mode
                     << ", so other users can access it, and changing it failed: "
                     << failure << ". Run `chmod " << new_mode << " " << path << "`."
                     << consequence;
  }
}
#endif

// Ray 2.59.0 and earlier left ~/.ray and ~/.ray/auth_token with the umask's modes
// (often 0755/0644), and an upgrade keeps them. Only default paths: a file an
// environment variable names may be shared on purpose, and a Kubernetes projected token
// is read-only.
void RestrictDefaultTokenPathToOwner(const std::string &token_path,
                                     const std::string &consequence) {
#ifndef _WIN32
  const int token_fd = open(token_path.c_str(), O_RDONLY | O_CLOEXEC);
  if (token_fd < 0) {
    return;
  }
  const std::string token_dir = std::filesystem::path(token_path).parent_path().string();
  const int dir_fd = open(token_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dir_fd >= 0) {
    RestrictToOwner(dir_fd, token_dir, 0700, "");
    close(dir_fd);
  }
  RestrictToOwner(token_fd, token_path, 0600, consequence);
  close(token_fd);
#endif
}

}  // namespace

// Keep in sync with K8S_TOKEN_AUTH_REQUIRES_TOKEN_MODE_ERROR_MESSAGE in
// python/ray/_private/authentication/authentication_constants.py.
constexpr const char *kK8sTokenAuthRequiresTokenModeErrorMessage =
    "Kubernetes token authentication (ENABLE_K8S_TOKEN_AUTH) requires "
    "RAY_AUTH_MODE=token. Set RAY_AUTH_MODE=token, or turn off "
    "ENABLE_K8S_TOKEN_AUTH to run with auth disabled.";

std::optional<std::chrono::system_clock::time_point>
AuthenticationTokenLoader::GetJWTTokenExpiration(const std::string &token) {
  std::vector<std::string> parts = absl::StrSplit(token, '.');
  if (parts.size() != 3) {
    RAY_LOG(WARNING) << "Invalid JWT token format.";
    return std::nullopt;
  }

  std::string payload;
  if (!absl::WebSafeBase64Unescape(parts[1], &payload)) {
    RAY_LOG(WARNING) << "Unable to base64 decode JWT token.";
    return std::nullopt;
  }

  try {
    auto json = nlohmann::json::parse(payload);
    if (json.contains("exp") && json["exp"].is_number()) {
      int64_t exp = json["exp"].get<int64_t>();
      return std::chrono::system_clock::from_time_t(exp) -
             std::chrono::seconds(ray::rpc::k8s::kRaySATokenExpirationBufferSeconds);
    }
  } catch (...) {
    return std::nullopt;
  }

  return std::chrono::system_clock::now() +
         std::chrono::seconds(ray::rpc::k8s::kRaySATokenDefaultTTLSeconds);
}

AuthenticationTokenLoader &AuthenticationTokenLoader::instance() {
  static AuthenticationTokenLoader instance;
  return instance;
}

std::shared_ptr<const AuthenticationToken> AuthenticationTokenLoader::GetToken(
    bool ignore_auth_mode) {
  // Every Ray process loads its token at startup, so this fails each one. A user
  // config error, so no RAY_CHECK, whose message calls it a bug in Ray.
  if (IsK8sTokenAuthEnabled() && GetAuthenticationMode() != AuthenticationMode::TOKEN) {
    RAY_LOG(FATAL) << kK8sTokenAuthRequiresTokenModeErrorMessage;
  }
  absl::MutexLock lock(&token_mutex_);

  // If k8s token auth is enabled, revoke cached token as Kubelet
  // will expire and auto rotate new service account tokens every hour by default.
  // Use 5 minutes as a default as users can configure the expiration time.
  if (IsK8sTokenAuthEnabled()) {
    if (cached_token_ && cached_token_expiration_time_ &&
        std::chrono::system_clock::now() >= cached_token_expiration_time_) {
      cached_token_ = nullptr;
    }
  }

  // If already loaded, return cached value
  if (cached_token_) {
    return cached_token_;
  }

  // If token auth is not enabled, return std::nullopt (unless ignoring auth mode)
  if (!ignore_auth_mode && GetAuthenticationMode() != AuthenticationMode::TOKEN) {
    return nullptr;
  }

  // Token auth is enabled (or we're ignoring auth mode), try to load from sources
  TokenLoadResult result = TryLoadTokenFromSources();

  // If there was an error loading (e.g., RAY_AUTH_TOKEN_PATH set but file missing), crash
  RAY_CHECK(!result.hasError()) << result.error_message;

  // If no token found and auth is enabled, fail with RAY_CHECK
  bool has_token = result.token.has_value() && !result.token->empty();
  RAY_CHECK(has_token || ignore_auth_mode) << kTokenAuthErrorMessage;

  // Cache and return the loaded token
  if (has_token) {
    cached_token_ = std::make_shared<const AuthenticationToken>(std::move(*result.token));
    if (IsK8sTokenAuthEnabled()) {
      cached_token_expiration_time_ = GetJWTTokenExpiration(cached_token_->GetRawValue());
    }
  }
  return cached_token_;
}

TokenLoadResult AuthenticationTokenLoader::TryLoadToken(bool ignore_auth_mode) {
  absl::MutexLock lock(&token_mutex_);
  TokenLoadResult result;

  // If k8s token auth is enabled, revoke cached token as Kubelet
  // will expire and auto rotate new service account tokens every hour by default.
  // Use 5 minutes as a default as users can configure the expiration time.
  if (IsK8sTokenAuthEnabled()) {
    if (cached_token_ && cached_token_expiration_time_ &&
        std::chrono::system_clock::now() >= cached_token_expiration_time_) {
      cached_token_ = nullptr;
    }
  }

  // If already loaded, return cached value
  if (cached_token_) {
    result.token = *cached_token_;  // Copy from shared_ptr
    return result;
  }

  // If auth is disabled, return nullopt (no token needed)
  if (!ignore_auth_mode && GetAuthenticationMode() != AuthenticationMode::TOKEN) {
    result.token = std::nullopt;
    return result;
  }

  // Token auth is enabled, try to load from sources
  result = TryLoadTokenFromSources();
  if (result.hasError()) {
    return result;  // Propagate error
  }

  bool has_token = result.token.has_value() && !result.token->empty();
  if (!has_token && ignore_auth_mode) {
    result.token = std::nullopt;
    return result;
  } else if (!has_token) {
    result.error_message = kTokenAuthErrorMessage;
    return result;
  }
  // Cache and return success
  cached_token_ = std::make_shared<const AuthenticationToken>(std::move(*result.token));
  if (IsK8sTokenAuthEnabled()) {
    cached_token_expiration_time_ = GetJWTTokenExpiration(cached_token_->GetRawValue());
  }
  result.token = *cached_token_;  // Copy back for return
  return result;
}

TokenLoadResult AuthenticationTokenLoader::TryLoadTokenFromSources() {
  TokenLoadResult result;

  // Precedence 1: RAY_AUTH_TOKEN environment variable
  const char *env_token = std::getenv("RAY_AUTH_TOKEN");
  if (env_token != nullptr) {
    std::string token_str(env_token);
    if (!token_str.empty()) {
      RAY_LOG(DEBUG) << "Loaded authentication token from RAY_AUTH_TOKEN environment "
                        "variable";
      result.token = AuthenticationToken(TrimWhitespace(token_str));
      return result;
    }
  }

  // Precedence 2: RAY_AUTH_TOKEN_PATH environment variable
  const char *env_token_path = std::getenv("RAY_AUTH_TOKEN_PATH");
  if (env_token_path != nullptr) {
    std::string path_str(env_token_path);
    if (!path_str.empty()) {
      std::string token_str = TrimWhitespace(ReadTokenFromFile(path_str));
      if (token_str.empty()) {
        // Return error message instead of crashing
        result.error_message =
            "RAY_AUTH_TOKEN_PATH is set but file cannot be opened or is empty: " +
            path_str;
        return result;
      }
      RAY_LOG(DEBUG) << "Loaded authentication token from file (RAY_AUTH_TOKEN_PATH): "
                     << path_str;
      result.token = AuthenticationToken(token_str);
      return result;
    }
  }

  // Precedence 3 (ENABLE_K8S_TOKEN_AUTH only): Load Ray service account token in
  // /var/run/secrets/ray.io/serviceaccount/token
  if (IsK8sTokenAuthEnabled()) {
    const std::string k8s_token_path(k8s::kRaySaTokenPath);
    std::string token_str = TrimWhitespace(ReadTokenFromFile(k8s_token_path));
    if (!token_str.empty()) {
      RAY_LOG(DEBUG)
          << "Loaded authentication token from Kubernetes service account path: "
          << k8s_token_path;
      result.token = AuthenticationToken(token_str);
      return result;
    }
    RAY_LOG(DEBUG) << "Kubernetes service account token not found or empty at: "
                   << k8s_token_path;
  }

  // Precedence 4: Default token path ~/.ray/auth_token
  std::string default_path = GetDefaultTokenPath();
  RestrictDefaultTokenPathToOwner(
      default_path,
      " Other users may have read the Ray authentication token in it. To rotate "
      "it, stop Ray, delete " +
          default_path +
          ", run `ray get-auth-token --generate`, and copy the new token "
          "to every node and client that used the old one before starting "
          "Ray again.");
  std::string token_str = TrimWhitespace(ReadTokenFromFile(default_path));
  if (!token_str.empty()) {
    RAY_LOG(DEBUG) << "Loaded authentication token from default path: " << default_path;
    result.token = AuthenticationToken(token_str);
    return result;
  }

  // No token found - return empty result (caller decides if error)
  RAY_LOG(DEBUG) << "No authentication token found in any source";
  result.token = AuthenticationToken();  // Empty token
  return result;
}

// Read the token from the first non-blank line of the file.
// Returns empty string if the file cannot be opened or has no non-blank line.
std::string AuthenticationTokenLoader::ReadTokenFromFile(const std::string &file_path) {
  std::ifstream token_file(file_path);
  if (!token_file.is_open()) {
    return "";
  }

  std::string line;
  while (std::getline(token_file, line)) {
    if (!TrimWhitespace(line).empty()) {
      return line;
    }
  }
  return "";
}

std::string AuthenticationTokenLoader::CreateTokenIfMissing() {
  TokenLoadResult existing = TryLoadToken(/*ignore_auth_mode=*/true);
  if (existing.hasError()) {
    return existing.error_message;
  }
  if (existing.token.has_value() && !existing.token->empty()) {
    return "";
  }

  const std::string token_path = GetDefaultTokenPath();
  if (token_path.empty()) {
    return "Cannot determine the home directory to store the authentication token in.";
  }
  const std::filesystem::path token_dir = std::filesystem::path(token_path).parent_path();
  std::error_code ec;
  const bool created_dir = std::filesystem::create_directories(token_dir, ec);
  if (ec) {
    return "Failed to create " + token_dir.string() + ": " + ec.message();
  }
  if (created_dir) {
    std::filesystem::permissions(token_dir, std::filesystem::perms::owner_all, ec);
    if (ec) {
      // Some filesystems (FAT, some network mounts) don't support Unix modes; the
      // token file itself is still created with mode 0600.
      RAY_LOG(WARNING) << "Failed to restrict " << token_dir.string()
                       << " to its owner: " << ec.message();
    }
  }

  // 256 bits of entropy, hex-encoded: the same format `ray get-auth-token --generate`
  // has always produced.
  unsigned char random_bytes[32];
  if (RAND_bytes(random_bytes, sizeof(random_bytes)) != 1) {
    return "Failed to generate a random authentication token.";
  }
  const std::string token = absl::BytesToHexString(absl::string_view(
      reinterpret_cast<const char *>(random_bytes), sizeof(random_bytes)));

  // Written in place, so a symlinked token file keeps its link. The token is the
  // cluster credential, so the file is owner-only; fchmod covers a file that existed
  // before with a wider mode. Windows has no POSIX modes.
#ifdef _WIN32
  std::ofstream token_file(std::filesystem::path(token_path),
                           std::ios::out | std::ios::trunc);
  token_file << token;
  token_file.close();
  if (!token_file) {
    return "Failed to write the authentication token to " + token_path;
  }
#else
  const int fd = open(token_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
  if (fd < 0) {
    return "Failed to open " + token_path + ": " + std::strerror(errno);
  }
  std::string write_error;
  if (fchmod(fd, 0600) != 0) {
    write_error = std::strerror(errno);
  } else {
    const ssize_t written = write(fd, token.data(), token.size());
    if (written < 0) {
      write_error = std::strerror(errno);
    } else if (static_cast<size_t>(written) != token.size()) {
      write_error = "short write";
    }
  }
  close(fd);
  if (!write_error.empty()) {
    return "Failed to write the authentication token to " + token_path + ": " +
           write_error;
  }
#endif

  ResetCache();
  RAY_LOG(INFO) << "Generated new authentication token and saved to " << token_path;
  return "";
}

std::string AuthenticationTokenLoader::GetDefaultAdditionalTokensPath() {
  const std::string token_path = GetDefaultTokenPath();
  if (token_path.empty()) {
    return "";
  }
  return (std::filesystem::path(token_path).parent_path() / "additional_auth_tokens.json")
      .string();
}

std::string AuthenticationTokenLoader::GetDefaultTokenPath() {
  std::string home_dir;

#ifdef _WIN32
  const char *path_separator = "\\";
  const char *userprofile = std::getenv("USERPROFILE");
  if (userprofile != nullptr) {
    home_dir = userprofile;
  } else {
    const char *homedrive = std::getenv("HOMEDRIVE");
    const char *homepath = std::getenv("HOMEPATH");
    if (homedrive != nullptr && homepath != nullptr) {
      home_dir = std::string(homedrive) + std::string(homepath);
    }
  }
#else
  const char *path_separator = "/";
  const char *home = std::getenv("HOME");
  if (home != nullptr && home[0] != '\0') {
    home_dir = home;
  } else {
    // Match Python's Path.home(): when HOME is unset (e.g. CI running as root
    // without HOME), fall back to the passwd database so the C++ and Python
    // sides resolve the same ~/.ray/auth_token path.
    struct passwd pwd;
    struct passwd *result = nullptr;
    char buf[4096];  // A home-dir path fits comfortably; no ERANGE retry needed.
    if (getpwuid_r(getuid(), &pwd, buf, sizeof(buf), &result) == 0 && result != nullptr &&
        result->pw_dir != nullptr) {
      home_dir = result->pw_dir;
    }
  }
#endif

  const std::string token_subpath =
      std::string(path_separator) + ".ray" + std::string(path_separator) + "auth_token";

  if (home_dir.empty()) {
    // No resolvable home: return an empty path rather than an invalid relative
    // "./.ray/auth_token". ReadTokenFromFile("") simply finds no token.
    RAY_LOG(WARNING) << "Cannot determine home directory for token storage";
    return "";
  }

  return home_dir + token_subpath;
}

std::string AuthenticationTokenLoader::TrimWhitespace(const std::string &str) {
  std::string whitespace = " \t\n\r\f\v";
  std::string trimmed_str = str;
  trimmed_str.erase(0, trimmed_str.find_first_not_of(whitespace));

  // if the string is empty, return it
  if (trimmed_str.empty()) {
    return trimmed_str;
  }

  trimmed_str.erase(trimmed_str.find_last_not_of(whitespace) + 1);
  return trimmed_str;
}

std::string TokenSha256(std::string_view token) {
  std::string digest(SHA256_DIGEST_LENGTH, '\0');
  SHA256(reinterpret_cast<const uint8_t *>(token.data()),
         token.size(),
         reinterpret_cast<uint8_t *>(digest.data()));
  return digest;
}

bool AdditionalToken::MatchesDigest(const std::string &digest) const {
  return digest.size() == sha256.size() &&
         CRYPTO_memcmp(digest.data(), sha256.data(), sha256.size()) == 0;
}

AdditionalTokensLoadResult ParseAdditionalTokens(
    const std::string &json_text, const AuthenticationToken &cluster_token) {
  auto fail = [](std::string message) {
    AdditionalTokensLoadResult result;
    result.error_message = std::move(message);
    return result;
  };
  // Neither the parse error nor any dump of the document goes into a message: both
  // can quote token values.
  // nlohmann::json keeps the last of two equal keys, so {"role": "metrics",
  // "role": "kuberay"} would load as kuberay without this check.
  std::vector<std::set<std::string>> keys_per_object;
  bool has_duplicate_key = false;
  nlohmann::json::parser_callback_t track_keys =
      [&](int, nlohmann::json::parse_event_t event, nlohmann::json &parsed) {
        if (event == nlohmann::json::parse_event_t::object_start) {
          keys_per_object.emplace_back();
        } else if (event == nlohmann::json::parse_event_t::object_end) {
          keys_per_object.pop_back();
        } else if (event == nlohmann::json::parse_event_t::key &&
                   !keys_per_object.back().insert(parsed.get<std::string>()).second) {
          has_duplicate_key = true;
        }
        return true;
      };
  nlohmann::json document = nlohmann::json::parse(json_text,
                                                  track_keys,
                                                  /*allow_exceptions=*/false);
  if (document.is_discarded()) {
    return fail("the file is not valid JSON");
  }
  if (has_duplicate_key) {
    return fail("the file has a duplicate key in one of its objects");
  }
  if (!document.is_object()) {
    return fail("the file must be a JSON object with a \"tokens\" list");
  }
  // Unknown keys and roles aren't echoed: a token pasted into the wrong place would
  // land in the error, which Ray logs and raises.
  for (const auto &[key, value] : document.items()) {
    if (key != "tokens") {
      return fail("the file has an unknown key; only \"tokens\" is allowed");
    }
  }
  if (!document.contains("tokens") || !document["tokens"].is_array()) {
    return fail("\"tokens\" must be a list");
  }
  const nlohmann::json &entries = document["tokens"];
  if (entries.empty()) {
    return fail("the file lists no tokens");
  }

  AdditionalTokensLoadResult result;
  for (size_t i = 0; i < entries.size(); ++i) {
    const nlohmann::json &entry = entries[i];
    const std::string where = "entry " + std::to_string(i);
    if (!entry.is_object()) {
      return fail(where +
                  " must be an object with \"name\", \"role\" and \"token_sha256\"");
    }
    for (const auto &[key, value] : entry.items()) {
      if (key != "name" && key != "role" && key != "token_sha256") {
        return fail(where + " has " +
                    (key == "token" ? "unknown key \"token\"" : "an unknown key") +
                    "; allowed keys are \"name\", \"role\" and \"token_sha256\" "
                    "(the token's SHA-256 as 64 lowercase hex characters)");
      }
    }
    for (const char *key : {"name", "role", "token_sha256"}) {
      if (!entry.contains(key) || !entry[key].is_string() ||
          entry[key].get_ref<const std::string &>().empty()) {
        return fail(where + " needs a non-empty string \"" + key + "\"");
      }
    }
    const std::string &name = entry["name"].get_ref<const std::string &>();
    const std::string &role = entry["role"].get_ref<const std::string &>();
    const std::string &sha256_hex = entry["token_sha256"].get_ref<const std::string &>();
    // The kuberay role reaches every HTTP endpoint, as the cluster token does.
    AdditionalToken token{name, AuthenticationScope::kFullAccess, ""};
    if (role == "metrics") {
      token.scope = AuthenticationScope::kMetrics;
    } else if (role != "kuberay") {
      return fail(where + " (\"" + name +
                  "\") has an unknown role; use \"kuberay\" or \"metrics\"");
    }
    const bool is_lowercase_hex =
        sha256_hex.size() == 64 &&
        std::all_of(sha256_hex.begin(), sha256_hex.end(), [](char c) {
          return absl::ascii_isdigit(c) || (c >= 'a' && c <= 'f');
        });
    if (!is_lowercase_hex || !absl::HexStringToBytes(sha256_hex, &token.sha256)) {
      return fail(where + " (\"" + name +
                  "\") needs \"token_sha256\" as 64 lowercase hex characters");
    }
    if (token.MatchesDigest(TokenSha256(""))) {
      return fail(where + " (\"" + name +
                  "\") holds the hash of an empty token; check that the token was "
                  "set when you hashed it");
    }
    if (!cluster_token.empty() &&
        token.MatchesDigest(TokenSha256(cluster_token.GetRawValue()))) {
      return fail(
          "\"" + name +
          "\" matches this process's own token (from RAY_AUTH_TOKEN, "
          "RAY_AUTH_TOKEN_PATH or ~/.ray/auth_token). Ray processes and drivers must "
          "use the cluster's own token; additional tokens are only for HTTP "
          "clients");
    }
    for (const AdditionalToken &earlier : result.tokens) {
      if (earlier.name == name) {
        return fail(where + " has a duplicate name \"" + name + "\"");
      }
      if (earlier.MatchesDigest(token.sha256)) {
        return fail("\"" + name + "\" holds the same token as \"" + earlier.name + "\"");
      }
    }
    result.tokens.push_back(std::move(token));
  }
  return result;
}

std::shared_ptr<const AdditionalTokensLoadResult>
AuthenticationTokenLoader::GetAdditionalTokens() {
  absl::MutexLock lock(&additional_tokens_mutex_);
  if (!cached_additional_tokens_) {
    cached_additional_tokens_ =
        std::make_shared<const AdditionalTokensLoadResult>(LoadAdditionalTokens());
    if (cached_additional_tokens_->hasError()) {
      RAY_LOG(ERROR) << "Additional tokens are disabled in this process: "
                     << cached_additional_tokens_->error_message;
    }
  }
  return cached_additional_tokens_;
}

AdditionalTokensLoadResult AuthenticationTokenLoader::LoadAdditionalTokens() {
  AdditionalTokensLoadResult result;
  const char *env_path = std::getenv("RAY_AUTH_ADDITIONAL_TOKENS_PATH");
  const bool from_env = env_path != nullptr && env_path[0] != '\0';
  if (GetAuthenticationMode() != AuthenticationMode::TOKEN || IsK8sTokenAuthEnabled()) {
    if (from_env) {
      RAY_LOG(WARNING) << "Ignoring RAY_AUTH_ADDITIONAL_TOKENS_PATH: additional tokens "
                          "only apply with RAY_AUTH_MODE=token and without Kubernetes "
                          "token authentication.";
    }
    return result;
  }
  std::string path;
  if (from_env) {
    path = env_path;
  } else {
    path = GetDefaultAdditionalTokensPath();
    if (path.empty() || !std::filesystem::exists(path)) {
      return result;
    }
    RestrictDefaultTokenPathToOwner(path, "");
  }
  std::ifstream file(path);
  if (!file.is_open()) {
    result.error_message =
        from_env
            ? "RAY_AUTH_ADDITIONAL_TOKENS_PATH is set but file cannot be opened: " + path
            : "The additional tokens file cannot be opened: " + path;
    return result;
  }
  const std::string content((std::istreambuf_iterator<char>(file)),
                            std::istreambuf_iterator<char>());

  TokenLoadResult cluster_token = TryLoadToken();
  result =
      ParseAdditionalTokens(content, cluster_token.token.value_or(AuthenticationToken()));
  if (result.hasError()) {
    result.error_message =
        "Invalid additional tokens file " + path + ": " + result.error_message;
  }
  return result;
}

void ExitIfAdditionalTokensFileInvalid() {
  auto additional_tokens = AuthenticationTokenLoader::instance().GetAdditionalTokens();
  if (additional_tokens->hasError()) {
    RAY_LOG(FATAL) << additional_tokens->error_message;
  }
}

std::string CreateTokenIfMissingForOwnCluster() {
  if (GetAuthenticationMode() != AuthenticationMode::TOKEN) {
    return "";
  }
  return AuthenticationTokenLoader::instance().CreateTokenIfMissing();
}

}  // namespace rpc
}  // namespace ray
