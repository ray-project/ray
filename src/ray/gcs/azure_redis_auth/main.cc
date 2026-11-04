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

#include <curl/curl.h>
#include <openssl/crypto.h>
#include <sys/stat.h>
#include <unistd.h>

#include <azure/core/diagnostics/logger.hpp>
#include <azure/core/http/curl_transport.hpp>
#include <azure/identity/workload_identity_credential.hpp>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>

#include "ray/util/clock.h"

namespace {

std::string FindCaBundle() {
  const auto readable_bundle = [](const char *path) {
    struct stat info {};
    return *path != '\0' && stat(path, &info) == 0 && S_ISREG(info.st_mode) &&
           info.st_size > 0 && access(path, R_OK) == 0;
  };
  if (const char *override = std::getenv("SSL_CERT_FILE")) {
    // An invalid explicit choice must not silently fall back to system trust.
    return readable_bundle(override) ? override : "";
  }
  for (const char *path : {"/etc/ssl/certs/ca-certificates.crt",
                           "/etc/pki/tls/certs/ca-bundle.crt",
                           "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
                           "/etc/ssl/cert.pem"}) {
    if (readable_bundle(path)) {
      return path;
    }
  }
  return "";
}

int Run(int argc, char **argv, ray::ClockInterface &clock) {
  if (argc != 2) {
    std::cerr << "usage: azure_redis_auth --self-test|--acquire|--credential-pipe\n";
    return 2;
  }
  const std::string command(argv[1]);
  if (command == "--self-test") {
    std::cout << "openssl=" << OpenSSL_version(OPENSSL_VERSION) << '\n'
              << "curl=" << curl_version() << '\n'
              << "result=packaging_ok\n";
    return 0;
  }
  if (command != "--acquire" && command != "--credential-pipe") {
    std::cerr << "error=unknown_command\n";
    return 2;
  }
  if (command == "--credential-pipe") {
    struct stat pipe_status {};
    if (fstat(3, &pipe_status) != 0 || !S_ISFIFO(pipe_status.st_mode)) {
      std::cerr << "result=failed category=private_pipe_required\n";
      return 1;
    }
  }
  try {
    Azure::Core::Diagnostics::Logger::SetListener(
        [](auto, const std::string &) { std::cerr << "sdk_diagnostic=redacted\n"; });
    Azure::Core::Http::CurlTransportOptions transport;
    transport.ConnectionTimeout = std::chrono::seconds(5);
    transport.CAInfo = FindCaBundle();
    if (transport.CAInfo.empty()) {
      std::cerr << "result=failed category=ca_bundle_unavailable "
                   "install=ca-certificates override=SSL_CERT_FILE\n";
      return 1;
    }
    Azure::Identity::WorkloadIdentityCredentialOptions options;
    options.Retry.MaxRetries = 1;
    options.Transport.Transport =
        std::make_shared<Azure::Core::Http::CurlTransport>(transport);
    Azure::Identity::WorkloadIdentityCredential credential(options);
    Azure::Core::Credentials::TokenRequestContext request;
    request.Scopes = {"https://redis.azure.com/.default"};
    request.MinimumExpiration = std::chrono::minutes(10);
    const Azure::Core::Context context(
        absl::ToChronoTime(clock.Now() + absl::Seconds(20)));
    const auto token = credential.GetToken(request, context);
    const auto expiry =
        static_cast<std::chrono::system_clock::time_point>(token.ExpiresOn);
    if (token.Token.empty() || expiry <= absl::ToChronoTime(clock.Now())) {
      std::cerr << "result=failed category=invalid_token\n";
      return 1;
    }
    const auto expiry_seconds =
        std::chrono::duration_cast<std::chrono::seconds>(expiry.time_since_epoch())
            .count();
    if (command == "--credential-pipe") {
      const std::string response =
          "v1\n" + std::to_string(expiry_seconds) + "\n" + token.Token + "\n";
      size_t sent = 0;
      while (sent < response.size()) {
        const auto count = write(3, response.data() + sent, response.size() - sent);
        if (count < 0 && errno == EINTR) {
          continue;
        }
        if (count <= 0) {
          std::cerr << "result=failed category=credential_pipe_write\n";
          return 1;
        }
        sent += count;
      }
      close(3);
    } else {
      std::cout << "result=token_acquired expires_unix=" << expiry_seconds << '\n';
    }
    return 0;
  } catch (const std::exception &) {
    std::cerr << "result=failed category=sdk_error_redacted\n";
    return 1;
  }
}

}  // namespace

int main(int argc, char **argv) {
  ray::Clock clock;
  return Run(argc, argv, clock);
}
