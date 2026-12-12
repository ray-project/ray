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

#include <arpa/inet.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <azure/core/diagnostics/logger.hpp>
#include <azure/core/http/curl_transport.hpp>
#include <azure/identity/workload_identity_credential.hpp>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

#include "ray/util/clock.h"

namespace {

using namespace std::chrono_literals;  // NOLINT

class TestFailure : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

void Require(bool condition, const char *reason) {
  if (!condition) {
    throw TestFailure(reason);
  }
}

class Socket {
 public:
  explicit Socket(int fd) : fd_(fd) {}
  ~Socket() { Close(); }
  Socket(const Socket &) = delete;
  Socket &operator=(const Socket &) = delete;
  int Get() const { return fd_; }
  void Close() {
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
  }

 private:
  int fd_;
};

// A loopback endpoint with no real identity or external credentials.
class UnavailableEndpoint {
 public:
  UnavailableEndpoint() : listener_(socket(AF_INET, SOCK_STREAM, 0)) {
    Require(listener_.Get() >= 0, "socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    Require(
        bind(listener_.Get(), reinterpret_cast<sockaddr *>(&address), sizeof(address)) ==
            0,
        "bind");
    Require(listen(listener_.Get(), 1) == 0, "listen");
    socklen_t size = sizeof(address);
    Require(
        getsockname(listener_.Get(), reinterpret_cast<sockaddr *>(&address), &size) == 0,
        "getsockname");
    port_ = ntohs(address.sin_port);
  }

  std::string Url() const { return "https://127.0.0.1:" + std::to_string(port_); }

  int Accept() const {
    pollfd pending{listener_.Get(), POLLIN, 0};
    Require(poll(&pending, 1, 5000) == 1, "SDK did not reach loopback endpoint");
    const int connection = accept(listener_.Get(), nullptr, nullptr);
    Require(connection >= 0, "accept");
    return connection;
  }

 private:
  Socket listener_;
  unsigned short port_ = 0;
};

class TestCertificate {
 public:
  explicit TestCertificate(ray::ClockInterface &clock)
      : context_(SSL_CTX_new(TLS_server_method()), SSL_CTX_free) {
    Require(context_ != nullptr, "server TLS context");
    Require(SSL_CTX_set_min_proto_version(context_.get(), TLS1_2_VERSION) == 1,
            "server TLS minimum version");
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(EVP_RSA_gen(2048),
                                                            EVP_PKEY_free);
    std::unique_ptr<X509, decltype(&X509_free)> certificate(X509_new(), X509_free);
    Require(key != nullptr && certificate != nullptr, "test certificate allocation");
    Require(X509_set_version(certificate.get(), 2) == 1, "certificate version");
    Require(ASN1_INTEGER_set(X509_get_serialNumber(certificate.get()), 1) == 1,
            "certificate serial");
    const auto now = absl::ToUnixSeconds(clock.Now());
    Require(
        ASN1_TIME_set(X509_getm_notBefore(certificate.get()), now - 3600) != nullptr &&
            ASN1_TIME_set(X509_getm_notAfter(certificate.get()), now + 86400) != nullptr,
        "certificate validity");
    Require(X509_set_pubkey(certificate.get(), key.get()) == 1, "certificate public key");
    auto *subject = X509_get_subject_name(certificate.get());
    Require(
        X509_NAME_add_entry_by_txt(subject,
                                   "CN",
                                   MBSTRING_ASC,
                                   reinterpret_cast<const unsigned char *>("localhost"),
                                   -1,
                                   -1,
                                   0) == 1 &&
            X509_set_issuer_name(certificate.get(), subject) == 1,
        "certificate subject");
    std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> san(
        X509V3_EXT_conf_nid(nullptr, nullptr, NID_subject_alt_name, "IP:127.0.0.1"),
        X509_EXTENSION_free);
    Require(san != nullptr && X509_add_ext(certificate.get(), san.get(), -1) == 1,
            "certificate IP subject alternative name");
    Require(X509_sign(certificate.get(), key.get(), EVP_sha256()) > 0,
            "certificate signing");
    Require(SSL_CTX_use_certificate(context_.get(), certificate.get()) == 1 &&
                SSL_CTX_use_PrivateKey(context_.get(), key.get()) == 1,
            "server certificate installation");
    std::unique_ptr<BIO, decltype(&BIO_free)> pem(BIO_new(BIO_s_mem()), BIO_free);
    Require(pem != nullptr && PEM_write_bio_X509(pem.get(), certificate.get()) == 1,
            "certificate PEM encoding");
    char *data = nullptr;
    const auto size = BIO_get_mem_data(pem.get(), &data);
    Require(size > 0, "certificate PEM data");
    pem_.assign(data, size);
  }

  const std::string &Pem() const { return pem_; }

  void ReceiveRequest(int fd) const {
    const timeval timeout{5, 0};
    Require(setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
                setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0,
            "server socket timeouts");
    std::unique_ptr<SSL, decltype(&SSL_free)> connection(SSL_new(context_.get()),
                                                         SSL_free);
    Require(connection != nullptr && SSL_set_fd(connection.get(), fd) == 1 &&
                SSL_accept(connection.get()) == 1,
            "trusted TLS handshake");
    std::string request;
    for (;;) {
      char buffer[4096];
      const int count = SSL_read(connection.get(), buffer, sizeof(buffer));
      Require(count > 0, "HTTP request read");
      request.append(buffer, count);
      Require(request.size() < 65536, "HTTP request size");
      const auto headers_end = request.find("\r\n\r\n");
      if (headers_end == std::string::npos) {
        continue;
      }
      auto length = request.find("\r\nContent-Length: ");
      if (length == std::string::npos) {
        length = request.find("\r\ncontent-length: ");
      }
      Require(length != std::string::npos && length < headers_end, "HTTP content length");
      const auto body_size = std::stoul(request.substr(length + 18));
      if (request.size() >= headers_end + 4 + body_size) {
        return;  // Keep the socket open, but never send an HTTP response.
      }
    }
  }

 private:
  std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> context_;
  std::string pem_;
};

struct Outcome {
  bool authentication_exception = false;
  bool context_cancelled = false;
};

class Acquisition {
 public:
  Acquisition(const Azure::Identity::WorkloadIdentityCredentialOptions &options,
              std::chrono::seconds duration,
              Outcome &outcome,
              ray::ClockInterface &clock)
      : credential_(options),
        context_(absl::ToChronoTime(clock.Now()) + duration),
        outcome_(outcome),
        work_(std::async(std::launch::async, [this] {
          try {
            Azure::Core::Credentials::TokenRequestContext request;
            request.Scopes = {"https://redis.azure.com/.default"};
            credential_.GetToken(request, context_);
            return Outcome{};
          } catch (const Azure::Core::Credentials::AuthenticationException &) {
            return Outcome{true, context_.IsCancelled()};
          } catch (const std::exception &) {
            return Outcome{false, context_.IsCancelled()};
          }
        })) {}

  ~Acquisition() {
    context_.Cancel();
    outcome_ = work_.get();
  }

  void Cancel() { context_.Cancel(); }
  bool Ready(std::chrono::milliseconds timeout) {
    return work_.wait_for(timeout) == std::future_status::ready;
  }

 private:
  Azure::Identity::WorkloadIdentityCredential credential_;
  Azure::Core::Context context_;
  Outcome &outcome_;
  std::future<Outcome> work_;
};

void Check(const std::string &scenario,
           const std::string &token_file,
           const TestCertificate *certificate,
           ray::ClockInterface &clock) {
  UnavailableEndpoint endpoint;
  Azure::Identity::WorkloadIdentityCredentialOptions options;
  options.AuthorityHost = endpoint.Url();
  options.TenantId = "00000000-0000-0000-0000-000000000001";
  options.ClientId = "00000000-0000-0000-0000-000000000002";
  options.TokenFilePath = token_file;
  options.Retry.MaxRetries = 0;
  Azure::Core::Http::CurlTransportOptions transport;
  transport.ConnectionTimeout = certificate ? 10s : 1s;
  if (certificate) {
    transport.SslOptions.PemEncodedExpectedRootCertificates = certificate->Pem();
  }
  options.Transport.Transport =
      std::make_shared<Azure::Core::Http::CurlTransport>(transport);
  const auto started = clock.SteadyNow();
  Outcome outcome;
  auto acquisition = std::make_unique<Acquisition>(
      options, scenario == "deadline" ? 2s : 30s, outcome, clock);
  Socket connection(endpoint.Accept());
  if (certificate) {
    certificate->ReceiveRequest(connection.Get());
  }
  Require(!acquisition->Ready(0ms), "request was not in flight");
  const auto cancellation_started = clock.SteadyNow();
  bool ready = false;
  if (scenario == "shutdown") {
    auto shutdown =
        std::async(std::launch::async,
                   [owned = std::move(acquisition)]() mutable { owned.reset(); });
    ready = shutdown.wait_for(5s) == std::future_status::ready;
    if (!ready) {
      connection.Close();
    }
    shutdown.get();
  } else {
    if (scenario == "cancel") {
      acquisition->Cancel();
    }
    ready = acquisition->Ready(5s);
    if (!ready) {
      // Release the fixture only on failure, never to make cancellation pass.
      connection.Close();
    }
    acquisition.reset();
  }
  const auto elapsed =
      clock.SteadyNow() - (scenario == "deadline" ? started : cancellation_started);
  Require(ready, "SDK did not finish within five seconds");
  Require(outcome.authentication_exception,
          "SDK did not return an authentication exception");
  Require(outcome.context_cancelled == (certificate != nullptr || scenario != "deadline"),
          "unexpected cancellation state");
  Require(elapsed < 5s, "deadline/cancellation/join exceeded five seconds");
  if (certificate && scenario == "deadline") {
    Require(elapsed >= 2s, "response wait failed before its context deadline");
  }
  std::cout << "scenario=" << scenario
            << " stall=" << (certificate ? "http_response" : "tls_handshake")
            << " elapsed_ms="
            << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()
            << " in_flight=true joined=true result=passed\n";
}

}  // namespace

int main(int argc, char **argv) {
  try {
    Require(argc == 2, "expected synthetic token fixture path");
    Require(setenv("NO_PROXY", "127.0.0.1,localhost", 1) == 0, "setenv");
    Azure::Core::Diagnostics::Logger::SetListener(
        [](auto, const std::string &) { std::cerr << "sdk_diagnostic=redacted\n"; });
    ray::Clock clock;
    TestCertificate certificate(clock);
    for (const auto scenario : {"deadline", "cancel", "shutdown"}) {
      Check(scenario, argv[1], nullptr, clock);
      Check(scenario, argv[1], &certificate, clock);
    }
    return 0;
  } catch (const TestFailure &error) {
    std::cerr << "result=failed reason=" << error.what() << '\n';
  } catch (const std::exception &) {
    std::cerr << "result=failed category=lifecycle_test_error_redacted\n";
  }
  return 1;
}
