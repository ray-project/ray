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

#include "ray/rpc/authentication/k8s_util.h"

#include <openssl/bio.h>
#include <openssl/ec_key.h>
#include <openssl/evp.h>
#include <openssl/nid.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <boost/asio/ip/address.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "ray/rpc/authentication/k8s_constants.h"
#include "ray/util/env.h"
#include "ray/util/logging.h"

namespace ray {
namespace rpc {
namespace k8s {
namespace {

namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
namespace ssl = net::ssl;
using tcp = net::ip::tcp;
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::IsEmpty;
using ::testing::Not;

constexpr char kServiceAccountToken[] = "test-service-account-token";

// The fake API server's answer to every request.
constexpr char kNamespaceListResponse[] =
    R"({"apiVersion": "v1", "kind": "NamespaceList", "items": []})";

// A certificate and its private key, PEM-encoded.
struct PemCertificate {
  std::string cert;
  std::string key;
};

bssl::UniquePtr<EVP_PKEY> GenerateKey() {
  bssl::UniquePtr<EC_KEY> ec_key(EC_KEY_new_by_curve_name(NID_X9_62_prime256v1));
  RAY_CHECK(ec_key != nullptr && EC_KEY_generate_key(ec_key.get()));
  bssl::UniquePtr<EVP_PKEY> key(EVP_PKEY_new());
  RAY_CHECK(key != nullptr && EVP_PKEY_assign_EC_KEY(key.get(), ec_key.release()));
  return key;
}

void AddExtension(X509 *cert, int nid, const std::string &value) {
  bssl::UniquePtr<X509_EXTENSION> extension(
      X509V3_EXT_nconf_nid(nullptr, nullptr, nid, value.c_str()));
  RAY_CHECK(extension != nullptr) << "Invalid extension value: " << value;
  RAY_CHECK(X509_add_ext(cert, extension.get(), -1));
}

// Makes a certificate for `key`, valid from an hour ago to an hour from now.
// `subject_alt_name` is in OpenSSL config syntax, such as "IP:127.0.0.1" or
// "DNS:localhost", or empty for none. Without an issuer the certificate is self-signed.
bssl::UniquePtr<X509> MakeCertificate(EVP_PKEY *key,
                                      const std::string &common_name,
                                      const std::string &subject_alt_name,
                                      bool is_ca,
                                      X509 *issuer,
                                      EVP_PKEY *issuer_key) {
  static long next_serial = 1;
  bssl::UniquePtr<X509> cert(X509_new());
  RAY_CHECK(cert != nullptr);
  RAY_CHECK(X509_set_version(cert.get(), X509_VERSION_3));
  RAY_CHECK(ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), next_serial++));
  RAY_CHECK(X509_gmtime_adj(X509_getm_notBefore(cert.get()), -3600));
  RAY_CHECK(X509_gmtime_adj(X509_getm_notAfter(cert.get()), 3600));
  X509_NAME *subject = X509_get_subject_name(cert.get());
  RAY_CHECK(
      X509_NAME_add_entry_by_txt(subject,
                                 "CN",
                                 MBSTRING_UTF8,
                                 reinterpret_cast<const uint8_t *>(common_name.c_str()),
                                 -1,
                                 -1,
                                 0));
  RAY_CHECK(X509_set_issuer_name(
      cert.get(), issuer != nullptr ? X509_get_subject_name(issuer) : subject));
  RAY_CHECK(X509_set_pubkey(cert.get(), key));
  AddExtension(cert.get(),
               NID_basic_constraints,
               is_ca ? "critical,CA:TRUE" : "critical,CA:FALSE");
  if (!subject_alt_name.empty()) {
    AddExtension(cert.get(), NID_subject_alt_name, subject_alt_name);
  }
  RAY_CHECK(
      X509_sign(cert.get(), issuer_key != nullptr ? issuer_key : key, EVP_sha256()));
  return cert;
}

std::string ReadBio(BIO *bio) {
  const uint8_t *data = nullptr;
  size_t length = 0;
  RAY_CHECK(BIO_mem_contents(bio, &data, &length));
  return std::string(reinterpret_cast<const char *>(data), length);
}

PemCertificate ToPem(X509 *cert, EVP_PKEY *key) {
  bssl::UniquePtr<BIO> cert_bio(BIO_new(BIO_s_mem()));
  RAY_CHECK(PEM_write_bio_X509(cert_bio.get(), cert));
  bssl::UniquePtr<BIO> key_bio(BIO_new(BIO_s_mem()));
  RAY_CHECK(PEM_write_bio_PrivateKey(
      key_bio.get(), key, nullptr, nullptr, 0, nullptr, nullptr));
  return {ReadBio(cert_bio.get()), ReadBio(key_bio.get())};
}

// Stands in for the cluster CA whose certificate Kubernetes mounts into every pod.
class TestClusterCa {
 public:
  TestClusterCa()
      : key_(GenerateKey()),
        cert_(MakeCertificate(
            key_.get(), "test-cluster-ca", "", /*is_ca=*/true, nullptr, nullptr)) {}

  std::string CertPem() const { return ToPem(cert_.get(), key_.get()).cert; }

  // Issues a server certificate for `subject_alt_name`, or without subject alternative
  // names if it's empty.
  PemCertificate IssueServerCertificate(
      const std::string &subject_alt_name,
      const std::string &common_name = "kube-apiserver") const {
    bssl::UniquePtr<EVP_PKEY> key = GenerateKey();
    bssl::UniquePtr<X509> cert = MakeCertificate(key.get(),
                                                 common_name,
                                                 subject_alt_name,
                                                 /*is_ca=*/false,
                                                 cert_.get(),
                                                 key_.get());
    return ToPem(cert.get(), key.get());
  }

 private:
  bssl::UniquePtr<EVP_PKEY> key_;
  bssl::UniquePtr<X509> cert_;
};

PemCertificate MakeSelfSignedCertificate(const std::string &subject_alt_name) {
  bssl::UniquePtr<EVP_PKEY> key = GenerateKey();
  bssl::UniquePtr<X509> cert = MakeCertificate(
      key.get(), "kube-apiserver", subject_alt_name, /*is_ca=*/false, nullptr, nullptr);
  return ToPem(cert.get(), key.get());
}

// A TLS server on 127.0.0.1 that plays the Kubernetes API server. It presents the given
// certificate, answers every request with kNamespaceListResponse and records the
// Authorization header and SNI server name of each request it receives.
class FakeApiServer {
 public:
  explicit FakeApiServer(const PemCertificate &certificate)
      : tls_context_(ssl::context::tlsv12_server),
        acceptor_(io_context_, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0)) {
    tls_context_.use_certificate_chain(net::buffer(certificate.cert));
    tls_context_.use_private_key(net::buffer(certificate.key), ssl::context::pem);
    Accept();
    thread_ = std::thread([this] { io_context_.run(); });
  }

  ~FakeApiServer() {
    io_context_.stop();
    thread_.join();
  }

  FakeApiServer(const FakeApiServer &) = delete;
  FakeApiServer &operator=(const FakeApiServer &) = delete;

  int port() const { return acceptor_.local_endpoint().port(); }

  std::vector<std::string> ReceivedAuthorizationHeaders() const {
    absl::MutexLock lock(&mutex_);
    return authorization_headers_;
  }

  // The SNI server name of each request's connection, or an empty string if the client
  // sent none.
  std::vector<std::string> ReceivedServerNames() const {
    absl::MutexLock lock(&mutex_);
    return server_names_;
  }

 private:
  using TlsStream = ssl::stream<tcp::socket>;

  void Accept() {
    acceptor_.async_accept([this](beast::error_code ec, tcp::socket socket) {
      if (ec) {
        return;
      }
      Serve(std::make_shared<TlsStream>(std::move(socket), tls_context_));
      Accept();
    });
  }

  void Serve(std::shared_ptr<TlsStream> stream) {
    stream->async_handshake(
        ssl::stream_base::server, [this, stream](beast::error_code ec) {
          if (ec) {
            // The handshake failed, so no request follows.
            return;
          }
          auto buffer = std::make_shared<beast::flat_buffer>();
          auto request = std::make_shared<http::request<http::string_body>>();
          http::async_read(
              *stream,
              *buffer,
              *request,
              [this, stream, buffer, request](beast::error_code read_ec, std::size_t) {
                if (read_ec) {
                  return;
                }
                const char *server_name = SSL_get_servername(stream->native_handle(),
                                                             TLSEXT_NAMETYPE_host_name);
                {
                  absl::MutexLock lock(&mutex_);
                  authorization_headers_.emplace_back(
                      (*request)[http::field::authorization]);
                  server_names_.emplace_back(server_name != nullptr ? server_name : "");
                }
                Respond(stream, request->version());
              });
        });
  }

  void Respond(std::shared_ptr<TlsStream> stream, unsigned http_version) {
    auto response = std::make_shared<http::response<http::string_body>>(http::status::ok,
                                                                        http_version);
    response->set(http::field::content_type, "application/json");
    response->body() = kNamespaceListResponse;
    response->prepare_payload();
    http::async_write(
        *stream, *response, [stream, response](beast::error_code ec, std::size_t) {
          if (!ec) {
            stream->async_shutdown([stream](beast::error_code) {});
          }
        });
  }

  // Declared before io_context_, so handlers still queued there, which hold TLS
  // streams, are destroyed before the context the streams were made from.
  ssl::context tls_context_;
  net::io_context io_context_;
  tcp::acceptor acceptor_;
  std::thread thread_;
  mutable absl::Mutex mutex_;
  std::vector<std::string> authorization_headers_ ABSL_GUARDED_BY(mutex_);
  std::vector<std::string> server_names_ ABSL_GUARDED_BY(mutex_);
};

class K8sApiClientTlsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = std::filesystem::path(::testing::TempDir()) /
           absl::StrCat("k8s_util_test_",
                        ::testing::UnitTest::GetInstance()->current_test_info()->name());
    std::filesystem::create_directories(dir_);
    const std::filesystem::path ca_cert_path = dir_ / "ca.crt";
    const std::filesystem::path token_path = dir_ / "token";
    std::ofstream(ca_cert_path) << cluster_ca_.CertPem();
    std::ofstream(token_path) << kServiceAccountToken;
    SetServiceAccountPaths(ca_cert_path.string(), token_path.string());
  }

  void TearDown() override {
    SetServiceAccountPaths(kK8sCaCertPath, kK8sSaTokenPath);
    UnsetEnv(kK8sServiceHostEnvVar);
    UnsetEnv(kK8sServicePortEnvVar);
    k8s_client_initialized = false;
    // With the variables unset, this clears the client's host and port.
    InitK8sClientConfig();
    std::filesystem::remove_all(dir_);
  }

  // Points the client at the server on `port`, which it reaches as `host`, the value of
  // KUBERNETES_SERVICE_HOST. Call it inside ASSERT_NO_FATAL_FAILURE.
  void UseApiServer(int port, const std::string &host) {
    SetEnv(kK8sServiceHostEnvVar, host);
    SetEnv(kK8sServicePortEnvVar, std::to_string(port));
    InitK8sClientConfig();
    ASSERT_TRUE(k8s_client_initialized) << "InitK8sClientConfig failed for " << host;
  }

  TestClusterCa cluster_ca_;
  std::filesystem::path dir_;
};

TEST_F(K8sApiClientTlsTest, AcceptsCertificateIssuedToServiceIp) {
  FakeApiServer server(cluster_ca_.IssueServerCertificate("IP:127.0.0.1"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "127.0.0.1"));

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(response["kind"], "NamespaceList");
  EXPECT_THAT(server.ReceivedAuthorizationHeaders(),
              ElementsAre(absl::StrCat("Bearer ", kServiceAccountToken)));
  // SNI can't carry an IP address, so the client sends none.
  EXPECT_THAT(server.ReceivedServerNames(), ElementsAre(""));
}

TEST_F(K8sApiClientTlsTest, AcceptsCertificateIssuedToServiceDnsName) {
  FakeApiServer server(cluster_ca_.IssueServerCertificate("DNS:localhost"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "localhost"));

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_THAT(server.ReceivedServerNames(), ElementsAre("localhost"));
}

TEST_F(K8sApiClientTlsTest, AcceptsServiceDnsNameWithTrailingDot) {
  net::io_context io_context;
  beast::error_code resolve_ec;
  tcp::resolver(io_context).resolve("localhost.", "443", resolve_ec);
  if (resolve_ec) {
    GTEST_SKIP() << "The resolver doesn't know \"localhost.\": " << resolve_ec.message();
  }
  FakeApiServer server(cluster_ca_.IssueServerCertificate("DNS:localhost"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "localhost."));

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_THAT(server.ReceivedServerNames(), ElementsAre("localhost"));
}

TEST_F(K8sApiClientTlsTest, RejectsSelfSignedCertificate) {
  FakeApiServer server(MakeSelfSignedCertificate("IP:127.0.0.1"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "127.0.0.1"));

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  EXPECT_TRUE(status.IsIOError()) << status.ToString();
  EXPECT_THAT(status.message(), HasSubstr("SSL handshake failed"));
  EXPECT_THAT(server.ReceivedAuthorizationHeaders(), IsEmpty());
}

TEST_F(K8sApiClientTlsTest, RejectsCaSignedCertificateIssuedToAnotherIp) {
  FakeApiServer server(cluster_ca_.IssueServerCertificate("IP:127.0.0.2"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "127.0.0.1"));

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  EXPECT_TRUE(status.IsIOError()) << status.ToString();
  EXPECT_THAT(status.message(), HasSubstr("SSL handshake failed"));
  // The error names the expected host and where it comes from.
  EXPECT_THAT(status.message(),
              HasSubstr(absl::StrCat("name 127.0.0.1, from ", kK8sServiceHostEnvVar)));
  EXPECT_THAT(server.ReceivedAuthorizationHeaders(), IsEmpty());
}

TEST_F(K8sApiClientTlsTest, RejectsCaSignedCertificateIssuedToAnotherDnsName) {
  FakeApiServer server(
      cluster_ca_.IssueServerCertificate("DNS:not-the-api-server.example"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "localhost"));

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  EXPECT_TRUE(status.IsIOError()) << status.ToString();
  EXPECT_THAT(status.message(), HasSubstr("SSL handshake failed"));
  EXPECT_THAT(status.message(),
              HasSubstr(absl::StrCat("name localhost, from ", kK8sServiceHostEnvVar)));
  EXPECT_THAT(server.ReceivedAuthorizationHeaders(), IsEmpty());
}

TEST_F(K8sApiClientTlsTest, RejectsCaSignedCertificateThatNamesTheHostOnlyAsCommonName) {
  FakeApiServer server(cluster_ca_.IssueServerCertificate(
      /*subject_alt_name=*/"", /*common_name=*/"localhost"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "localhost"));

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  EXPECT_TRUE(status.IsIOError()) << status.ToString();
  EXPECT_THAT(status.message(), HasSubstr("SSL handshake failed"));
  EXPECT_THAT(server.ReceivedAuthorizationHeaders(), IsEmpty());
}

TEST_F(K8sApiClientTlsTest, ConnectionClosedDuringHandshakeDoesNotBlameCertificate) {
  net::io_context io_context;
  tcp::acceptor acceptor(io_context,
                         tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
  const int port = acceptor.local_endpoint().port();
  ASSERT_NO_FATAL_FAILURE(UseApiServer(port, "127.0.0.1"));
  // Returning from the handler destroys the socket, which closes the connection.
  acceptor.async_accept([](beast::error_code, tcp::socket) {});
  std::thread server_thread([&io_context] { io_context.run(); });

  nlohmann::json response;
  Status status = K8sApiGet("/api/v1/namespaces", response);
  io_context.stop();
  server_thread.join();

  EXPECT_TRUE(status.IsIOError()) << status.ToString();
  EXPECT_THAT(status.message(),
              HasSubstr(absl::StrCat("SSL handshake failed with 127.0.0.1 port ", port)));
  // The client never saw a certificate, so the error doesn't mention one.
  EXPECT_THAT(status.message(), Not(HasSubstr("certificate")));
}

TEST_F(K8sApiClientTlsTest, PostAndPutRejectSelfSignedCertificate) {
  FakeApiServer server(MakeSelfSignedCertificate("IP:127.0.0.1"));
  ASSERT_NO_FATAL_FAILURE(UseApiServer(server.port(), "127.0.0.1"));

  const nlohmann::json body = {{"kind", "Lease"}};
  nlohmann::json response;
  Status post_status = K8sApiPost("/apis/coordination.k8s.io/v1/leases", body, response);
  EXPECT_TRUE(post_status.IsIOError()) << post_status.ToString();
  Status put_status = K8sApiPut("/apis/coordination.k8s.io/v1/leases", body, response);
  EXPECT_TRUE(put_status.IsIOError()) << put_status.ToString();
  EXPECT_THAT(server.ReceivedAuthorizationHeaders(), IsEmpty());
}

}  // namespace
}  // namespace k8s
}  // namespace rpc
}  // namespace ray
