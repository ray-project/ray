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

#include "ray/rpc/authentication/k8s_util.h"

#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/address.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/error.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/version.hpp>
#include <chrono>
#include <fstream>
#include <optional>
#include <string>
#include <utility>

#include "absl/strings/str_cat.h"
#include "absl/strings/strip.h"
#include "nlohmann/json.hpp"
#include "ray/rpc/authentication/k8s_constants.h"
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

// Reads the content of a file into a string.
std::string ReadFile(const std::string &path) {
  std::ifstream file(path);
  if (!file.is_open()) {
    return "";
  }
  return std::string((std::istreambuf_iterator<char>(file)),
                     std::istreambuf_iterator<char>());
}

constexpr int kK8sApiTimeoutSecs = 5;

// Where the pod's service account CA certificate and token are read from. Tests point
// these at their own files with SetServiceAccountPaths.
struct ServiceAccountPaths {
  std::string ca_cert = kK8sCaCertPath;
  std::string token = kK8sSaTokenPath;
};

ServiceAccountPaths &GetServiceAccountPaths() {
  static auto *paths = new ServiceAccountPaths();
  return *paths;
}

}  // namespace

bool k8s_client_initialized = false;
std::once_flag k8s_client_config_flag;

static const char *k8s_host = nullptr;
static const char *k8s_port = nullptr;

void SetServiceAccountPaths(std::string ca_cert_path, std::string sa_token_path) {
  GetServiceAccountPaths() = {std::move(ca_cert_path), std::move(sa_token_path)};
}

void InitK8sClientConfig() {
  k8s_host = std::getenv(kK8sServiceHostEnvVar);
  k8s_port = std::getenv(kK8sServicePortEnvVar);
  if (k8s_host == nullptr || k8s_port == nullptr) {
    RAY_LOG(WARNING)
        << kK8sServiceHostEnvVar << " or " << kK8sServicePortEnvVar << " not set. "
        << "Cannot initialize Kubernetes client for k8s authentication mode.";
    k8s_host = nullptr;
    return;
  }

  const ServiceAccountPaths &paths = GetServiceAccountPaths();
  std::string k8s_sa_token = ReadFile(paths.token);
  if (k8s_sa_token.empty()) {
    RAY_LOG(WARNING) << "Failed to read Kubernetes service account token from "
                     << paths.token;
    k8s_host = nullptr;  // Invalidate config
    return;
  }

  std::ifstream ca_cert_file(paths.ca_cert);
  if (!ca_cert_file.is_open()) {
    RAY_LOG(WARNING) << "Failed to open Kubernetes CA certificate from " << paths.ca_cert;
    k8s_host = nullptr;  // Invalidate config
    return;
  }

  k8s_client_initialized = true;
}

// Opens a TLS connection to the Kubernetes API server. The handshake succeeds only if the
// server's certificate chains to the service account CA and is issued to
// KUBERNETES_SERVICE_HOST, as a DNS name or an IP address.
//
// The verification settings go on `ctx` before `stream` is created, because creating the
// stream copies the context's verify mode into it: a change to `ctx` made afterwards
// does not reach this connection.
static Status ConnectToK8sApiServer(net::io_context &ioc,
                                    ssl::context &ctx,
                                    std::optional<ssl::stream<beast::tcp_stream>> &stream,
                                    std::chrono::steady_clock::time_point deadline) {
  beast::error_code ec;
  ctx.load_verify_file(GetServiceAccountPaths().ca_cert, ec);
  if (ec) {
    return Status::IOError(absl::StrCat("Failed to load CA cert: ", ec.message()));
  }
  ctx.set_verify_mode(ssl::verify_peer, ec);
  if (ec) {
    return Status::IOError(absl::StrCat("Failed to set verify mode: ", ec.message()));
  }

  stream.emplace(ioc, ctx);

  // Require the certificate to name the API server, not just any certificate the CA
  // signed. The expected name is KUBERNETES_SERVICE_HOST: the kubelet sets it to the
  // ClusterIP of the `kubernetes` Service, and a pod spec can override it with a DNS
  // name. BoringSSL compares it with the certificate's subject alternative names during
  // the handshake.
  X509_VERIFY_PARAM *verify_param = SSL_get0_param(stream->native_handle());
  beast::error_code address_ec;
  net::ip::make_address(k8s_host, address_ec);
  const bool host_is_ip = !address_ec;
  // A DNS name can end in a dot, which tells the resolver not to try search domains. The
  // dot isn't part of the name in a certificate or in SNI.
  const std::string server_name(absl::StripSuffix(k8s_host, "."));
  // Without this flag, BoringSSL compares a DNS name with the subject's Common Name when
  // the certificate has no subject alternative names.
  X509_VERIFY_PARAM_set_hostflags(verify_param, X509_CHECK_FLAG_NEVER_CHECK_SUBJECT);
  const int expected_name_set =
      host_is_ip ? X509_VERIFY_PARAM_set1_ip_asc(verify_param, server_name.c_str())
                 : X509_VERIFY_PARAM_set1_host(
                       verify_param, server_name.data(), server_name.size());
  if (expected_name_set != 1) {
    return Status::IOError(absl::StrCat(
        "Failed to set the expected Kubernetes API server name: ", k8s_host));
  }

  beast::get_lowest_layer(*stream).expires_at(deadline);

  // SNI can't carry an IP address (RFC 6066, section 3), so send it only for a DNS name.
  if (!host_is_ip &&
      !SSL_set_tlsext_host_name(stream->native_handle(), server_name.c_str())) {
    ec = beast::error_code{static_cast<int>(::ERR_get_error()),
                           net::error::get_ssl_category()};
    return Status::IOError(absl::StrCat("Failed to set SNI hostname: ", ec.message()));
  }

  tcp::resolver resolver(ioc);
  auto const results = resolver.resolve(k8s_host, k8s_port, ec);
  if (ec) {
    return Status::IOError(absl::StrCat("Failed to resolve K8s host: ", ec.message()));
  }

  beast::get_lowest_layer(*stream).connect(results, ec);
  if (ec) {
    return Status::IOError(absl::StrCat("Failed to connect to K8s host: ", ec.message()));
  }

  beast::get_lowest_layer(*stream).expires_at(deadline);
  stream->handshake(ssl::stream_base::client, ec);
  if (ec) {
    std::string reason = ec.message();
    const long verify_result = SSL_get_verify_result(stream->native_handle());
    // X509_V_ERR_INVALID_CALL means the handshake failed before the certificate was
    // checked, for example because the server closed the connection.
    if (verify_result != X509_V_OK && verify_result != X509_V_ERR_INVALID_CALL) {
      absl::StrAppend(&reason,
                      " (",
                      X509_verify_cert_error_string(verify_result),
                      "). The API server certificate must be signed by the CA in ",
                      GetServiceAccountPaths().ca_cert,
                      " and name ",
                      server_name,
                      ", from ",
                      kK8sServiceHostEnvVar);
    }
    return Status::IOError(absl::StrCat(
        "SSL handshake failed with ", k8s_host, " port ", k8s_port, ": ", reason));
  }

  return Status::OK();
}

Status K8sApiPost(const std::string &path,
                  const nlohmann::json &body,
                  nlohmann::json &response_json) {
  if (!k8s_client_initialized || k8s_host == nullptr || k8s_port == nullptr) {
    return Status::Invalid("Kubernetes client configuration is not initialized.");
  }

  std::string k8s_sa_token = ReadFile(GetServiceAccountPaths().token);

  try {
    auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(kK8sApiTimeoutSecs);
    net::io_context ioc;
    ssl::context ctx(ssl::context::tlsv12_client);
    std::optional<ssl::stream<beast::tcp_stream>> tls_stream;
    RAY_RETURN_NOT_OK(ConnectToK8sApiServer(ioc, ctx, tls_stream, deadline));
    ssl::stream<beast::tcp_stream> &stream = *tls_stream;

    http::request<http::string_body> req{http::verb::post, path, 11};
    req.set(http::field::host, k8s_host);
    req.set(http::field::user_agent, BOOST_BEAST_VERSION_STRING);
    req.set(http::field::content_type, "application/json");
    std::string auth_header = "Bearer " + k8s_sa_token;
    req.set(http::field::authorization, auth_header);
    req.body() = body.dump();
    req.prepare_payload();

    beast::get_lowest_layer(stream).expires_at(deadline);
    http::write(stream, req);

    beast::get_lowest_layer(stream).expires_at(deadline);
    beast::flat_buffer buffer;
    http::response<http::string_body> res;
    http::read(stream, buffer, res);

    if (res.result() != http::status::ok && res.result() != http::status::created) {
      RAY_LOG(WARNING) << "Kubernetes API Post request returned HTTP status "
                       << res.result_int() << ". Response: " << res.body();
      if (res.result() == http::status::conflict) {
        return Status::AlreadyExists(absl::StrCat("Conflict: ", res.body()));
      }
      return Status::IOError(
          absl::StrCat("HTTP error ", res.result_int(), ": ", res.body()));
    }

    response_json = nlohmann::json::parse(res.body());

    beast::error_code ec;
    stream.shutdown(ec);
    if (ec == net::error::eof) {
      ec.assign(0, ec.category());
    }
    if (ec) {
      RAY_LOG(WARNING) << "SSL stream shutdown failed: " << ec.message();
    }
  } catch (const std::exception &e) {
    RAY_LOG(ERROR) << "Kubernetes API Post request failed: " << e.what();
    std::string err_msg(e.what());
    if (err_msg.find("Operation aborted") != std::string::npos ||
        err_msg.find("timeout") != std::string::npos) {
      return Status::TimedOut(
          absl::StrCat("Kubernetes API Post request timed out: ", e.what()));
    }
    return Status::IOError(
        absl::StrCat("Kubernetes API Post request failed: ", e.what()));
  }

  return Status::OK();
}

Status K8sApiGet(const std::string &path, nlohmann::json &response_json) {
  if (!k8s_client_initialized || k8s_host == nullptr || k8s_port == nullptr) {
    return Status::Invalid("Kubernetes client configuration is not initialized.");
  }

  std::string k8s_sa_token = ReadFile(GetServiceAccountPaths().token);

  try {
    auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(kK8sApiTimeoutSecs);
    net::io_context ioc;
    ssl::context ctx(ssl::context::tlsv12_client);
    std::optional<ssl::stream<beast::tcp_stream>> tls_stream;
    RAY_RETURN_NOT_OK(ConnectToK8sApiServer(ioc, ctx, tls_stream, deadline));
    ssl::stream<beast::tcp_stream> &stream = *tls_stream;

    http::request<http::empty_body> req{http::verb::get, path, 11};
    req.set(http::field::host, k8s_host);
    req.set(http::field::user_agent, BOOST_BEAST_VERSION_STRING);
    std::string auth_header = "Bearer " + k8s_sa_token;
    req.set(http::field::authorization, auth_header);

    beast::get_lowest_layer(stream).expires_at(deadline);
    http::write(stream, req);

    beast::get_lowest_layer(stream).expires_at(deadline);
    beast::flat_buffer buffer;
    http::response<http::string_body> res;
    http::read(stream, buffer, res);

    if (res.result() != http::status::ok) {
      RAY_LOG(WARNING) << "Kubernetes API Get request returned HTTP status "
                       << res.result_int() << ". Response: " << res.body();
      if (res.result() == http::status::not_found) {
        return Status::NotFound(absl::StrCat("Resource not found: ", res.body()));
      }
      return Status::IOError(
          absl::StrCat("HTTP error ", res.result_int(), ": ", res.body()));
    }

    response_json = nlohmann::json::parse(res.body());

    auto date_hdr = res[http::field::date];
    if (!date_hdr.empty()) {
      response_json["__api_server_date__"] = std::string(date_hdr);
    }

    beast::error_code ec;
    stream.shutdown(ec);
    if (ec == net::error::eof) {
      ec.assign(0, ec.category());
    }
    if (ec) {
      RAY_LOG(WARNING) << "SSL stream shutdown failed: " << ec.message();
    }
  } catch (const std::exception &e) {
    RAY_LOG(ERROR) << "Kubernetes API Get request failed: " << e.what();
    std::string err_msg(e.what());
    if (err_msg.find("Operation aborted") != std::string::npos ||
        err_msg.find("timeout") != std::string::npos) {
      return Status::TimedOut(
          absl::StrCat("Kubernetes API Get request timed out: ", e.what()));
    }
    return Status::IOError(absl::StrCat("Kubernetes API Get request failed: ", e.what()));
  }

  return Status::OK();
}

Status K8sApiPut(const std::string &path,
                 const nlohmann::json &body,
                 nlohmann::json &response_json) {
  if (!k8s_client_initialized || k8s_host == nullptr || k8s_port == nullptr) {
    return Status::Invalid("Kubernetes client configuration is not initialized.");
  }

  std::string k8s_sa_token = ReadFile(GetServiceAccountPaths().token);

  try {
    auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(kK8sApiTimeoutSecs);
    net::io_context ioc;
    ssl::context ctx(ssl::context::tlsv12_client);
    std::optional<ssl::stream<beast::tcp_stream>> tls_stream;
    RAY_RETURN_NOT_OK(ConnectToK8sApiServer(ioc, ctx, tls_stream, deadline));
    ssl::stream<beast::tcp_stream> &stream = *tls_stream;

    http::request<http::string_body> req{http::verb::put, path, 11};
    req.set(http::field::host, k8s_host);
    req.set(http::field::user_agent, BOOST_BEAST_VERSION_STRING);
    req.set(http::field::content_type, "application/json");
    std::string auth_header = "Bearer " + k8s_sa_token;
    req.set(http::field::authorization, auth_header);
    req.body() = body.dump();
    req.prepare_payload();

    beast::get_lowest_layer(stream).expires_at(deadline);
    http::write(stream, req);

    beast::get_lowest_layer(stream).expires_at(deadline);
    beast::flat_buffer buffer;
    http::response<http::string_body> res;
    http::read(stream, buffer, res);

    if (res.result() != http::status::ok && res.result() != http::status::created) {
      RAY_LOG(WARNING) << "Kubernetes API Put request returned HTTP status "
                       << res.result_int() << ". Response: " << res.body();
      if (res.result() == http::status::conflict) {
        return Status::AlreadyExists(absl::StrCat("Conflict: ", res.body()));
      }
      return Status::IOError(
          absl::StrCat("HTTP error ", res.result_int(), ": ", res.body()));
    }

    response_json = nlohmann::json::parse(res.body());

    beast::error_code ec;
    stream.shutdown(ec);
    if (ec == net::error::eof) {
      ec.assign(0, ec.category());
    }
    if (ec) {
      RAY_LOG(WARNING) << "SSL stream shutdown failed: " << ec.message();
    }
  } catch (const std::exception &e) {
    RAY_LOG(ERROR) << "Kubernetes API Put request failed: " << e.what();
    std::string err_msg(e.what());
    if (err_msg.find("Operation aborted") != std::string::npos ||
        err_msg.find("timeout") != std::string::npos) {
      return Status::TimedOut(
          absl::StrCat("Kubernetes API Put request timed out: ", e.what()));
    }
    return Status::IOError(absl::StrCat("Kubernetes API Put request failed: ", e.what()));
  }

  return Status::OK();
}

bool ValidateToken(const AuthenticationToken &token) {
  std::string token_str = token.GetRawValue();

  nlohmann::json token_review_req = {{"apiVersion", kAuthenticationAPIVersion},
                                     {"kind", kTokenReviewKind},
                                     {"spec", {{"token", token_str}}}};
  nlohmann::json token_review_resp;

  Status token_review_status = k8s::K8sApiPost(
      kAuthenticationV1TokenReviewPath, token_review_req, token_review_resp);
  if (!token_review_status.ok()) {
    RAY_LOG(WARNING) << "Kubernetes TokenReview request failed: "
                     << token_review_status.ToString();
    return false;
  }

  if (!token_review_resp.contains("status") ||
      !token_review_resp["status"].contains("authenticated") ||
      !token_review_resp["status"]["authenticated"].get<bool>()) {
    std::string error_msg = "Invalid token";
    if (token_review_resp.contains("status") &&
        token_review_resp["status"].contains("error")) {
      error_msg = token_review_resp["status"]["error"].get<std::string>();
    }
    RAY_LOG(WARNING) << "Kubernetes token review failed: " << error_msg;
    return false;
  }

  const char *ray_cluster_name_env = std::getenv(kRayClusterNameEnvVar);
  const char *ray_cluster_namespace_env = std::getenv(kRayClusterNamespaceEnvVar);

  if (ray_cluster_name_env == nullptr || ray_cluster_namespace_env == nullptr) {
    RAY_LOG(WARNING) << kRayClusterNameEnvVar << " or " << kRayClusterNamespaceEnvVar
                     << " env var not set, "
                     << "authorization check failed.";
    return false;
  }

  nlohmann::json spec;
  spec["resourceAttributes"] = {{"group", kRayResourceGroup},
                                {"resource", kRayClusterResourceName},
                                {"name", ray_cluster_name_env},
                                {"verb", kRayClusterRayUserVerb},
                                {"namespace", ray_cluster_namespace_env}};

  auto user_info = token_review_resp["status"]["user"];
  if (user_info.contains("username")) {
    spec["user"] = user_info["username"];
  }
  if (user_info.contains("groups")) {
    spec["groups"] = user_info["groups"];
  }
  if (user_info.contains("extra")) {
    spec["extra"] = user_info["extra"];
  }

  nlohmann::json subject_access_review_req = {{"apiVersion", kAuthorizationAPIVersion},
                                              {"kind", kSubjectAccessReviewKind},
                                              {"spec", spec}};
  nlohmann::json subject_access_review_resp;

  Status subject_access_review_status =
      k8s::K8sApiPost(kAuthorizationV1SubjectAccessReviewPath,
                      subject_access_review_req,
                      subject_access_review_resp);
  if (!subject_access_review_status.ok()) {
    RAY_LOG(WARNING) << "Kubernetes SubjectAccessReview request failed: "
                     << subject_access_review_status.ToString();
    return false;
  }

  if (!subject_access_review_resp.contains("status") ||
      !subject_access_review_resp["status"].contains("allowed") ||
      !subject_access_review_resp["status"]["allowed"].get<bool>()) {
    RAY_LOG(WARNING) << "User '" << user_info["username"].get<std::string>()
                     << "' is not authorized to access RayCluster '"
                     << ray_cluster_name_env << "' with verb 'ray-user'.";
    return false;
  }

  return true;
}

}  // namespace k8s
}  // namespace rpc
}  // namespace ray
