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

#include <array>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <cstring>
#include <fstream>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/ray_config.h"
#include "ray/common/status.h"
#include "ray/gcs/store_client/redis_context.h"
#include "ray/util/clock.h"

namespace ray {
namespace gcs {
namespace {

using boost::asio::ip::tcp;

// Test certificates, valid until 2126. Generated with:
//   openssl req -x509 -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
//     -keyout ca.key -out ca.crt -days 36500 -subj '/CN=Test Redis CA' \
//     -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign'
//   openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
//     -keyout localhost.key -out localhost.csr -subj '/CN=localhost'
//   openssl x509 -req -in localhost.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
//     -days 36500 -sha256 -out localhost.crt \
//     -extfile <(echo 'subjectAltName=DNS:localhost')
// and the same for the other two with CN=ip, IP:127.0.0.1 and CN=other,
// DNS:other.example.

// Signs every certificate below.
constexpr char kCaCert[] = R"(
-----BEGIN CERTIFICATE-----
MIIBljCCAT2gAwIBAgIUQvyoMSH3/jQBArLLT+zMjL7M5UUwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNVGVzdCBSZWRpcyBDQTAgFw0yNjEyMTgxOTAxMzNaGA8yMTI2
MTEyNDE5MDEzM1owGDEWMBQGA1UEAwwNVGVzdCBSZWRpcyBDQTBZMBMGByqGSM49
AgEGCCqGSM49AwEHA0IABIPgMfuJSS/YkqSEUddlMLVGdW+bu67u5/XldLPoocOz
dT8Q0AGDGw93WwVwRE8lO6ps2Rm+gB235Hg4BOa7EqmjYzBhMB0GA1UdDgQWBBTe
BdMHpKSpihboNlbGVvRl/Fp9izAfBgNVHSMEGDAWgBTeBdMHpKSpihboNlbGVvRl
/Fp9izAPBgNVHRMBAf8EBTADAQH/MA4GA1UdDwEB/wQEAwICBDAKBggqhkjOPQQD
AgNHADBEAiBy7szjg44JQmCALEwt4CUHAOvndvOsL10QFOvdoNBYWgIgKOyb+t6w
qnkzbEe3KXR16Py0rr+o/tDtPBRh7lw/8cI=
-----END CERTIFICATE-----
)";

// SAN DNS:localhost.
constexpr char kLocalhostCert[] = R"(
-----BEGIN CERTIFICATE-----
MIIBiDCCAS6gAwIBAgIUDAycC0MNPOfyuuuit8IoPVKil4UwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNVGVzdCBSZWRpcyBDQTAgFw0yNjEyMTgxOTAxMzNaGA8yMTI2
MTEyNDE5MDEzM1owFDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYI
KoZIzj0DAQcDQgAEnEMUEM94w6RwzFjYWRitp5WzHqcYDWhAqHv88Niesppn+T/L
6yzhOVg7V9HLe1cQof4CkuoQzfxKO8vtwbsBJqNYMFYwFAYDVR0RBA0wC4IJbG9j
YWxob3N0MB0GA1UdDgQWBBRMbw2MQWnIClKPvnwqtVgSUkQ7tDAfBgNVHSMEGDAW
gBTeBdMHpKSpihboNlbGVvRl/Fp9izAKBggqhkjOPQQDAgNIADBFAiEA3N21UowU
8qaq1QyJWlc7SAPM/cJxGWjHYpFCeoewIPICIALvSzYpJPvBGS8At9DNfQcAIwl3
1udfaP7FDZBBvDMs
-----END CERTIFICATE-----
)";

constexpr char kLocalhostKey[] = R"(
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg74Kvzk39nvIUYAbZ
6zTcJVNthN+3bUGhD2uFViz8w1qhRANCAAScQxQQz3jDpHDMWNhZGK2nlbMepxgN
aECoe/zw2J6ymmf5P8vrLOE5WDtX0ct7VxCh/gKS6hDN/Eo7y+3BuwEm
-----END PRIVATE KEY-----
)";

// SAN IP:127.0.0.1.
constexpr char kIpCert[] = R"(
-----BEGIN CERTIFICATE-----
MIIBfTCCASKgAwIBAgIUDAycC0MNPOfyuuuit8IoPVKil4YwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNVGVzdCBSZWRpcyBDQTAgFw0yNjEyMTgxOTAxMzNaGA8yMTI2
MTEyNDE5MDEzM1owDTELMAkGA1UEAwwCaXAwWTATBgcqhkjOPQIBBggqhkjOPQMB
BwNCAAS0i/JW007yrD3OZ4hWrAo206zjYuNUech0QYIzHfTfUzqwM0kXWu2Ks8AH
4lHpq3TP9WflxmKaObcXUOomwMpgo1MwUTAPBgNVHREECDAGhwR/AAABMB0GA1Ud
DgQWBBS+IF4Rjkav55/OxheDPDcpqFR6fjAfBgNVHSMEGDAWgBTeBdMHpKSpihbo
NlbGVvRl/Fp9izAKBggqhkjOPQQDAgNJADBGAiEA5LurenPi0ehnOywHU/OD9rj6
6cgUwUKEoVfFIiWIOrMCIQClXC4HzIA6PO9ZASDm10IxabD2xFEuMaKI4o1duuNw
qw==
-----END CERTIFICATE-----
)";

constexpr char kIpKey[] = R"(
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgSjB5qYEv2+7cxv2I
HJi0Lj7erbwA+h+7sn7yOkJnNGGhRANCAAS0i/JW007yrD3OZ4hWrAo206zjYuNU
ech0QYIzHfTfUzqwM0kXWu2Ks8AH4lHpq3TP9WflxmKaObcXUOomwMpg
-----END PRIVATE KEY-----
)";

// SAN DNS:other.example.
constexpr char kOtherCert[] = R"(
-----BEGIN CERTIFICATE-----
MIIBhzCCAS6gAwIBAgIUDAycC0MNPOfyuuuit8IoPVKil4cwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNVGVzdCBSZWRpcyBDQTAgFw0yNjEyMTgxOTAxMzNaGA8yMTI2
MTEyNDE5MDEzM1owEDEOMAwGA1UEAwwFb3RoZXIwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAASKPhFTF1fFkEP1nqm+JQboP8h2BAOrVNZ/6+n3YfH7jpI3Up8ytWk6
nfNmBf0HOYxkJK93F9T9PJw4qalBN9+Do1wwWjAYBgNVHREEETAPgg1vdGhlci5l
eGFtcGxlMB0GA1UdDgQWBBS7D5FS3L2SQl1WUuJlra9xaRsvGTAfBgNVHSMEGDAW
gBTeBdMHpKSpihboNlbGVvRl/Fp9izAKBggqhkjOPQQDAgNHADBEAiA7cMDUTCQs
CtvWRyS4uuWZlN4iXQHOuM52Bve9IdqqCgIgVQN7IcuYMEVMQwSTmI8RtNixMTJO
7FK0HkFgL9jjUwY=
-----END CERTIFICATE-----
)";

constexpr char kOtherKey[] = R"(
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgS4CCMXwSpU4CZiCU
qbc8VMOgn6ONp98B1YlaBGQUf0OhRANCAASKPhFTF1fFkEP1nqm+JQboP8h2BAOr
VNZ/6+n3YfH7jpI3Up8ytWk6nfNmBf0HOYxkJK93F9T9PJw4qalBN9+D
-----END PRIVATE KEY-----
)";

// Pops the first complete RESP command off `buffer` into `command`.
bool PopCommand(std::string *buffer, std::vector<std::string> *command) {
  size_t line_end = buffer->find("\r\n");
  if (line_end == std::string::npos) {
    return false;
  }
  const int count = std::stoi(buffer->substr(1, line_end - 1));
  size_t pos = line_end + 2;
  std::vector<std::string> args;
  for (int i = 0; i < count; ++i) {
    line_end = buffer->find("\r\n", pos);
    if (line_end == std::string::npos) {
      return false;
    }
    const size_t length = std::stoul(buffer->substr(pos + 1, line_end - pos - 1));
    pos = line_end + 2;
    if (buffer->size() < pos + length + 2) {
      return false;
    }
    args.push_back(buffer->substr(pos, length));
    pos += length + 2;
  }
  buffer->erase(0, pos);
  *command = std::move(args);
  return true;
}

// One TLS connection to FakeTlsRedis.
class FakeTlsRedisSession : public std::enable_shared_from_this<FakeTlsRedisSession> {
 public:
  FakeTlsRedisSession(tcp::socket socket,
                      boost::asio::ssl::context &ssl_context,
                      std::string del_reply)
      : stream_(std::move(socket), ssl_context), del_reply_(std::move(del_reply)) {}

  void Start() {
    stream_.async_handshake(
        boost::asio::ssl::stream_base::server,
        [self = shared_from_this()](const boost::system::error_code &ec) {
          if (!ec) {
            self->Read();
          }
        });
  }

 private:
  void Read() {
    stream_.async_read_some(
        boost::asio::buffer(chunk_),
        [self = shared_from_this()](const boost::system::error_code &ec, size_t n) {
          if (ec) {
            return;
          }
          self->input_.append(self->chunk_.data(), n);
          self->Reply();
        });
  }

  void Reply() {
    output_.clear();
    std::vector<std::string> command;
    while (PopCommand(&input_, &command)) {
      if (command[0] == "INFO") {
        // Neither a Sentinel nor a cluster.
        output_ += "$0\r\n\r\n";
      } else if (command[0] == "DEL") {
        output_ += del_reply_;
      } else {
        output_ += "+OK\r\n";
      }
    }
    if (output_.empty()) {
      Read();
      return;
    }
    boost::asio::async_write(
        stream_,
        boost::asio::buffer(output_),
        [self = shared_from_this()](const boost::system::error_code &ec, size_t) {
          if (!ec) {
            self->Read();
          }
        });
  }

  boost::asio::ssl::stream<tcp::socket> stream_;
  const std::string del_reply_;
  std::array<char, 4096> chunk_;
  std::string input_;
  std::string output_;
};

// A TLS server that presents the given certificate and answers the commands
// RedisContext::Connect() sends.
class FakeTlsRedis {
 public:
  /// \param del_reply The reply to DEL, which Connect() sends to find the
  /// cluster leader.
  FakeTlsRedis(const tcp::endpoint &endpoint,
               const char *cert,
               const char *key,
               std::string del_reply = ":0\r\n")
      : ssl_context_(boost::asio::ssl::context::tls_server),
        acceptor_(io_context_, endpoint),
        del_reply_(std::move(del_reply)) {
    ssl_context_.use_certificate_chain(boost::asio::buffer(cert, std::strlen(cert)));
    ssl_context_.use_private_key(boost::asio::buffer(key, std::strlen(key)),
                                 boost::asio::ssl::context::pem);
    port_ = acceptor_.local_endpoint().port();
    Accept();
    thread_ = std::thread([this] { io_context_.run(); });
  }

  ~FakeTlsRedis() {
    io_context_.stop();
    thread_.join();
  }

  int port() const { return port_; }

 private:
  void Accept() {
    acceptor_.async_accept([this](const boost::system::error_code &ec,
                                  tcp::socket socket) {
      if (ec) {
        return;
      }
      std::make_shared<FakeTlsRedisSession>(std::move(socket), ssl_context_, del_reply_)
          ->Start();
      Accept();
    });
  }

  // Before io_context_, so sessions that pending handlers hold go first.
  boost::asio::ssl::context ssl_context_;
  boost::asio::io_context io_context_;
  tcp::acceptor acceptor_;
  const std::string del_reply_;
  int port_ = 0;
  std::thread thread_;
};

// Where Connect("localhost") dials: the first address the name resolves to.
tcp::endpoint LocalhostEndpoint() {
  boost::asio::io_context io_context;
  tcp::resolver resolver(io_context);
  tcp::endpoint endpoint = resolver.resolve("localhost", "0").begin()->endpoint();
  endpoint.port(0);
  return endpoint;
}

tcp::endpoint Ipv4LoopbackEndpoint() {
  return tcp::endpoint(boost::asio::ip::make_address("127.0.0.1"), 0);
}

class RedisContextTlsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ca_cert_path_ = ::testing::TempDir() + "redis_context_tls_test_ca.crt";
    std::ofstream(ca_cert_path_) << kCaCert;
    RayConfig::instance().REDIS_CA_CERT() = ca_cert_path_;
  }

  void TearDown() override {
    RayConfig::instance().REDIS_CA_CERT() = "";
    RayConfig::instance().REDIS_SERVER_NAME() = "";
    RayConfig::instance().REDIS_VERIFY_SERVER_NAME() = true;
  }

  Status Connect(const std::string &host, int port) {
    instrumented_io_context io_service{/*enable_lag_probe=*/false,
                                       /*running_on_single_thread=*/true};
    FakeClock clock;
    RedisContext context(io_service, clock);
    return context.Connect(host,
                           port,
                           /*username=*/"",
                           /*password=*/"",
                           /*enable_ssl=*/true);
  }

  std::string ca_cert_path_;
};

TEST_F(RedisContextTlsTest, ChecksTheHostName) {
  FakeTlsRedis right(LocalhostEndpoint(), kLocalhostCert, kLocalhostKey);
  Status status = Connect("localhost", right.port());
  EXPECT_TRUE(status.ok()) << status.ToString();

  // Signed by the trusted CA, but for another name.
  FakeTlsRedis wrong(LocalhostEndpoint(), kOtherCert, kOtherKey);
  status = Connect("localhost", wrong.port());
  ASSERT_TRUE(status.IsRedisError()) << status.ToString();
  EXPECT_NE(status.message().find("expecting a certificate for localhost"),
            std::string::npos)
      << status.ToString();
  EXPECT_NE(status.message().find("Hostname mismatch"), std::string::npos)
      << status.ToString();
}

TEST_F(RedisContextTlsTest, ChecksTheIpAddress) {
  FakeTlsRedis right(Ipv4LoopbackEndpoint(), kIpCert, kIpKey);
  Status status = Connect("127.0.0.1", right.port());
  EXPECT_TRUE(status.ok()) << status.ToString();

  FakeTlsRedis wrong(Ipv4LoopbackEndpoint(), kLocalhostCert, kLocalhostKey);
  status = Connect("127.0.0.1", wrong.port());
  ASSERT_TRUE(status.IsRedisError()) << status.ToString();
  EXPECT_NE(status.message().find("IP address mismatch"), std::string::npos)
      << status.ToString();
}

TEST_F(RedisContextTlsTest, ServerNameReplacesTheHost) {
  RayConfig::instance().REDIS_SERVER_NAME() = "other.example";

  FakeTlsRedis right(Ipv4LoopbackEndpoint(), kOtherCert, kOtherKey);
  Status status = Connect("127.0.0.1", right.port());
  EXPECT_TRUE(status.ok()) << status.ToString();

  FakeTlsRedis wrong(LocalhostEndpoint(), kLocalhostCert, kLocalhostKey);
  status = Connect("localhost", wrong.port());
  ASSERT_TRUE(status.IsRedisError()) << status.ToString();
  EXPECT_NE(status.message().find("expecting a certificate for other.example"),
            std::string::npos)
      << status.ToString();
}

TEST_F(RedisContextTlsTest, SkipsTheNameCheckWhenTurnedOff) {
  RayConfig::instance().REDIS_VERIFY_SERVER_NAME() = false;

  FakeTlsRedis server(LocalhostEndpoint(), kOtherCert, kOtherKey);
  Status status = Connect("localhost", server.port());
  EXPECT_TRUE(status.ok()) << status.ToString();

  // The chain is still checked: kLocalhostCert didn't sign kOtherCert.
  std::ofstream(ca_cert_path_) << kLocalhostCert;
  status = Connect("localhost", server.port());
  ASSERT_TRUE(status.IsRedisError()) << status.ToString();
  EXPECT_NE(status.message().find("unable to get local issuer certificate"),
            std::string::npos)
      << status.ToString();
}

TEST_F(RedisContextTlsTest, ChecksAMovedIpAgainstTheConfiguredHost) {
  for (const bool right_cert : {true, false}) {
    SCOPED_TRACE(right_cert);
    // Has no IP SAN, so only the configured name can match it.
    FakeTlsRedis leader(Ipv4LoopbackEndpoint(),
                        right_cert ? kLocalhostCert : kOtherCert,
                        right_cert ? kLocalhostKey : kOtherKey);
    FakeTlsRedis follower(LocalhostEndpoint(),
                          kLocalhostCert,
                          kLocalhostKey,
                          "-MOVED 0 127.0.0.1:" + std::to_string(leader.port()) + "\r\n");
    Status status = Connect("localhost", follower.port());
    if (right_cert) {
      EXPECT_TRUE(status.ok()) << status.ToString();
    } else {
      ASSERT_TRUE(status.IsRedisError()) << status.ToString();
      EXPECT_NE(status.message().find("expecting a certificate for localhost"),
                std::string::npos)
          << status.ToString();
    }
  }
}

}  // namespace
}  // namespace gcs
}  // namespace ray
