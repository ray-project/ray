// Copyright 2021 The Ray Authors.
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

#include <chrono>
#include <functional>
#include <memory>
#include <thread>

#include "gtest/gtest.h"
#include "ray/common/ray_config.h"
#include "ray/rpc/grpc_client.h"
#include "ray/rpc/grpc_server.h"
#include "ray/rpc/tests/grpc_test_common.h"
#include "src/ray/protobuf/test_service.grpc.pb.h"

namespace ray {
namespace rpc {

namespace {
// Polls `predicate` every 100ms until it returns true or `timeout` elapses.
// Mirrors the WaitUntil helper in gcs_client_reconnection_test.cc.
bool WaitUntil(const std::function<bool()> &predicate, std::chrono::nanoseconds timeout) {
  const auto start = std::chrono::steady_clock::now();
  while (std::chrono::steady_clock::now() - start <= timeout) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  return false;
}
}  // namespace

class TestGrpcServerClientFixture : public ::testing::Test {
 public:
  void SetUp() {
    // Prepare and start test server.
    handler_thread_ = std::make_unique<std::thread>([this]() {
      /// The asio work to keep handler_io_service_ alive.
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
          handler_io_service_work_(handler_io_service_.get_executor());
      handler_io_service_.run();
    });
    grpc_server_.reset(new GrpcServer("test", 0, true));
    grpc_server_->RegisterService(
        std::make_unique<TestGrpcService>(handler_io_service_, test_service_handler_),
        false);
    grpc_server_->Run();

    // Wait until server starts listening.
    while (grpc_server_->GetPort() == 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Prepare a client
    client_thread_ = std::make_unique<std::thread>([this]() {
      /// The asio work to keep client_io_service_ alive.
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type>
          client_io_service_work_(client_io_service_.get_executor());
      client_io_service_.run();
    });
    client_call_manager_.reset(
        new ClientCallManager(client_io_service_, false, /*local_address=*/""));
    grpc_client_.reset(new GrpcClient<TestService>(
        "127.0.0.1", grpc_server_->GetPort(), *client_call_manager_));
  }

  void ShutdownClient() {
    grpc_client_.reset();
    client_call_manager_.reset();
    client_io_service_.stop();
    if (client_thread_->joinable()) {
      client_thread_->join();
    }
  }

  void ShutdownServer() {
    grpc_server_->Shutdown();
    handler_io_service_.stop();
    if (handler_thread_->joinable()) {
      handler_thread_->join();
    }
  }

  void TearDown() {
    // Cleanup stuffs.
    ShutdownClient();
    ShutdownServer();
  }

 protected:
  VOID_RPC_CLIENT_METHOD(TestService, Ping, grpc_client_, /*method_timeout_ms*/ -1, )
  VOID_RPC_CLIENT_METHOD(TestService,
                         PingTimeout,
                         grpc_client_,
                         /*method_timeout_ms*/ 100, )
  // Server
  TestServiceHandler test_service_handler_;
  instrumented_io_context handler_io_service_;
  std::unique_ptr<std::thread> handler_thread_;
  std::unique_ptr<GrpcServer> grpc_server_;
  grpc::CompletionQueue cq_;
  std::shared_ptr<grpc::Channel> channel_;
  // Client
  instrumented_io_context client_io_service_;
  std::unique_ptr<std::thread> client_thread_;
  std::unique_ptr<ClientCallManager> client_call_manager_;
  std::unique_ptr<GrpcClient<TestService>> grpc_client_;
};

TEST_F(TestGrpcServerClientFixture, TestBasic) {
  // Send request
  PingRequest request;
  std::atomic<bool> done(false);
  Ping(request, [&done](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "replied, status=" << status;
    done = true;
  });
  while (!done) {
    RAY_LOG(INFO) << "waiting";
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
}

TEST_F(TestGrpcServerClientFixture, TestBackpressure) {
  // Send a request which won't be replied to.
  PingRequest request;
  request.set_no_reply(true);
  Ping(request, [](const Status &status, const PingReply &reply) {
    FAIL() << "Should have no response.";
  });
  while (test_service_handler_.request_count <= 0) {
    RAY_LOG(INFO) << "Waiting for request to arrive";
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
  // Send a normal request, this request will be blocked by backpressure since
  // max_active_rpcs is 1.
  request.set_no_reply(false);
  Ping(request, [](const Status &status, const PingReply &reply) {
    FAIL() << "Should have no response.";
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(5000));
  ASSERT_EQ(test_service_handler_.request_count, 1);
}

TEST_F(TestGrpcServerClientFixture, TestClientCallManagerTimeout) {
  // Reinit ClientCallManager with short timeout.
  grpc_client_.reset();
  client_call_manager_.reset();
  client_call_manager_.reset(new ClientCallManager(client_io_service_,
                                                   false,
                                                   /*local_address=*/"",
                                                   ClusterID::Nil(),
                                                   /*num_thread=*/1,
                                                   /*call_timeout_ms=*/100));
  grpc_client_.reset(new GrpcClient<TestService>(
      "127.0.0.1", grpc_server_->GetPort(), *client_call_manager_));
  // Freeze server first, it won't reply any request.
  test_service_handler_.frozen = true;
  // Send request.
  PingRequest request;
  std::atomic<bool> call_timed_out(false);
  Ping(request, [&call_timed_out](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "Replied, status=" << status;
    ASSERT_TRUE(status.IsTimedOut());
    call_timed_out = true;
  });
  // Wait for clinet call timed out.
  while (!call_timed_out) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
  // Unfreeze server so the server thread can exit.
  test_service_handler_.frozen = false;
  while (test_service_handler_.reply_failure_count <= 0) {
    RAY_LOG(INFO) << "Waiting for reply failure";
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
}

// This test aims to test ServerCall leaking when client died before server's reply.
// Check https://github.com/ray-project/ray/pull/17863 for more context
TEST_F(TestGrpcServerClientFixture, TestClientDiedBeforeReply) {
  // Reinit ClientCallManager with short timeout, so that call won't block.
  grpc_client_.reset();
  client_call_manager_.reset();
  client_call_manager_.reset(new ClientCallManager(client_io_service_,
                                                   false,
                                                   /*local_address=*/"",
                                                   ClusterID::Nil(),
                                                   /*num_thread=*/1,
                                                   /*call_timeout_ms=*/100));
  grpc_client_.reset(new GrpcClient<TestService>(
      "127.0.0.1", grpc_server_->GetPort(), *client_call_manager_));
  // Freeze server first, it won't reply any request.
  test_service_handler_.frozen = true;
  // Send request.
  PingRequest request;
  std::atomic<bool> call_timed_out(false);
  Ping(request, [&call_timed_out](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "Replied, status=" << status;
    ASSERT_TRUE(status.IsTimedOut());
    call_timed_out = true;
  });
  // Wait for clinet call timed out. Client socket won't be closed until all calls are
  // timed out.
  while (!call_timed_out) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
  // Shutdown client before server replies.
  grpc_client_.reset();
  client_call_manager_.reset();
  // Unfreeze server, server will fail to reply.
  test_service_handler_.frozen = false;
  while (test_service_handler_.reply_failure_count <= 0) {
    RAY_LOG(INFO) << "Waiting for reply failure";
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
  // Reinit client with infinite timeout.
  client_call_manager_.reset(new ClientCallManager(
      client_io_service_, false, /*local_address=*/"", ClusterID::FromRandom()));
  grpc_client_.reset(new GrpcClient<TestService>(
      "127.0.0.1", grpc_server_->GetPort(), *client_call_manager_));
  // Send again, this request should be replied. If any leaking happened, this call won't
  // be replied to since the max_active_rpcs is 1.
  std::atomic<bool> done(false);
  Ping(request, [&done](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "replied, status=" << status;
    done = true;
  });
  while (!done) {
    RAY_LOG(INFO) << "waiting";
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
}

// gRPC can keep reporting a channel as IDLE for a moment after its first call starts.
// A client with a call in flight must not look idle, or the core worker client pool
// evicts it and the next actor task goes out on a new client with fresh sequence state.
TEST_F(TestGrpcServerClientFixture, TestNotIdleWhileCallInFlight) {
  // Freeze the server so the call stays in flight.
  test_service_handler_.frozen = true;
  PingRequest request;
  std::atomic<bool> done(false);
  Ping(request, [&done](const Status &status, const PingReply &reply) { done = true; });
  for (int i = 0; i < 100; i++) {
    ASSERT_FALSE(grpc_client_->IsChannelIdleAfterRPCs());
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  test_service_handler_.frozen = false;
  while (!done) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
}

// gRPC >= 1.60 cancels a call that waits more than 30s (by default) for the server to
// request it from the completion queue. Ray's servers apply backpressure by leaving
// calls there, so `GrpcServer` must turn that limit off.
TEST_F(TestGrpcServerClientFixture, TestQueuedCallNotCancelledByServer) {
  // Freeze the server so the first call occupies the only `ServerCall`
  // (max_active_rpcs is 1).
  test_service_handler_.frozen = true;
  PingRequest request;
  std::atomic<int> num_ok(0);
  std::atomic<int> num_failed(0);
  auto callback = [&num_ok, &num_failed](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "Replied, status=" << status;
    if (status.ok()) {
      num_ok++;
    } else {
      num_failed++;
    }
  };
  Ping(request, callback);
  while (test_service_handler_.request_count < 1) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  // The second call reaches the server but can't be requested until the first one is
  // replied to. Leave it queued for longer than gRPC's default limit.
  Ping(request, callback);
  std::this_thread::sleep_for(std::chrono::seconds(32));
  ASSERT_EQ(test_service_handler_.request_count, 1);
  // Unfreeze. Replying to the first call makes the server request the next one, which
  // is when gRPC drops calls that have been queued for too long.
  test_service_handler_.frozen = false;
  while (num_ok + num_failed < 2) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_EQ(num_ok, 2);
  ASSERT_EQ(num_failed, 0);
  ASSERT_EQ(test_service_handler_.request_count, 2);
}

TEST_F(TestGrpcServerClientFixture, TestTimeoutMacro) {
  // Make sure the timeout value in the macro works as expected.
  test_service_handler_.frozen = true;
  // Send request.
  PingTimeoutRequest request;
  std::atomic<bool> call_timed_out(false);
  PingTimeout(request,
              [&call_timed_out](const Status &status, const PingTimeoutReply &reply) {
                RAY_LOG(INFO) << "Replied, status=" << status;
                ASSERT_TRUE(status.IsTimedOut());
                call_timed_out = true;
              });
  // Wait for clinet call timed out.
  while (!call_timed_out) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
  // Unfreeze server so the server thread can exit.
  test_service_handler_.frozen = false;
  while (test_service_handler_.reply_failure_count <= 0) {
    RAY_LOG(INFO) << "Waiting for reply failure";
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  }
}

TEST_F(TestGrpcServerClientFixture, TestIdleConnectionNotClosedWithDefaultConfigs) {
  // The server-side connection-lifecycle configs must default to disabled so
  // that out-of-the-box behavior is identical to before they existed
  // (rollback-safe): the server never closes an idle connection on its own.
  ASSERT_EQ(RayConfig::instance().grpc_server_max_connection_idle_ms(), -1);
  ASSERT_EQ(RayConfig::instance().grpc_server_max_connection_age_ms(), -1);
  ASSERT_EQ(RayConfig::instance().grpc_server_max_connection_age_grace_ms(), -1);
  ASSERT_FALSE(RayConfig::instance().grpc_server_keepalive_permit_without_calls());

  // Do one RPC so the channel reaches READY; afterwards it stays idle.
  PingRequest request;
  std::atomic<bool> done(false);
  Ping(request, [&done](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "replied, status=" << status;
    done = true;
  });
  while (!done) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  auto channel = grpc_client_->Channel();
  ASSERT_EQ(GRPC_CHANNEL_READY, channel->GetState(false));

  // Stay idle for 3s (3x the idle timeout used in the enabled-case test
  // below): with default configs the server must not close the connection.
  ASSERT_FALSE(
      WaitUntil([channel]() { return channel->GetState(false) != GRPC_CHANNEL_READY; },
                std::chrono::seconds(3)))
      << "Server closed an idle connection with default configs";
}

// Fixture variant that starts the server with
// grpc_server_max_connection_idle_ms=1000. RayConfig must be initialized
// before the server starts because GrpcServer::Run() reads
// RayConfig::instance() when building the server. TearDown resets RayConfig
// to defaults so other tests in this process are unaffected.
class TestGrpcServerMaxConnectionIdleFixture : public TestGrpcServerClientFixture {
 public:
  void SetUp() override {
    RayConfig::instance().initialize(R"({"grpc_server_max_connection_idle_ms": 1000})");
    TestGrpcServerClientFixture::SetUp();
  }

  void TearDown() override {
    TestGrpcServerClientFixture::TearDown();
    // Reset all configs to their defaults/env vars.
    RayConfig::instance().initialize("");
  }
};

TEST_F(TestGrpcServerMaxConnectionIdleFixture, TestServerClosesIdleConnection) {
  // Sanity check: the override applied before server startup took effect.
  ASSERT_EQ(RayConfig::instance().grpc_server_max_connection_idle_ms(), 1000);

  // Do one RPC so the channel reaches READY; afterwards the connection is idle.
  PingRequest request;
  std::atomic<bool> done(false);
  Ping(request, [&done](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "replied, status=" << status;
    done = true;
  });
  while (!done) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  auto channel = grpc_client_->Channel();
  ASSERT_EQ(GRPC_CHANNEL_READY, channel->GetState(false));

  // With grpc_server_max_connection_idle_ms=1000 the server sends GOAWAY and
  // closes the connection about 1s after the last RPC finishes. The client
  // channel must leave READY (IDLE on graceful GOAWAY, TRANSIENT_FAILURE on
  // abrupt close) well within 10s.
  ASSERT_TRUE(
      WaitUntil([channel]() { return channel->GetState(false) != GRPC_CHANNEL_READY; },
                std::chrono::seconds(10)))
      << "Server did not close the idle connection within 10s";

  // A new RPC makes the channel reconnect automatically and should succeed.
  done = false;
  Ping(request, [&done](const Status &status, const PingReply &reply) {
    RAY_LOG(INFO) << "replied after reconnect, status=" << status;
    done = true;
  });
  while (!done) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

}  // namespace rpc
}  // namespace ray
