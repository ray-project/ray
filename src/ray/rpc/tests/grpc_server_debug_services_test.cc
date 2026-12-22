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

#include <grpcpp/grpcpp.h>

#include <memory>
#include <thread>

#include "gtest/gtest.h"
#include "ray/rpc/grpc_server.h"
#include "ray/rpc/tests/grpc_test_common.h"
#include "src/proto/grpc/channelz/channelz.grpc.pb.h"
#include "src/proto/grpc/health/v1/health.grpc.pb.h"
#include "src/proto/grpc/reflection/v1alpha/reflection.grpc.pb.h"

namespace ray {
namespace rpc {

class GrpcServerDebugServicesTest : public ::testing::Test {
 protected:
  void SetUp() override {
    handler_thread_ = std::thread([this]() {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          handler_io_service_.get_executor());
      handler_io_service_.run();
    });
    grpc_server_ = std::make_unique<GrpcServer>("test", 0, true);
    grpc_server_->RegisterService(
        std::make_unique<TestGrpcService>(handler_io_service_, test_service_handler_),
        false);
    grpc_server_->Run();
    channel_ = grpc::CreateChannel("127.0.0.1:" + std::to_string(grpc_server_->GetPort()),
                                   grpc::InsecureChannelCredentials());
  }

  void TearDown() override {
    grpc_server_->Shutdown();
    handler_io_service_.stop();
    handler_thread_.join();
  }

  grpc::StatusCode CallChannelzGetServers() {
    auto stub = grpc::channelz::v1::Channelz::NewStub(channel_);
    grpc::ClientContext context;
    grpc::channelz::v1::GetServersRequest request;
    grpc::channelz::v1::GetServersResponse response;
    return stub->GetServers(&context, request, &response).error_code();
  }

  grpc::StatusCode CallReflectionListServices() {
    auto stub = grpc::reflection::v1alpha::ServerReflection::NewStub(channel_);
    grpc::ClientContext context;
    auto stream = stub->ServerReflectionInfo(&context);
    grpc::reflection::v1alpha::ServerReflectionRequest request;
    request.set_list_services("");
    stream->Write(request);
    stream->WritesDone();
    grpc::reflection::v1alpha::ServerReflectionResponse response;
    while (stream->Read(&response)) {
    }
    return stream->Finish().error_code();
  }

  grpc::StatusCode CallHealthCheck() {
    auto stub = grpc::health::v1::Health::NewStub(channel_);
    grpc::ClientContext context;
    grpc::health::v1::HealthCheckRequest request;
    grpc::health::v1::HealthCheckResponse response;
    return stub->Check(&context, request, &response).error_code();
  }

  TestServiceHandler test_service_handler_;
  instrumented_io_context handler_io_service_;
  std::thread handler_thread_;
  std::unique_ptr<GrpcServer> grpc_server_;
  std::shared_ptr<grpc::Channel> channel_;
};

// Channelz and Server Reflection answer without the auth token, so Ray's servers
// must not serve them.
TEST_F(GrpcServerDebugServicesTest, ChannelzIsNotServed) {
  EXPECT_EQ(CallChannelzGetServers(), grpc::StatusCode::UNIMPLEMENTED);
}

TEST_F(GrpcServerDebugServicesTest, ReflectionIsNotServed) {
  EXPECT_EQ(CallReflectionListServices(), grpc::StatusCode::UNIMPLEMENTED);
}

// GCS health-checks raylets through Health, so it stays and answers without a token.
TEST_F(GrpcServerDebugServicesTest, HealthIsServedWithoutToken) {
  EXPECT_EQ(CallHealthCheck(), grpc::StatusCode::OK);
}

}  // namespace rpc
}  // namespace ray
