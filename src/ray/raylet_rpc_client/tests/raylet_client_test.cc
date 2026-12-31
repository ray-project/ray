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

#include "ray/raylet_rpc_client/raylet_client.h"

#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/id.h"

namespace ray {
namespace rpc {

class PinRequestService : public NodeManagerService::Service {
 public:
  grpc::Status PinObjectIDs(grpc::ServerContext *,
                            const PinObjectIDsRequest *request,
                            PinObjectIDsReply *) override {
    received_request.set_value(*request);
    return grpc::Status::OK;
  }

  std::promise<PinObjectIDsRequest> received_request;
};

class RayletClientTest : public ::testing::TestWithParam<std::vector<uint64_t>> {
 protected:
  void SetUp() override {
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
    address_.set_ip_address("127.0.0.1");
    address_.set_port(port);
    client_ = std::make_unique<RayletClient>(address_, call_manager_, [] {});
    io_thread_ = std::thread([this] {
      auto work = boost::asio::make_work_guard(io_service_);
      io_service_.run();
    });
  }

  void TearDown() override {
    io_service_.stop();
    if (io_thread_.joinable()) {
      io_thread_.join();
    }
    client_.reset();
    if (server_) {
      server_->Shutdown();
    }
  }

  PinRequestService service_;
  std::unique_ptr<grpc::Server> server_;
  instrumented_io_context io_service_;
  ClientCallManager call_manager_{io_service_,
                                  /*record_stats=*/false,
                                  /*local_address=*/""};
  Address address_;
  std::unique_ptr<RayletClient> client_;
  std::thread io_thread_;
};

TEST_P(RayletClientTest, SendsPinEpochsInObjectOrder) {
  const std::vector<ObjectID> object_ids{
      ObjectID::FromRandom(), ObjectID::FromRandom(), ObjectID::FromRandom()};
  auto received_request = service_.received_request.get_future();
  client_->PinObjectIDs(address_,
                        object_ids,
                        ObjectID::Nil(),
                        WorkerID::Nil(),
                        GetParam(),
                        [](const Status &, const PinObjectIDsReply &) {});
  ASSERT_EQ(received_request.wait_for(std::chrono::seconds(10)),
            std::future_status::ready);
  const auto request = received_request.get();
  ASSERT_EQ(request.object_ids_size(), object_ids.size());
  for (size_t i = 0; i < object_ids.size(); ++i) {
    EXPECT_EQ(request.object_ids(i), object_ids[i].Binary());
  }
  ASSERT_EQ(request.pin_epochs_size(), GetParam().size());
  for (size_t i = 0; i < GetParam().size(); ++i) {
    EXPECT_EQ(request.pin_epochs(i), GetParam()[i]);
  }
}

INSTANTIATE_TEST_SUITE_P(PinEpochValues,
                         RayletClientTest,
                         ::testing::Values(std::vector<uint64_t>{},
                                           std::vector<uint64_t>{7, 0, 19}));

class RayletClientDeathTest : public ::testing::TestWithParam<size_t> {};

TEST_P(RayletClientDeathTest, RejectsMismatchedPinEpochs) {
  const std::vector<ObjectID> object_ids{ObjectID::FromRandom(), ObjectID::FromRandom()};
  const std::vector<uint64_t> pin_epochs(GetParam(), 1);
  // Construct the gRPC client in the child so no gRPC threads cross the fork.
  EXPECT_DEATH(
      {
        instrumented_io_context io_service;
        ClientCallManager call_manager(
            io_service, /*record_stats=*/false, /*local_address=*/"");
        Address address;
        address.set_ip_address("127.0.0.1");
        address.set_port(1);
        RayletClient client(address, call_manager, [] {});
        client.PinObjectIDs(address,
                            object_ids,
                            ObjectID::Nil(),
                            WorkerID::Nil(),
                            pin_epochs,
                            [](const Status &, const PinObjectIDsReply &) {});
      },
      "pin_epochs must be empty or have the same size as object_ids");
}

// Neither a missing epoch nor an extra epoch should be silently accepted.
INSTANTIATE_TEST_SUITE_P(PinEpochLengths, RayletClientDeathTest, ::testing::Values(1, 3));

}  // namespace rpc
}  // namespace ray
