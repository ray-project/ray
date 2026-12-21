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

#include <cstdint>
#include <vector>

#include "gtest/gtest.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/id.h"

namespace ray {
namespace rpc {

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
