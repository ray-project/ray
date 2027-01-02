// Copyright 2022 The Ray Authors.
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
#include "ray/ray_syncer/ray_syncer.h"

#include <google/protobuf/util/json_util.h>
#include <google/protobuf/util/message_differencer.h>
#include <grpc/grpc.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ray/asio/periodical_runner.h"
#include "ray/common/test_utils.h"
#include "ray/ray_syncer/fake_ray_syncer.h"
#include "ray/ray_syncer/node_state.h"
#include "ray/ray_syncer/ray_syncer_client.h"
#include "ray/ray_syncer/ray_syncer_server.h"
#include "ray/rpc/authentication/authentication_token.h"
#include "ray/rpc/authentication/authentication_token_loader.h"
#include "ray/rpc/grpc_server.h"
#include "ray/util/env.h"
#include "ray/util/network_util.h"
#include "ray/util/path_utils.h"
#include "ray/util/raii.h"

using ray::NodeID;

namespace ray {
namespace syncer {

constexpr size_t kTestComponents = 1;

using work_guard_type =
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type>;

RaySyncMessage MakeMessage(MessageType cid, int64_t version, const NodeID &id) {
  auto msg = RaySyncMessage();
  msg.set_version(version);
  msg.set_message_type(cid);
  msg.set_node_id(id.Binary());

  return msg;
}

class RaySyncerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    work_guard_ = std::make_unique<work_guard_type>(io_context_.get_executor());
    local_versions_.fill(0);
    for (size_t cid = 0; cid < reporters_.size(); ++cid) {
      receivers_[cid] = std::make_unique<FakeReceiverInterface>();
      auto &reporter = reporters_[cid];
      reporter = std::make_unique<FakeReporterInterface>();
      auto take_snapshot =
          [this, cid](int64_t curr_version) mutable -> std::optional<RaySyncMessage> {
        if (curr_version >= local_versions_[cid]) {
          return std::nullopt;
        } else {
          auto msg = RaySyncMessage();
          msg.set_message_type(static_cast<MessageType>(cid));
          msg.set_version(++local_versions_[cid]);
          return std::make_optional(std::move(msg));
        }
      };
      reporter->create_sync_message_fn = take_snapshot;
    }
    thread_ = std::make_unique<std::thread>([this]() { io_context_.run(); });
    local_id_ = NodeID::FromRandom();
    syncer_ = std::make_unique<RaySyncer>(
        io_context_, PeriodicalRunner::Create(io_context_), local_id_.Binary(), 1, 0);
  }

  FakeReporterInterface *GetReporter(MessageType cid) {
    return reporters_[static_cast<size_t>(cid)].get();
  }

  FakeReceiverInterface *GetReceiver(MessageType cid) {
    return receivers_[static_cast<size_t>(cid)].get();
  }

  int64_t &LocalVersion(MessageType cid) {
    return local_versions_[static_cast<size_t>(cid)];
  }

  void TearDown() override {
    syncer_.reset();

    // Once work_guard_ is reset, io_context_.run() will return once it has finished
    // executing all pending work and the thread will be joined.
    work_guard_->reset();
    thread_->join();
  }

  std::array<int64_t, kTestComponents> local_versions_;
  std::array<std::unique_ptr<FakeReporterInterface>, kTestComponents> reporters_ = {
      nullptr};
  std::array<std::unique_ptr<FakeReceiverInterface>, kTestComponents> receivers_ = {
      nullptr};

  instrumented_io_context io_context_;
  std::unique_ptr<work_guard_type> work_guard_;
  std::unique_ptr<std::thread> thread_;

  std::unique_ptr<RaySyncer> syncer_;
  NodeID local_id_;
};

TEST_F(RaySyncerTest, NodeStateCreateSyncMessage) {
  auto node_status = std::make_unique<NodeState>();
  node_status->SetComponent(MessageType::RESOURCE_VIEW, nullptr, nullptr);
  ASSERT_EQ(std::nullopt, node_status->CreateSyncMessage(MessageType::RESOURCE_VIEW));

  auto reporter = std::make_unique<FakeReporterInterface>();
  ASSERT_TRUE(node_status->SetComponent(
      MessageType::RESOURCE_VIEW, GetReporter(MessageType::RESOURCE_VIEW), nullptr));

  // Take a snapshot
  auto msg = node_status->CreateSyncMessage(MessageType::RESOURCE_VIEW);
  ASSERT_EQ(LocalVersion(MessageType::RESOURCE_VIEW), msg->version());
  // Revert one version back.
  LocalVersion(MessageType::RESOURCE_VIEW) -= 1;
  msg = node_status->CreateSyncMessage(MessageType::RESOURCE_VIEW);
  ASSERT_EQ(std::nullopt, msg);
}

TEST_F(RaySyncerTest, NodeStateConsume) {
  auto node_status = std::make_unique<NodeState>();
  node_status->SetComponent(
      MessageType::RESOURCE_VIEW, nullptr, GetReceiver(MessageType::RESOURCE_VIEW));
  auto from_node_id = NodeID::FromRandom();
  // The first time receiver the message
  auto msg = MakeMessage(MessageType::RESOURCE_VIEW, 0, from_node_id);
  auto consume = [&node_status](const RaySyncMessage &m) {
    return node_status->ConsumeSyncMessages({std::make_shared<RaySyncMessage>(m)}).size();
  };
  ASSERT_EQ(1, consume(msg));
  ASSERT_EQ(0, consume(msg));

  msg.set_version(1);
  ASSERT_EQ(1, consume(msg));
  ASSERT_EQ(0, consume(msg));
}

// Tests that a mixed batch is split by type, one call per receiver.
TEST_F(RaySyncerTest, NodeStateConsumeGroupsByMessageType) {
  using ReceiverCalls = std::vector<std::pair<MessageType, size_t>>;
  auto record_into = [](ReceiverCalls &calls) {
    return [&calls](MessageType message_type,
                    std::vector<std::shared_ptr<const RaySyncMessage>> messages) {
      calls.emplace_back(message_type, messages.size());
    };
  };
  // The fixture only wires RESOURCE_VIEW; give COMMANDS its own receiver.
  FakeReceiverInterface commands_receiver;
  ReceiverCalls resource_view_calls;
  ReceiverCalls commands_calls;
  GetReceiver(MessageType::RESOURCE_VIEW)->consume_sync_messages_fn =
      record_into(resource_view_calls);
  commands_receiver.consume_sync_messages_fn = record_into(commands_calls);
  auto node_status = std::make_unique<NodeState>();
  node_status->SetComponent(
      MessageType::RESOURCE_VIEW, nullptr, GetReceiver(MessageType::RESOURCE_VIEW));
  node_status->SetComponent(MessageType::COMMANDS, nullptr, &commands_receiver);

  auto node_id = NodeID::FromRandom();
  ASSERT_EQ(2,
            node_status
                ->ConsumeSyncMessages({std::make_shared<RaySyncMessage>(MakeMessage(
                                           MessageType::RESOURCE_VIEW, 1, node_id)),
                                       std::make_shared<RaySyncMessage>(MakeMessage(
                                           MessageType::COMMANDS, 1, node_id))})
                .size());
  EXPECT_EQ(ReceiverCalls({{MessageType::RESOURCE_VIEW, 1}}), resource_view_calls);
  EXPECT_EQ(ReceiverCalls({{MessageType::COMMANDS, 1}}), commands_calls);
}

TEST(MessageTypeValidationTest, IsValidMessageType) {
  EXPECT_TRUE(IsValidMessageType(static_cast<int>(MessageType::RESOURCE_VIEW)));
  EXPECT_TRUE(IsValidMessageType(static_cast<int>(MessageType::COMMANDS)));
  EXPECT_FALSE(IsValidMessageType(-1));
  EXPECT_FALSE(IsValidMessageType(static_cast<int>(kComponentArraySize)));
  EXPECT_FALSE(IsValidMessageType(std::numeric_limits<int32_t>::min()));
  EXPECT_FALSE(IsValidMessageType(0x41414141));
}

TEST_F(RaySyncerTest, NodeStateConsumeMalformedMessage) {
  std::unique_ptr<NodeState> node_status = std::make_unique<NodeState>();
  FakeReceiverInterface *receiver = GetReceiver(MessageType::RESOURCE_VIEW);
  ASSERT_TRUE(node_status->SetComponent(MessageType::RESOURCE_VIEW, nullptr, receiver));
  size_t consumed = 0;
  receiver->consume_sync_messages_fn =
      [&consumed](MessageType,
                  std::vector<std::shared_ptr<const RaySyncMessage>> messages) {
        consumed += messages.size();
      };
  auto consume = [&node_status](const RaySyncMessage &m) {
    return node_status->ConsumeSyncMessages({std::make_shared<RaySyncMessage>(m)}).size();
  };

  NodeID from_node_id = NodeID::FromRandom();
  const int invalid_types[] = {-1,
                               -3,
                               static_cast<int>(kComponentArraySize),
                               std::numeric_limits<int32_t>::min(),
                               0x41414141};
  for (int message_type : invalid_types) {
    ASSERT_EQ(0,
              consume(MakeMessage(
                  static_cast<MessageType>(message_type), /*version=*/1, from_node_id)))
        << "message_type=" << message_type;
  }
  for (const std::string &bad_node_id :
       {std::string(), std::string(5, 'A'), std::string(NodeID::Size() + 1, 'A')}) {
    RaySyncMessage msg =
        MakeMessage(MessageType::RESOURCE_VIEW, /*version=*/1, from_node_id);
    msg.set_node_id(bad_node_id);
    ASSERT_EQ(0, consume(msg)) << "node_id size=" << bad_node_id.size();
  }
  ASSERT_EQ(0, consumed);
  ASSERT_TRUE(node_status->GetClusterView().empty());

  // A valid message is still consumed, and a later invalid one does not clobber it.
  ASSERT_EQ(
      1, consume(MakeMessage(MessageType::RESOURCE_VIEW, /*version=*/5, from_node_id)));
  ASSERT_EQ(1, consumed);
  ASSERT_EQ(
      0, consume(MakeMessage(static_cast<MessageType>(-1), /*version=*/6, from_node_id)));
  ASSERT_EQ(1, consumed);
  const std::array<std::shared_ptr<const RaySyncMessage>, kComponentArraySize> &view =
      node_status->GetClusterView().at(from_node_id.Binary());
  ASSERT_NE(nullptr, view[MessageType::RESOURCE_VIEW]);
  ASSERT_EQ(5, view[MessageType::RESOURCE_VIEW]->version());
  ASSERT_EQ(nullptr, view[MessageType::COMMANDS]);

  ASSERT_EQ(std::nullopt,
            node_status->CreateSyncMessage(static_cast<MessageType>(0x41414141)));
}

struct FakeReactor {
  void StartRead(RaySyncMessageBatch *) { ++read_count; }

  void StartWrite(const RaySyncMessageBatch *batch,
                  grpc::WriteOptions opts = grpc::WriteOptions()) {
    ++write_count;
    last_write = *batch;
  }

  virtual void OnWriteDone(bool ok) {}
  virtual void OnReadDone(bool ok) {}

  size_t read_count = 0;
  size_t write_count = 0;
  RaySyncMessageBatch last_write;
};

TEST_F(RaySyncerTest, RaySyncerBidiReactorBase) {
  auto node_id = NodeID::FromRandom();

  FakeRaySyncerBidiReactorBase<FakeReactor> sync_reactor(
      /* io_context */ io_context_,
      /* remote_node_id */ node_id.Binary(),
      /* message_processor */
      [](std::vector<std::shared_ptr<const RaySyncMessage>>) {},
      /* max_batch_size */ 1,
      /* max_batch_delay_ms */ 0);
  sync_reactor.SetSelfRef(std::shared_ptr<FakeRaySyncerBidiReactorBase<FakeReactor>>(
      &sync_reactor, [](auto *) {}));
  auto from_node_id = NodeID::FromRandom();
  auto msg = MakeMessage(MessageType::RESOURCE_VIEW, 0, from_node_id);
  auto msg_ptr1 = std::make_shared<RaySyncMessage>(msg);
  msg.set_version(2);
  auto msg_ptr2 = std::make_shared<RaySyncMessage>(msg);
  msg.set_version(3);
  auto msg_ptr3 = std::make_shared<RaySyncMessage>(msg);

  // First push will succeed and the second one will be deduplicated.
  ASSERT_TRUE(sync_reactor.PushToSendingQueue(msg_ptr1));
  ASSERT_FALSE(sync_reactor.PushToSendingQueue(msg_ptr1));
  EXPECT_TRUE(WaitForCondition(
      [&sync_reactor]() { return sync_reactor.sending_buffer_.size() == 0; }, 1000));

  ASSERT_TRUE(sync_reactor.PushToSendingQueue(msg_ptr2));
  ASSERT_EQ(1, sync_reactor.sending_buffer_.size());
  ASSERT_EQ(1, sync_reactor.node_versions_.size());
  ASSERT_EQ(2, sync_reactor.sending_buffer_.begin()->second->version());
  ASSERT_EQ(
      2, sync_reactor.node_versions_[from_node_id.Binary()][MessageType::RESOURCE_VIEW]);

  ASSERT_TRUE(sync_reactor.PushToSendingQueue(msg_ptr3));
  ASSERT_EQ(1, sync_reactor.sending_buffer_.size());
  ASSERT_EQ(1, sync_reactor.node_versions_.size());
  ASSERT_EQ(3, sync_reactor.sending_buffer_.begin()->second->version());
  ASSERT_EQ(
      3, sync_reactor.node_versions_[from_node_id.Binary()][MessageType::RESOURCE_VIEW]);
}

// Tests that a blocked io context does not stop reads; the backlog arrives as one pass.
TEST_F(RaySyncerTest, RaySyncerBidiReactorBaseReadsAreNotGatedByProcessing) {
  std::vector<std::vector<std::shared_ptr<const RaySyncMessage>>> batches;
  FakeRaySyncerBidiReactorBase<FakeReactor> sync_reactor(
      /* io_context */ io_context_,
      /* remote_node_id */ NodeID::FromRandom().Binary(),
      /* message_processor */
      [&batches](std::vector<std::shared_ptr<const RaySyncMessage>> messages) {
        batches.push_back(std::move(messages));
      },
      /* max_batch_size */ 1,
      /* max_batch_delay_ms */ 0);
  sync_reactor.SetSelfRef(std::shared_ptr<FakeRaySyncerBidiReactorBase<FakeReactor>>(
      &sync_reactor, [](auto *) {}));
  size_t completions = 0;
  sync_reactor.SetMessagesReceivedCallbackForOnce(
      [&completions](const NodeID &) { ++completions; });

  auto wait_for_io_context = [this]() {
    std::promise<void> reached;
    io_context_.post([&reached]() { reached.set_value(); }, "TEST");
    reached.get_future().wait();
  };

  // Block the io context so nothing is applied until it is released.
  std::promise<void> io_context_blocked;
  std::promise<void> release_io_context;
  auto release_future = release_io_context.get_future().share();
  io_context_.post(
      [&io_context_blocked, release_future]() {
        io_context_blocked.set_value();
        release_future.wait();
      },
      "TEST");
  io_context_blocked.get_future().wait();

  auto node_a = NodeID::FromRandom();
  auto node_b = NodeID::FromRandom();
  sync_reactor.StartPull();
  auto deliver = [&sync_reactor](const RaySyncMessage &msg) {
    *sync_reactor.receiving_message_batch_.add_messages() = msg;
    sync_reactor.OnReadDone(true);
  };
  deliver(MakeMessage(MessageType::RESOURCE_VIEW, 1, node_a));
  deliver(MakeMessage(MessageType::RESOURCE_VIEW, 1, node_b));
  deliver(MakeMessage(MessageType::RESOURCE_VIEW, 2, node_a));

  // One initial read plus three re-armed; nothing applied yet.
  EXPECT_EQ(4, sync_reactor.read_count);
  EXPECT_TRUE(batches.empty());

  release_io_context.set_value();
  wait_for_io_context();
  ASSERT_EQ(1, batches.size());
  ASSERT_EQ(2, batches[0].size());
  for (const auto &msg : batches[0]) {
    ASSERT_EQ(msg->node_id() == node_a.Binary() ? 2 : 1, msg->version());
  }
  ASSERT_EQ(1, completions);

  // A read that lands after the buffer was taken schedules a new pass.
  deliver(MakeMessage(MessageType::RESOURCE_VIEW, 3, node_a));
  wait_for_io_context();
  ASSERT_EQ(5, sync_reactor.read_count);
  ASSERT_EQ(2, batches.size());
  ASSERT_EQ(1, batches[1].size());
  ASSERT_EQ(3, batches[1][0]->version());
  ASSERT_EQ(2, completions);
}

// Tests that a stream held for a RESOURCE_VIEW subscription sends other types right
// away, and RESOURCE_VIEW only from the subscription on, starting with the snapshot.
TEST_F(RaySyncerTest, RaySyncerBidiReactorBaseHoldsTypeUntilSubscribed) {
  FakeRaySyncerBidiReactorBase<FakeReactor> sync_reactor(
      /* io_context */ io_context_,
      /* remote_node_id */ NodeID::FromRandom().Binary(),
      /* message_processor */
      [](std::vector<std::shared_ptr<const RaySyncMessage>>) {},
      /* max_batch_size */ 1,
      /* max_batch_delay_ms */ 0);
  sync_reactor.SetSelfRef(std::shared_ptr<FakeRaySyncerBidiReactorBase<FakeReactor>>(
      &sync_reactor, [](auto *) {}));
  sync_reactor.HoldUntilSubscribed(MessageType::RESOURCE_VIEW);
  auto wait_for_write_done = [this, &sync_reactor]() {
    sync_reactor.OnWriteDone(true);
    std::promise<void> reached;
    io_context_.post([&reached]() { reached.set_value(); }, "TEST");
    reached.get_future().wait();
  };

  auto node_a = NodeID::FromRandom();
  auto node_b = NodeID::FromRandom();
  auto view_a = std::make_shared<RaySyncMessage>(
      MakeMessage(MessageType::RESOURCE_VIEW, 1, node_a));
  ASSERT_FALSE(sync_reactor.PushToSendingQueue(view_a));
  ASSERT_EQ(0, sync_reactor.write_count);

  ASSERT_TRUE(sync_reactor.PushToSendingQueue(
      std::make_shared<RaySyncMessage>(MakeMessage(MessageType::COMMANDS, 1, node_a))));
  ASSERT_EQ(1, sync_reactor.write_count);
  ASSERT_EQ(MessageType::COMMANDS, sync_reactor.last_write.messages(0).message_type());
  ASSERT_EQ(0, sync_reactor.last_write.subscribe_done_size());
  wait_for_write_done();

  auto view_b = std::make_shared<RaySyncMessage>(
      MakeMessage(MessageType::RESOURCE_VIEW, 1, node_b));
  sync_reactor.StartSending(MessageType::RESOURCE_VIEW, {view_a, view_b});
  ASSERT_EQ(2, sync_reactor.write_count);
  ASSERT_EQ(view_a->node_id(), sync_reactor.last_write.messages(0).node_id());
  ASSERT_EQ(0, sync_reactor.last_write.subscribe_done_size());

  // The rest of the snapshot and its marker go out after the batch in flight.
  wait_for_write_done();
  ASSERT_EQ(3, sync_reactor.write_count);
  ASSERT_EQ(1, sync_reactor.last_write.messages_size());
  ASSERT_EQ(view_b->node_id(), sync_reactor.last_write.messages(0).node_id());
  ASSERT_EQ(1, sync_reactor.last_write.subscribe_done_size());
  ASSERT_EQ(MessageType::RESOURCE_VIEW, sync_reactor.last_write.subscribe_done(0));
  ASSERT_EQ(0, sync_reactor.last_write.subscribe_size());
  wait_for_write_done();

  ASSERT_TRUE(sync_reactor.PushToSendingQueue(std::make_shared<RaySyncMessage>(
      MakeMessage(MessageType::RESOURCE_VIEW, 2, node_a))));
  ASSERT_EQ(4, sync_reactor.write_count);
  ASSERT_EQ(0, sync_reactor.last_write.subscribe_done_size());

  // A subscription goes out as a batch of its own when nothing else is pending.
  wait_for_write_done();
  sync_reactor.SendSubscription(MessageType::RESOURCE_VIEW);
  ASSERT_EQ(5, sync_reactor.write_count);
  ASSERT_EQ(0, sync_reactor.last_write.messages_size());
  ASSERT_EQ(1, sync_reactor.last_write.subscribe_size());
  ASSERT_EQ(MessageType::RESOURCE_VIEW, sync_reactor.last_write.subscribe(0));
}

// Tests that subscription control read from the stream is handled after the messages
// that came with it, that a batch carrying only control isn't dropped as empty, and that
// unknown types in control are skipped.
TEST_F(RaySyncerTest, RaySyncerBidiReactorBaseSubscriptionControlFollowsMessages) {
  std::vector<std::string> events;
  FakeRaySyncerBidiReactorBase<FakeReactor> sync_reactor(
      /* io_context */ io_context_,
      /* remote_node_id */ NodeID::FromRandom().Binary(),
      /* message_processor */
      [&events](std::vector<std::shared_ptr<const RaySyncMessage>> messages) {
        events.push_back("messages:" + std::to_string(messages.size()));
      },
      /* max_batch_size */ 1,
      /* max_batch_delay_ms */ 0,
      /* on_subscribe */
      [&events](RaySyncerBidiReactor *, MessageType message_type) {
        events.push_back("subscribe:" + std::to_string(message_type));
      },
      /* on_subscribe_done */
      [&events](RaySyncerBidiReactor *, MessageType message_type) {
        events.push_back("subscribe_done:" + std::to_string(message_type));
      });
  sync_reactor.SetSelfRef(std::shared_ptr<FakeRaySyncerBidiReactorBase<FakeReactor>>(
      &sync_reactor, [](auto *) {}));
  auto wait_for_io_context = [this]() {
    std::promise<void> reached;
    io_context_.post([&reached]() { reached.set_value(); }, "TEST");
    reached.get_future().wait();
  };

  sync_reactor.StartPull();
  sync_reactor.receiving_message_batch_.add_subscribe(MessageType::RESOURCE_VIEW);
  sync_reactor.receiving_message_batch_.add_subscribe(
      static_cast<MessageType>(kComponentArraySize));
  sync_reactor.OnReadDone(true);
  wait_for_io_context();
  ASSERT_EQ(std::vector<std::string>({"subscribe:0"}), events);
  ASSERT_EQ(2, sync_reactor.read_count);

  events.clear();
  *sync_reactor.receiving_message_batch_.add_messages() =
      MakeMessage(MessageType::RESOURCE_VIEW, 1, NodeID::FromRandom());
  *sync_reactor.receiving_message_batch_.add_messages() =
      MakeMessage(MessageType::RESOURCE_VIEW, 1, NodeID::FromRandom());
  sync_reactor.receiving_message_batch_.add_subscribe_done(MessageType::RESOURCE_VIEW);
  sync_reactor.OnReadDone(true);
  wait_for_io_context();
  ASSERT_EQ(std::vector<std::string>({"messages:2", "subscribe_done:0"}), events);
}

TEST_F(RaySyncerTest, RaySyncerBidiReactorBaseBatchSizeTriggerSend) {
  auto node_id = NodeID::FromRandom();

  FakeRaySyncerBidiReactorBase<FakeReactor> sync_reactor(
      /* io_context */ io_context_,
      /* remote_node_id */ node_id.Binary(),
      /* message_processor */
      [](std::vector<std::shared_ptr<const RaySyncMessage>>) {},
      /* max_batch_size */ 3,
      /* max_batch_delay_ms */ 100);
  sync_reactor.SetSelfRef(std::shared_ptr<FakeRaySyncerBidiReactorBase<FakeReactor>>(
      &sync_reactor, [](auto *) {}));

  auto from_node_id1 = NodeID::FromRandom();
  auto from_node_id2 = NodeID::FromRandom();
  auto msg1 = MakeMessage(MessageType::RESOURCE_VIEW, 0, from_node_id1);
  auto msg2 = MakeMessage(MessageType::RESOURCE_VIEW, 0, from_node_id2);
  auto msg3 = MakeMessage(MessageType::COMMANDS, 0, from_node_id2);
  auto msg_ptr1 = std::make_shared<RaySyncMessage>(msg1);
  auto msg_ptr2 = std::make_shared<RaySyncMessage>(msg2);
  auto msg_ptr3 = std::make_shared<RaySyncMessage>(msg3);

  // First message will be batched
  ASSERT_TRUE(sync_reactor.PushToSendingQueue(msg_ptr1));
  ASSERT_EQ(1, sync_reactor.sending_buffer_.size());

  // Second message will be batched
  ASSERT_TRUE(sync_reactor.PushToSendingQueue(msg_ptr2));
  ASSERT_EQ(2, sync_reactor.sending_buffer_.size());

  // Third message will trigger sending
  ASSERT_TRUE(sync_reactor.PushToSendingQueue(msg_ptr3));
  ASSERT_EQ(0, sync_reactor.sending_buffer_.size());

  // Wait for sending to complete
  EXPECT_TRUE(WaitForCondition(
      [&sync_reactor]() { return sync_reactor.sending_buffer_.size() == 0; }, 1000));

  ASSERT_EQ(2, sync_reactor.node_versions_.size());
}

TEST_F(RaySyncerTest, RaySyncerBidiReactorBaseBatchTimeoutTriggerSend) {
  auto node_id = NodeID::FromRandom();

  FakeRaySyncerBidiReactorBase<FakeReactor> sync_reactor(
      /* io_context */ io_context_,
      /* remote_node_id */ node_id.Binary(),
      /* message_processor */
      [](std::vector<std::shared_ptr<const RaySyncMessage>>) {},
      /* max_batch_size */ 3,
      /* max_batch_delay_ms */ 100);
  sync_reactor.SetSelfRef(std::shared_ptr<FakeRaySyncerBidiReactorBase<FakeReactor>>(
      &sync_reactor, [](auto *) {}));

  auto from_node_id = NodeID::FromRandom();
  auto msg = MakeMessage(MessageType::RESOURCE_VIEW, 0, from_node_id);
  auto msg_ptr = std::make_shared<RaySyncMessage>(msg);

  // First message will be batched
  ASSERT_TRUE(sync_reactor.PushToSendingQueue(msg_ptr));
  ASSERT_EQ(1, sync_reactor.sending_buffer_.size());

  // Wait for batch delay to trigger sending
  EXPECT_TRUE(WaitForCondition(
      [&sync_reactor]() { return sync_reactor.sending_buffer_.size() == 0; }, 1000));

  ASSERT_EQ(1, sync_reactor.node_versions_.size());
}

// Tests that malformed messages and empty batches are dropped at the read; nothing
// reaches the processor and reading continues.
TEST_F(RaySyncerTest, RaySyncerBidiReactorBaseDropsMalformedMessages) {
  NodeID node_id = NodeID::FromRandom();
  size_t processed = 0;
  FakeRaySyncerBidiReactorBase<FakeReactor> sync_reactor(
      /* io_context */ io_context_,
      /* remote_node_id */ node_id.Binary(),
      /* message_processor */
      [&processed](std::vector<std::shared_ptr<const RaySyncMessage>> messages) {
        processed += messages.size();
      },
      /* max_batch_size */ 1,
      /* max_batch_delay_ms */ 0);
  sync_reactor.SetSelfRef(std::shared_ptr<FakeRaySyncerBidiReactorBase<FakeReactor>>(
      &sync_reactor, [](FakeRaySyncerBidiReactorBase<FakeReactor> *) {}));
  auto wait_for_io_context = [this]() {
    std::promise<void> reached;
    io_context_.post([&reached]() { reached.set_value(); }, "TEST");
    reached.get_future().wait();
  };

  NodeID from_node_id = NodeID::FromRandom();
  const int invalid_types[] = {-1,
                               static_cast<int>(kComponentArraySize),
                               std::numeric_limits<int32_t>::min(),
                               0x41414141};
  for (int message_type : invalid_types) {
    RaySyncMessage msg =
        MakeMessage(static_cast<MessageType>(message_type), /*version=*/1, from_node_id);
    ASSERT_FALSE(sync_reactor.PushToSendingQueue(std::make_shared<RaySyncMessage>(msg)))
        << "message_type=" << message_type;
  }
  ASSERT_TRUE(sync_reactor.node_versions_.empty());
  ASSERT_TRUE(sync_reactor.sending_buffer_.empty());

  RaySyncMessageBatch &batch = sync_reactor.receiving_message_batch_;
  for (int message_type : invalid_types) {
    *batch.add_messages() =
        MakeMessage(static_cast<MessageType>(message_type), /*version=*/1, from_node_id);
  }
  for (const std::string &bad_node_id :
       {std::string(), std::string(5, 'A'), std::string(NodeID::Size() + 1, 'A')}) {
    for (int64_t version : {1, -5}) {
      RaySyncMessage msg = MakeMessage(MessageType::RESOURCE_VIEW, version, from_node_id);
      msg.set_node_id(bad_node_id);
      *batch.add_messages() = std::move(msg);
    }
  }
  *batch.add_messages() =
      MakeMessage(MessageType::RESOURCE_VIEW, /*version=*/4, from_node_id);
  sync_reactor.OnReadDone(/*ok=*/true);
  wait_for_io_context();

  ASSERT_EQ(1, processed);
  ASSERT_EQ(1, sync_reactor.node_versions_.size());
  const std::array<int64_t, kComponentArraySize> &versions =
      sync_reactor.node_versions_[from_node_id.Binary()];
  ASSERT_EQ(4, versions[MessageType::RESOURCE_VIEW]);
  ASSERT_EQ(-1, versions[MessageType::COMMANDS]);

  // An empty batch is skipped without counting as liveness, and reading continues.
  size_t completions = 0;
  sync_reactor.SetMessagesReceivedCallbackForOnce(
      [&completions](const NodeID &) { ++completions; });
  const size_t reads_before = sync_reactor.read_count;
  sync_reactor.receiving_message_batch_.Clear();
  sync_reactor.OnReadDone(/*ok=*/true);
  wait_for_io_context();
  ASSERT_EQ(reads_before + 1, sync_reactor.read_count);
  ASSERT_EQ(0, completions);
  ASSERT_EQ(1, processed);
}

struct SyncerServerTest {
  explicit SyncerServerTest(std::string port)
      : SyncerServerTest(std::move(port),
                         /*node_id=*/NodeID::FromRandom(),
                         /*on_messages_received=*/{}) {}

  SyncerServerTest(std::string port,
                   NodeID node_id,
                   MessagesReceivedCallback on_messages_received,
                   std::vector<MessageType> lazy_message_types = {},
                   size_t max_batch_size = 1,
                   uint64_t max_batch_delay_ms = 0)
      : work_guard(io_context.get_executor()) {
    this->server_port = port;
    // Setup io context
    for (auto &v : local_versions) {
      v = 0;
    }
    // Setup syncer and grpc server
    syncer = std::make_unique<RaySyncer>(io_context,
                                         PeriodicalRunner::Create(io_context),
                                         node_id.Binary(),
                                         max_batch_size,
                                         max_batch_delay_ms,
                                         std::move(on_messages_received),
                                         std::move(lazy_message_types));
    thread = std::make_unique<std::thread>([this] { io_context.run(); });

    auto server_address = BuildAddress("0.0.0.0", port);
    grpc::ServerBuilder builder;
    service = std::make_unique<RaySyncerService>(
        *syncer, ray::rpc::AuthenticationTokenLoader::instance().GetToken());
    grpc_service = std::make_unique<RaySyncerGrpcService>(*service);
    builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    builder.RegisterService(grpc_service.get());
    server = builder.BuildAndStart();

    for (size_t cid = 0; cid < reporters.size(); ++cid) {
      auto snapshots_received =
          [this, node_id](MessageType /*message_type*/,
                          std::vector<std::shared_ptr<const RaySyncMessage>> messages) {
            for (const auto &message : messages) {
              RAY_LOG(DEBUG) << "Message received: from "
                             << NodeID::FromBinary(message->node_id()) << " to "
                             << node_id;
              auto iter = received_versions.find(message->node_id());
              if (iter == received_versions.end()) {
                for (auto &v : received_versions[message->node_id()]) {
                  v = 0;
                }
                iter = received_versions.find(message->node_id());
              }

              received_versions[message->node_id()][message->message_type()] =
                  message->version();
              message_consumed[message->node_id()]++;
              RAY_LOG(DEBUG) << "Message consumed from "
                             << NodeID::FromBinary(message->node_id())
                             << ", local_id=" << node_id;
            }
          };
      receivers[cid] = std::make_unique<FakeReceiverInterface>();
      receivers[cid]->consume_sync_messages_fn = snapshots_received;
      auto &reporter = reporters[cid];
      auto take_snapshot =
          [this, cid](int64_t version_after) mutable -> std::optional<RaySyncMessage> {
        if (local_versions[cid] <= version_after) {
          return std::nullopt;
        } else {
          auto msg = RaySyncMessage();
          msg.set_version(local_versions[cid]);
          msg.set_message_type(static_cast<MessageType>(cid));
          msg.set_node_id(syncer->GetLocalNodeID());
          snapshot_taken++;
          return std::make_optional(std::move(msg));
        }
      };
      reporter = std::make_unique<FakeReporterInterface>();
      reporter->create_sync_message_fn = take_snapshot;
      syncer->Register(
          static_cast<MessageType>(cid), reporter.get(), receivers[cid].get());
    }
  }

  void WaitSendingFlush() {
    while (true) {
      std::promise<bool> p;
      auto f = p.get_future();
      io_context.post(
          [&p, this]() mutable {
            for (const auto &[node_id, conn] : syncer->sync_reactors_) {
              auto ptr = dynamic_cast<RayServerBidiReactor *>(conn.get());
              size_t remainings = 0;
              if (ptr == nullptr) {
                remainings = dynamic_cast<RayClientBidiReactor *>(conn.get())
                                 ->sending_buffer_.size();
              } else {
                remainings = ptr->sending_buffer_.size();
              }

              if (remainings != 0) {
                p.set_value(false);
                RAY_LOG(INFO) << NodeID::FromBinary(syncer->GetLocalNodeID()) << ": "
                              << "Waiting for message on " << NodeID::FromBinary(node_id)
                              << " to be sent."
                              << " Remainings " << remainings;
                return;
              }
            }
            p.set_value(true);
          },
          "TEST");
      if (f.get()) {
        return;
      } else {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
    }
  }

  bool WaitUntil(std::function<bool()> predicate, int64_t time_s) {
    auto start = std::chrono::steady_clock::now();

    while (std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::steady_clock::now() - start)
               .count() <= time_s) {
      std::promise<bool> p;
      auto f = p.get_future();
      io_context.post([&p, predicate]() mutable { p.set_value(predicate()); }, "TEST");
      if (f.get()) {
        return true;
      } else {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
    }
    return false;
  }

  void Stop() {
    for (auto node_id : syncer->GetAllConnectedNodeIDs()) {
      syncer->Disconnect(node_id);
    }

    server->Shutdown();

    io_context.stop();
    thread->join();

    server.reset();
    service.reset();
    syncer.reset();
  }

  int64_t GetNumConsumedMessages(const std::string &node_id) const {
    auto iter = message_consumed.find(node_id);
    if (iter == message_consumed.end()) {
      return 0;
    } else {
      return iter->second;
    }
  }

  std::array<std::atomic<int64_t>, kTestComponents> _v;
  const std::array<std::atomic<int64_t>, kTestComponents> &GetReceivedVersions(
      const std::string &node_id) {
    auto iter = received_versions.find(node_id);
    if (iter == received_versions.end()) {
      for (auto &v : _v) {
        v.store(-1);
      }
      return _v;
    }
    return iter->second;
  }
  std::unique_ptr<RaySyncerService> service;
  std::unique_ptr<RaySyncerGrpcService> grpc_service;
  std::unique_ptr<RaySyncer> syncer;
  std::unique_ptr<grpc::Server> server;
  std::unique_ptr<std::thread> thread;

  instrumented_io_context io_context;
  work_guard_type work_guard;
  std::string server_port;
  std::array<std::atomic<int64_t>, kTestComponents> local_versions;
  std::array<std::unique_ptr<FakeReporterInterface>, kTestComponents> reporters = {
      nullptr};
  int64_t snapshot_taken = 0;

  std::unordered_map<std::string, std::array<std::atomic<int64_t>, kTestComponents>>
      received_versions;
  std::unordered_map<std::string, std::atomic<int64_t>> message_consumed;
  std::array<std::unique_ptr<FakeReceiverInterface>, kTestComponents> receivers = {
      nullptr};
};

// Useful for debugging
// std::ostream &operator<<(std::ostream &os, const SyncerServerTest &server) {
//   auto dump_array = [&os](const std::array<int64_t, kTestComponents> &v,
//                           std::string label,
//                           int indent) mutable -> std::ostream & {
//     os << std::string('\t', indent);
//     os << label << ": ";
//     for (size_t i = 0; i < v.size(); ++i) {
//       os << v[i];
//       if (i + 1 != v.size()) {
//         os << ", ";
//       }
//     }
//     return os;
//   };
//   os << "NodeID: " << NodeID::FromBinary(server.syncer->GetLocalNodeID()) << std::endl;
//   dump_array(server.local_versions, "LocalVersions:", 1) << std::endl;
//   for (auto [node_id, versions] : server.received_versions) {
//     os << "\tFromNodeID: " << NodeID::FromBinary(node_id) << std::endl;
//     dump_array(versions, "RemoteVersions:", 2) << std::endl;
//   }
//   return os;
// }

std::shared_ptr<grpc::Channel> MakeChannel(std::string port) {
  grpc::ChannelArguments argument;
  argument.SetInt(GRPC_ARG_ENABLE_HTTP_PROXY,
                  ::RayConfig::instance().grpc_enable_http_proxy() ? 1 : 0);
  argument.SetMaxSendMessageSize(::RayConfig::instance().max_grpc_message_size());
  argument.SetMaxReceiveMessageSize(::RayConfig::instance().max_grpc_message_size());

  return grpc::CreateCustomChannel(
      BuildAddress("localhost", port), grpc::InsecureChannelCredentials(), argument);
}

using TClusterView = absl::flat_hash_map<
    std::string,
    std::array<std::shared_ptr<const RaySyncMessage>, kComponentArraySize>>;

class SyncerTest : public ::testing::Test {
 public:
  SyncerServerTest &MakeServer(std::string port) {
    servers.emplace_back(std::make_unique<SyncerServerTest>(port));
    return *servers.back();
  }

  SyncerServerTest &MakeServer(std::string port,
                               NodeID node_id,
                               MessagesReceivedCallback on_messages_received) {
    servers.emplace_back(std::make_unique<SyncerServerTest>(
        port, std::move(node_id), std::move(on_messages_received)));
    return *servers.back();
  }

  SyncerServerTest &MakeLazyResourceViewServer(std::string port) {
    servers.emplace_back(std::make_unique<SyncerServerTest>(
        port,
        NodeID::FromRandom(),
        /*on_messages_received=*/MessagesReceivedCallback{},
        /*lazy_message_types=*/std::vector<MessageType>{MessageType::RESOURCE_VIEW}));
    return *servers.back();
  }

 protected:
  void TearDown() override {
    for (auto &s : servers) {
      s->Stop();
    }
  }
  std::vector<std::unique_ptr<SyncerServerTest>> servers;
};

TEST_F(SyncerTest, Test1To1) {
  // Generate node ids for checking.
  NodeID node_id1 = NodeID::FromRandom();
  NodeID node_id2 = NodeID::FromRandom();

  // Used to check that both syncers report received message batches.
  int s1_messages_received_calls = 0;
  int s2_messages_received_calls = 0;

  // Register the messages-received callback for both syncers.
  auto on_messages_received_cb = [&](const NodeID &node_id) {
    if (node_id == node_id1) {
      ++s1_messages_received_calls;
    } else if (node_id == node_id2) {
      ++s2_messages_received_calls;
    }
  };

  auto &s1 = MakeServer("19990", node_id1, on_messages_received_cb);
  auto &s2 = MakeServer("19991", node_id2, on_messages_received_cb);

  // Make sure the setup is correct
  ASSERT_NE(nullptr, s1.receivers[MessageType::RESOURCE_VIEW]);
  ASSERT_NE(nullptr, s2.receivers[MessageType::RESOURCE_VIEW]);
  ASSERT_NE(nullptr, s1.reporters[MessageType::RESOURCE_VIEW]);
  ASSERT_NE(nullptr, s2.reporters[MessageType::RESOURCE_VIEW]);
  RAY_LOG(DEBUG) << "s1: " << NodeID::FromBinary(s1.syncer->GetLocalNodeID());
  RAY_LOG(DEBUG) << "s2: " << NodeID::FromBinary(s2.syncer->GetLocalNodeID());

  auto channel_to_s2 = MakeChannel("19991");

  s1.syncer->Connect(s2.syncer->GetLocalNodeID(), channel_to_s2);

  // Make sure s2 adds s1
  ASSERT_TRUE(s2.WaitUntil(
      [&s2]() { return s2.syncer->sync_reactors_.size() == 1 && s2.snapshot_taken == 1; },
      5));

  // Make sure s1 adds s2
  ASSERT_TRUE(s1.WaitUntil(
      [&s1]() { return s1.syncer->sync_reactors_.size() == 1 && s1.snapshot_taken == 1; },
      5));

  // s1 will only send 1 message to s2 because it only has one reporter
  ASSERT_TRUE(s2.WaitUntil(
      [&s2, node_id = s1.syncer->GetLocalNodeID()]() {
        RAY_LOG(DEBUG) << NodeID::FromBinary(node_id) << " - "
                       << s2.GetNumConsumedMessages(node_id);
        return s2.GetNumConsumedMessages(node_id) == 1;
      },
      5));

  // s2 will send 2 messages to s1 because it has two reporters.
  ASSERT_TRUE(s1.WaitUntil(
      [&s1, node_id = s2.syncer->GetLocalNodeID()]() {
        RAY_LOG(DEBUG) << "Num of messages from " << NodeID::FromBinary(node_id) << " to "
                       << NodeID::FromBinary(s1.syncer->GetLocalNodeID()) << " is "
                       << s1.GetNumConsumedMessages(node_id);
        return s1.GetNumConsumedMessages(node_id) == 1;
      },
      5));

  // s2 local module version advance
  s2.local_versions[0] = 1;
  ASSERT_TRUE(s2.WaitUntil([&s2]() { return s2.snapshot_taken == 2; }, 2));

  // Make sure s2 send the new message to s1.
  ASSERT_TRUE(s1.WaitUntil(
      [&s1, node_id = s2.syncer->GetLocalNodeID()]() {
        return s1.GetReceivedVersions(node_id)[MessageType::RESOURCE_VIEW] == 1 &&
               s1.GetNumConsumedMessages(node_id) == 2;
      },
      5));

  // Make sure no new messages are sent (wait a few poll intervals)
  s2.local_versions[0] = 0;
  std::this_thread::sleep_for(std::chrono::milliseconds(300));

  ASSERT_EQ(s1.GetNumConsumedMessages(s2.syncer->GetLocalNodeID()), 2);
  ASSERT_EQ(s2.GetNumConsumedMessages(s1.syncer->GetLocalNodeID()), 1);
  // Change it back
  s2.local_versions[0] = 1;

  // Make some random messages
  std::random_device rd;
  std::mt19937 gen(rd());
  std::uniform_int_distribution<> rand_sleep(0, 10000);
  std::uniform_int_distribution<> choose_component(0, kTestComponents - 1);

  auto start = std::chrono::steady_clock::now();
  for (int i = 0; i < 10000; ++i) {
    if (choose_component(gen) == 0) {
      s1.local_versions[0]++;
    } else {
      s2.local_versions[choose_component(gen)]++;
    }
    if (rand_sleep(gen) < 5) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }

  auto end = std::chrono::steady_clock::now();

  // Max messages can be send during this period of time.
  // +1 is for corner cases.
  auto max_sends =
      std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count() /
          RayConfig::instance().raylet_report_resources_period_milliseconds() +
      1;

  ASSERT_TRUE(s1.WaitUntil(
      [&s1, &s2]() {
        return s1.GetReceivedVersions(s2.syncer->GetLocalNodeID()) == s2.local_versions &&
               s2.GetReceivedVersions(s1.syncer->GetLocalNodeID())[0] ==
                   s1.local_versions[0];
      },
      5));
  // s2 has two reporters + 3 for the ones send before the measure
  ASSERT_LE(s1.GetNumConsumedMessages(s2.syncer->GetLocalNodeID()), max_sends * 2 + 3);
  // s1 has one reporter + 1 for the one send before the measure
  ASSERT_LE(s2.GetNumConsumedMessages(s1.syncer->GetLocalNodeID()), max_sends + 3);

  // Make sure registered callbacks have been called.
  ASSERT_GT(s1_messages_received_calls, 0);
  ASSERT_GT(s2_messages_received_calls, 0);
}

TEST_F(SyncerTest, Reconnect) {
  // This test is to check reconnect works.
  auto &s1 = MakeServer("19990");
  auto &s2 = MakeServer("19991");

  s1.syncer->Connect(s2.syncer->GetLocalNodeID(), MakeChannel("19991"));

  // Make sure the setup is correct
  ASSERT_TRUE(s1.WaitUntil(
      [&s1]() { return s1.syncer->sync_reactors_.size() == 1 && s1.snapshot_taken == 1; },
      5));
  ASSERT_TRUE(s2.WaitUntil(
      [&s2]() { return s2.syncer->sync_reactors_.size() == 1 && s2.snapshot_taken == 1; },
      5));

  s1.syncer->Disconnect(s2.syncer->GetLocalNodeID());
  s1.syncer->Connect(s2.syncer->GetLocalNodeID(), MakeChannel("19991"));
  ASSERT_TRUE(s1.WaitUntil(
      [&s1]() { return s1.syncer->sync_reactors_.size() == 1 && s1.snapshot_taken == 1; },
      5));

  s1.local_versions[0] = 1;
  ASSERT_TRUE(s2.WaitUntil(
      [&s2, node_id = s1.syncer->GetLocalNodeID()]() {
        return s2.received_versions[node_id][0] == 1;
      },
      5));
}

// Tests lazy RESOURCE_VIEW fan-out through a hub, the way raylets connect to the GCS:
// the hub gets every node's view, but forwards views to a node only after it
// subscribes, and the subscription survives a reconnect.
TEST_F(SyncerTest, LazyResourceViewSubscription) {
  auto &hub = MakeServer("19990");
  auto &a = MakeLazyResourceViewServer("19991");
  auto &b = MakeLazyResourceViewServer("19992");
  const auto hub_id = hub.syncer->GetLocalNodeID();
  const auto a_id = a.syncer->GetLocalNodeID();
  const auto b_id = b.syncer->GetLocalNodeID();
  a.syncer->Connect(hub_id, MakeChannel("19990"));
  b.syncer->Connect(hub_id, MakeChannel("19990"));

  a.local_versions[0] = 1;
  b.local_versions[0] = 1;
  ASSERT_TRUE(hub.WaitUntil(
      [&]() {
        return hub.GetReceivedVersions(a_id)[0] == 1 &&
               hub.GetReceivedVersions(b_id)[0] == 1;
      },
      5));
  // The hub dropped the views for a and b when it received them, since neither had
  // subscribed.
  ASSERT_TRUE(a.WaitUntil([&]() { return a.GetReceivedVersions(b_id)[0] == -1; }, 0));
  ASSERT_TRUE(b.WaitUntil([&]() { return b.GetReceivedVersions(a_id)[0] == -1; }, 0));

  std::atomic<int> snapshots_done = 0;
  std::atomic<int64_t> view_of_b_at_done = -1;
  a.syncer->Subscribe(MessageType::RESOURCE_VIEW, [&]() {
    view_of_b_at_done = a.GetReceivedVersions(b_id)[0].load();
    ++snapshots_done;
  });
  ASSERT_TRUE(a.WaitUntil([&]() { return snapshots_done == 1; }, 5));
  ASSERT_EQ(1, view_of_b_at_done);

  b.local_versions[0] = 2;
  ASSERT_TRUE(a.WaitUntil([&]() { return a.GetReceivedVersions(b_id)[0] == 2; }, 5));

  // A reconnect subscribes again without being asked.
  a.syncer->Disconnect(hub_id);
  a.syncer->Connect(hub_id, MakeChannel("19990"));
  ASSERT_TRUE(a.WaitUntil([&]() { return snapshots_done == 2; }, 5));
  b.local_versions[0] = 3;
  ASSERT_TRUE(a.WaitUntil([&]() { return a.GetReceivedVersions(b_id)[0] == 3; }, 5));

  // b never subscribed.
  a.local_versions[0] = 2;
  ASSERT_TRUE(hub.WaitUntil([&]() { return hub.GetReceivedVersions(a_id)[0] == 2; }, 5));
  ASSERT_TRUE(b.WaitUntil([&]() { return b.GetReceivedVersions(a_id)[0] == -1; }, 0));
}

// Tests that the snapshot is applied before its subscribe_done is handled even when
// instrumented_io_context::dispatch posts instead of running inline, which it does
// without event stats. The hub batches, so the snapshot and its marker arrive in one
// batch.
TEST_F(SyncerTest, LazySubscriptionAppliesSnapshotBeforeDoneWithoutEventStats) {
  struct RestoreEventStats {
    ~RestoreEventStats() { RayConfig::instance().event_stats() = event_stats; }
    const bool event_stats = RayConfig::instance().event_stats();
  } restore;
  RayConfig::instance().event_stats() = false;
  servers.emplace_back(std::make_unique<SyncerServerTest>(
      "19990",
      NodeID::FromRandom(),
      /*on_messages_received=*/MessagesReceivedCallback{},
      /*lazy_message_types=*/std::vector<MessageType>{},
      /*max_batch_size=*/100,
      /*max_batch_delay_ms=*/100));
  auto &hub = *servers.back();
  auto &a = MakeLazyResourceViewServer("19991");
  auto &b = MakeServer("19992");
  const auto hub_id = hub.syncer->GetLocalNodeID();
  const auto b_id = b.syncer->GetLocalNodeID();
  a.syncer->Connect(hub_id, MakeChannel("19990"));
  b.syncer->Connect(hub_id, MakeChannel("19990"));

  b.local_versions[0] = 1;
  ASSERT_TRUE(hub.WaitUntil([&]() { return hub.GetReceivedVersions(b_id)[0] == 1; }, 5));

  std::atomic<int> snapshots_done = 0;
  std::atomic<int64_t> view_of_b_at_done = -1;
  a.syncer->Subscribe(MessageType::RESOURCE_VIEW, [&]() {
    view_of_b_at_done = a.GetReceivedVersions(b_id)[0].load();
    ++snapshots_done;
  });
  ASSERT_TRUE(a.WaitUntil([&]() { return snapshots_done == 1; }, 5));
  ASSERT_EQ(1, view_of_b_at_done);
}

TEST_F(SyncerTest, Broadcast) {
  // This test covers the broadcast feature of ray syncer.
  auto &s1 = MakeServer("19990");
  auto &s2 = MakeServer("19991");
  auto &s3 = MakeServer("19992");
  // We need to make sure s1 is sending data to s3 for s2
  s1.syncer->Connect(s2.syncer->GetLocalNodeID(), MakeChannel("19991"));
  s1.syncer->Connect(s3.syncer->GetLocalNodeID(), MakeChannel("19992"));

  // Make sure the setup is correct
  ASSERT_TRUE(s1.WaitUntil(
      [&s1]() { return s1.syncer->sync_reactors_.size() == 2 && s1.snapshot_taken == 1; },
      5));

  ASSERT_TRUE(s1.WaitUntil(
      [&s2]() { return s2.syncer->sync_reactors_.size() == 1 && s2.snapshot_taken == 1; },
      5));

  ASSERT_TRUE(s1.WaitUntil(
      [&s3]() { return s3.syncer->sync_reactors_.size() == 1 && s3.snapshot_taken == 1; },
      5));

  // Change the resource in s2 and make sure s1 && s3 are correct
  s2.local_versions[0] = 1;
  ASSERT_TRUE(s1.WaitUntil(
      [&s1, node_id = s2.syncer->GetLocalNodeID()]() mutable {
        return s1.received_versions[node_id][0] == 1;
      },
      5));

  ASSERT_TRUE(s1.WaitUntil(
      [&s3, node_id = s2.syncer->GetLocalNodeID()]() mutable {
        return s3.received_versions[node_id][0] == 1;
      },
      5));
  ASSERT_EQ(
      0,
      s1.syncer->GetSyncMessage(s1.syncer->GetLocalNodeID(), MessageType::RESOURCE_VIEW)
          ->version());
  ASSERT_EQ(nullptr,
            s1.syncer->GetSyncMessage(NodeID::FromRandom().Binary(),
                                      MessageType::RESOURCE_VIEW));
  s1.syncer->Disconnect(s3.syncer->GetLocalNodeID());
  RAY_LOG(INFO) << "s1.id=" << NodeID::FromBinary(s1.syncer->GetLocalNodeID());
  RAY_LOG(INFO) << "s3.id=" << NodeID::FromBinary(s3.syncer->GetLocalNodeID());

  EXPECT_TRUE(s3.WaitUntil(
      [&s3, node_id = s1.syncer->GetLocalNodeID()]() mutable {
        return s3.syncer->node_state_->GetClusterView().count(node_id) == 0;
      },
      5));
  EXPECT_TRUE(s1.WaitUntil(
      [&s1, node_id = s3.syncer->GetLocalNodeID()]() mutable {
        return s1.syncer->node_state_->GetClusterView().count(node_id) == 0;
      },
      5));
}

bool CompareViews(const std::vector<SyncerServerTest *> &servers,
                  const std::vector<TClusterView> &views,
                  const std::vector<std::set<size_t>> &g) {
  // Check broadcasting is working
  // component id = 0
  // simply compare everything with server 0
  for (size_t i = 1; i < views.size(); ++i) {
    if (views[i].size() != views[0].size()) {
      RAY_LOG(ERROR) << "View size wrong: (" << i << ") :" << views[i].size() << " vs "
                     << views[0].size();
      return false;
    }

    for (const auto &[k, v] : views[0]) {
      auto iter = views[i].find(k);
      if (iter == views[i].end()) {
        return false;
      }
      const auto &vv = iter->second;

      if (!google::protobuf::util::MessageDifferencer::Equals(*v[0], *vv[0])) {
        RAY_LOG(ERROR) << i << ": FAIL RESOURCE: " << v[0] << ", " << vv[0];
        std::string dbg_message;
        RAY_CHECK(google::protobuf::util::MessageToJsonString(*v[0], &dbg_message).ok());
        RAY_LOG(ERROR) << "server[0] >> "
                       << NodeID::FromBinary(servers[0]->syncer->GetLocalNodeID()) << ": "
                       << dbg_message << " - " << NodeID::FromBinary(v[0]->node_id());
        dbg_message.clear();
        RAY_CHECK(google::protobuf::util::MessageToJsonString(*vv[0], &dbg_message).ok());
        RAY_LOG(ERROR) << "server[i] << "
                       << NodeID::FromBinary(servers[i]->syncer->GetLocalNodeID()) << ": "
                       << dbg_message << " - " << NodeID::FromBinary(vv[0]->node_id());
        return false;
      }
    }
  }

  return true;
}

bool TestCorrectness(std::function<TClusterView(RaySyncer &syncer)> get_cluster_view,
                     std::vector<SyncerServerTest *> &servers,
                     const std::vector<std::set<size_t>> &g) {
  auto check = [&servers, get_cluster_view, &g]() {
    std::vector<TClusterView> views;
    for (auto &s : servers) {
      views.push_back(get_cluster_view(*(s->syncer)));
    }
    return CompareViews(servers, views, g);
  };

  for (auto &server : servers) {
    server->WaitSendingFlush();
  }

  for (size_t i = 0; i < 100; ++i) {
    if (!check()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    } else {
      break;
    }
  }

  if (!check()) {
    RAY_LOG(ERROR) << "Initial check failed";
    return false;
  }

  std::random_device rd;
  std::mt19937 gen(rd());
  std::uniform_int_distribution<> rand_sleep(0, 1000000);
  std::uniform_int_distribution<> choose_component(0, kTestComponents - 1);
  std::uniform_int_distribution<> choose_server(0, servers.size() - 1);

  for (size_t i = 0; i < 1000000; ++i) {
    auto server_idx = choose_server(gen);
    auto message_type = choose_component(gen);
    if (server_idx == 0) {
      message_type = 0;
    }
    servers[server_idx]->local_versions[message_type]++;
    if (rand_sleep(gen) < 100) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }

  for (auto &server : servers) {
    server->WaitSendingFlush();
  }
  // Make sure everything is synced.
  for (size_t i = 0; i < 100; ++i) {
    if (!check()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    } else {
      break;
    }
  }

  return check();
}

TEST_F(SyncerTest, Test1ToN) {
  size_t base_port = 18990;
  std::vector<SyncerServerTest *> servers;
  for (int i = 0; i < 20; ++i) {
    servers.push_back(&MakeServer(std::to_string(i + base_port)));
  }
  std::vector<std::set<size_t>> g(servers.size());
  for (size_t i = 1; i < servers.size(); ++i) {
    servers[0]->syncer->Connect(servers[i]->syncer->GetLocalNodeID(),
                                MakeChannel(servers[i]->server_port));
    g[0].insert(i);
  }

  auto get_cluster_view = [](RaySyncer &syncer) {
    std::promise<TClusterView> p;
    auto f = p.get_future();
    syncer.GetIOContext().post(
        [&p, &syncer]() mutable { p.set_value(syncer.node_state_->GetClusterView()); },
        "TEST");
    return f.get();
  };

  ASSERT_TRUE(TestCorrectness(get_cluster_view, servers, g));
}

TEST_F(SyncerTest, TestMToN) {
  size_t base_port = 18990;
  std::vector<SyncerServerTest *> servers;
  for (int i = 0; i < 20; ++i) {
    servers.push_back(&MakeServer(std::to_string(i + base_port)));
  }
  std::vector<std::set<size_t>> g(servers.size());
  // Try to construct a tree based structure
  size_t i = 1;
  size_t curr = 0;
  while (i < servers.size()) {
    // try to connect to 2 servers per node.
    for (int k = 0; k < 2 && i < servers.size(); ++k, ++i) {
      servers[curr]->syncer->Connect(servers[i]->syncer->GetLocalNodeID(),
                                     MakeChannel(servers[i]->server_port));
      g[curr].insert(i);
    }
    ++curr;
  }

  auto get_cluster_view = [](RaySyncer &syncer) {
    std::promise<TClusterView> p;
    auto f = p.get_future();
    syncer.GetIOContext().post(
        [&p, &syncer]() mutable { p.set_value(syncer.node_state_->GetClusterView()); },
        "TEST");
    return f.get();
  };
  ASSERT_TRUE(TestCorrectness(get_cluster_view, servers, g));
}

struct FakeRaySyncerService : public ray::rpc::syncer::RaySyncer::CallbackService {
  FakeRaySyncerService(
      instrumented_io_context &_io_context,
      std::function<void(std::vector<std::shared_ptr<const RaySyncMessage>>)>
          _message_processor,
      std::function<void(RaySyncerBidiReactor *reactor, bool)> _cleanup_cb)
      : message_processor(_message_processor),
        cleanup_cb(_cleanup_cb),
        node_id(NodeID::FromRandom()),
        io_context(_io_context) {}
  grpc::ServerBidiReactor<RaySyncMessageBatch, RaySyncMessageBatch> *StartSync(
      grpc::CallbackServerContext *context) override {
    reactor = new RayServerBidiReactor(
        context,
        io_context,
        node_id.Binary(),
        message_processor,
        cleanup_cb,
        ray::rpc::AuthenticationTokenLoader::instance().GetToken(),
        ray::rpc::AuthenticationTokenValidator::instance(),
        /*max_batch_size=*/1,
        /*max_batch_delay_ms=*/0);
    return reactor;
  }

  std::function<void(std::vector<std::shared_ptr<const RaySyncMessage>>)>
      message_processor;
  std::function<void(RaySyncerBidiReactor *reactor, bool)> cleanup_cb;
  NodeID node_id;
  instrumented_io_context &io_context;
  RayServerBidiReactor *reactor = nullptr;
};

class SyncerReactorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    rpc_service_ = std::make_unique<FakeRaySyncerService>(
        io_context_,
        [this](auto msgs) {
          EXPECT_EQ(1, msgs.size());
          server_received_message.set_value(msgs.front());
        },
        [this](RaySyncerBidiReactor *reactor, bool restart) {
          server_cleanup.set_value(std::make_pair(reactor->GetRemoteNodeID(), restart));
        });
    grpc::ServerBuilder builder;
    builder.AddListeningPort("0.0.0.0:18990", grpc::InsecureServerCredentials());
    builder.RegisterService(rpc_service_.get());
    server = builder.BuildAndStart();

    client_node_id = NodeID::FromRandom();
    cli_channel = MakeChannel("18990");
    auto cli_stub = ray::rpc::syncer::RaySyncer::NewStub(cli_channel);

    // `cli_reactor` will be deleted by `RayClientBidiReactor::OnDone`, so we need to use
    // `release()` to release ownership.
    cli_reactor =
        std::make_unique<RayClientBidiReactor>(
            rpc_service_->node_id.Binary(),
            client_node_id.Binary(),
            io_context_,
            [this](auto msgs) {
              EXPECT_EQ(1, msgs.size());
              client_received_message.set_value(msgs.front());
            },
            [this](RaySyncerBidiReactor *reactor, bool r) {
              client_cleanup.set_value(std::make_pair(reactor->GetRemoteNodeID(), r));
            },
            std::move(cli_stub),
            /* max_batch_size */ 1,
            /* max_batch_delay_ms */ 0)
            .release();
    cli_reactor->StartCall();

    work_guard_ = std::make_unique<work_guard_type>(io_context_.get_executor());
    thread_ = std::make_unique<std::thread>([this]() { io_context_.run(); });

    auto start = std::chrono::steady_clock::now();
    while (std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::steady_clock::now() - start)
               .count() <= 5) {
      RAY_LOG(INFO) << "Waiting: "
                    << std::chrono::duration_cast<std::chrono::seconds>(
                           std::chrono::steady_clock::now() - start)
                           .count();
      if (rpc_service_->reactor != nullptr) {
        break;
      };
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
  }

  void TearDown() override {
    server->Shutdown();
    server.reset();
    rpc_service_.reset();

    // Once work_guard_ is reset, io_context_.run() will return once it has finished
    // executing all pending work and the thread will be joined.
    work_guard_->reset();
    thread_->join();
  }

  std::pair<RayServerBidiReactor *, RayClientBidiReactor *> GetReactors() {
    return std::make_pair(rpc_service_->reactor, cli_reactor);
  }

  std::pair<std::string, std::string> GetNodeID() {
    return std::make_pair(rpc_service_->node_id.Binary(), client_node_id.Binary());
  }

  void ResetPromise() {
    server_received_message = std::promise<std::shared_ptr<const RaySyncMessage>>();
    client_received_message = std::promise<std::shared_ptr<const RaySyncMessage>>();
    server_cleanup = std::promise<std::pair<std::string, bool>>();
    client_cleanup = std::promise<std::pair<std::string, bool>>();
  }

  instrumented_io_context io_context_;
  std::unique_ptr<work_guard_type> work_guard_;
  std::unique_ptr<std::thread> thread_;
  std::unique_ptr<FakeRaySyncerService> rpc_service_;
  std::unique_ptr<grpc::Server> server;
  std::promise<std::shared_ptr<const RaySyncMessage>> server_received_message;
  std::promise<std::shared_ptr<const RaySyncMessage>> client_received_message;
  std::promise<std::pair<std::string, bool>> server_cleanup;
  std::promise<std::pair<std::string, bool>> client_cleanup;

  grpc::ClientContext cli_context;
  RayClientBidiReactor *cli_reactor;
  std::shared_ptr<grpc::Channel> cli_channel;
  NodeID client_node_id;
};

TEST_F(SyncerReactorTest, TestReactor) {
  auto [s, c] = GetReactors();
  auto [node_s, node_c] = GetNodeID();
  ASSERT_TRUE(s != nullptr);
  ASSERT_TRUE(c != nullptr);

  auto msg_s = std::make_shared<RaySyncMessage>();
  msg_s->set_version(1);
  msg_s->set_node_id(node_s);

  s->PushToSendingQueue(msg_s);

  auto msg_c = std::make_shared<RaySyncMessage>();
  msg_c->set_version(2);
  msg_c->set_node_id(node_c);

  c->PushToSendingQueue(msg_c);
  // Make sure sending is working
  auto server_received = server_received_message.get_future().get();
  auto client_received = client_received_message.get_future().get();
  ResetPromise();
  ASSERT_EQ(server_received->version(), 2);
  ASSERT_EQ(server_received->node_id(), node_c);
  ASSERT_EQ(client_received->version(), 1);
  ASSERT_EQ(client_received->node_id(), node_s);

  s->Disconnect();
  auto c_cleanup = client_cleanup.get_future().get();
  ASSERT_EQ(node_s, c_cleanup.first);
  ASSERT_EQ(false, c_cleanup.second);
}

TEST_F(SyncerReactorTest, TestReactorFailure) {
  auto [s, c] = GetReactors();
  auto [node_s, node_c] = GetNodeID();
  ASSERT_TRUE(s != nullptr);
  ASSERT_TRUE(c != nullptr);
  *s->disconnected_ = true;
  s->Finish(grpc::Status::CANCELLED);
  auto c_cleanup = client_cleanup.get_future().get();
  ASSERT_EQ(node_s, c_cleanup.first);
  ASSERT_EQ(true, c_cleanup.second);
}

// Authentication tests
class SyncerAuthenticationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // Clear any existing environment variables and reset state
    ray::UnsetEnv("RAY_AUTH_TOKEN");
    ray::rpc::AuthenticationTokenLoader::instance().ResetCache();
    RayConfig::instance().AUTH_MODE() = "disabled";
  }

  void TearDown() override {
    ray::UnsetEnv("RAY_AUTH_TOKEN");
    ray::rpc::AuthenticationTokenLoader::instance().ResetCache();
    RayConfig::instance().AUTH_MODE() = "disabled";
  }

  struct AuthenticatedSyncerServerTest {
    std::string server_port;
    instrumented_io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard;
    std::unique_ptr<std::thread> thread;
    std::unique_ptr<RaySyncer> syncer;
    std::unique_ptr<RaySyncerService> service;
    std::unique_ptr<RaySyncerGrpcService> grpc_service;
    std::unique_ptr<grpc::Server> server;

    AuthenticatedSyncerServerTest(const std::string &port, const std::string &token)
        : server_port(port), work_guard(io_context.get_executor()) {
      // Setup syncer and grpc server
      syncer = std::make_unique<RaySyncer>(io_context,
                                           PeriodicalRunner::Create(io_context),
                                           NodeID::FromRandom().Binary(),
                                           1,
                                           0);
      thread = std::make_unique<std::thread>([this] { io_context.run(); });

      // Create service with authentication token
      service = std::make_unique<RaySyncerService>(
          *syncer,
          token.empty() ? nullptr
                        : std::make_shared<const ray::rpc::AuthenticationToken>(token));
      grpc_service = std::make_unique<RaySyncerGrpcService>(*service);

      auto server_address = BuildAddress("0.0.0.0", port);
      grpc::ServerBuilder builder;
      builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
      builder.RegisterService(grpc_service.get());
      server = builder.BuildAndStart();
    }

    ~AuthenticatedSyncerServerTest() {
      server->Shutdown();
      server->Wait();
      work_guard.reset();
      io_context.stop();
      thread->join();
    }
  };

  std::unique_ptr<AuthenticatedSyncerServerTest> CreateAuthenticatedServer(
      const std::string &port, const std::string &token) {
    return std::make_unique<AuthenticatedSyncerServerTest>(port, token);
  }

  // Helper struct to manage client io_context and syncer
  struct ClientSyncer {
    instrumented_io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard;
    std::thread thread;
    std::unique_ptr<RaySyncer> syncer;
    std::string remote_node_id;

    ClientSyncer()
        : work_guard(boost::asio::make_work_guard(io_context.get_executor())),
          thread([this]() { io_context.run(); }) {
      syncer = std::make_unique<RaySyncer>(io_context,
                                           PeriodicalRunner::Create(io_context),
                                           NodeID::FromRandom().Binary(),
                                           1,
                                           0);
      remote_node_id = NodeID::FromRandom().Binary();
    }

    ~ClientSyncer() {
      if (syncer) {
        syncer->Disconnect(remote_node_id);
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        syncer.reset();
      }
      work_guard.reset();
      io_context.stop();
      thread.join();
    }

    void Connect(const std::shared_ptr<grpc::Channel> &channel) {
      syncer->Connect(remote_node_id, channel);
    }
  };
};

TEST_F(SyncerAuthenticationTest, MatchingTokens) {
  // Test that connections succeed when client and server use the same token
  const std::string test_token = "matching-test-token-12345";

  // Set client token via environment variable
  ray::SetEnv("RAY_AUTH_TOKEN", test_token);
  // Enable token authentication
  RayConfig::instance().AUTH_MODE() = "token";
  ray::rpc::AuthenticationTokenLoader::instance().ResetCache();

  // Create authenticated server
  auto server = CreateAuthenticatedServer("37892", test_token);

  // Create client with separate io_context
  ClientSyncer client;
  auto channel = grpc::CreateChannel(BuildAddress("0.0.0.0", "37892"),
                                     grpc::InsecureChannelCredentials());

  // Should connect successfully with matching token
  client.Connect(channel);
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // Verify connection is established
  ASSERT_GT(client.syncer->GetAllConnectedNodeIDs().size(), 0);
}

TEST_F(SyncerAuthenticationTest, MismatchedTokens) {
  // Test that connections fail when client and server use different tokens
  const std::string server_token = "server-token-12345";
  const std::string client_token = "different-client-token";

  // Set client token via environment variable
  ray::SetEnv("RAY_AUTH_TOKEN", client_token);
  // Enable token authentication
  RayConfig::instance().AUTH_MODE() = "token";
  ray::rpc::AuthenticationTokenLoader::instance().ResetCache();

  // Create authenticated server with different token
  auto server = CreateAuthenticatedServer("37893", server_token);

  // Create client with separate io_context
  ClientSyncer client;
  auto channel = grpc::CreateChannel(BuildAddress("0.0.0.0", "37893"),
                                     grpc::InsecureChannelCredentials());

  // Should fail to connect with mismatched token
  client.Connect(channel);
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  // Verify connection fails - no connected nodes
  ASSERT_EQ(client.syncer->GetAllConnectedNodeIDs().size(), 0);
}

grpc::Status StartSyncWithMetadata(
    const std::string &port,
    const std::vector<std::pair<std::string, std::string>> &metadata) {
  auto channel = grpc::CreateChannel(BuildAddress("127.0.0.1", port),
                                     grpc::InsecureChannelCredentials());
  auto stub = ray::rpc::syncer::RaySyncer::NewStub(channel);
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
  for (const auto &[key, value] : metadata) {
    context.AddMetadata(key, value);
  }
  auto stream = stub->StartSync(&context);
  stream->WritesDone();
  return stream->Finish();
}

TEST_F(SyncerAuthenticationTest, ServerHasTokenClientDoesNot) {
  RayConfig::instance().AUTH_MODE() = "token";
  auto server = CreateAuthenticatedServer("37895", "server-token-12345");
  ASSERT_EQ(StartSyncWithMetadata("37895", {{"node_id", NodeID::FromRandom().Hex()}})
                .error_code(),
            grpc::StatusCode::UNAUTHENTICATED);
}

TEST_F(SyncerAuthenticationTest, ServerWithAuthDisabledRejectsToken) {
  auto server = CreateAuthenticatedServer("37896", "");
  auto status = StartSyncWithMetadata(
      "37896",
      {{"node_id", NodeID::FromRandom().Hex()},
       {kAuthTokenKey,
        ray::rpc::AuthenticationToken("client-token").ToAuthorizationHeaderValue()}});
  ASSERT_EQ(status.error_code(), grpc::StatusCode::UNAUTHENTICATED);
  ASSERT_EQ(status.error_message(), kTokenAuthErrorMessage);
}

TEST_F(SyncerAuthenticationTest, MissingNodeIdAndTokenIsRejected) {
  RayConfig::instance().AUTH_MODE() = "token";
  auto server = CreateAuthenticatedServer("37897", "server-token-12345");
  ASSERT_EQ(StartSyncWithMetadata("37897", {}).error_code(),
            grpc::StatusCode::UNAUTHENTICATED);
}

TEST_F(SyncerAuthenticationTest, MissingNodeIdWithValidTokenIsRejected) {
  RayConfig::instance().AUTH_MODE() = "token";
  const std::string token = "server-token-12345";
  auto server = CreateAuthenticatedServer("37898", token);
  ASSERT_EQ(StartSyncWithMetadata(
                "37898",
                {{kAuthTokenKey,
                  ray::rpc::AuthenticationToken(token).ToAuthorizationHeaderValue()}})
                .error_code(),
            grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_F(SyncerAuthenticationTest, MissingOrMalformedNodeIdWithoutAuthIsRejected) {
  auto server = CreateAuthenticatedServer("37899", "");
  ASSERT_EQ(StartSyncWithMetadata("37899", {}).error_code(),
            grpc::StatusCode::INVALID_ARGUMENT);
  ASSERT_EQ(StartSyncWithMetadata("37899", {{"node_id", "not-hex"}}).error_code(),
            grpc::StatusCode::INVALID_ARGUMENT);
  ASSERT_EQ(
      StartSyncWithMetadata("37899", {{"node_id", std::string(2 * NodeID::Size(), 'z')}})
          .error_code(),
      grpc::StatusCode::INVALID_ARGUMENT);
}

}  // namespace syncer
}  // namespace ray
