// Copyright 2024 The Ray Authors.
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

#pragma once

#include <algorithm>
#include <array>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/strings/str_format.h"
#include "absl/synchronization/mutex.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/id.h"
#include "ray/ray_syncer/common.h"
#include "ray/ray_syncer/ray_syncer_bidi_reactor.h"
#include "src/ray/protobuf/ray_syncer.grpc.pb.h"

namespace ray::syncer {

/// This class implements the communication between two nodes except the initialization
/// and cleanup.
/// It keeps track of the message received and sent between two nodes and uses that to
/// deduplicate the messages. It also supports the batching for performance purposes.
template <typename T>
class RaySyncerBidiReactorBase : public RaySyncerBidiReactor, public T {
 public:
  /// Constructor of RaySyncerBidiReactor.
  ///
  /// \param io_context The io context for the callback.
  /// \param remote_node_id The node id connects to.
  /// \param message_processor The callback for the messages received, called once per
  ///     batch.
  /// \param cleanup_cb When the connection terminates, it'll be called to cleanup
  ///     the environment.
  /// \param max_batch_size The maximum number of messages in a batch.
  /// \param max_batch_delay_ms The maximum delay time to wait before sending a batch.
  /// \param on_subscribe Called when the remote subscribes to a message type. The
  ///     handler replies with StartSending.
  /// \param on_subscribe_done Called when the remote finishes its reply to this node's
  ///     subscription to a message type, after every message of the reply is processed.
  RaySyncerBidiReactorBase(
      instrumented_io_context &io_context,
      std::string remote_node_id,
      std::function<void(std::vector<std::shared_ptr<const RaySyncMessage>>)>
          message_processor,
      size_t max_batch_size,
      uint64_t max_batch_delay_ms,
      SubscriptionControlCallback on_subscribe = nullptr,
      SubscriptionControlCallback on_subscribe_done = nullptr)
      : RaySyncerBidiReactor(std::move(remote_node_id)),
        io_context_(io_context),
        message_processor_(std::move(message_processor)),
        on_subscribe_(std::move(on_subscribe)),
        on_subscribe_done_(std::move(on_subscribe_done)),
        max_batch_size_(max_batch_size),
        max_batch_delay_ms_(std::chrono::milliseconds(max_batch_delay_ms)),
        batch_timer_(io_context),
        batch_timer_active_(false) {}

  bool PushToSendingQueue(std::shared_ptr<const RaySyncMessage> message) override {
    if (*IsDisconnected()) {
      return false;
    }

    // Try to filter out the messages the target node already has.
    // Usually it'll be the case when the message is generated from the
    // target node or it's sent from the target node.
    // No need to resend the message sent from a node back.
    if (message->node_id() == GetRemoteNodeID()) {
      // Skip the message when it's about the node of this connection.
      return false;
    }

    const int message_type = static_cast<int>(message->message_type());
    if (!IsValidMessageType(message_type)) {
      RAY_LOG_EVERY_MS(WARNING, 1000)
          << "Dropping sync message with invalid message type " << message_type;
      return false;
    }

    // The remote hasn't subscribed to this type yet. Leave its version untracked so the
    // snapshot sent on subscription includes this message.
    if (held_until_subscribed_[message_type]) {
      return false;
    }

    auto &node_versions = GetNodeComponentVersions(message->node_id());
    if (node_versions[message_type] >= message->version()) {
      RAY_LOG(DEBUG) << "Dropping sync message with stale version. latest version: "
                     << node_versions[message_type]
                     << ", dropped message version: " << message->version();
      return false;
    }

    node_versions[message_type] = message->version();
    sending_buffer_[std::make_pair(message->node_id(), message->message_type())] =
        std::move(message);
    // sending_buffer_ size can be greater than max_batch_size_ as previous message batch
    // might be sending in progress, i.e., making sending_ = true.
    if (sending_buffer_.size() >= max_batch_size_ || max_batch_delay_ms_.count() == 0) {
      // Send immediately if batch size limit is reached or delay is 0
      if (batch_timer_active_) {
        batch_timer_.cancel();
        batch_timer_active_ = false;
      }
      StartSend();
    } else {
      // Start or restart the batch timer
      if (!batch_timer_active_) {
        RAY_LOG(DEBUG) << "Batch timer expires after " << max_batch_delay_ms_.count()
                       << " ms";
        batch_timer_active_ = true;
        batch_timer_.expires_after(max_batch_delay_ms_);
        // Use weak_ptr to avoid use-after-free when the reactor is destroyed.
        auto weak_self = std::weak_ptr<RaySyncerBidiReactor>(self_ref_);
        batch_timer_.async_wait([weak_self, this](const boost::system::error_code &ec) {
          auto self = weak_self.lock();
          if (!self) {
            return;
          }
          batch_timer_active_ = false;
          if (!ec && !*IsDisconnected()) {
            StartSend();
          } else if (ec != boost::asio::error::operation_aborted) {
            RAY_LOG(ERROR) << "Batch timer error: " << ec.message();
          }
        });
      }
    }
    return true;
  }

  void StartSending(
      MessageType message_type,
      const std::vector<std::shared_ptr<const RaySyncMessage>> &snapshot) override {
    if (*IsDisconnected()) {
      return;
    }
    held_until_subscribed_[message_type] = false;
    for (const auto &message : snapshot) {
      PushToSendingQueue(message);
    }
    // StartSend drains the whole sending buffer into one batch, so the marker goes out
    // with the last of the snapshot, or after it if a batch is already in flight.
    subscribe_done_pending_[message_type] = true;
    SendNow();
  }

  virtual ~RaySyncerBidiReactorBase() {
    if (batch_timer_active_) {
      batch_timer_.cancel();
    }
  }

  void StartPull() {
    receiving_message_batch_.Clear();
    RAY_LOG(DEBUG) << "Start reading: " << NodeID::FromBinary(GetRemoteNodeID());
    StartRead(&receiving_message_batch_);
  }

 protected:
  /// The io context
  instrumented_io_context &io_context_;

  /// Hold back messages of `message_type` until the remote subscribes. For a server
  /// whose client opened the stream lazy for the type.
  void HoldUntilSubscribed(MessageType message_type) {
    held_until_subscribed_[message_type] = true;
  }

  /// Send the remote a subscription to `message_type`. For a client that opened the
  /// stream lazy for the type.
  void SendSubscription(MessageType message_type) {
    if (*IsDisconnected()) {
      return;
    }
    subscribe_pending_[message_type] = true;
    SendNow();
  }

 private:
  /// Send the sending buffer and pending controls now instead of waiting for the batch
  /// timer.
  void SendNow() {
    if (batch_timer_active_) {
      batch_timer_.cancel();
      batch_timer_active_ = false;
    }
    StartSend();
  }

  void ProcessBufferedSyncMessages() {
    ReceivedBuffer buffer;
    TypeFlags subscribe{};
    TypeFlags subscribe_done{};
    {
      absl::MutexLock lock(&received_mutex_);
      buffer.swap(received_buffer_);
      std::swap(subscribe, received_subscribe_);
      std::swap(subscribe_done, received_subscribe_done_);
    }
    RAY_LOG(DEBUG) << absl::StrFormat("Processing %d buffered messages from %s",
                                      buffer.size(),
                                      NodeID::FromBinary(remote_node_id_).Hex());
    if (on_messages_received_) {
      on_messages_received_(NodeID::FromBinary(remote_node_id_));
    }
    std::vector<std::shared_ptr<const RaySyncMessage>> accepted;
    accepted.reserve(buffer.size());
    for (auto &[key, message] : buffer) {
      const int message_type = static_cast<int>(message.message_type());
      auto &node_versions = GetNodeComponentVersions(message.node_id());
      RAY_LOG(DEBUG) << absl::StrFormat(
          "Receive update: message_type=%d, message_version=%d, local_message_version=%d",
          message_type,
          message.version(),
          node_versions[message_type]);
      if (node_versions[message_type] < message.version()) {
        node_versions[message_type] = message.version();
        accepted.push_back(std::make_shared<RaySyncMessage>(std::move(message)));
      } else {
        RAY_LOG_EVERY_MS(WARNING, 1000)
            << "Drop message received from " << NodeID::FromBinary(message.node_id())
            << " because the message version " << message.version()
            << " is older than the local version " << node_versions[message_type]
            << ". Message type: " << message_type;
      }
    }
    if (!accepted.empty()) {
      message_processor_(std::move(accepted));
    }
    // The message processor applies the messages before returning, so a snapshot that
    // ends in this batch is in place before its marker is handled.
    for (size_t i = 0; i < kComponentArraySize; ++i) {
      if (subscribe[i] && on_subscribe_) {
        on_subscribe_(this, static_cast<MessageType>(i));
      }
    }
    for (size_t i = 0; i < kComponentArraySize; ++i) {
      if (subscribe_done[i] && on_subscribe_done_) {
        on_subscribe_done_(this, static_cast<MessageType>(i));
      }
    }
  }

  void SendNext() {
    sending_ = false;
    StartSend();
  }

  void StartSend() {
    if (sending_ || (sending_buffer_.empty() && !Any(subscribe_pending_) &&
                     !Any(subscribe_done_pending_))) {
      return;
    }

    RAY_LOG(DEBUG) << "Start sending to " << NodeID::FromBinary(GetRemoteNodeID())
                   << ", pending messages: " << sending_buffer_.size();

    // Create a new message batch
    auto message_batch = std::make_shared<RaySyncMessageBatch>();

    // Add all individual messages to the message batch
    for (const auto &[key, message] : sending_buffer_) {
      RAY_LOG(DEBUG) << "Adding message version: " << message->version()
                     << " from node: " << NodeID::FromBinary(message->node_id())
                     << " to message batch";
      *message_batch->add_messages() = *message;
    }

    for (size_t i = 0; i < kComponentArraySize; ++i) {
      if (subscribe_pending_[i]) {
        message_batch->add_subscribe(static_cast<MessageType>(i));
      }
      if (subscribe_done_pending_[i]) {
        message_batch->add_subscribe_done(static_cast<MessageType>(i));
      }
    }
    subscribe_pending_.fill(false);
    subscribe_done_pending_.fill(false);

    RAY_LOG(DEBUG) << "Created message batch containing "
                   << message_batch->messages_size() << " messages";

    sending_buffer_.clear();
    Send(std::move(message_batch));
    sending_ = true;
  }

  /// Sending a message to the remote node
  ///
  /// \param message The message batch to be sent
  void Send(std::shared_ptr<RaySyncMessageBatch> message_batch) {
    sending_message_batch_ = std::move(message_batch);

    RAY_LOG(DEBUG) << "[BidiReactor] Sending message batch to "
                   << NodeID::FromBinary(GetRemoteNodeID()) << "with message count "
                   << sending_message_batch_->messages_size();
    StartWrite(sending_message_batch_.get());
  }

  // Please refer to grpc callback api for the following four methods:
  //     https://github.com/grpc/proposal/blob/master/L67-cpp-callback-api.md
  using T::StartRead;
  using T::StartWrite;

  void OnWriteDone(bool ok) override {
    io_context_.dispatch(
        [this, disconnected = IsDisconnected(), ok]() {
          if (*disconnected) {
            return;
          }
          if (ok) {
            SendNext();
          } else {
            RAY_LOG_EVERY_MS(INFO, 1000) << "Failed to send a message to node: "
                                         << NodeID::FromBinary(GetRemoteNodeID());
            Disconnect();
          }
        },
        "");
  }

  void OnReadDone(bool ok) override {
    if (!ok) {
      io_context_.dispatch(
          [this]() {
            RAY_LOG_EVERY_MS(INFO, 1000) << "Failed to read a message from node: "
                                         << NodeID::FromBinary(GetRemoteNodeID());
            Disconnect();
          },
          "");
      return;
    }

    // Real peers never send a batch without messages or controls, so it doesn't count
    // as liveness.
    if (receiving_message_batch_.messages().empty() &&
        receiving_message_batch_.subscribe().empty() &&
        receiving_message_batch_.subscribe_done().empty()) {
      RAY_LOG_EVERY_MS(WARNING, 1000) << "Dropping empty sync message batch from node "
                                      << NodeID::FromBinary(GetRemoteNodeID());
      StartPull();
      return;
    }

    bool buffer_was_empty = false;
    {
      absl::MutexLock lock(&received_mutex_);
      buffer_was_empty = received_buffer_.empty() && !Any(received_subscribe_) &&
                         !Any(received_subscribe_done_);
      // Skip unknown types, like unknown message types below.
      for (int message_type : receiving_message_batch_.subscribe()) {
        if (IsValidMessageType(message_type)) {
          received_subscribe_[message_type] = true;
        }
      }
      for (int message_type : receiving_message_batch_.subscribe_done()) {
        if (IsValidMessageType(message_type)) {
          received_subscribe_done_[message_type] = true;
        }
      }
      for (auto &message : *receiving_message_batch_.mutable_messages()) {
        // Skip unknown types instead of disconnecting; a newer peer may send them.
        const int message_type = static_cast<int>(message.message_type());
        if (!IsValidMessageType(message_type)) {
          RAY_LOG_EVERY_MS(WARNING, 1000)
              << "Dropping sync message with invalid message type " << message_type
              << " from node " << NodeID::FromBinary(GetRemoteNodeID());
          continue;
        }
        // NodeID::FromBinary, used by receivers and below, aborts on a bad length.
        if (message.node_id().size() != NodeID::Size()) {
          RAY_LOG_EVERY_MS(WARNING, 1000)
              << "Dropping sync message with invalid node_id size "
              << message.node_id().size() << " from node "
              << NodeID::FromBinary(GetRemoteNodeID());
          continue;
        }
        auto [it, inserted] = received_buffer_.try_emplace(
            std::make_pair(message.node_id(), message.message_type()));
        if (inserted || it->second.version() < message.version()) {
          it->second = std::move(message);
        }
      }
    }
    // NOTE: According to the grpc callback streaming api best practices 3.)
    // https://grpc.io/docs/languages/cpp/best_practices/#callback-streaming-api
    // The client must read all incoming data i.e. until OnReadDone(ok = false)
    // happens for OnDone to be called. Hence even if disconnected_ is true, we
    // still need to allow OnReadDone to repeatedly execute until StartReadData has
    // consumed all the data for OnDone to be called.
    StartPull();
    // If the buffer is empty before this round, it means no sync message processing
    // task is queued and this read must post one. If not, a task is already queued and
    // will pick up all messages in the buffer later.
    if (buffer_was_empty) {
      io_context_.dispatch([this]() { ProcessBufferedSyncMessages(); },
                           "RaySyncer.ProcessBufferedSyncMessages");
    }
  }

  /// grpc requests for sending and receiving
  std::shared_ptr<const RaySyncMessageBatch> sending_message_batch_;
  RaySyncMessageBatch receiving_message_batch_;

  // For testing
  FRIEND_TEST(RaySyncerTest, RaySyncerBidiReactorBase);
  FRIEND_TEST(RaySyncerTest, RaySyncerBidiReactorBaseBatchSizeTriggerSend);
  FRIEND_TEST(RaySyncerTest, RaySyncerBidiReactorBaseBatchTimeoutTriggerSend);
  FRIEND_TEST(RaySyncerTest, RaySyncerBidiReactorBaseDropsMalformedMessages);
  FRIEND_TEST(RaySyncerTest, RaySyncerBidiReactorBaseReadsAreNotGatedByProcessing);
  FRIEND_TEST(RaySyncerTest, RaySyncerBidiReactorBaseHoldsTypeUntilSubscribed);
  FRIEND_TEST(RaySyncerTest, RaySyncerBidiReactorBaseSubscriptionControlFollowsMessages);

  friend struct SyncerServerTest;

  std::array<int64_t, kComponentArraySize> &GetNodeComponentVersions(
      const std::string &node_id) {
    auto iter = node_versions_.find(node_id);
    if (iter == node_versions_.end()) {
      iter = node_versions_.emplace(node_id, std::array<int64_t, kComponentArraySize>())
                 .first;
      iter->second.fill(-1);
    }
    return iter->second;
  }

  /// Handler of a message update.
  const std::function<void(std::vector<std::shared_ptr<const RaySyncMessage>>)>
      message_processor_;

  /// Handlers of subscription control; see the constructor.
  const SubscriptionControlCallback on_subscribe_;
  const SubscriptionControlCallback on_subscribe_done_;

 private:
  /// Buffering all the updates. Sending will be done in an async way.
  absl::flat_hash_map<std::pair<std::string, MessageType>,
                      std::shared_ptr<const RaySyncMessage>>
      sending_buffer_;

  /// Keep track of the versions of components in the remote node.
  /// This field will be updated when messages are received or sent.
  /// We'll filter the received or sent messages when the message is stale.
  absl::flat_hash_map<std::string, std::array<int64_t, kComponentArraySize>>
      node_versions_;

  bool sending_ = false;

  /// One flag per message type.
  using TypeFlags = std::array<bool, kComponentArraySize>;

  static bool Any(const TypeFlags &flags) {
    return std::find(flags.begin(), flags.end(), true) != flags.end();
  }

  /// Types whose messages are held back until the remote subscribes; see
  /// HoldUntilSubscribed.
  TypeFlags held_until_subscribed_{};

  /// Controls to set on the next batch sent.
  TypeFlags subscribe_pending_{};
  TypeFlags subscribe_done_pending_{};

  /// Messages read from the remote but not yet applied, one per (node, message type)
  /// with the newest version winning, like sending_buffer_. Filled on the gRPC thread,
  /// drained on the io context; see the note on MessageType in ray_syncer.proto.
  using ReceivedBuffer =
      absl::flat_hash_map<std::pair<std::string, MessageType>, RaySyncMessage>;
  absl::Mutex received_mutex_;
  ReceivedBuffer received_buffer_ ABSL_GUARDED_BY(received_mutex_);
  /// Controls read with the messages in received_buffer_.
  TypeFlags received_subscribe_ ABSL_GUARDED_BY(received_mutex_){};
  TypeFlags received_subscribe_done_ ABSL_GUARDED_BY(received_mutex_){};

  /// Batch configuration
  const size_t max_batch_size_;
  const std::chrono::milliseconds max_batch_delay_ms_;

  /// Batch timer for delayed sending
  boost::asio::steady_timer batch_timer_;
  bool batch_timer_active_ = false;
};

}  // namespace ray::syncer
