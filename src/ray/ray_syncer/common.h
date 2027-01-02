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
//
// This file defines a few constants on ray syncer.

#pragma once

#include <functional>

#include "ray/common/id.h"
#include "src/ray/protobuf/ray_syncer.grpc.pb.h"
#include "src/ray/protobuf/ray_syncer.pb.h"

namespace ray::syncer {

class RaySyncerBidiReactor;

inline constexpr size_t kComponentArraySize =
    static_cast<size_t>(ray::rpc::syncer::MessageType_ARRAYSIZE);

/// Check whether a message type can index the component arrays.
///
/// Proto3 enums are open, so a wire value can be any int32, negatives included.
///
/// \param message_type The message type to check.
///
/// \return true if it is a known type within kComponentArraySize.
inline bool IsValidMessageType(int message_type) {
  return message_type >= 0 && static_cast<size_t>(message_type) < kComponentArraySize &&
         ray::rpc::syncer::MessageType_IsValid(message_type);
}

/// Client metadata key on a sync stream, listing the message types the client opens the
/// stream lazy for, as comma-separated MessageType numbers. The server holds back
/// messages of those types until the client subscribes. See subscribe in
/// ray_syncer.proto.
inline constexpr char kLazyMessageTypesMetadataKey[] = "lazy_message_types";

/// Called on the io context with the stream's reactor when subscription control for a
/// message type arrives on it, after the messages that came with the control.
using SubscriptionControlCallback =
    std::function<void(RaySyncerBidiReactor *, ray::rpc::syncer::MessageType)>;

// TODO(hjiang): As of now, only ray syncer uses it so we put it under `ray_syncer`
// folder, better to place it into other common folders if uses elsewhere.
//
// Called once per batch of messages received from the remote node, before they are
// applied.
using MessagesReceivedCallback = std::function<void(const NodeID &)>;

}  // namespace ray::syncer
