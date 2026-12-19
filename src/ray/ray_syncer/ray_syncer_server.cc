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

#include "ray/ray_syncer/ray_syncer_server.h"

#include <algorithm>
#include <cctype>
#include <string>
#include <utility>
#include <vector>

#include "absl/strings/numbers.h"
#include "absl/strings/str_split.h"
#include "absl/strings/string_view.h"
#include "ray/common/constants.h"
#include "ray/rpc/authentication/authentication_mode.h"

namespace ray::syncer {

namespace {

std::string GetNodeIDFromServerContext(grpc::CallbackServerContext *server_context) {
  const auto &metadata = server_context->client_metadata();
  auto iter = metadata.find("node_id");
  // Validate before NodeID::FromHex, which logs an error on malformed input. This runs
  // before authentication, so client-controlled input must not reach that log. The
  // constructor rejects the returned Nil after authentication.
  if (iter == metadata.end() || iter->second.length() != 2 * NodeID::Size() ||
      !std::all_of(iter->second.begin(), iter->second.end(), [](char c) {
        return std::isxdigit(static_cast<unsigned char>(c));
      })) {
    return NodeID::Nil().Binary();
  }
  return NodeID::FromHex(std::string(iter->second.begin(), iter->second.end())).Binary();
}

/// Parse the client's lazy message types, skipping entries that aren't one. The value
/// is client-controlled, so it is never logged.
std::vector<MessageType> GetLazyMessageTypesFromServerContext(
    grpc::CallbackServerContext *server_context) {
  std::vector<MessageType> lazy_message_types;
  const auto &metadata = server_context->client_metadata();
  auto iter = metadata.find(kLazyMessageTypesMetadataKey);
  if (iter == metadata.end()) {
    return lazy_message_types;
  }
  for (absl::string_view entry : absl::StrSplit(
           absl::string_view(iter->second.data(), iter->second.length()), ',')) {
    int message_type = 0;
    if (absl::SimpleAtoi(entry, &message_type) && IsValidMessageType(message_type)) {
      lazy_message_types.push_back(static_cast<MessageType>(message_type));
    }
  }
  return lazy_message_types;
}

}  // namespace

RayServerBidiReactor::RayServerBidiReactor(
    grpc::CallbackServerContext *server_context,
    instrumented_io_context &io_context,
    const std::string &local_node_id,
    std::function<void(std::vector<std::shared_ptr<const RaySyncMessage>>)>
        message_processor,
    std::function<void(RaySyncerBidiReactor *, bool)> cleanup_cb,
    std::shared_ptr<const ray::rpc::AuthenticationToken> auth_token,
    ray::rpc::AuthenticationTokenValidator &auth_token_validator,
    size_t max_batch_size,
    uint64_t max_batch_delay_ms,
    SubscriptionControlCallback on_subscribe)
    : RaySyncerBidiReactorBase<ServerBidiReactor>(
          io_context,
          GetNodeIDFromServerContext(server_context),
          std::move(message_processor),
          max_batch_size,
          max_batch_delay_ms,
          std::move(on_subscribe),
          /*on_subscribe_done=*/nullptr),
      cleanup_cb_(std::move(cleanup_cb)),
      server_context_(server_context),
      auth_token_(std::move(auth_token)),
      auth_token_validator_(auth_token_validator) {
  if (ray::rpc::GetAuthenticationMode() == ray::rpc::AuthenticationMode::TOKEN) {
    // Validate authentication token
    const auto &metadata = server_context->client_metadata();
    auto it = metadata.find(kAuthTokenKey);
    if (it == metadata.end()) {
      RAY_LOG(WARNING) << "Missing authorization header in syncer connection from node "
                       << NodeID::FromBinary(GetRemoteNodeID());
      Finish(grpc::Status(grpc::StatusCode::UNAUTHENTICATED,
                          "Missing authorization header"));
      return;
    }

    const std::string_view header(it->second.data(), it->second.length());

    if (!auth_token_validator_.ValidateToken(auth_token_, header)) {
      RAY_LOG(WARNING) << "Invalid bearer token in syncer connection from node "
                       << NodeID::FromBinary(GetRemoteNodeID());
      Finish(grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "Invalid bearer token"));
      return;
    }
  } else if (server_context->client_metadata().count(kAuthTokenKey) > 0) {
    // Auth is disabled here; reject clients that send a token so that they opt out too.
    RAY_LOG(WARNING) << "Authorization header in syncer connection from node "
                     << NodeID::FromBinary(GetRemoteNodeID()) << " but auth is disabled";
    Finish(grpc::Status(grpc::StatusCode::UNAUTHENTICATED, kTokenAuthErrorMessage));
    return;
  }

  if (NodeID::FromBinary(GetRemoteNodeID()).IsNil()) {
    RAY_LOG(WARNING) << "Missing or malformed node_id in syncer connection from peer "
                     << server_context_->peer();
    Finish(
        grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Missing or malformed node_id"));
    return;
  }

  for (MessageType message_type : GetLazyMessageTypesFromServerContext(server_context)) {
    HoldUntilSubscribed(message_type);
  }

  // Send the local node id to the remote
  server_context_->AddInitialMetadata("node_id", NodeID::FromBinary(local_node_id).Hex());
  StartSendInitialMetadata();

  // Start pulling from remote
  StartPull();
}

void RayServerBidiReactor::DoDisconnect() {
  io_context_.dispatch([this]() { Finish(grpc::Status::OK); }, "");
}

void RayServerBidiReactor::OnCancel() {
  io_context_.dispatch([this]() { Disconnect(); }, "");
}

void RayServerBidiReactor::OnDone() {
  io_context_.dispatch(
      [this, cleanup_cb = cleanup_cb_, remote_node_id = GetRemoteNodeID()]() {
        cleanup_cb(this, false);
        self_ref_.reset();
      },
      "");
}

}  // namespace ray::syncer
