// Copyright 2017 The Ray Authors.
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

#include "ray/core_worker/reference_counter.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/functional/bind_front.h"
#include "gtest/gtest.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/asio/periodical_runner.h"
#include "ray/common/ray_object.h"
#include "ray/core_worker/reference_counter_interface.h"
#include "ray/core_worker/store_provider/memory_store/memory_store.h"
#include "ray/core_worker_rpc_client/fake_core_worker_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/pubsub/fake_publisher.h"
#include "ray/pubsub/fake_subscriber.h"
#include "ray/pubsub/publisher.h"
#include "ray/pubsub/publisher_interface.h"
#include "ray/pubsub/subscriber_interface.h"
#include "ray/util/clock.h"

namespace ray {
namespace core {

static const rpc::Address empty_borrower;
static const ReferenceCounterInterface::ReferenceTableProto empty_refs;

class ReferenceCountTest : public ::testing::Test {
 protected:
  std::unique_ptr<ReferenceCounterInterface> rc;
  std::shared_ptr<ray::observability::FakeGauge> owned_object_count_metric_;
  std::shared_ptr<ray::observability::FakeGauge> owned_object_size_metric_;

  virtual void SetUp() {
    rpc::Address addr;
    publisher_ = std::make_shared<pubsub::FakePublisher>();
    subscriber_ = std::make_shared<pubsub::FakeSubscriber>();
    owned_object_count_metric_ = std::make_shared<ray::observability::FakeGauge>();
    owned_object_size_metric_ = std::make_shared<ray::observability::FakeGauge>();
    rc = std::make_unique<ReferenceCounter>(
        addr,
        publisher_.get(),
        subscriber_.get(),
        [](const NodeID &node_id) { return false; },
        [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
        *owned_object_count_metric_,
        *owned_object_size_metric_);
  }

  virtual void TearDown() {
    AssertNoLeaks();
    publisher_.reset();
    subscriber_.reset();
    rc.reset();
  }

  void AssertNoLeaks() { ASSERT_EQ(rc->NumObjectIDsInScope(), 0); }

  std::shared_ptr<pubsub::FakePublisher> publisher_;
  std::shared_ptr<pubsub::FakeSubscriber> subscriber_;
};

class ReferenceCountLineageEnabledTest : public ::testing::Test {
 protected:
  std::unique_ptr<ReferenceCounterInterface> rc;
  std::shared_ptr<ray::observability::FakeGauge> owned_object_count_metric_;
  std::shared_ptr<ray::observability::FakeGauge> owned_object_size_metric_;

  virtual void SetUp() {
    rpc::Address addr;
    publisher_ = std::make_shared<pubsub::FakePublisher>();
    subscriber_ = std::make_shared<pubsub::FakeSubscriber>();
    owned_object_count_metric_ = std::make_shared<ray::observability::FakeGauge>();
    owned_object_size_metric_ = std::make_shared<ray::observability::FakeGauge>();
    rc = std::make_unique<ReferenceCounter>(
        addr,
        publisher_.get(),
        subscriber_.get(),
        [](const NodeID &node_id) { return false; },
        [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
        *owned_object_count_metric_,
        *owned_object_size_metric_,
        /*lineage_pinning_enabled=*/true);
  }

  virtual void TearDown() {
    publisher_.reset();
    subscriber_.reset();
    rc.reset();
  }

  std::shared_ptr<pubsub::FakePublisher> publisher_;
  std::shared_ptr<pubsub::FakeSubscriber> subscriber_;
};

/// The 2 classes below are implemented to support distributed mock test using
/// FakeWorkerClient.
/// How it works? if Publish is called, the corresponding callback from
/// the Subscriber is called.
class FakeDistributedSubscriber;
class FakeDistributedPublisher;

using ObjectToCallbackMap =
    absl::flat_hash_map<ObjectID, pubsub::SubscriptionItemCallback>;
using ObjectToFailureCallbackMap =
    absl::flat_hash_map<ObjectID, pubsub::SubscriptionFailureCallback>;
using SubscriptionCallbackMap = absl::flat_hash_map<std::string, ObjectToCallbackMap>;
using SubscriptionFailureCallbackMap =
    absl::flat_hash_map<std::string, ObjectToFailureCallbackMap>;

// static maps are used to simulate distirubted environment.
static SubscriptionCallbackMap subscription_callback_map;
static SubscriptionFailureCallbackMap subscription_failure_callback_map;
static pubsub::SubscriptionIndex directory(
    rpc::ChannelType::WORKER_OBJECT_LOCATIONS_CHANNEL);

static std::string GenerateID(UniqueID publisher_id, UniqueID subscriber_id) {
  return publisher_id.Binary() + subscriber_id.Binary();
}

class FakeCoreWorkerClientForTest : public rpc::FakeCoreWorkerClient {
 public:
  ~FakeCoreWorkerClientForTest() = default;
  virtual void WaitForRefRemoved(const ObjectID object_id,
                                 const ObjectID contained_in_id,
                                 rpc::Address owner_address) = 0;
};

using PublisherFactoryFn =
    std::function<std::shared_ptr<FakeCoreWorkerClientForTest>(const rpc::Address &)>;

class FakeDistributedSubscriber : public pubsub::SubscriberInterface {
 public:
  FakeDistributedSubscriber(pubsub::SubscriptionIndex *dict,
                            SubscriptionCallbackMap *sub_callback_map,
                            SubscriptionFailureCallbackMap *sub_failure_callback_map,
                            UniqueID subscriber_id,
                            PublisherFactoryFn client_factory)
      : directory_(dict),
        subscription_callback_map_(sub_callback_map),
        subscription_failure_callback_map_(sub_failure_callback_map),
        subscriber_id_(subscriber_id),
        subscriber_(
            std::make_unique<pubsub::SubscriberState>(subscriber_id,
                                                      /*clock=*/clock_,
                                                      /*subscriber_timeout_ms=*/1000,
                                                      /*publish_batch_size=*/1000,
                                                      UniqueID::FromRandom())),
        client_factory_(client_factory) {}

  ~FakeDistributedSubscriber() = default;

  void Subscribe(
      std::unique_ptr<rpc::SubMessage> sub_message,
      rpc::ChannelType channel_type,
      const rpc::Address &publisher_address,
      const std::optional<std::string> &key_id_binary,
      pubsub::SubscribeDoneCallback subscribe_done_callback,
      pubsub::SubscriptionItemCallback subscription_callback,
      pubsub::SubscriptionFailureCallback subscription_failure_callback) override {
    const auto &request = sub_message->worker_ref_removed_message();
    // Register the borrower callback first. It will be flushable by
    // FlushBorrowerCallbacks from mock core worker client.
    const auto object_id = ObjectID::FromBinary(request.reference().object_id());
    const auto contained_in_id = ObjectID::FromBinary(request.contained_in_id());
    const auto owner_address = request.reference().owner_address();
    if (client_factory_) {
      client_factory_(publisher_address)
          ->WaitForRefRemoved(object_id, contained_in_id, owner_address);
    }
    // Due to the test env, there are times that the same message id from the same
    // subscriber is subscribed twice. We should just no-op in this case.
    if (!(directory_->HasKeyId(*key_id_binary) &&
          directory_->HasSubscriber(subscriber_id_))) {
      directory_->AddEntry(*key_id_binary, subscriber_.get());
    }
    const auto publisher_id = UniqueID::FromBinary(publisher_address.worker_id());
    const auto id = GenerateID(publisher_id, subscriber_id_);
    auto callback_it = subscription_callback_map_->find(id);
    if (callback_it == subscription_callback_map_->end()) {
      callback_it = subscription_callback_map_->emplace(id, ObjectToCallbackMap()).first;
    }

    auto failure_callback_it = subscription_failure_callback_map_->find(id);
    if (failure_callback_it == subscription_failure_callback_map_->end()) {
      failure_callback_it =
          subscription_failure_callback_map_->emplace(id, ObjectToFailureCallbackMap())
              .first;
    }

    const auto oid = ObjectID::FromBinary(*key_id_binary);
    callback_it->second.emplace(oid, subscription_callback);
    failure_callback_it->second.emplace(oid, subscription_failure_callback);
  }

  void Unsubscribe(rpc::ChannelType channel_type,
                   const rpc::Address &publisher_address,
                   const std::optional<std::string> &key_id_binary) override {}

  bool IsSubscribed(rpc::ChannelType channel_type,
                    const rpc::Address &publisher_address,
                    const std::string &key_id_binary) const override {
    return directory_->HasKeyId(key_id_binary) &&
           directory_->HasSubscriber(subscriber_id_);
  }

  std::string DebugString() const override {
    RAY_LOG(FATAL) << "No need to implement it for testing.";
    return "";
  }

  pubsub::SubscriptionIndex *directory_;
  SubscriptionCallbackMap *subscription_callback_map_;
  SubscriptionFailureCallbackMap *subscription_failure_callback_map_;
  UniqueID subscriber_id_;
  // Declared before subscriber_ so it outlives the SubscriberState that holds a
  // ClockInterface& to it.
  ray::Clock clock_;
  std::unique_ptr<pubsub::SubscriberState> subscriber_;
  PublisherFactoryFn client_factory_;
};

class FakeDistributedPublisher : public pubsub::PublisherInterface {
 public:
  FakeDistributedPublisher(pubsub::SubscriptionIndex *dict,
                           SubscriptionCallbackMap *sub_callback_map,
                           SubscriptionFailureCallbackMap *sub_failure_callback_map,
                           WorkerID publisher_id)
      : directory_(dict),
        subscription_callback_map_(sub_callback_map),
        subscription_failure_callback_map_(sub_failure_callback_map),
        publisher_id_(publisher_id) {}
  ~FakeDistributedPublisher() = default;

  StatusSet<StatusT::InvalidArgument> RegisterSubscription(
      const rpc::ChannelType channel_type,
      const UniqueID &subscriber_id,
      const std::optional<std::string> &key_id_binary) override {
    RAY_CHECK(false) << "No need to implement it for testing.";
    return StatusT::OK();
  }

  void PublishFailure(const rpc::ChannelType channel_type,
                      const std::string &key_id_binary) override {}

  void Publish(rpc::PubMessage pub_message) override {
    if (pub_message.channel_type() == rpc::ChannelType::WORKER_OBJECT_LOCATIONS_CHANNEL) {
      // TODO(swang): Test object locations pubsub too.
      return;
    }
    const auto subscribers = directory_->GetSubscriberIdsByKeyId(pub_message.key_id());
    const auto oid = ObjectID::FromBinary(pub_message.key_id());
    for (const auto &subscriber_id : subscribers) {
      const auto id = GenerateID(publisher_id_, subscriber_id);
      const auto it = subscription_callback_map_->find(id);
      if (it != subscription_callback_map_->end()) {
        const auto callback_it = it->second.find(oid);
        RAY_CHECK(callback_it != it->second.end());
        rpc::PubMessage copied = pub_message;
        callback_it->second(std::move(copied));
      }
    }
  }

  void UnregisterSubscription(const rpc::ChannelType channel_type,
                              const UniqueID &subscriber_id,
                              const std::optional<std::string> &key_id_binary) override {}

  void UnregisterSubscriber(const UniqueID &subscriber_id) override {}

  void ConnectToSubscriber(
      const rpc::PubsubLongPollingRequest &request,
      std::string *publisher_id,
      google::protobuf::RepeatedPtrField<rpc::PubMessage> *pub_messages,
      rpc::SendReplyCallback send_reply_callback) override {}

  std::string DebugString() const override { return ""; }

  pubsub::SubscriptionIndex *directory_;
  SubscriptionCallbackMap *subscription_callback_map_;
  SubscriptionFailureCallbackMap *subscription_failure_callback_map_;
  WorkerID publisher_id_;
};

class FakeWorkerClient : public FakeCoreWorkerClientForTest {
 public:
  // Helper function to generate a random address.
  static rpc::Address CreateRandomAddress(const std::string &addr) {
    rpc::Address address;
    address.set_ip_address(addr);
    address.set_node_id(NodeID::FromRandom().Binary());
    address.set_worker_id(WorkerID::FromRandom().Binary());
    return address;
  }

  explicit FakeWorkerClient(const std::string &addr,
                            PublisherFactoryFn client_factory = nullptr)
      : address_(CreateRandomAddress(addr)),
        publisher_(std::make_shared<FakeDistributedPublisher>(
            &directory,
            &subscription_callback_map,
            &subscription_failure_callback_map,
            WorkerID::FromBinary(address_.worker_id()))),
        subscriber_(std::make_shared<FakeDistributedSubscriber>(
            &directory,
            &subscription_callback_map,
            &subscription_failure_callback_map,
            WorkerID::FromBinary(address_.worker_id()),
            client_factory)),
        owned_object_count_metric_(std::make_shared<ray::observability::FakeGauge>()),
        owned_object_size_metric_(std::make_shared<ray::observability::FakeGauge>()),
        rc_(
            address_,
            publisher_.get(),
            subscriber_.get(),
            [](const NodeID &node_id) { return true; },
            [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
            *owned_object_count_metric_,
            *owned_object_size_metric_,
            /*lineage_pinning_enabled=*/false) {}

  ~FakeWorkerClient() override {
    if (!failed_) {
      AssertNoLeaks();
    }
  }

  void WaitForRefRemoved(const ObjectID object_id,
                         const ObjectID contained_in_id,
                         rpc::Address owner_address) override {
    auto r = num_requests_;

    auto borrower_callback = [=]() {
      rc_.SubscribeRefRemoved(object_id, contained_in_id, owner_address);
    };
    borrower_callbacks_[r] = borrower_callback;

    num_requests_++;
  }

  std::string DebugString() const override { return ""; }

  bool FlushBorrowerCallbacks() {
    // Flush all the borrower callbacks. This means that after this function is invoked,
    // all of ref_counts will be tracked.
    if (borrower_callbacks_.empty()) {
      return false;
    } else {
      // Copy borrower callbacks in case we modify during the callbacks.
      auto borrower_callbacks_copy = borrower_callbacks_;
      borrower_callbacks_.clear();
      for (auto &callback : borrower_callbacks_copy) {
        callback.second();
      }
      return true;
    }
  }

  void FailAllWaitForRefRemovedRequests() {
    // Invoke all failure callbacks so that we can simulate the borrower failure scenario.
    for (const auto &it : subscription_failure_callback_map) {
      auto &callback_map = it.second;
      for (const auto &callback_it : callback_map) {
        const auto object_id = callback_it.first;
        const auto failure_callback = callback_it.second;
        failure_callback(object_id.Binary(), Status::UnknownError("Test failure"));
      }
    }
    subscription_failure_callback_map.clear();
    failed_ = true;
  }

  // The below methods mirror a core worker's operations, e.g., `Put` simulates
  // a ray.put().
  void Put(const ObjectID &object_id) {
    rc_.AddOwnedObject(object_id,
                       {},
                       address_,
                       "",
                       0,
                       LineageReconstructionEligibility::INELIGIBLE_PUT,
                       /*add_local_ref=*/true);
  }

  void PutWrappedId(const ObjectID outer_id, const ObjectID &inner_id) {
    rc_.AddOwnedObject(outer_id,
                       {inner_id},
                       address_,
                       "",
                       0,
                       LineageReconstructionEligibility::INELIGIBLE_PUT,
                       /*add_local_ref=*/true);
  }

  void GetSerializedObjectId(const ObjectID outer_id,
                             const ObjectID &inner_id,
                             const rpc::Address &owner_address) {
    rc_.AddLocalReference(inner_id, "");
    rc_.AddBorrowedObject(inner_id, outer_id, owner_address);
  }

  void ExecuteTaskWithArg(const ObjectID &arg_id,
                          const ObjectID &inner_id,
                          const rpc::Address &owner_address) {
    // Add a sentinel reference to keep the argument ID in scope even though
    // the frontend won't have a reference.
    rc_.AddLocalReference(arg_id, "");
    GetSerializedObjectId(arg_id, inner_id, owner_address);
  }

  ObjectID SubmitTaskWithArg(const ObjectID &arg_id) {
    ObjectID return_id = ObjectID::FromRandom();
    if (!arg_id.IsNil()) {
      rc_.UpdateSubmittedTaskReferences({return_id}, {arg_id});
    }
    rc_.AddOwnedObject(return_id,
                       {},
                       address_,
                       "",
                       0,
                       LineageReconstructionEligibility::INELIGIBLE_NO_RETRIES,
                       /*add_local_ref=*/true);
    return_ids_.push_back(return_id);
    return return_id;
  }

  ReferenceCounterInterface::ReferenceTableProto FinishExecutingTask(
      const ObjectID &arg_id,
      const ObjectID &return_id,
      const ObjectID *return_wrapped_id = nullptr,
      const rpc::Address *owner_address = nullptr) {
    if (return_wrapped_id) {
      rc_.AddNestedObjectIds(return_id, {*return_wrapped_id}, *owner_address);
    }

    ReferenceCounterInterface::ReferenceTableProto refs;
    if (!arg_id.IsNil()) {
      rc_.PopAndClearLocalBorrowers({arg_id}, &refs, nullptr);
    }
    return refs;
  }

  void HandleSubmittedTaskFinished(
      const ObjectID &return_id,
      const ObjectID &arg_id,
      const absl::flat_hash_map<ObjectID, std::vector<ObjectID>> &nested_return_ids = {},
      const rpc::Address &borrower_address = empty_borrower,
      const ReferenceCounterInterface::ReferenceTableProto &borrower_refs = empty_refs) {
    std::vector<ObjectID> arguments;
    for (const auto &pair : nested_return_ids) {
      // NOTE(swang): https://github.com/ray-project/ray/issues/17553.
      rc_.AddNestedObjectIds(pair.first, pair.second, address_);
    }
    if (!arg_id.IsNil()) {
      arguments.push_back(arg_id);
    }
    rc_.UpdateFinishedTaskReferences(
        {return_id}, arguments, false, borrower_address, borrower_refs, nullptr);
  }

  WorkerID GetID() const { return WorkerID::FromBinary(address_.worker_id()); }

  void AssertNoLeaks() {
    for (const auto &return_id : return_ids_) {
      if (rc_.HasReference(return_id)) {
        rc_.RemoveLocalReference(return_id, nullptr);
      }
    }
    for (const auto &id : rc_.GetAllInScopeObjectIDs()) {
      RAY_LOG(INFO) << id;
    }
    ASSERT_EQ(rc_.NumObjectIDsInScope(), 0);
  }

  // Global map from Worker ID -> FakeWorkerClient.
  // Global map from Object ID -> owner worker ID, list of objects that it depends on,
  // worker address that it's scheduled on. Worker map of pending return IDs.

  rpc::Address address_;
  std::shared_ptr<FakeDistributedPublisher> publisher_;
  std::shared_ptr<FakeDistributedSubscriber> subscriber_;
  std::shared_ptr<ray::observability::FakeGauge> owned_object_count_metric_;
  std::shared_ptr<ray::observability::FakeGauge> owned_object_size_metric_;
  // The ReferenceCounter at the "client".
  ReferenceCounter rc_;
  absl::flat_hash_map<int, std::function<void()>> borrower_callbacks_;
  int num_requests_ = 0;
  std::vector<ObjectID> return_ids_;
  bool failed_ = false;
};

// Tests basic incrementing/decrementing of direct/submitted task reference counts. An
// entry should only be removed once both of its reference counts reach zero.
TEST_F(ReferenceCountTest, TestBasic) {
  std::vector<ObjectID> out;

  ObjectID id1 = ObjectID::FromRandom();
  ObjectID id2 = ObjectID::FromRandom();
  ObjectID return_id1 = ObjectID::FromRandom();
  ObjectID return_id2 = ObjectID::FromRandom();

  // Local references.
  rc->AddLocalReference(id1, "");
  rc->AddLocalReference(id1, "");
  rc->AddLocalReference(id2, "");
  ASSERT_EQ(rc->NumObjectIDsInScope(), 2);
  rc->RemoveLocalReference(id1, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 2);
  ASSERT_EQ(out.size(), 0);
  rc->RemoveLocalReference(id2, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 1);
  ASSERT_EQ(out.size(), 1);
  rc->RemoveLocalReference(id1, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
  ASSERT_EQ(out.size(), 2);
  out.clear();

  // Submitted task references.
  rc->AddLocalReference(return_id1, "");
  rc->AddLocalReference(return_id2, "");
  ASSERT_FALSE(rc->IsObjectPendingCreation(return_id1));
  ASSERT_FALSE(rc->IsObjectPendingCreation(return_id2));
  rc->UpdateSubmittedTaskReferences({return_id1}, {id1});
  rc->UpdateSubmittedTaskReferences({return_id2}, {id1, id2});
  ASSERT_TRUE(rc->IsObjectPendingCreation(return_id1));
  ASSERT_TRUE(rc->IsObjectPendingCreation(return_id2));

  ASSERT_EQ(rc->NumObjectIDsInScope(), 4);
  rc->UpdateFinishedTaskReferences(
      {return_id1}, {id1}, false, empty_borrower, empty_refs, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 4);
  ASSERT_EQ(out.size(), 0);
  rc->UpdateFinishedTaskReferences(
      {return_id2}, {id2}, false, empty_borrower, empty_refs, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 3);
  ASSERT_EQ(out.size(), 1);
  rc->UpdateFinishedTaskReferences(
      {return_id2}, {id1}, false, empty_borrower, empty_refs, &out);
  ASSERT_EQ(out.size(), 2);
  ASSERT_FALSE(rc->IsObjectPendingCreation(return_id1));
  ASSERT_FALSE(rc->IsObjectPendingCreation(return_id2));
  rc->RemoveLocalReference(return_id1, &out);
  rc->RemoveLocalReference(return_id2, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
  out.clear();

  // Local & submitted task references.
  rc->AddLocalReference(id1, "");
  rc->UpdateSubmittedTaskReferences({return_id1}, {id1, id2});
  rc->AddLocalReference(id2, "");
  ASSERT_EQ(rc->NumObjectIDsInScope(), 2);
  rc->RemoveLocalReference(id1, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 2);
  ASSERT_EQ(out.size(), 0);
  rc->UpdateFinishedTaskReferences(
      {return_id1}, {id2}, false, empty_borrower, empty_refs, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 2);
  ASSERT_EQ(out.size(), 0);
  rc->UpdateFinishedTaskReferences(
      {return_id1}, {id1}, false, empty_borrower, empty_refs, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 1);
  ASSERT_EQ(out.size(), 1);
  rc->RemoveLocalReference(id2, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
  ASSERT_EQ(out.size(), 2);
  out.clear();

  // Submitted task with inlined references.
  rc->UpdateSubmittedTaskReferences({return_id1}, {id1});
  rc->UpdateSubmittedTaskReferences({return_id1}, {id2}, {id1}, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 1);
  ASSERT_EQ(out.size(), 1);
  rc->UpdateSubmittedTaskReferences({return_id1}, {}, {id2}, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
  ASSERT_EQ(out.size(), 2);
  out.clear();
}

// Regression test for https://github.com/ray-project/ray/issues/65320: a
// missing argument ID must not abort the rest of the batch, otherwise the
// remaining arguments' submitted task references leak.
TEST_F(ReferenceCountTest, TestRemoveSubmittedTaskReferencesSkipsMissingIds) {
  std::vector<ObjectID> out;
  ObjectID id1 = ObjectID::FromRandom();
  ObjectID id2 = ObjectID::FromRandom();
  ObjectID missing_id = ObjectID::FromRandom();
  ObjectID return_id = ObjectID::FromRandom();

  rc->AddLocalReference(id1, "");
  rc->AddLocalReference(id2, "");
  rc->AddLocalReference(return_id, "");
  rc->UpdateSubmittedTaskReferences({return_id}, {id1, id2});
  // The arguments stay in scope while the task is pending.
  rc->RemoveLocalReference(id1, &out);
  rc->RemoveLocalReference(id2, &out);
  ASSERT_EQ(out.size(), 0);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 3);

  // The task finishes with an unknown ID first in the argument list. Both real
  // arguments must still be released.
  rc->UpdateFinishedTaskReferences(
      {return_id}, {missing_id, id1, id2}, false, empty_borrower, empty_refs, &out);
  ASSERT_EQ(out.size(), 2);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 1);
  ASSERT_FALSE(rc->HasReference(id1));
  ASSERT_FALSE(rc->HasReference(id2));

  rc->RemoveLocalReference(return_id, &out);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
}

TEST_F(ReferenceCountTest, TestUnreconstructableObjectOutOfScope) {
  ObjectID id = ObjectID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");

  auto out_of_scope = std::make_shared<bool>(false);
  auto callback = [&](const ObjectID &object_id) { *out_of_scope = true; };

  // The object goes out of scope once it has no more refs.
  std::vector<ObjectID> out;
  ASSERT_FALSE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->AddOwnedObject(id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  ASSERT_FALSE(*out_of_scope);
  rc->RemoveLocalReference(id, &out);
  ASSERT_TRUE(*out_of_scope);

  // Unreconstructable objects go out of scope even if they have a nonzero
  // lineage ref count.
  *out_of_scope = false;
  ASSERT_FALSE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->AddOwnedObject(id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/false);
  ASSERT_TRUE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->UpdateSubmittedTaskReferences({}, {id});
  ASSERT_FALSE(*out_of_scope);
  rc->UpdateFinishedTaskReferences({}, {id}, false, empty_borrower, empty_refs, &out);
  ASSERT_TRUE(*out_of_scope);
}

TEST_F(ReferenceCountTest, TestMoveState) {
  ObjectID default_id = ObjectID::FromRandom();
  ObjectID movable_id = ObjectID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");

  ASSERT_FALSE(rc->HasConsumeOnceObjects());
  rc->AddOwnedObject(default_id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true);
  rc->AddOwnedObject(movable_id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true,
                     /*pinned_at_node_id=*/std::nullopt,
                     /*tensor_transport=*/std::nullopt,
                     MoveState::MOVABLE);
  ASSERT_TRUE(rc->HasConsumeOnceObjects());

  ASSERT_EQ(rc->GetMoveState(default_id), MoveState::NOT_MOVABLE);
  ASSERT_EQ(rc->GetMoveState(movable_id), MoveState::MOVABLE);
  ASSERT_EQ(rc->GetMoveState(ObjectID::FromRandom()), std::nullopt);
  ASSERT_EQ(rc->GetMoveState(ObjectID::Nil()), std::nullopt);

  std::vector<ObjectID> out;
  rc->RemoveLocalReference(movable_id, &out);
  ASSERT_FALSE(rc->HasConsumeOnceObjects());
  rc->RemoveLocalReference(default_id, &out);
  ASSERT_FALSE(rc->HasReference(movable_id));
  ASSERT_FALSE(rc->HasReference(default_id));
  ASSERT_EQ(rc->GetMoveState(movable_id), std::nullopt);
}

TEST_F(ReferenceCountTest, TestTryCommitMoves) {
  rpc::Address address;
  address.set_ip_address("1234");
  auto add_owned_object = [&](MoveState move_state) {
    ObjectID id = ObjectID::FromRandom();
    rc->AddOwnedObject(id,
                       {},
                       address,
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true,
                       /*pinned_at_node_id=*/std::nullopt,
                       /*tensor_transport=*/std::nullopt,
                       move_state);
    return id;
  };
  ObjectID not_movable = add_owned_object(MoveState::NOT_MOVABLE);
  ObjectID movable_1 = add_owned_object(MoveState::MOVABLE);
  ObjectID movable_2 = add_owned_object(MoveState::MOVABLE);
  ObjectID unknown = ObjectID::FromRandom();

  // A MOVABLE object becomes MOVED on its first commit, and any later commit that
  // includes it fails. NOT_MOVABLE objects and IDs without a reference never change.
  // A repeated ID is moved once and both entries are reported as moves.
  StatusOr<std::vector<bool>> is_move =
      rc->TryCommitMoves({not_movable, movable_1, movable_1, unknown});
  ASSERT_TRUE(is_move.ok());
  ASSERT_EQ(*is_move, (std::vector<bool>{false, true, true, false}));
  ASSERT_EQ(
      rc->GetMoveStates({not_movable, movable_1, movable_2, unknown}),
      (std::vector<std::optional<MoveState>>{
          MoveState::NOT_MOVABLE, MoveState::MOVED, MoveState::MOVABLE, std::nullopt}));

  // All-or-nothing: an already moved object rejects the call and nothing changes.
  is_move = rc->TryCommitMoves({movable_2, movable_1});
  ASSERT_TRUE(is_move.status().IsInvalidArgument());
  ASSERT_EQ(rc->GetMoveState(movable_2), MoveState::MOVABLE);

  is_move = rc->TryCommitMoves({movable_2});
  ASSERT_TRUE(is_move.ok());
  ASSERT_EQ(rc->GetMoveState(movable_2), MoveState::MOVED);
  ASSERT_EQ(*is_move, (std::vector<bool>{true}));
  is_move = rc->TryCommitMoves({not_movable});
  ASSERT_TRUE(is_move.ok());
  ASSERT_EQ(*is_move, (std::vector<bool>{false}));
  is_move = rc->TryCommitMoves({});
  ASSERT_TRUE(is_move.ok());
  ASSERT_TRUE(is_move->empty());
  ASSERT_TRUE(rc->GetMoveStates({}).empty());

  std::vector<ObjectID> out;
  for (const ObjectID &id : {not_movable, movable_1, movable_2}) {
    rc->RemoveLocalReference(id, &out);
  }
}

// Tests call site tracking and ability to update object size.
TEST_F(ReferenceCountTest, TestReferenceStats) {
  ObjectID id1 = ObjectID::FromRandom();
  ObjectID id2 = ObjectID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");

  rc->AddLocalReference(id1, "file.py:42");
  rc->UpdateObjectSize(id1, 200);

  rpc::CoreWorkerStats stats;
  rc->AddObjectRefStats({}, &stats, -1);
  ASSERT_EQ(stats.object_refs_size(), 1);
  ASSERT_EQ(stats.object_refs(0).object_id(), id1.Binary());
  ASSERT_EQ(stats.object_refs(0).local_ref_count(), 1);
  ASSERT_EQ(stats.object_refs(0).object_size(), 200);
  ASSERT_EQ(stats.object_refs(0).call_site(), "file.py:42");
  rc->RemoveLocalReference(id1, nullptr);

  rc->AddOwnedObject(id2,
                     {},
                     address,
                     "file2.py:43",
                     100,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  rpc::CoreWorkerStats stats2;
  rc->AddObjectRefStats({}, &stats2, -1);
  ASSERT_EQ(stats2.object_refs_size(), 1);
  ASSERT_EQ(stats2.object_refs(0).object_id(), id2.Binary());
  ASSERT_EQ(stats2.object_refs(0).local_ref_count(), 1);
  ASSERT_EQ(stats2.object_refs(0).object_size(), 100);
  ASSERT_EQ(stats2.object_refs(0).call_site(), "file2.py:43");
  rc->RemoveLocalReference(id2, nullptr);
}

TEST_F(ReferenceCountTest, TestReferenceStatsLimit) {
  ObjectID id1 = ObjectID::FromRandom();
  ObjectID id2 = ObjectID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");

  rc->AddLocalReference(id1, "file.py:42");
  rc->UpdateObjectSize(id1, 200);

  rpc::CoreWorkerStats stats;

  rc->AddOwnedObject(id2,
                     {},
                     address,
                     "file2.py:43",
                     100,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  rc->AddObjectRefStats({}, &stats, 1);
  ASSERT_EQ(stats.object_refs_size(), 1);
  rc->RemoveLocalReference(id1, nullptr);
  rc->RemoveLocalReference(id2, nullptr);
}

TEST_F(ReferenceCountTest, TestHandleObjectSpilled) {
  ObjectID obj1 = ObjectID::FromRandom();
  NodeID node1 = NodeID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");

  int64_t object_size = 100;
  rc->AddOwnedObject(obj1,
                     {},
                     address,
                     "file1.py:42",
                     object_size,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true,
                     std::optional<NodeID>(node1));
  rc->HandleObjectSpilled(obj1, "url1", node1, node1);
  rpc::WorkerObjectLocationsPubMessage object_info;
  rc->FillObjectInformation(obj1, &object_info);
  ASSERT_EQ(object_info.object_size(), object_size);
  ASSERT_EQ(object_info.spilled_url(), "url1");
  ASSERT_EQ(object_info.spilled_node_id(), node1.Binary());
  rc->RemoveLocalReference(obj1, nullptr);
}

// Tests fetching of locality data from reference table.
TEST_F(ReferenceCountTest, TestGetLocalityData) {
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  ObjectID obj3 = ObjectID::FromRandom();
  NodeID node1 = NodeID::FromRandom();
  NodeID node2 = NodeID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");

  // Owned object with defined object size and pinned node location should return valid
  // locality data.
  int64_t object_size = 100;
  rc->AddOwnedObject(obj1,
                     {},
                     address,
                     "file2.py:42",
                     object_size,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true,
                     std::optional<NodeID>(node1));
  auto locality_data_obj1 = rc->GetLocalityData(obj1);
  ASSERT_TRUE(locality_data_obj1.has_value());
  ASSERT_EQ(locality_data_obj1->object_size, object_size);
  ASSERT_EQ(locality_data_obj1->nodes_containing_object,
            absl::flat_hash_set<NodeID>{node1});

  // Owned object with defined object size and at least one node location should return
  // valid locality data.
  rc->AddObjectLocation(obj1, node2);
  locality_data_obj1 = rc->GetLocalityData(obj1);
  ASSERT_TRUE(locality_data_obj1.has_value());
  ASSERT_EQ(locality_data_obj1->object_size, object_size);
  ASSERT_EQ(locality_data_obj1->nodes_containing_object,
            absl::flat_hash_set<NodeID>({node1, node2}));
  rc->RemoveObjectLocation(obj1, node2);
  locality_data_obj1 = rc->GetLocalityData(obj1);
  ASSERT_EQ(locality_data_obj1->nodes_containing_object,
            absl::flat_hash_set<NodeID>({node1}));

  // When node2 is dead, reference table should remove it from obj1's locations.
  // And then GetLocalityData should only return node1.
  rc->AddObjectLocation(obj1, node2);
  locality_data_obj1 = rc->GetLocalityData(obj1);
  ASSERT_TRUE(locality_data_obj1.has_value());
  ASSERT_EQ(locality_data_obj1->object_size, object_size);
  ASSERT_EQ(locality_data_obj1->nodes_containing_object,
            absl::flat_hash_set<NodeID>({node1, node2}));
  rc->ResetObjectsOnRemovedNode(node2);
  locality_data_obj1 = rc->GetLocalityData(obj1);
  ASSERT_EQ(locality_data_obj1->nodes_containing_object,
            absl::flat_hash_set<NodeID>({node1}));

  // Include spilled locations in locality data.
  rc->RemoveObjectLocation(obj1, node1);
  rc->HandleObjectSpilled(obj1, "spill_loc", node1, node1);
  locality_data_obj1 = rc->GetLocalityData(obj1);
  ASSERT_EQ(locality_data_obj1->nodes_containing_object,
            absl::flat_hash_set<NodeID>({node1}));

  // Borrowed object with defined object size and at least one node location should
  // return valid locality data.
  rc->AddLocalReference(obj2, "file.py:43");
  rc->AddBorrowedObject(obj2, ObjectID::Nil(), address);
  rc->ReportLocalityData(obj2, absl::flat_hash_set<NodeID>({node2}), object_size);
  auto locality_data_obj2 = rc->GetLocalityData(obj2);
  ASSERT_TRUE(locality_data_obj2.has_value());
  ASSERT_EQ(locality_data_obj2->object_size, object_size);
  ASSERT_EQ(locality_data_obj2->nodes_containing_object,
            absl::flat_hash_set<NodeID>({node2}));
  rc->RemoveLocalReference(obj2, nullptr);

  // Fetching locality data for an object that doesn't have a reference in the table
  // should return a null optional.
  auto locality_data_obj2_not_exist = rc->GetLocalityData(obj2);
  ASSERT_FALSE(locality_data_obj2_not_exist.has_value());

  // Fetching locality data for an object that doesn't have a pinned node location
  // defined should return empty locations.
  rc->AddLocalReference(obj2, "file.py:43");
  rc->UpdateObjectSize(obj2, 200);
  auto locality_data_obj2_no_pinned_raylet = rc->GetLocalityData(obj2);
  ASSERT_TRUE(locality_data_obj2_no_pinned_raylet.has_value());
  ASSERT_EQ(locality_data_obj2_no_pinned_raylet->nodes_containing_object.size(), 0);
  rc->RemoveLocalReference(obj2, nullptr);

  // Fetching locality data for an object that doesn't have an object size defined
  // should return a null optional.
  rc->AddOwnedObject(obj2,
                     {},
                     address,
                     "file2.py:43",
                     -1,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true,
                     std::optional<NodeID>(node2));
  auto locality_data_obj2_no_object_size = rc->GetLocalityData(obj2);
  ASSERT_FALSE(locality_data_obj2_no_object_size.has_value());

  // Primary copy location is always returned
  // even if it's not in-memory (i.e. spilled).
  rc->AddOwnedObject(obj3,
                     {},
                     address,
                     "file2.py:43",
                     -1,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  rc->UpdateObjectSize(obj3, 101);
  rc->UpdateObjectPinnedAtRaylet(obj3, node1);
  auto locality_data_obj3 = rc->GetLocalityData(obj3);
  ASSERT_TRUE(locality_data_obj3.has_value());
  ASSERT_EQ(locality_data_obj3->nodes_containing_object,
            absl::flat_hash_set<NodeID>({node1}));

  rc->RemoveLocalReference(obj1, nullptr);
  rc->RemoveLocalReference(obj2, nullptr);
  rc->RemoveLocalReference(obj3, nullptr);
}

// Tests that location updates are skipped until a raylet subscribes.
TEST_F(ReferenceCountTest, TestSkipsLocationPublishUntilSubscribed) {
  auto obj = ObjectID::FromRandom();
  auto node = NodeID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1.2.3.4");
  rc->AddOwnedObject(obj,
                     {},
                     address,
                     "file.py:42",
                     100,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);

  publisher_->publish_calls.clear();
  rc->AddObjectLocation(obj, node);
  EXPECT_EQ(publisher_->publish_calls.size(), 0);

  publisher_->publish_calls.clear();
  rc->PublishObjectLocationSnapshot(obj);
  rc->RemoveObjectLocation(obj, node);
  EXPECT_EQ(publisher_->publish_calls.size(), 2);

  rc->RemoveLocalReference(obj, nullptr);
}

// Tests that the ref-removed failure is only published for objects that had a subscriber.
TEST_F(ReferenceCountTest, TestDeathFailurePublishGatedBySubscription) {
  auto unwatched = ObjectID::FromRandom();
  auto watched = ObjectID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1.2.3.4");
  rc->AddOwnedObject(unwatched,
                     {},
                     address,
                     "file.py:42",
                     100,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  rc->AddOwnedObject(watched,
                     {},
                     address,
                     "file.py:42",
                     100,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);

  publisher_->publish_failure_calls.clear();
  rc->RemoveLocalReference(unwatched, nullptr);
  EXPECT_EQ(publisher_->publish_failure_calls.size(), 0);
  ASSERT_FALSE(rc->HasReference(unwatched));

  publisher_->publish_calls.clear();
  rc->PublishObjectLocationSnapshot(watched);
  EXPECT_EQ(publisher_->publish_calls.size(), 1);
  publisher_->publish_failure_calls.clear();
  rc->RemoveLocalReference(watched, nullptr);
  EXPECT_EQ(publisher_->publish_failure_calls.size(), 1);
  EXPECT_EQ(publisher_->publish_failure_calls[0].first,
            rpc::ChannelType::WORKER_OBJECT_LOCATIONS_CHANNEL);
  EXPECT_EQ(publisher_->publish_failure_calls[0].second, watched.Binary());
  ASSERT_FALSE(rc->HasReference(watched));
}

// Tests that we can get the owner address correctly for objects that we own,
// objects that we borrowed via a serialized object ID, and objects whose
// origin we do not know.
TEST_F(ReferenceCountTest, TestOwnerAddress) {
  auto object_id = ObjectID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");
  rc->AddOwnedObject(object_id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);

  TaskID added_id;
  rpc::Address added_address;
  ASSERT_TRUE(rc->GetOwner(object_id, &added_address));
  ASSERT_EQ(address.ip_address(), added_address.ip_address());

  auto object_id2 = ObjectID::FromRandom();
  address.set_ip_address("5678");
  rc->AddOwnedObject(object_id2,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->GetOwner(object_id2, &added_address));
  ASSERT_EQ(address.ip_address(), added_address.ip_address());

  auto object_id3 = ObjectID::FromRandom();
  ASSERT_FALSE(rc->GetOwner(object_id3, &added_address));
  rc->AddLocalReference(object_id3, "");
  ASSERT_FALSE(rc->GetOwner(object_id3, &added_address));

  rc->RemoveLocalReference(object_id, nullptr);
  rc->RemoveLocalReference(object_id2, nullptr);
  rc->RemoveLocalReference(object_id3, nullptr);
}

// Tests that the ref counts are properly integrated into the local
// object memory store.
TEST(MemoryStoreIntegrationTest, TestSimple) {
  ObjectID id1 = ObjectID::FromRandom();
  ObjectID id2 = ObjectID::FromRandom();
  uint8_t data[] = {1, 2, 3, 4, 5, 6, 7, 8};
  RayObject buffer(std::make_shared<LocalMemoryBuffer>(data, sizeof(data)), nullptr, {});

  auto publisher = std::make_shared<pubsub::FakePublisher>();
  auto subscriber = std::make_shared<pubsub::FakeSubscriber>();
  auto owned_object_count_metric = std::make_shared<ray::observability::FakeGauge>();
  auto owned_object_size_metric = std::make_shared<ray::observability::FakeGauge>();
  auto rc = std::make_shared<ReferenceCounter>(
      rpc::Address(),
      publisher.get(),
      subscriber.get(),
      /*is_node_dead=*/[](const NodeID &) { return false; },
      /*free_object_on_nodes_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      *owned_object_count_metric,
      *owned_object_size_metric);
  InstrumentedIOContextWithThread io_context("TestSimple");
  Clock clock;
  CoreWorkerMemoryStore store(io_context.GetIoService(), clock);

  // Tests putting an object with no references is ignored.
  store.Put(buffer, id2, rc->HasReference(id2));
  ASSERT_EQ(store.Size(), 0);

  // Tests that objects with references remain in the store after Get.
  rc->AddLocalReference(id1, "");
  store.Put(buffer, id1, rc->HasReference(id1));
  ASSERT_EQ(store.Size(), 1);
  std::vector<std::shared_ptr<RayObject>> results;
  WorkerContext ctx(WorkerType::WORKER, WorkerID::FromRandom(), JobID::Nil());
  RAY_CHECK_OK(store.Get({id1},
                         /*num_objects*/ 1,
                         /*timeout_ms*/ -1,
                         ctx,
                         &results));
  ASSERT_EQ(results.size(), 1);
  ASSERT_EQ(store.Size(), 1);
}

// A borrower is given a reference to an object ID, submits a task, waits for
// it to finish, then returns.
//
// @ray.remote
// def borrower(inner_ids):
//     inner_id = inner_ids[0]
//     ray.get(foo.remote(inner_id))
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// res = borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestNoBorrow) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to inner_id.
  auto return_id1 = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  // The owner's ref count > 0 for both objects.
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the inner object.
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  // The borrower submits a task that depends on the inner object.
  auto return_id2 = borrower->SubmitTaskWithArg(inner_id);
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower waits for the task to finish before returning to the owner.
  borrower->HandleSubmittedTaskFinished(return_id2, inner_id);
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  // Check that the borrower's ref count is now 0 for all objects.
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id1, outer_id, {}, borrower->address_, borrower_refs);
  borrower->FlushBorrowerCallbacks();
  // Check that owner's ref count is now 0 for all objects.
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
}

// A borrower is given a reference to an object ID, submits a task, does not
// wait for it to finish.
//
// @ray.remote
// def borrower(inner_ids):
//     inner_id = inner_ids[0]
//     foo.remote(inner_id)
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// res = borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestSimpleBorrower) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to inner_id.
  auto return_id1 =
      owner->SubmitTaskWithArg(outer_id);  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  // The owner's ref count > 0 for both objects.
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the inner object.
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  // The borrower submits a task that depends on the inner object.
  auto return_id2 = borrower->SubmitTaskWithArg(inner_id);
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower task returns to the owner without waiting for its submitted
  // task to finish.
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  // ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  // Check that the borrower's ref count for inner_id > 0 because of the
  // pending task.
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id1, outer_id, {}, borrower->address_, borrower_refs);
  borrower->FlushBorrowerCallbacks();
  // Check that owner now has borrower in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Check that owner's ref count for outer == 0 since the borrower task
  // returned and there were no local references to outer_id.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));

  // The task submitted by the borrower returns. Everyone's ref count should go
  // to 0.
  borrower->HandleSubmittedTaskFinished(return_id2, inner_id);
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
}

// A borrower is given a reference to an object ID, submits a task, does not
// wait for it to finish. The borrower then fails before the task finishes.
//
// @ray.remote
// def borrower(inner_ids):
//     inner_id = inner_ids[0]
//     foo.remote(inner_id)
//     # Process exits before task finishes.
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// res = borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestSimpleBorrowerFailure) {
  // We need to clean up the failure callback map, so that we can properly test failure
  // scenario.
  subscription_failure_callback_map.clear();
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to inner_id.
  auto return_id1 = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  // The owner's ref count > 0 for both objects.
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the inner object.
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  // The borrower submits a task that depends on the inner object.
  borrower->SubmitTaskWithArg(inner_id);
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower task returns to the owner without waiting for its submitted
  // task to finish.
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  // ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  // Check that the borrower's ref count for inner_id > 0 because of the
  // pending task.
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id1, outer_id, {}, borrower->address_, borrower_refs);
  borrower->FlushBorrowerCallbacks();
  // Check that owner now has borrower in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Check that owner's ref count for outer == 0 since the borrower task
  // returned and there were no local references to outer_id.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));

  // The borrower fails. The owner's ref count should go to 0.
  borrower->FailAllWaitForRefRemovedRequests();
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
}

// A borrower is given a reference to an object ID, removes the reference,
// then the borrower process dies. The owner receives both the ref removed
// message and the failure notification, triggering two cleanup callbacks.
//
// @ray.remote
// class Borrower:
//     def __init__(self, inner_ids):
//         self.inner_id = inner_ids[0]
//     def release(self):
//         del self.inner_id
//         # Process dies after releasing reference.
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// b = Borrower.remote(outer_id)
// b.release.remote()
TEST(DistributedReferenceCountTest, TestCleanupBorrowersOnRefRemovedIdempotent) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object.
  auto return_id = owner->SubmitTaskWithArg(outer_id);
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the inner object.
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower task returns to the owner while still using inner_id.
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The owner receives the borrower's reply and merges the borrower's ref count.
  owner->HandleSubmittedTaskFinished(
      return_id, outer_id, {}, borrower->address_, borrower_refs);
  // Owner now has borrower in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));

  // The borrower removes its reference to inner_id.
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  // Owner still has reference because it hasn't received the message yet.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Owner subscribes to borrower's ref removed and borrower sends the message.
  // This triggers message_published_callback -> CleanupBorrowersOnRefRemoved (1st call).
  borrower->FlushBorrowerCallbacks();
  // Owner's reference should now be cleaned up.
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));

  // Now simulate the race condition: publisher_failed_callback fires after
  // message_published_callback has already cleaned up.
  // This should trigger CleanupBorrowersOnRefRemoved (2nd call) which should be
  // idempotent.
  borrower->FailAllWaitForRefRemovedRequests();

  // Verify the final state is correct - no references should remain.
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
}

// A borrower is given a reference to an object ID, keeps the reference past
// the task's lifetime, then deletes the reference before it hears from the
// owner.
//
// @ray.remote
// class Borrower:
//     def __init__(self, inner_ids):
//        self.inner_id = inner_ids[0]
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// res = Borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestSimpleBorrowerReferenceRemoved) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to inner_id.
  auto return_id = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  // The owner's ref count > 0 for both objects.
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the inner object.
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower task returns to the owner while still using inner_id.
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id, outer_id, {}, borrower->address_, borrower_refs);
  // Check that owner now has borrower in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Check that owner's ref count for outer == 0 since the borrower task
  // returned and there were no local references to outer_id.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));

  // The borrower is no longer using inner_id, but it hasn't received the
  // message from the owner yet.
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower receives the owner's wait message. It should return a reply
  // to the owner immediately saying that it is no longer using inner_id.
  borrower->FlushBorrowerCallbacks();
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// A borrower is given a reference to an object ID, passes the reference to
// another borrower by submitting a task, and does not wait for it to finish.
//
// @ray.remote
// def borrower2(inner_ids):
//     pass
//
// @ray.remote
// def borrower(inner_ids):
//     borrower2.remote(inner_ids)
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// res = borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestBorrowerTree) {
  auto borrower1 = std::make_shared<FakeWorkerClient>("1");
  auto borrower2 = std::make_shared<FakeWorkerClient>("2");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    if (addr.ip_address() == borrower1->address_.ip_address()) {
      return borrower1;
    } else {
      return borrower2;
    }
  });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to inner_id.
  auto return_id1 = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  // The owner's ref count > 0 for both objects.
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Borrower 1 is given a reference to the inner object.
  borrower1->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  // The borrower submits a task that depends on the inner object.
  auto outer_id2 = ObjectID::FromRandom();
  borrower1->PutWrappedId(outer_id2, inner_id);
  auto return_id2 = borrower1->SubmitTaskWithArg(outer_id2);
  borrower1->rc_.RemoveLocalReference(inner_id, nullptr);
  borrower1->rc_.RemoveLocalReference(outer_id2, nullptr);
  ASSERT_TRUE(borrower1->rc_.HasReference(inner_id));
  ASSERT_TRUE(borrower1->rc_.HasReference(outer_id2));

  // The borrower task returns to the owner without waiting for its submitted
  // task to finish.
  auto borrower_refs = borrower1->FinishExecutingTask(outer_id, ObjectID::Nil());
  ASSERT_TRUE(borrower1->rc_.HasReference(inner_id));
  ASSERT_TRUE(borrower1->rc_.HasReference(outer_id2));
  ASSERT_FALSE(borrower1->rc_.HasReference(outer_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id1, outer_id, {}, borrower1->address_, borrower_refs);
  borrower1->FlushBorrowerCallbacks();
  // Check that owner now has borrower in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Check that owner's ref count for outer == 0 since the borrower task
  // returned and there were no local references to outer_id.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));

  // Borrower 2 starts executing. It is given a reference to the inner object
  // when it gets outer_id2 as an argument.
  borrower2->ExecuteTaskWithArg(outer_id2, inner_id, owner->address_);
  ASSERT_TRUE(borrower2->rc_.HasReference(inner_id));
  // Borrower 2 finishes but it is still using inner_id.
  borrower_refs = borrower2->FinishExecutingTask(outer_id2, ObjectID::Nil());
  ASSERT_TRUE(borrower2->rc_.HasReference(inner_id));
  ASSERT_FALSE(borrower2->rc_.HasReference(outer_id2));
  ASSERT_FALSE(borrower2->rc_.HasReference(outer_id));

  borrower1->HandleSubmittedTaskFinished(
      return_id2, outer_id2, {}, borrower2->address_, borrower_refs);
  borrower2->FlushBorrowerCallbacks();
  // Borrower 1 no longer has a reference to any objects.
  ASSERT_FALSE(borrower1->rc_.HasReference(inner_id));
  ASSERT_FALSE(borrower1->rc_.HasReference(outer_id2));
  // The owner should now have borrower 2 in its count.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  borrower2->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(borrower2->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// A task is given a reference to an object ID, whose value contains another
// object ID. The task gets a reference to the innermost object ID, but deletes
// it by the time the task finishes.
//
// @ray.remote
// def borrower(mid_ids):
//     inner_id = ray.get(mid_ids[0])
//     del inner_id
//
// inner_id = ray.put(1)
// mid_id = ray.put([inner_id])
// outer_id = ray.put([mid_id])
// res = borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestNestedObjectNoBorrow) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto mid_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(mid_id, inner_id);
  owner->PutWrappedId(outer_id, mid_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to mid_id.
  auto return_id = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(mid_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  // The owner's ref count > 0 for all objects.
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(mid_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the middle object.
  borrower->ExecuteTaskWithArg(outer_id, mid_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(mid_id));
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));

  // The borrower unwraps the inner object with ray.get.
  borrower->GetSerializedObjectId(mid_id, inner_id, owner->address_);
  borrower->rc_.RemoveLocalReference(mid_id, nullptr);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));
  // The borrower's reference to inner_id goes out of scope.
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);

  // The borrower task returns to the owner.
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  ASSERT_FALSE(borrower->rc_.HasReference(mid_id));
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id, outer_id, {}, borrower->address_, borrower_refs);
  // Check that owner now has nothing in scope.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
  ASSERT_FALSE(owner->rc_.HasReference(mid_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// A task is given a reference to an object ID, whose value contains another
// object ID. The task gets a reference to the innermost object ID, and is
// still borrowing it by the time the task finishes.
//
// @ray.remote
// def borrower(mid_ids):
//     inner_id = ray.get(mid_ids[0])
//     foo.remote(inner_id)
//
// inner_id = ray.put(1)
// mid_id = ray.put([inner_id])
// outer_id = ray.put([mid_id])
// res = borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestNestedObject) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto mid_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(mid_id, inner_id);
  owner->PutWrappedId(outer_id, mid_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to mid_id.
  auto return_id = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(mid_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  // The owner's ref count > 0 for all objects.
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(mid_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the middle object.
  borrower->ExecuteTaskWithArg(outer_id, mid_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(mid_id));
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));

  // The borrower unwraps the inner object with ray.get.
  borrower->GetSerializedObjectId(mid_id, inner_id, owner->address_);
  borrower->rc_.RemoveLocalReference(mid_id, nullptr);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower task returns to the owner while still using inner_id.
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  ASSERT_FALSE(borrower->rc_.HasReference(mid_id));
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id, outer_id, {}, borrower->address_, borrower_refs);
  // Check that owner now has borrower in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Check that owner's ref count for outer and mid are 0 since the borrower
  // task returned and there were no local references to outer_id.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
  ASSERT_FALSE(owner->rc_.HasReference(mid_id));

  // The borrower receives the owner's wait message. It should return a reply
  // to the owner immediately saying that it is no longer using inner_id.
  borrower->FlushBorrowerCallbacks();
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is no longer using inner_id, but it hasn't received the
  // message from the owner yet.
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// A borrower is given a reference to an object ID, whose value contains
// another object ID. The borrower passes the reference again to another
// borrower and waits for it to finish. The nested borrower unwraps the outer
// object and gets a reference to the innermost ID.
//
// @ray.remote
// def borrower2(owner_id2):
//     owner_id1 = ray.get(owner_id2[0])[0]
//     foo.remote(owner_id1)
//
// @ray.remote
// def borrower1(owner_id2):
//     ray.get(borrower2.remote(owner_id2))
//
// owner_id1 = ray.put(1)
// owner_id2 = ray.put([owner_id1])
// owner_id3 = ray.put([owner_id2])
// res = borrower1.remote(owner_id3)
TEST(DistributedReferenceCountTest, TestNestedObjectDifferentOwners) {
  auto borrower1 = std::make_shared<FakeWorkerClient>("1");
  auto borrower2 = std::make_shared<FakeWorkerClient>("2");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    if (addr.ip_address() == borrower1->address_.ip_address()) {
      return borrower1;
    } else {
      return borrower2;
    }
  });

  // The owner creates an inner object and wraps it.
  auto owner_id1 = ObjectID::FromRandom();
  auto owner_id2 = ObjectID::FromRandom();
  auto owner_id3 = ObjectID::FromRandom();
  owner->Put(owner_id1);
  owner->PutWrappedId(owner_id2, owner_id1);
  owner->PutWrappedId(owner_id3, owner_id2);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to owner_id2.
  auto return_id2 = owner->SubmitTaskWithArg(owner_id3);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(owner_id1, nullptr);
  owner->rc_.RemoveLocalReference(owner_id2, nullptr);
  owner->rc_.RemoveLocalReference(owner_id3, nullptr);

  // The borrower is given a reference to the middle object.
  borrower1->ExecuteTaskWithArg(owner_id3, owner_id2, owner->address_);
  ASSERT_TRUE(borrower1->rc_.HasReference(owner_id2));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id1));

  // The borrower wraps the object ID again.
  auto borrower_id = ObjectID::FromRandom();
  borrower1->PutWrappedId(borrower_id, owner_id2);
  borrower1->rc_.RemoveLocalReference(owner_id2, nullptr);

  // Borrower 1 submits a task that depends on the wrapped object. The task
  // will be given a reference to owner_id2.
  auto return_id1 = borrower1->SubmitTaskWithArg(borrower_id);
  borrower1->rc_.RemoveLocalReference(borrower_id, nullptr);
  borrower2->ExecuteTaskWithArg(borrower_id, owner_id2, owner->address_);

  // The nested task returns while still using owner_id1.
  borrower2->GetSerializedObjectId(owner_id2, owner_id1, owner->address_);
  borrower2->rc_.RemoveLocalReference(owner_id2, nullptr);
  auto borrower_refs = borrower2->FinishExecutingTask(borrower_id, ObjectID::Nil());
  ASSERT_TRUE(borrower2->rc_.HasReference(owner_id1));
  ASSERT_FALSE(borrower2->rc_.HasReference(owner_id2));

  // Borrower 1 should now know that borrower 2 is borrowing the inner object
  // ID.
  borrower1->HandleSubmittedTaskFinished(
      return_id1, borrower_id, {}, borrower2->address_, borrower_refs);
  ASSERT_TRUE(borrower1->rc_.HasReference(owner_id1));

  // Borrower 1 finishes. It should not have any references now because all
  // state has been merged into the owner.
  borrower_refs = borrower1->FinishExecutingTask(owner_id3, ObjectID::Nil());
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id1));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id2));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id3));
  ASSERT_FALSE(borrower1->rc_.HasReference(borrower_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id2, owner_id3, {}, borrower1->address_, borrower_refs);
  // Check that owner now has borrower2 in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(owner_id1));
  ASSERT_FALSE(owner->rc_.HasReference(owner_id2));
  ASSERT_FALSE(owner->rc_.HasReference(owner_id3));

  // The borrower receives the owner's wait message.
  borrower2->FlushBorrowerCallbacks();
  ASSERT_TRUE(owner->rc_.HasReference(owner_id1));
  borrower2->rc_.RemoveLocalReference(owner_id1, nullptr);
  ASSERT_FALSE(borrower2->rc_.HasReference(owner_id1));
  ASSERT_FALSE(owner->rc_.HasReference(owner_id1));
}

// A borrower is given a reference to an object ID, whose value contains
// another object ID. The borrower passes the reference again to another
// borrower but does not wait for it to finish. The nested borrower unwraps the
// outer object and gets a reference to the innermost ID.
//
// @ray.remote
// def borrower2(owner_id2):
//     owner_id1 = ray.get(owner_id2[0])[0]
//     foo.remote(owner_id1)
//
// @ray.remote
// def borrower1(owner_id2):
//     borrower2.remote(owner_id2)
//
// owner_id1 = ray.put(1)
// owner_id2 = ray.put([owner_id1])
// owner_id3 = ray.put([owner_id2])
// res = borrower1.remote(owner_id3)
TEST(DistributedReferenceCountTest, TestNestedObjectDifferentOwners2) {
  auto borrower1 = std::make_shared<FakeWorkerClient>("1");
  auto borrower2 = std::make_shared<FakeWorkerClient>("2");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    if (addr.ip_address() == borrower1->address_.ip_address()) {
      return borrower1;
    } else {
      return borrower2;
    }
  });

  // The owner creates an inner object and wraps it.
  auto owner_id1 = ObjectID::FromRandom();
  auto owner_id2 = ObjectID::FromRandom();
  auto owner_id3 = ObjectID::FromRandom();
  owner->Put(owner_id1);
  owner->PutWrappedId(owner_id2, owner_id1);
  owner->PutWrappedId(owner_id3, owner_id2);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to owner_id2.
  auto return_id2 = owner->SubmitTaskWithArg(owner_id3);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(owner_id1, nullptr);
  owner->rc_.RemoveLocalReference(owner_id2, nullptr);
  owner->rc_.RemoveLocalReference(owner_id3, nullptr);

  // The borrower is given a reference to the middle object.
  borrower1->ExecuteTaskWithArg(owner_id3, owner_id2, owner->address_);
  ASSERT_TRUE(borrower1->rc_.HasReference(owner_id2));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id1));

  // The borrower wraps the object ID again.
  auto borrower_id = ObjectID::FromRandom();
  borrower1->PutWrappedId(borrower_id, owner_id2);
  borrower1->rc_.RemoveLocalReference(owner_id2, nullptr);

  // Borrower 1 submits a task that depends on the wrapped object. The task
  // will be given a reference to owner_id2.
  auto return_id1 = borrower1->SubmitTaskWithArg(borrower_id);
  borrower2->ExecuteTaskWithArg(borrower_id, owner_id2, owner->address_);

  // The nested task returns while still using owner_id1.
  borrower2->GetSerializedObjectId(owner_id2, owner_id1, owner->address_);
  borrower2->rc_.RemoveLocalReference(owner_id2, nullptr);
  auto borrower_refs = borrower2->FinishExecutingTask(borrower_id, ObjectID::Nil());
  ASSERT_TRUE(borrower2->rc_.HasReference(owner_id1));
  ASSERT_FALSE(borrower2->rc_.HasReference(owner_id2));

  // Borrower 1 should now know that borrower 2 is borrowing the inner object
  // ID.
  borrower1->HandleSubmittedTaskFinished(
      return_id1, borrower_id, {}, borrower2->address_, borrower_refs);
  ASSERT_TRUE(borrower1->rc_.HasReference(owner_id1));
  ASSERT_TRUE(borrower1->rc_.HasReference(owner_id2));

  // Borrower 1 finishes. It should only have its reference to owner_id2 now.
  borrower_refs = borrower1->FinishExecutingTask(owner_id3, ObjectID::Nil());
  ASSERT_TRUE(borrower1->rc_.HasReference(owner_id2));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id3));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id2, owner_id3, {}, borrower1->address_, borrower_refs);
  // Check that owner now has borrower2 in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(owner_id1));
  ASSERT_TRUE(owner->rc_.HasReference(owner_id2));
  ASSERT_FALSE(owner->rc_.HasReference(owner_id3));

  // The borrower receives the owner's wait message.
  borrower2->FlushBorrowerCallbacks();
  ASSERT_TRUE(owner->rc_.HasReference(owner_id1));
  borrower2->rc_.RemoveLocalReference(owner_id1, nullptr);
  ASSERT_FALSE(borrower2->rc_.HasReference(owner_id1));
  ASSERT_TRUE(owner->rc_.HasReference(owner_id1));

  // The borrower receives the owner's wait message.
  borrower1->FlushBorrowerCallbacks();
  ASSERT_TRUE(owner->rc_.HasReference(owner_id2));
  borrower1->rc_.RemoveLocalReference(borrower_id, nullptr);
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id2));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id1));
  ASSERT_FALSE(owner->rc_.HasReference(owner_id2));
}

// A borrower is given a reference to an object ID and passes the reference to
// another task. The nested task executes on the object's owner.
//
// @ray.remote
// def executes_on_owner(inner_ids):
//     inner_id = inner_ids[0]
//
// @ray.remote
// def borrower(inner_ids):
//     outer_id2 = ray.put(inner_ids)
//     executes_on_owner.remote(outer_id2)
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// res = borrower.remote(outer_id)
TEST(DistributedReferenceCountTest, TestBorrowerPingPong) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>("2", [&](const rpc::Address &addr) {
    RAY_CHECK(addr.ip_address() == borrower->address_.ip_address());
    return borrower;
  });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to inner_id.
  auto return_id1 = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);

  // Borrower 1 is given a reference to the inner object.
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  // The borrower submits a task that depends on the inner object.
  auto outer_id2 = ObjectID::FromRandom();
  borrower->PutWrappedId(outer_id2, inner_id);
  auto return_id2 = borrower->SubmitTaskWithArg(outer_id2);
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  borrower->rc_.RemoveLocalReference(outer_id2, nullptr);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));
  ASSERT_TRUE(borrower->rc_.HasReference(outer_id2));

  // The borrower task returns to the owner without waiting for its submitted
  // task to finish.
  auto borrower_refs = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));
  ASSERT_TRUE(borrower->rc_.HasReference(outer_id2));
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));

  // The owner receives the borrower's reply and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id1, outer_id, {}, borrower->address_, borrower_refs);
  borrower->FlushBorrowerCallbacks();
  // Check that owner now has a borrower for inner.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Check that owner's ref count for outer == 0 since the borrower task
  // returned and there were no local references to outer_id.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));

  // Owner starts executing the submitted task. It is given a second reference
  // to the inner object when it gets outer_id2 as an argument.
  owner->ExecuteTaskWithArg(outer_id2, inner_id, owner->address_);
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Owner finishes but it is still using inner_id.
  borrower_refs = owner->FinishExecutingTask(outer_id2, ObjectID::Nil());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  borrower->HandleSubmittedTaskFinished(
      return_id2, outer_id2, {}, owner->address_, borrower_refs);
  borrower->FlushBorrowerCallbacks();
  // Borrower no longer has a reference to any objects.
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id2));
  // The owner should now have borrower 2 in its count.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// A borrower is given two references to the same object ID. `task` and `Actor`
// execute on the same process.
//
// @ray.remote
// def task(inner_ids):
//     foo.remote(inner_ids[0])
//
// @ray.remote
// class Actor:
//     def __init__(self, inner_ids):
//         self.inner_id = inner_ids[0]
//
// inner_id = ray.put(1)
// outer_id = ray.put([inner_id])
// res = task.remote(outer_id)
// Actor.remote(outer_id)
TEST(DistributedReferenceCountTest, TestDuplicateBorrower) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // The owner creates an inner object and wraps it.
  auto inner_id = ObjectID::FromRandom();
  auto outer_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  owner->PutWrappedId(outer_id, inner_id);

  // The owner submits a task that depends on the outer object. The task will
  // be given a reference to inner_id.
  auto return_id1 = owner->SubmitTaskWithArg(outer_id);
  // The owner's references go out of scope.
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower is given a reference to the inner object.
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  // The borrower submits a task that depends on the inner object.
  auto return_id2 = borrower->SubmitTaskWithArg(inner_id);
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower task returns to the owner without waiting for its submitted
  // task to finish.
  auto borrower_refs1 = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());
  // Check that the borrower's ref count for inner_id > 0 because of the
  // pending task.
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // The borrower is given a 2nd reference to the inner object.
  auto return_id3 = owner->SubmitTaskWithArg(outer_id);
  owner->rc_.RemoveLocalReference(outer_id, nullptr);
  borrower->ExecuteTaskWithArg(outer_id, inner_id, owner->address_);
  auto borrower_refs2 = borrower->FinishExecutingTask(outer_id, ObjectID::Nil());

  // The owner receives the borrower's replies and merges the borrower's ref
  // count into its own.
  owner->HandleSubmittedTaskFinished(
      return_id1, outer_id, {}, borrower->address_, borrower_refs1);
  owner->HandleSubmittedTaskFinished(
      return_id3, outer_id, {}, borrower->address_, borrower_refs2);
  borrower->FlushBorrowerCallbacks();
  // Check that owner now has borrower in inner's borrowers list.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  // Check that owner's ref count for outer == 0 since the borrower task
  // returned and there were no local references to outer_id.
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));

  // The task submitted by the borrower returns and its second reference goes
  // out of scope. Everyone's ref count should go to 0.
  borrower->HandleSubmittedTaskFinished(return_id2, inner_id);
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(borrower->rc_.HasReference(outer_id));
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
}

// A borrower is given references to 2 different objects, which each contain a
// reference to an object ID. The borrower unwraps both objects and receives a
// duplicate reference to the inner ID.
TEST(DistributedReferenceCountTest, TestDuplicateNestedObject) {
  auto borrower1 = std::make_shared<FakeWorkerClient>("1");
  auto borrower2 = std::make_shared<FakeWorkerClient>("2");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    if (addr.ip_address() == borrower1->address_.ip_address()) {
      return borrower1;
    } else {
      return borrower2;
    }
  });

  // The owner creates an inner object and wraps it.
  auto owner_id1 = ObjectID::FromRandom();
  auto owner_id2 = ObjectID::FromRandom();
  auto owner_id3 = ObjectID::FromRandom();
  owner->Put(owner_id1);
  owner->PutWrappedId(owner_id2, owner_id1);
  owner->PutWrappedId(owner_id3, owner_id2);

  auto return_id1 = owner->SubmitTaskWithArg(owner_id3);
  auto return_id2 = owner->SubmitTaskWithArg(owner_id2);
  owner->rc_.RemoveLocalReference(owner_id1, nullptr);
  owner->rc_.RemoveLocalReference(owner_id2, nullptr);
  owner->rc_.RemoveLocalReference(owner_id3, nullptr);

  borrower2->ExecuteTaskWithArg(owner_id3, owner_id2, owner->address_);
  borrower2->GetSerializedObjectId(owner_id2, owner_id1, owner->address_);
  borrower2->rc_.RemoveLocalReference(owner_id2, nullptr);
  // The nested task returns while still using owner_id1.
  auto borrower_refs = borrower2->FinishExecutingTask(owner_id3, ObjectID::Nil());
  owner->HandleSubmittedTaskFinished(
      return_id1, owner_id3, {}, borrower2->address_, borrower_refs);
  ASSERT_TRUE(borrower2->FlushBorrowerCallbacks());

  // The owner submits a task that is given a reference to owner_id1.
  borrower1->ExecuteTaskWithArg(owner_id2, owner_id1, owner->address_);
  // The borrower wraps the object ID again.
  auto borrower_id = ObjectID::FromRandom();
  borrower1->PutWrappedId(borrower_id, owner_id1);
  borrower1->rc_.RemoveLocalReference(owner_id1, nullptr);
  // Borrower 1 submits a task that depends on the wrapped object. The task
  // will be given a reference to owner_id1.
  auto return_id3 = borrower1->SubmitTaskWithArg(borrower_id);
  borrower1->rc_.RemoveLocalReference(borrower_id, nullptr);
  borrower2->ExecuteTaskWithArg(borrower_id, owner_id1, owner->address_);
  // The nested task returns while still using owner_id1.
  // It should now have 2 local references to owner_id1, one from the owner and
  // one from the borrower.
  borrower_refs = borrower2->FinishExecutingTask(borrower_id, ObjectID::Nil());
  borrower1->HandleSubmittedTaskFinished(
      return_id3, borrower_id, {}, borrower2->address_, borrower_refs);

  // Borrower 1 finishes. It should not have any references now because all
  // state has been merged into the owner.
  borrower_refs = borrower1->FinishExecutingTask(owner_id2, ObjectID::Nil());
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id1));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id2));
  ASSERT_FALSE(borrower1->rc_.HasReference(owner_id3));
  ASSERT_FALSE(borrower1->rc_.HasReference(borrower_id));
  // Borrower 1 should not have merge any refs into the owner because borrower 2's ref was
  // already merged into the owner.
  owner->HandleSubmittedTaskFinished(
      return_id2, owner_id2, {}, borrower1->address_, borrower_refs);

  // The borrower receives the owner's wait message.
  borrower2->FlushBorrowerCallbacks();
  ASSERT_TRUE(owner->rc_.HasReference(owner_id1));
  borrower2->rc_.RemoveLocalReference(owner_id1, nullptr);
  ASSERT_TRUE(owner->rc_.HasReference(owner_id1));
  borrower2->rc_.RemoveLocalReference(owner_id1, nullptr);
  ASSERT_FALSE(borrower2->rc_.HasReference(owner_id1));
  ASSERT_FALSE(owner->rc_.HasReference(owner_id1));
}

// We submit a task and immediately delete the reference to the return ID. The
// submitted task returns an object ID.
//
// @ray.remote
// def returns_id():
//     inner_id = ray.put()
//     return inner_id
//
// returns_id.remote()
TEST(DistributedReferenceCountTest, TestReturnObjectIdNoBorrow) {
  auto caller = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    RAY_CHECK(addr.ip_address() == caller->address_.ip_address());
    return caller;
  });

  // Caller submits a task.
  auto return_id = caller->SubmitTaskWithArg(ObjectID::Nil());

  // Task returns inner_id as its return value.
  auto inner_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  auto refs = owner->FinishExecutingTask(
      ObjectID::Nil(), return_id, &inner_id, &caller->address_);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(refs.empty());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Caller's ref to the task's return ID goes out of scope before it hears
  // from the owner of inner_id.
  caller->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {inner_id}}});
  caller->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(caller->rc_.HasReference(return_id));
  ASSERT_FALSE(caller->rc_.HasReference(inner_id));

  // Caller should respond to the owner's message immediately.
  ASSERT_TRUE(caller->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// We submit a task and keep the reference to the return ID. The submitted task
// returns an object ID.
//
// @ray.remote
// def returns_id():
//     inner_id = ray.put()
//     return inner_id
//
// return_id = returns_id.remote()
TEST(DistributedReferenceCountTest, TestReturnObjectIdBorrow) {
  auto caller = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    RAY_CHECK(addr.ip_address() == caller->address_.ip_address());
    return caller;
  });

  // Caller submits a task.
  auto return_id = caller->SubmitTaskWithArg(ObjectID::Nil());

  // Task returns inner_id as its return value.
  auto inner_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  auto refs = owner->FinishExecutingTask(
      ObjectID::Nil(), return_id, &inner_id, &caller->address_);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(refs.empty());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Caller receives the owner's message, but inner_id is still in scope
  // because caller has a reference to return_id.
  caller->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {inner_id}}});
  ASSERT_TRUE(caller->FlushBorrowerCallbacks());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Caller's reference to return_id goes out of scope. The caller should
  // respond to the owner of inner_id so that inner_id can be deleted.
  caller->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(caller->rc_.HasReference(return_id));
  ASSERT_FALSE(caller->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// We submit a task and submit another task that depends on the return ID. The
// submitted task returns an object ID, which will get borrowed by the second
// task.
//
// @ray.remote
// def returns_id():
//     inner_id = ray.put()
//     return inner_id
//
// return_id = returns_id.remote()
// borrow.remote(return_id)
TEST(DistributedReferenceCountTest, TestReturnObjectIdBorrowChain) {
  auto caller = std::make_shared<FakeWorkerClient>("1");
  auto borrower = std::make_shared<FakeWorkerClient>("2");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    if (addr.ip_address() == caller->address_.ip_address()) {
      return caller;
    } else {
      return borrower;
    }
  });

  // Caller submits a task.
  auto return_id = caller->SubmitTaskWithArg(ObjectID::Nil());

  // Task returns inner_id as its return value.
  auto inner_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  auto refs = owner->FinishExecutingTask(
      ObjectID::Nil(), return_id, &inner_id, &caller->address_);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(refs.empty());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Caller receives the owner's message, but inner_id is still in scope
  // because caller has a reference to return_id.
  caller->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {inner_id}}});
  auto return_id2 = caller->SubmitTaskWithArg(return_id);
  caller->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_TRUE(caller->FlushBorrowerCallbacks());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Borrower receives a reference to inner_id. It still has a reference when
  // the task returns.
  borrower->ExecuteTaskWithArg(return_id, inner_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));
  auto borrower_refs = borrower->FinishExecutingTask(return_id, return_id);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // Borrower merges ref count into the caller.
  caller->HandleSubmittedTaskFinished(
      return_id2, return_id, {}, borrower->address_, borrower_refs);
  // The caller should not have a ref count anymore because it was merged into
  // the owner.
  ASSERT_FALSE(caller->rc_.HasReference(return_id));
  ASSERT_FALSE(caller->rc_.HasReference(inner_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower's receives the owner's message and its reference goes out of
  // scope.
  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(borrower->rc_.HasReference(return_id));
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// We submit a task and submit another task that depends on the return ID. The
// first submitted task returns an object ID, which will get borrowed by the second
// task. The second task returns the borrowed ID.
//
// @ray.remote
// def returns_id():
//     inner_id = ray.put()
//     return inner_id
//
// @ray.remote
// def returns_borrowed_id(inner_ids):
//     return inner_ids
//
// return_id = returns_id.remote()
// returns_borrowed_id.remote(return_id)
TEST(DistributedReferenceCountTest, TestReturnBorrowedId) {
  auto caller = std::make_shared<FakeWorkerClient>("1");
  auto borrower = std::make_shared<FakeWorkerClient>("2");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    if (addr.ip_address() == caller->address_.ip_address()) {
      return caller;
    } else {
      return borrower;
    }
  });

  // Caller submits a task.
  auto return_id = caller->SubmitTaskWithArg(ObjectID::Nil());

  // Task returns inner_id as its return value.
  auto inner_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  auto refs = owner->FinishExecutingTask(
      ObjectID::Nil(), return_id, &inner_id, &caller->address_);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(refs.empty());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Caller receives the owner's message, but inner_id is still in scope
  // because caller has a reference to return_id.
  caller->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {inner_id}}});
  auto borrower_return_id = caller->SubmitTaskWithArg(return_id);
  caller->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_TRUE(caller->FlushBorrowerCallbacks());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Borrower receives a reference to inner_id. It returns the inner_id as its
  // return value.
  borrower->ExecuteTaskWithArg(return_id, inner_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));
  auto borrower_refs = borrower->FinishExecutingTask(
      return_id, borrower_return_id, &inner_id, &caller->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // Borrower merges ref count into the caller.
  caller->HandleSubmittedTaskFinished(borrower_return_id,
                                      return_id,
                                      {{borrower_return_id, {inner_id}}},
                                      borrower->address_,
                                      borrower_refs);
  // The caller should still have a ref count because it has a reference to
  // borrower_return_id.
  ASSERT_FALSE(caller->rc_.HasReference(return_id));
  ASSERT_TRUE(caller->rc_.HasReference(borrower_return_id));
  ASSERT_TRUE(caller->rc_.HasReference(inner_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower's receives the owner's message and its reference goes out of
  // scope.
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(borrower->rc_.HasReference(borrower_return_id));
  ASSERT_FALSE(borrower->rc_.HasReference(return_id));
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));

  // The caller's reference to the borrower's return value goes out of scope.
  caller->rc_.RemoveLocalReference(borrower_return_id, nullptr);
  ASSERT_FALSE(caller->rc_.HasReference(borrower_return_id));
  ASSERT_FALSE(caller->rc_.HasReference(inner_id));
  // The owner should still have the object ID in scope because it hasn't heard
  // from borrower yet.
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// We submit a task and submit another task that depends on the return ID. The
// first submitted task returns an object ID, which will get borrowed by the second
// task. The second task returns the borrowed ID. The driver gets the value of
// the second task and now has a reference to the inner object ID.
//
// @ray.remote
// def returns_id():
//     inner_id = ray.put()
//     return inner_id
//
// @ray.remote
// def returns_borrowed_id(inner_ids):
//     return inner_ids
//
// return_id = returns_id.remote()
// inner_id = ray.get(returns_borrowed_id.remote(return_id))[0]
TEST(DistributedReferenceCountTest, TestReturnBorrowedIdDeserialize) {
  auto caller = std::make_shared<FakeWorkerClient>("1");
  auto borrower = std::make_shared<FakeWorkerClient>("2");
  auto owner = std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
    if (addr.ip_address() == caller->address_.ip_address()) {
      return caller;
    } else {
      return borrower;
    }
  });

  // Caller submits a task.
  auto return_id = caller->SubmitTaskWithArg(ObjectID::Nil());

  // Task returns inner_id as its return value.
  auto inner_id = ObjectID::FromRandom();
  owner->Put(inner_id);
  auto refs = owner->FinishExecutingTask(
      ObjectID::Nil(), return_id, &inner_id, &caller->address_);
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(refs.empty());
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Caller receives the owner's message, but inner_id is still in scope
  // because caller has a reference to return_id.
  caller->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {inner_id}}});
  auto borrower_return_id = caller->SubmitTaskWithArg(return_id);
  caller->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Borrower receives a reference to inner_id. It returns the inner_id as its
  // return value.
  borrower->ExecuteTaskWithArg(return_id, inner_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));
  auto borrower_refs = borrower->FinishExecutingTask(
      return_id, borrower_return_id, &inner_id, &caller->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // Borrower merges ref count into the caller.
  caller->HandleSubmittedTaskFinished(borrower_return_id,
                                      return_id,
                                      {{borrower_return_id, {inner_id}}},
                                      borrower->address_,
                                      borrower_refs);
  // The caller should still have a ref count because it has a reference to
  // borrower_return_id.
  ASSERT_FALSE(caller->rc_.HasReference(return_id));
  ASSERT_TRUE(caller->rc_.HasReference(borrower_return_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  caller->GetSerializedObjectId(borrower_return_id, inner_id, owner->address_);
  caller->rc_.RemoveLocalReference(borrower_return_id, nullptr);
  ASSERT_TRUE(caller->FlushBorrowerCallbacks());
  caller->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(caller->rc_.HasReference(return_id));
  ASSERT_FALSE(caller->rc_.HasReference(borrower_return_id));
  ASSERT_FALSE(caller->rc_.HasReference(inner_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // The borrower's receives the owner's message and its reference goes out of
  // scope.
  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_FALSE(borrower->rc_.HasReference(borrower_return_id));
  ASSERT_FALSE(borrower->rc_.HasReference(return_id));
  ASSERT_FALSE(borrower->rc_.HasReference(inner_id));
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// Recursively returning IDs. We submit a task, which submits another task and
// returns the submitted task's return ID. The nested task creates an object
// and returns that ID.
//
// @ray.remote
// def nested_worker():
//     inner_id = ray.put()
//     return inner_id
//
// @ray.remote
// def worker():
//     return nested_worker.remote()
//
// return_id = worker.remote()
// nested_return_id = ray.get(return_id)
// inner_id = ray.get(nested_return_id)
TEST(DistributedReferenceCountTest, TestReturnIdChain) {
  auto root = std::make_shared<FakeWorkerClient>("1");
  auto worker = std::make_shared<FakeWorkerClient>("2", [&](const rpc::Address &addr) {
    RAY_CHECK(addr.ip_address() == root->address_.ip_address());
    return root;
  });
  auto nested_worker =
      std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
        RAY_CHECK(addr.ip_address() == worker->address_.ip_address());
        return worker;
      });

  // Root submits a task.
  auto return_id = root->SubmitTaskWithArg(ObjectID::Nil());

  // Task submits a nested task and returns the return ID.
  auto nested_return_id = worker->SubmitTaskWithArg(ObjectID::Nil());
  auto refs = worker->FinishExecutingTask(
      ObjectID::Nil(), return_id, &nested_return_id, &root->address_);

  // The nested task returns an ObjectID that it owns.
  auto inner_id = ObjectID::FromRandom();
  nested_worker->Put(inner_id);
  auto nested_refs = nested_worker->FinishExecutingTask(
      ObjectID::Nil(), nested_return_id, &inner_id, &worker->address_);
  nested_worker->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));

  // All task execution replies are received.
  root->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {nested_return_id}}});
  worker->HandleSubmittedTaskFinished(
      nested_return_id, ObjectID::Nil(), {{nested_return_id, {inner_id}}});
  root->FlushBorrowerCallbacks();
  worker->FlushBorrowerCallbacks();

  // The reference only goes out of scope once the other workers' references to
  // their submitted tasks' return ID go out of scope.
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));
  worker->rc_.RemoveLocalReference(nested_return_id, nullptr);
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));
  root->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(nested_worker->rc_.HasReference(inner_id));
}

// Recursively returning a borrowed object ID. We submit a task, which submits
// another task, calls ray.get() on the return ID and returns the value.  The
// nested task creates an object and returns that ID.
//
// @ray.remote
// def nested_worker():
//     inner_id = ray.put()
//     return inner_id
//
// @ray.remote
// def worker():
//     return ray.get(nested_worker.remote())
//
// return_id = worker.remote()
// inner_id = ray.get(return_id)
TEST(DistributedReferenceCountTest, TestReturnBorrowedIdChain) {
  auto root = std::make_shared<FakeWorkerClient>("1");
  auto worker = std::make_shared<FakeWorkerClient>("2", [&](const rpc::Address &addr) {
    RAY_CHECK(addr.ip_address() == root->address_.ip_address());
    return root;
  });
  auto nested_worker =
      std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
        if (addr.ip_address() == root->address_.ip_address()) {
          return root;
        } else {
          return worker;
        }
      });

  // Root submits a task.
  auto return_id = root->SubmitTaskWithArg(ObjectID::Nil());

  // Task submits a nested task.
  auto nested_return_id = worker->SubmitTaskWithArg(ObjectID::Nil());

  // The nested task returns an ObjectID that it owns.
  auto inner_id = ObjectID::FromRandom();
  nested_worker->Put(inner_id);
  auto nested_refs = nested_worker->FinishExecutingTask(
      ObjectID::Nil(), nested_return_id, &inner_id, &worker->address_);
  nested_worker->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));

  // Worker receives the reply from the nested task.
  worker->HandleSubmittedTaskFinished(
      nested_return_id, ObjectID::Nil(), {{nested_return_id, {inner_id}}});
  worker->FlushBorrowerCallbacks();
  // Worker deserializes the inner_id and returns it.
  worker->GetSerializedObjectId(nested_return_id, inner_id, nested_worker->address_);
  auto refs =
      worker->FinishExecutingTask(ObjectID::Nil(), return_id, &inner_id, &root->address_);

  // Worker no longer borrowers the inner ID.
  worker->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(worker->rc_.HasReference(inner_id));
  worker->rc_.RemoveLocalReference(nested_return_id, nullptr);
  ASSERT_FALSE(worker->rc_.HasReference(inner_id));
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));

  // Root receives worker's reply, then the WaitForRefRemovedRequest from
  // nested_worker.
  root->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {inner_id}}});
  root->FlushBorrowerCallbacks();
  // Object is still in scope because root now knows that return_id contains
  // inner_id.
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));

  root->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(root->rc_.HasReference(return_id));
  ASSERT_FALSE(root->rc_.HasReference(inner_id));
  ASSERT_FALSE(nested_worker->rc_.HasReference(inner_id));
}

// Recursively returning a borrowed object ID. We submit a task, which submits
// another task, calls ray.get() on the return ID and returns the value.  The
// nested task creates an object and returns that ID.
//
// This test is the same as above, except that it reorders messages so that the
// driver receives the WaitForRefRemovedRequest from nested_worker BEFORE it
// receives the reply from worker indicating that return_id contains inner_id.
//
// @ray.remote
// def nested_worker():
//     inner_id = ray.put()
//     return inner_id
//
// @ray.remote
// def worker():
//     return ray.get(nested_worker.remote())
//
// return_id = worker.remote()
// inner_id = ray.get(return_id)
TEST(DistributedReferenceCountTest, TestReturnBorrowedIdChainOutOfOrder) {
  auto root = std::make_shared<FakeWorkerClient>("1");
  auto worker = std::make_shared<FakeWorkerClient>("2", [&](const rpc::Address &addr) {
    RAY_CHECK(addr.ip_address() == root->address_.ip_address());
    return root;
  });
  auto nested_worker =
      std::make_shared<FakeWorkerClient>("3", [&](const rpc::Address &addr) {
        if (addr.ip_address() == root->address_.ip_address()) {
          return root;
        } else {
          return worker;
        }
      });

  // Root submits a task.
  auto return_id = root->SubmitTaskWithArg(ObjectID::Nil());

  // Task submits a nested task.
  auto nested_return_id = worker->SubmitTaskWithArg(ObjectID::Nil());

  // The nested task returns an ObjectID that it owns.
  auto inner_id = ObjectID::FromRandom();
  nested_worker->Put(inner_id);
  auto nested_refs = nested_worker->FinishExecutingTask(
      ObjectID::Nil(), nested_return_id, &inner_id, &worker->address_);
  nested_worker->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));

  // Worker receives the reply from the nested task.
  worker->HandleSubmittedTaskFinished(
      nested_return_id, ObjectID::Nil(), {{nested_return_id, {inner_id}}});
  worker->FlushBorrowerCallbacks();
  // Worker deserializes the inner_id and returns it.
  worker->GetSerializedObjectId(nested_return_id, inner_id, nested_worker->address_);
  auto refs =
      worker->FinishExecutingTask(ObjectID::Nil(), return_id, &inner_id, &root->address_);

  // Worker no longer borrowers the inner ID.
  worker->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(worker->rc_.HasReference(inner_id));
  worker->rc_.RemoveLocalReference(nested_return_id, nullptr);
  ASSERT_FALSE(worker->rc_.HasReference(inner_id));
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));

  // Root receives the WaitForRefRemovedRequest from nested_worker BEFORE the
  // reply from worker.
  root->FlushBorrowerCallbacks();
  ASSERT_TRUE(nested_worker->rc_.HasReference(inner_id));

  root->HandleSubmittedTaskFinished(
      return_id, ObjectID::Nil(), {{return_id, {inner_id}}});
  root->rc_.RemoveLocalReference(return_id, nullptr);
  ASSERT_FALSE(root->rc_.HasReference(return_id));
  ASSERT_FALSE(root->rc_.HasReference(inner_id));
  ASSERT_FALSE(nested_worker->rc_.HasReference(inner_id));
}

// TODO(swang): Test Pop and Merge individually.

TEST_F(ReferenceCountLineageEnabledTest, TestUnreconstructableObjectOutOfScope) {
  ObjectID id = ObjectID::FromRandom();
  ObjectID return_id = ObjectID::FromRandom();
  rpc::Address address;
  address.set_ip_address("1234");

  auto out_of_scope = std::make_shared<bool>(false);
  auto callback = [&](const ObjectID &object_id) { *out_of_scope = true; };

  // The object goes out of scope once it has no more refs.
  std::vector<ObjectID> out;
  ASSERT_FALSE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->AddOwnedObject(id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  ASSERT_FALSE(*out_of_scope);
  ASSERT_FALSE(*out_of_scope);
  rc->RemoveLocalReference(id, &out);
  ASSERT_TRUE(*out_of_scope);

  rc->AddLocalReference(return_id, "");

  // Unreconstructable objects stay in scope if they have a nonzero lineage ref
  // count.
  *out_of_scope = false;
  ASSERT_FALSE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->AddOwnedObject(id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/false);
  ASSERT_TRUE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->UpdateSubmittedTaskReferences({return_id}, {id});
  ASSERT_TRUE(rc->IsObjectPendingCreation(return_id));
  ASSERT_FALSE(*out_of_scope);
  rc->UpdateFinishedTaskReferences(
      {return_id}, {id}, false, empty_borrower, empty_refs, &out);
  ASSERT_FALSE(rc->IsObjectPendingCreation(return_id));
  ASSERT_FALSE(*out_of_scope);

  // Unreconstructable objects go out of scope once their lineage ref count
  // reaches 0.
  rc->UpdateResubmittedTaskReferences({id});
  rc->UpdateObjectPendingCreation(return_id, true);
  ASSERT_TRUE(rc->IsObjectPendingCreation(return_id));
  rc->UpdateFinishedTaskReferences(
      {return_id}, {id}, true, empty_borrower, empty_refs, &out);
  ASSERT_FALSE(rc->IsObjectPendingCreation(return_id));
  ASSERT_TRUE(*out_of_scope);
}

// Test to make sure that we call the lineage released callback correctly.
TEST_F(ReferenceCountLineageEnabledTest, TestBasicLineage) {
  std::vector<ObjectID> out;
  std::vector<ObjectID> lineage_deleted;

  ObjectID id = ObjectID::FromRandom();

  rc->SetReleaseLineageCallback(
      [&](const ObjectID &object_id, std::vector<ObjectID> *ids_to_release) {
        lineage_deleted.push_back(object_id);
        return 0;
      });

  // We should not keep lineage for borrowed objects.
  rc->AddLocalReference(id, "");
  ASSERT_TRUE(rc->HasReference(id));
  rc->RemoveLocalReference(id, nullptr);
  ASSERT_TRUE(lineage_deleted.empty());

  // We should keep lineage for owned objects.
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->HasReference(id));
  rc->RemoveLocalReference(id, nullptr);
  ASSERT_EQ(lineage_deleted.size(), 1);
}

// Test for pinning the lineage of an object, where the lineage is a chain of
// tasks that each depend on the previous. The previous objects should already
// have gone out of scope, but their Reference entry is pinned until the final
// object goes out of scope.
TEST_F(ReferenceCountLineageEnabledTest, TestPinLineageRecursive) {
  std::vector<ObjectID> out;
  std::vector<ObjectID> lineage_deleted;

  std::vector<ObjectID> ids;
  for (int i = 0; i < 3; i++) {
    ObjectID id = ObjectID::FromRandom();
    ids.push_back(id);
    rc->AddOwnedObject(id,
                       {},
                       rpc::Address(),
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/false);
  }

  rc->SetReleaseLineageCallback(
      [&](const ObjectID &object_id, std::vector<ObjectID> *ids_to_release) {
        lineage_deleted.push_back(object_id);
        // Simulate releasing objects in downstream_id's lineage.
        size_t i = 0;
        for (; i < ids.size(); i++) {
          if (ids[i] == object_id) {
            break;
          }
        }
        RAY_CHECK(i < ids.size());
        if (i > 0) {
          ids_to_release->push_back(ids[i - 1]);
        }
        return 0;
      });

  for (size_t i = 0; i < ids.size() - 1; i++) {
    auto id = ids[i];
    // Submit a dependent task on id.
    ASSERT_TRUE(rc->HasReference(id));
    rc->UpdateSubmittedTaskReferences({}, {id});
    rc->RemoveLocalReference(id, nullptr);

    // The task finishes but is retryable.
    rc->UpdateFinishedTaskReferences({}, {id}, false, empty_borrower, empty_refs, &out);
    // We should fail to set the deletion callback because the object has
    // already gone out of scope.
    ASSERT_FALSE(rc->AddObjectOutOfScopeOrFreedCallback(
        id, [&](const ObjectID &object_id) { ASSERT_FALSE(true); }));

    ASSERT_EQ(out.size(), 1);
    out.clear();
    ASSERT_TRUE(lineage_deleted.empty());
    ASSERT_TRUE(rc->HasReference(id));
  }

  // The task return ID goes out of scope.
  rc->AddLocalReference(ids.back(), "");
  rc->RemoveLocalReference(ids.back(), nullptr);
  // The removal of the last return ID should recursively delete all
  // references.
  ASSERT_EQ(lineage_deleted.size(), ids.size());
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
}

TEST_F(ReferenceCountLineageEnabledTest, TestEvictLineage) {
  std::vector<ObjectID> ids;
  for (int i = 0; i < 3; i++) {
    ObjectID id = ObjectID::FromRandom();
    ids.push_back(id);
    rc->AddOwnedObject(id,
                       {},
                       rpc::Address(),
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true);
  }
  std::vector<ObjectID> lineage_deleted;
  rc->SetReleaseLineageCallback(
      [&](const ObjectID &object_id, std::vector<ObjectID> *ids_to_release) {
        lineage_deleted.push_back(object_id);
        if (object_id == ids[1]) {
          // ID1 depends on ID0.
          ids_to_release->push_back(ids[0]);
        }

        return 10;
      });

  // ID1 depends on ID0.
  rc->UpdateSubmittedTaskReferences({ids[1]}, {ids[0]});
  rc->RemoveLocalReference(ids[0], nullptr);
  rc->UpdateFinishedTaskReferences(
      {ids[1]}, {ids[0]}, /*release_lineage=*/false, empty_borrower, empty_refs, nullptr);

  LineageReconstructionEligibility eligibility;
  for (const auto &id : ids) {
    eligibility = rc->GetLineageReconstructionEligibility(id);
    ASSERT_EQ(eligibility, LineageReconstructionEligibility::ELIGIBLE);
  }

  // IDs 0 and 1 should be evicted because they were created before ID2, and
  // ID1 depends on ID0.
  auto bytes_evicted = rc->EvictLineage(10);
  ASSERT_EQ(bytes_evicted, 20);
  ASSERT_EQ(lineage_deleted.size(), 2);
  ASSERT_FALSE(rc->HasReference(ids[0]));
  ASSERT_TRUE(rc->HasReference(ids[1]));
  ASSERT_TRUE(rc->HasReference(ids[2]));
  // ID1 is no longer reconstructable due to lineage eviction.
  eligibility = rc->GetLineageReconstructionEligibility(ids[1]);
  ASSERT_EQ(eligibility, LineageReconstructionEligibility::INELIGIBLE_LINEAGE_EVICTED);
  eligibility = rc->GetLineageReconstructionEligibility(ids[2]);
  ASSERT_EQ(eligibility, LineageReconstructionEligibility::ELIGIBLE);
}

TEST_F(ReferenceCountLineageEnabledTest, TestResubmittedTask) {
  std::vector<ObjectID> out;
  std::vector<ObjectID> lineage_deleted;

  ObjectID id = ObjectID::FromRandom();
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true);

  rc->SetReleaseLineageCallback(
      [&](const ObjectID &object_id, std::vector<ObjectID> *ids_to_release) {
        lineage_deleted.push_back(object_id);
        return 0;
      });

  // Local references.
  ASSERT_TRUE(rc->HasReference(id));

  // Submit 2 dependent tasks.
  rc->UpdateSubmittedTaskReferences({}, {id});
  rc->UpdateSubmittedTaskReferences({}, {id});
  rc->RemoveLocalReference(id, nullptr);
  ASSERT_TRUE(rc->HasReference(id));

  // Both tasks finish, 1 is retryable.
  rc->UpdateFinishedTaskReferences({}, {id}, true, empty_borrower, empty_refs, &out);
  rc->UpdateFinishedTaskReferences({}, {id}, false, empty_borrower, empty_refs, &out);
  // The dependency is no longer in scope, but we still keep a reference to it
  // because it is in the lineage of the retryable task.
  ASSERT_EQ(out.size(), 1);
  ASSERT_TRUE(rc->HasReference(id));

  // Simulate retrying the task.
  rc->UpdateResubmittedTaskReferences({id});
  rc->UpdateFinishedTaskReferences({}, {id}, true, empty_borrower, empty_refs, &out);
  ASSERT_FALSE(rc->HasReference(id));
  ASSERT_EQ(lineage_deleted.size(), 1);
}

TEST_F(ReferenceCountLineageEnabledTest, TestPlasmaLocation) {
  auto deleted = std::make_shared<std::unordered_set<ObjectID>>();
  auto callback = [&](const ObjectID &object_id) { deleted->insert(object_id); };

  ObjectID borrowed_id = ObjectID::FromRandom();
  rc->AddLocalReference(borrowed_id, "");
  bool owned_by_us = false;
  NodeID pinned_at;
  bool spilled = false;
  ASSERT_TRUE(
      rc->IsPlasmaObjectPinnedOrSpilled(borrowed_id, &owned_by_us, &pinned_at, &spilled));
  ASSERT_FALSE(owned_by_us);

  ObjectID id = ObjectID::FromRandom();
  NodeID node_id = NodeID::FromRandom();
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  ASSERT_TRUE(rc->IsPlasmaObjectPinnedOrSpilled(id, &owned_by_us, &pinned_at, &spilled));
  ASSERT_TRUE(owned_by_us);
  ASSERT_TRUE(pinned_at.IsNil());
  rc->UpdateObjectPinnedAtRaylet(id, node_id);
  ASSERT_TRUE(rc->IsPlasmaObjectPinnedOrSpilled(id, &owned_by_us, &pinned_at, &spilled));
  ASSERT_TRUE(owned_by_us);
  ASSERT_FALSE(pinned_at.IsNil());
  ASSERT_TRUE(rc->GetObjectLocations(id)->empty());

  rc->RemoveLocalReference(id, nullptr);
  ASSERT_FALSE(rc->IsPlasmaObjectPinnedOrSpilled(id, &owned_by_us, &pinned_at, &spilled));
  ASSERT_GT(deleted->count(id), 0);
  deleted->clear();

  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->UpdateObjectPinnedAtRaylet(id, node_id);
  rc->ResetObjectsOnRemovedNode(node_id);
  auto objects = rc->FlushObjectsToRecover();
  ASSERT_EQ(objects.size(), 1);
  ASSERT_EQ(objects[0], id);
  ASSERT_TRUE(rc->IsPlasmaObjectPinnedOrSpilled(id, &owned_by_us, &pinned_at, &spilled));
  ASSERT_TRUE(owned_by_us);
  ASSERT_TRUE(pinned_at.IsNil());
  ASSERT_TRUE(deleted->empty());
  deleted->clear();
}

TEST_F(ReferenceCountTest, TestFree) {
  auto deleted = std::make_shared<std::unordered_set<ObjectID>>();
  auto callback = [&](const ObjectID &object_id) { deleted->insert(object_id); };

  ObjectID id = ObjectID::FromRandom();
  NodeID node_id = NodeID::FromRandom();

  // Test free before receiving information about where the object is pinned.
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true);
  ASSERT_FALSE(rc->IsPlasmaObjectFreed(id));
  rc->FreePlasmaObjects({id});
  ASSERT_TRUE(rc->IsPlasmaObjectFreed(id));
  ASSERT_FALSE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  ASSERT_EQ(deleted->count(id), 0);
  rc->UpdateObjectPinnedAtRaylet(id, node_id);
  bool owned_by_us;
  NodeID pinned_at;
  bool spilled;
  ASSERT_TRUE(rc->IsPlasmaObjectPinnedOrSpilled(id, &owned_by_us, &pinned_at, &spilled));
  ASSERT_TRUE(owned_by_us);
  ASSERT_TRUE(pinned_at.IsNil());
  ASSERT_TRUE(rc->IsPlasmaObjectFreed(id));
  rc->RemoveLocalReference(id, nullptr);
  ASSERT_FALSE(rc->IsPlasmaObjectFreed(id));

  // Test free after receiving information about where the object is pinned.
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->AddObjectOutOfScopeOrFreedCallback(id, callback));
  rc->UpdateObjectPinnedAtRaylet(id, node_id);
  ASSERT_FALSE(rc->IsPlasmaObjectFreed(id));
  rc->FreePlasmaObjects({id});
  ASSERT_TRUE(rc->IsPlasmaObjectFreed(id));
  ASSERT_GT(deleted->count(id), 0);
  ASSERT_TRUE(rc->IsPlasmaObjectPinnedOrSpilled(id, &owned_by_us, &pinned_at, &spilled));
  ASSERT_TRUE(owned_by_us);
  ASSERT_TRUE(pinned_at.IsNil());
  rc->RemoveLocalReference(id, nullptr);
  ASSERT_FALSE(rc->IsPlasmaObjectFreed(id));
}

namespace {

NodeID PinnedAt(ReferenceCounterInterface &rc, const ObjectID &object_id) {
  bool owned_by_us = false;
  NodeID pinned_at;
  bool spilled = false;
  RAY_CHECK(
      rc.IsPlasmaObjectPinnedOrSpilled(object_id, &owned_by_us, &pinned_at, &spilled));
  return pinned_at;
}

}  // namespace

/// A move picks the previous primary's copy to free once, and recovery skips
/// that copy until its node reports it removed.
TEST_F(ReferenceCountTest, TestUpdateObjectPrimaryMoved) {
  const ObjectID id = ObjectID::FromRandom();
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true,
                     std::optional<NodeID>(producer));
  rc->AddObjectLocation(id, producer);
  rc->AddObjectLocation(id, consumer);

  EXPECT_EQ(rc->UpdateObjectPrimaryMoved(id, consumer), producer);
  EXPECT_EQ(PinnedAt(*rc, id), consumer);
  EXPECT_EQ(*rc->GetObjectLocations(id),
            (absl::flat_hash_set<NodeID>{producer, consumer}));
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(id),
            absl::flat_hash_set<NodeID>{consumer});

  // The same move reported again frees nothing: the previous primary is now
  // the consumer's node.
  EXPECT_EQ(rc->UpdateObjectPrimaryMoved(id, consumer), std::nullopt);
  EXPECT_EQ(PinnedAt(*rc, id), consumer);

  // Once the producer's node reports the copy removed, a later copy there is
  // a location recovery may use again.
  rc->RemoveObjectLocation(id, producer);
  rc->AddObjectLocation(id, producer);
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(id),
            (absl::flat_hash_set<NodeID>{producer, consumer}));
  rc->RemoveLocalReference(id, nullptr);
}

/// A node that becomes the primary again by a pin is no longer being freed. A move to
/// a node whose copy is being freed is refused, since the free would delete that copy.
TEST_F(ReferenceCountTest, TestPrimaryIsNotBeingFreed) {
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  auto add_moved_object = [&]() {
    const ObjectID id = ObjectID::FromRandom();
    rc->AddOwnedObject(id,
                       {},
                       rpc::Address(),
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true,
                       std::optional<NodeID>(producer));
    rc->AddObjectLocation(id, producer);
    rc->AddObjectLocation(id, consumer);
    EXPECT_EQ(rc->UpdateObjectPrimaryMoved(id, consumer), producer);
    return id;
  };

  const ObjectID moved_back = add_moved_object();
  EXPECT_EQ(rc->UpdateObjectPrimaryMoved(moved_back, producer), std::nullopt);
  EXPECT_EQ(PinnedAt(*rc, moved_back), consumer);
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(moved_back),
            absl::flat_hash_set<NodeID>{consumer});

  const ObjectID pinned_back = add_moved_object();
  rc->UpdateObjectPinnedAtRaylet(pinned_back, producer);
  EXPECT_EQ(PinnedAt(*rc, pinned_back), producer);
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(pinned_back),
            (absl::flat_hash_set<NodeID>{producer, consumer}));

  rc->RemoveLocalReference(moved_back, nullptr);
  rc->RemoveLocalReference(pinned_back, nullptr);
}

/// When the producer's node dies before the move is reported, there is no
/// primary and recovery has started, so the move frees nothing.
TEST_F(ReferenceCountTest, TestUpdateObjectPrimaryMovedAfterProducerNodeDeath) {
  const ObjectID id = ObjectID::FromRandom();
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true,
                     std::optional<NodeID>(producer));
  rc->AddObjectLocation(id, producer);
  rc->ResetObjectsOnRemovedNode(producer);
  EXPECT_EQ(rc->FlushObjectsToRecover(), std::vector<ObjectID>{id});

  EXPECT_EQ(rc->UpdateObjectPrimaryMoved(id, consumer), std::nullopt);
  EXPECT_EQ(PinnedAt(*rc, id), consumer);
  rc->RemoveLocalReference(id, nullptr);
}

/// When the consumer's node is already dead, nothing changes: the producer's
/// copy was never freed and stays the primary, spilled or not.
TEST_F(ReferenceCountTest, TestUpdateObjectPrimaryMovedToDeadNode) {
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  auto publisher = std::make_shared<pubsub::FakePublisher>();
  auto subscriber = std::make_shared<pubsub::FakeSubscriber>();
  ray::observability::FakeGauge owned_object_count_metric;
  ray::observability::FakeGauge owned_object_size_metric;
  ReferenceCounter dead_consumer_rc(
      rpc::Address(),
      publisher.get(),
      subscriber.get(),
      /*is_node_dead=*/[&](const NodeID &node_id) { return node_id == consumer; },
      /*free_object_on_nodes_async=*/
      [](const ObjectID &, const absl::flat_hash_set<NodeID> &) {},
      owned_object_count_metric,
      owned_object_size_metric);
  const ObjectID id = ObjectID::FromRandom();
  dead_consumer_rc.AddOwnedObject(id,
                                  {},
                                  rpc::Address(),
                                  "",
                                  0,
                                  LineageReconstructionEligibility::ELIGIBLE,
                                  /*add_local_ref=*/true,
                                  std::optional<NodeID>(producer));
  dead_consumer_rc.AddObjectLocation(id, producer);
  dead_consumer_rc.HandleObjectSpilled(id, "file://spill", producer, producer);

  EXPECT_EQ(dead_consumer_rc.UpdateObjectPrimaryMoved(id, consumer), std::nullopt);
  EXPECT_EQ(PinnedAt(dead_consumer_rc, id), producer);
  EXPECT_TRUE(dead_consumer_rc.FlushObjectsToRecover().empty());
  rpc::WorkerObjectLocationsPubMessage object_info;
  dead_consumer_rc.FillObjectInformation(id, &object_info);
  EXPECT_EQ(object_info.spilled_url(), "file://spill");
  EXPECT_EQ(*dead_consumer_rc.GetObjectLocationsForRecovery(id),
            absl::flat_hash_set<NodeID>{producer});
  dead_consumer_rc.RemoveLocalReference(id, nullptr);
}

/// A retry of a streaming generator reports a moved object again from the
/// producer's node. That copy is extra while the primary is on another node.
TEST_F(ReferenceCountTest, TestMarkExtraCopyOfMovedObject) {
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  auto add_object = [&](MoveState move_state) {
    const ObjectID id = ObjectID::FromRandom();
    rc->AddOwnedObject(id,
                       {},
                       rpc::Address(),
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true,
                       std::optional<NodeID>(producer),
                       /*tensor_transport=*/std::nullopt,
                       move_state);
    rc->AddObjectLocation(id, producer);
    return id;
  };
  auto add_moved_object = [&]() {
    const ObjectID id = add_object(MoveState::MOVABLE);
    EXPECT_TRUE(rc->TryCommitMoves({id}).ok());
    rc->AddObjectLocation(id, consumer);
    EXPECT_EQ(rc->UpdateObjectPrimaryMoved(id, consumer), producer);
    // The producer's node deletes the moved copy.
    rc->RemoveObjectLocation(id, producer);
    return id;
  };

  // The retry's copy on the producer's node is extra, and recovery skips it.
  const ObjectID moved = add_moved_object();
  rc->AddObjectLocation(moved, producer);
  EXPECT_TRUE(rc->MarkExtraCopyOfMovedObject(moved, producer));
  EXPECT_EQ(PinnedAt(*rc, moved), consumer);
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(moved),
            absl::flat_hash_set<NodeID>{consumer});

  // A copy on the primary's own node is the primary.
  EXPECT_FALSE(rc->MarkExtraCopyOfMovedObject(moved, consumer));
  EXPECT_EQ(PinnedAt(*rc, moved), consumer);

  // A retry on the consumer's node reports the copy before the move does. That copy is
  // freed, so the move is refused and the producer's copy stays the primary.
  const ObjectID retried_on_consumer = add_object(MoveState::MOVABLE);
  EXPECT_TRUE(rc->TryCommitMoves({retried_on_consumer}).ok());
  rc->AddObjectLocation(retried_on_consumer, consumer);
  EXPECT_TRUE(rc->MarkExtraCopyOfMovedObject(retried_on_consumer, consumer));
  EXPECT_EQ(rc->UpdateObjectPrimaryMoved(retried_on_consumer, consumer), std::nullopt);
  EXPECT_EQ(PinnedAt(*rc, retried_on_consumer), producer);
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(retried_on_consumer),
            absl::flat_hash_set<NodeID>{producer});
  // Once the consumer's node reports its copy removed, a later move there is recorded.
  rc->RemoveObjectLocation(retried_on_consumer, consumer);
  EXPECT_EQ(rc->UpdateObjectPrimaryMoved(retried_on_consumer, consumer), producer);
  EXPECT_EQ(PinnedAt(*rc, retried_on_consumer), consumer);

  // Without a primary, the reported copy becomes the primary.
  const ObjectID moved_then_lost = add_moved_object();
  rc->ResetObjectsOnRemovedNode(consumer);
  EXPECT_FALSE(rc->MarkExtraCopyOfMovedObject(moved_then_lost, producer));

  // A copy of an object that was not moved is never extra.
  const ObjectID movable = add_object(MoveState::MOVABLE);
  const ObjectID not_movable = add_object(MoveState::NOT_MOVABLE);
  const NodeID other = NodeID::FromRandom();
  EXPECT_FALSE(rc->MarkExtraCopyOfMovedObject(movable, other));
  EXPECT_FALSE(rc->MarkExtraCopyOfMovedObject(not_movable, other));

  for (const ObjectID &id :
       {moved, retried_on_consumer, moved_then_lost, movable, not_movable}) {
    rc->RemoveLocalReference(id, nullptr);
  }
}

/// The copy being freed becomes usable for recovery again when its node dies
/// or the object is freed.
TEST_F(ReferenceCountTest, TestCopyBeingFreedClearedOnNodeDeathAndFree) {
  const NodeID consumer = NodeID::FromRandom();
  const ObjectID died = ObjectID::FromRandom();
  const NodeID died_producer = NodeID::FromRandom();
  const ObjectID freed = ObjectID::FromRandom();
  const NodeID freed_producer = NodeID::FromRandom();
  for (const auto &[id, producer] :
       {std::pair{died, died_producer}, std::pair{freed, freed_producer}}) {
    rc->AddOwnedObject(id,
                       {},
                       rpc::Address(),
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true,
                       std::optional<NodeID>(producer));
    rc->AddObjectLocation(id, producer);
    ASSERT_EQ(rc->UpdateObjectPrimaryMoved(id, consumer), producer);
    EXPECT_TRUE(rc->GetObjectLocationsForRecovery(id)->empty());
  }

  rc->ResetObjectsOnRemovedNode(died_producer);
  // The primary is on the consumer's node, so nothing needs recovery.
  EXPECT_TRUE(rc->FlushObjectsToRecover().empty());
  rc->AddObjectLocation(died, died_producer);
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(died),
            absl::flat_hash_set<NodeID>{died_producer});

  rc->FreePlasmaObjects({freed});
  EXPECT_EQ(*rc->GetObjectLocationsForRecovery(freed),
            absl::flat_hash_set<NodeID>{freed_producer});

  for (const ObjectID &id : {died, freed}) {
    rc->RemoveLocalReference(id, nullptr);
  }
}

/// A primary spilled by the producer's node, to its own disk or to external
/// storage, is deleted by the free, so its spill location is dropped. Then the
/// producer's node dying leaves the consumer's primary alone.
TEST_F(ReferenceCountTest, TestUpdateObjectPrimaryMovedDropsSpilledCopy) {
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  const ObjectID on_disk = ObjectID::FromRandom();
  const ObjectID external = ObjectID::FromRandom();
  for (const ObjectID &id : {on_disk, external}) {
    rc->AddOwnedObject(id,
                       {},
                       rpc::Address(),
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true,
                       std::optional<NodeID>(producer));
  }
  rc->HandleObjectSpilled(on_disk, "file://spill", producer, producer);
  rc->HandleObjectSpilled(external, "s3://spill", NodeID::Nil(), producer);

  for (const ObjectID &id : {on_disk, external}) {
    ASSERT_EQ(rc->UpdateObjectPrimaryMoved(id, consumer), producer);
    bool owned_by_us = false;
    NodeID pinned_at;
    bool spilled = true;
    ASSERT_TRUE(
        rc->IsPlasmaObjectPinnedOrSpilled(id, &owned_by_us, &pinned_at, &spilled));
    EXPECT_FALSE(spilled);
    rpc::WorkerObjectLocationsPubMessage object_info;
    rc->FillObjectInformation(id, &object_info);
    EXPECT_EQ(object_info.spilled_url(), "");
    EXPECT_TRUE(NodeID::FromBinary(object_info.spilled_node_id()).IsNil());
  }

  rc->ResetObjectsOnRemovedNode(producer);
  EXPECT_TRUE(rc->FlushObjectsToRecover().empty());
  EXPECT_EQ(PinnedAt(*rc, on_disk), consumer);
  for (const ObjectID &id : {on_disk, external}) {
    rc->RemoveLocalReference(id, nullptr);
  }
}

namespace {

std::string SpilledUrl(ReferenceCounterInterface &rc, const ObjectID &object_id) {
  rpc::WorkerObjectLocationsPubMessage object_info;
  rc.FillObjectInformation(object_id, &object_info);
  return object_info.spilled_url();
}

}  // namespace

/// Both the producer's and the consumer's nodes pin a moved object for a while,
/// and both may spill it. Only the current primary's spill is recorded, in
/// whatever order the spill reports and the primary-moved update arrive.
TEST_F(ReferenceCountTest, TestMovedObjectSpillRecordedOnlyFromPrimary) {
  const NodeID producer = NodeID::FromRandom();
  const NodeID consumer = NodeID::FromRandom();
  auto add_moved_object = [&]() {
    const ObjectID id = ObjectID::FromRandom();
    rc->AddOwnedObject(id,
                       {},
                       rpc::Address(),
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true,
                       std::optional<NodeID>(producer),
                       /*tensor_transport=*/std::nullopt,
                       MoveState::MOVABLE);
    RAY_CHECK(rc->TryCommitMoves({id}).ok());
    rc->AddObjectLocation(id, producer);
    return id;
  };

  // The producer spills before the move: recorded, then dropped with the free.
  const ObjectID spilled_before = add_moved_object();
  rc->HandleObjectSpilled(spilled_before, "file://producer", producer, producer);
  EXPECT_EQ(SpilledUrl(*rc, spilled_before), "file://producer");
  ASSERT_EQ(rc->UpdateObjectPrimaryMoved(spilled_before, consumer), producer);
  EXPECT_EQ(SpilledUrl(*rc, spilled_before), "");
  rc->HandleObjectSpilled(spilled_before, "s3://consumer", NodeID::Nil(), consumer);
  EXPECT_EQ(SpilledUrl(*rc, spilled_before), "s3://consumer");

  // The producer's spill reaches the owner after the move: ignored.
  const ObjectID spilled_after = add_moved_object();
  ASSERT_EQ(rc->UpdateObjectPrimaryMoved(spilled_after, consumer), producer);
  rc->HandleObjectSpilled(spilled_after, "file://producer", producer, producer);
  EXPECT_EQ(SpilledUrl(*rc, spilled_after), "");

  // The producer's spill arrives after the consumer's: the consumer's stays.
  const ObjectID both_spilled = add_moved_object();
  ASSERT_EQ(rc->UpdateObjectPrimaryMoved(both_spilled, consumer), producer);
  rc->HandleObjectSpilled(both_spilled, "file://consumer", consumer, consumer);
  rc->HandleObjectSpilled(both_spilled, "file://producer", producer, producer);
  EXPECT_EQ(SpilledUrl(*rc, both_spilled), "file://consumer");

  // While recovery is in flight after the consumer's node died, the copy being
  // freed is ignored, and any other node's spill is recorded.
  const ObjectID recovering = add_moved_object();
  const NodeID dead_consumer = NodeID::FromRandom();
  ASSERT_EQ(rc->UpdateObjectPrimaryMoved(recovering, dead_consumer), producer);
  rc->ResetObjectsOnRemovedNode(dead_consumer);
  EXPECT_EQ(rc->FlushObjectsToRecover(), std::vector<ObjectID>{recovering});
  rc->HandleObjectSpilled(recovering, "file://producer", producer, producer);
  EXPECT_EQ(SpilledUrl(*rc, recovering), "");
  const NodeID other = NodeID::FromRandom();
  rc->HandleObjectSpilled(recovering, "file://other", other, other);
  EXPECT_EQ(SpilledUrl(*rc, recovering), "file://other");

  for (const ObjectID &id : {spilled_before, spilled_after, both_spilled, recovering}) {
    rc->RemoveLocalReference(id, nullptr);
  }
}

/// An object that is never moved records a spill from any node, as before.
TEST_F(ReferenceCountTest, TestNotMovedObjectSpillRecordedFromAnyNode) {
  const NodeID primary = NodeID::FromRandom();
  const NodeID other = NodeID::FromRandom();
  const ObjectID id = ObjectID::FromRandom();
  rc->AddOwnedObject(id,
                     {},
                     rpc::Address(),
                     "",
                     0,
                     LineageReconstructionEligibility::ELIGIBLE,
                     /*add_local_ref=*/true,
                     std::optional<NodeID>(primary));
  rc->HandleObjectSpilled(id, "file://other", other, other);
  EXPECT_EQ(SpilledUrl(*rc, id), "file://other");
  rc->RemoveLocalReference(id, nullptr);
}

TEST_F(ReferenceCountTest, TestGetObjectStatusReplyDelayed) {
  // https://github.com/ray-project/ray/issues/18557.
  // Check that we track an ObjectRef nested inside another borrowed ObjectRef.
  ObjectID outer_id = ObjectID::FromRandom();
  ObjectID inner_id = ObjectID::FromRandom();

  // We have a reference to the borrowed ObjectRef.
  rpc::Address owner_address(FakeWorkerClient::CreateRandomAddress("1234"));
  rc->AddLocalReference(outer_id, "");
  rc->AddBorrowedObject(outer_id, ObjectID::Nil(), owner_address);
  ASSERT_TRUE(rc->HasReference(outer_id));
  // Task finishes and our local ref to the outer ObjectRef is deleted. We
  // return borrower information to the owner.
  ReferenceCounterInterface::ReferenceTableProto refs_proto;
  rc->PopAndClearLocalBorrowers({outer_id}, &refs_proto, nullptr);
  ASSERT_FALSE(rc->HasReference(outer_id));
  // Future resolution is async, so we may receive information about the inner
  // ObjectRef after we deleted the outer ObjectRef. Check that we do not leak
  // the inner Reference info.
  rc->AddBorrowedObject(inner_id, outer_id, owner_address);
  ASSERT_FALSE(rc->HasReference(inner_id));

  // Now we do it again but the future is resolved while the outer ObjectRef is
  // still in scope.
  rc->AddLocalReference(outer_id, "");
  rc->AddBorrowedObject(outer_id, ObjectID::Nil(), owner_address);
  ASSERT_TRUE(rc->HasReference(outer_id));
  // Future is resolved and we receive information about the inner ObjectRef.
  // This time we keep the Reference information.
  rc->AddBorrowedObject(inner_id, outer_id, owner_address);
  ASSERT_TRUE(rc->HasReference(inner_id));
  refs_proto.Clear();
  rc->PopAndClearLocalBorrowers({outer_id}, &refs_proto, nullptr);
  // Inner ObjectRef info gets popped with the outer ObjectRef.
  ASSERT_FALSE(rc->HasReference(outer_id));
  ASSERT_FALSE(rc->HasReference(inner_id));
}

TEST_F(ReferenceCountTest, TestDelayedWaitForRefRemoved) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // Owner owns a nested object ref, borrower is using the outer ObjectRef.
  ObjectID outer_id = ObjectID::FromRandom();
  ObjectID inner_id = ObjectID::FromRandom();
  owner->rc_.AddOwnedObject(outer_id,
                            {},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/false);
  owner->rc_.AddBorrowerAddress(outer_id, borrower->address_);
  owner->rc_.AddOwnedObject(inner_id,
                            {},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/true);
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  borrower->rc_.AddLocalReference(outer_id, "");
  borrower->rc_.AddBorrowedObject(outer_id, ObjectID::Nil(), owner->address_);
  // Borrower deserializes the inner ObjectRef.
  borrower->rc_.AddLocalReference(inner_id, "");
  borrower->rc_.AddBorrowedObject(inner_id, outer_id, owner->address_);
  ASSERT_TRUE(borrower->rc_.HasReference(outer_id));
  ASSERT_TRUE(borrower->rc_.HasReference(inner_id));

  // Borrower deletes the outer ObjectRef. Inner ObjectRef is still in scope.
  borrower->rc_.RemoveLocalReference(outer_id, nullptr);
  // WaitForRefRemoved RPC from owner arrives after outer object ref has been deleted.
  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Inner ObjectRef is still in scope because the borrower is still using it.
  owner->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Delete all refs to the inner ObjectRef.
  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));
  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

TEST_F(ReferenceCountTest, TestRepeatedDeserialization) {
  auto borrower = std::make_shared<FakeWorkerClient>("1");
  auto owner = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return borrower; });

  // Owner owns a nested object ref, borrower is using the outer ObjectRef.
  ObjectID outer_id = ObjectID::FromRandom();
  ObjectID middle_id = ObjectID::FromRandom();
  ObjectID inner_id = ObjectID::FromRandom();
  owner->rc_.AddOwnedObject(inner_id,
                            {},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/false);
  owner->rc_.AddOwnedObject(middle_id,
                            {inner_id},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/false);
  owner->rc_.AddOwnedObject(outer_id,
                            {middle_id},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/false);
  owner->rc_.AddBorrowerAddress(outer_id, borrower->address_);
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(middle_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  borrower->rc_.AddLocalReference(outer_id, "");
  borrower->rc_.AddBorrowedObject(outer_id, ObjectID::Nil(), owner->address_);
  borrower->rc_.AddLocalReference(middle_id, "");
  borrower->rc_.AddBorrowedObject(middle_id, outer_id, owner->address_);
  // Borrower receives the inlined inner ObjectRef.
  // This also simulates the case where the borrower deserializes the inner
  // ObjectRef, then deletes it.
  borrower->rc_.AddBorrowedObject(inner_id, middle_id, owner->address_);

  borrower->rc_.RemoveLocalReference(outer_id, nullptr);
  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(middle_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Borrower deserializes the inner ObjectRef.
  borrower->rc_.AddLocalReference(inner_id, "");
  borrower->rc_.RemoveLocalReference(middle_id, nullptr);
  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(middle_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  borrower->rc_.RemoveLocalReference(inner_id, nullptr);
  ASSERT_TRUE(borrower->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(inner_id));
}

// Matches test_reference_counting_2.py::test_forward_nested_ref.
TEST_F(ReferenceCountTest, TestForwardNestedRefs) {
  auto borrower1 = std::make_shared<FakeWorkerClient>("1");
  auto borrower2 = std::make_shared<FakeWorkerClient>("2");
  bool first_borrower = true;
  auto owner = std::make_shared<FakeWorkerClient>("2", [&](const rpc::Address &addr) {
    return first_borrower ? borrower1 : borrower2;
  });

  // Owner owns a nested object ref, borrower1 is using the outer ObjectRef.
  ObjectID outer_id = ObjectID::FromRandom();
  ObjectID middle_id = ObjectID::FromRandom();
  ObjectID inner_id = ObjectID::FromRandom();
  owner->rc_.AddOwnedObject(inner_id,
                            {},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/false);
  owner->rc_.AddOwnedObject(middle_id,
                            {inner_id},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/false);
  owner->rc_.AddOwnedObject(outer_id,
                            {middle_id},
                            owner->address_,
                            "",
                            0,
                            LineageReconstructionEligibility::INELIGIBLE_PUT,
                            /*add_local_ref=*/false);
  owner->rc_.AddBorrowerAddress(outer_id, borrower1->address_);
  ASSERT_TRUE(owner->rc_.HasReference(outer_id));
  ASSERT_TRUE(owner->rc_.HasReference(middle_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  // Borrower 1 forwards the ObjectRef to borrower 2 via task submission.
  borrower1->rc_.AddLocalReference(outer_id, "");
  borrower1->rc_.AddBorrowedObject(outer_id, ObjectID::Nil(), owner->address_);
  auto return_id = borrower1->SubmitTaskWithArg(outer_id);

  // Borrower 2 executes the task, keeps ref to inner ref.
  borrower2->ExecuteTaskWithArg(outer_id, middle_id, owner->address_);
  borrower2->GetSerializedObjectId(middle_id, inner_id, owner->address_);
  borrower2->rc_.RemoveLocalReference(middle_id, nullptr);
  auto borrower_refs = borrower2->FinishExecutingTask(outer_id, ObjectID::Nil());
  borrower1->HandleSubmittedTaskFinished(
      return_id, outer_id, {}, borrower2->address_, borrower_refs);
  borrower1->rc_.RemoveLocalReference(outer_id, nullptr);

  // Now the owner should contact borrower 2.
  first_borrower = false;
  ASSERT_TRUE(borrower1->FlushBorrowerCallbacks());
  ASSERT_FALSE(owner->rc_.HasReference(outer_id));
  ASSERT_FALSE(owner->rc_.HasReference(middle_id));
  ASSERT_TRUE(owner->rc_.HasReference(inner_id));

  ASSERT_TRUE(borrower2->FlushBorrowerCallbacks());
  borrower2->rc_.RemoveLocalReference(inner_id, nullptr);
}

TEST_F(ReferenceCountTest, TestOwnDynamicStreamingTaskReturnRef) {
  auto object_id = ObjectID::FromRandom();
  auto generator_id = ObjectID::FromRandom();
  auto generator_id_2 = ObjectID::FromRandom();
  rpc::Address added_address;

  // Verify OwnDynamicStreamingTaskReturnRef is ignored
  // when there's no generator id.
  rc->OwnDynamicStreamingTaskReturnRef(object_id, generator_id);
  ASSERT_FALSE(rc->GetOwner(generator_id, &added_address));
  ASSERT_FALSE(rc->GetOwner(object_id, &added_address));
  ASSERT_FALSE(rc->HasReference(object_id));
  ASSERT_FALSE(rc->HasReference(generator_id));

  // Add a generator id.
  rpc::Address address;
  address.set_ip_address("1234");
  rc->AddOwnedObject(generator_id,
                     {},
                     address,
                     "",
                     0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  ASSERT_TRUE(rc->HasReference(generator_id));

  // Verify object id is not registered if the incorrect generator id is given.
  rc->OwnDynamicStreamingTaskReturnRef(object_id, generator_id_2);
  ASSERT_FALSE(rc->HasReference(object_id));

  // Verify object is owned.
  rc->OwnDynamicStreamingTaskReturnRef(object_id, generator_id);
  ASSERT_TRUE(rc->HasReference(object_id));
  // Verify the number of objects: Generator + object.
  ASSERT_EQ(rc->NumObjectIDsInScope(), 2);
  // Verify it is owned by us.
  ASSERT_TRUE(rc->GetOwner(object_id, &added_address));
  ASSERT_EQ(address.ip_address(), added_address.ip_address());
  // Verify it had 1 local reference.
  std::vector<ObjectID> deleted;
  rc->RemoveLocalReference(object_id, &deleted);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 1);
  ASSERT_EQ(deleted.size(), 1);
  ASSERT_FALSE(rc->GetOwner(object_id, &added_address));

  // Remove the generator.
  rc->RemoveLocalReference(generator_id, nullptr);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
  ASSERT_FALSE(rc->GetOwner(generator_id, &added_address));

  // Verify we cannot register a new object after the generator id is removed.
  auto object_id_2 = ObjectID::FromRandom();
  rc->OwnDynamicStreamingTaskReturnRef(object_id_2, generator_id);
  ASSERT_FALSE(rc->GetOwner(object_id_2, &added_address));
  ASSERT_FALSE(rc->HasReference(object_id_2));
}

TEST_F(ReferenceCountTest, TestStreamingReturnsInheritYieldsConsumeOnce) {
  rpc::Address address;
  address.set_ip_address("1234");
  auto add_generator = [&](bool yields_consume_once) {
    ObjectID generator_id = ObjectID::FromRandom();
    rc->AddOwnedObject(generator_id,
                       {},
                       address,
                       "",
                       0,
                       LineageReconstructionEligibility::ELIGIBLE,
                       /*add_local_ref=*/true,
                       /*pinned_at_node_id=*/std::nullopt,
                       /*tensor_transport=*/std::nullopt,
                       MoveState::NOT_MOVABLE,
                       yields_consume_once);
    return generator_id;
  };
  ObjectID consume_once_generator = add_generator(/*yields_consume_once=*/true);
  ObjectID plain_generator = add_generator(/*yields_consume_once=*/false);

  // The generator object itself stays NOT_MOVABLE.
  ASSERT_EQ(rc->GetMoveState(consume_once_generator), MoveState::NOT_MOVABLE);

  ObjectID yielded = ObjectID::FromRandom();
  ObjectID plain_yielded = ObjectID::FromRandom();
  rc->OwnDynamicStreamingTaskReturnRef(yielded, consume_once_generator);
  rc->OwnDynamicStreamingTaskReturnRef(plain_yielded, plain_generator);
  ASSERT_EQ(rc->GetMoveState(yielded), MoveState::MOVABLE);
  ASSERT_EQ(rc->GetMoveState(plain_yielded), MoveState::NOT_MOVABLE);

  // A later call for an existing object, e.g. the item report after a peek, does not
  // reset a moved object.
  ASSERT_TRUE(rc->TryCommitMoves({yielded}).ok());
  rc->OwnDynamicStreamingTaskReturnRef(yielded, consume_once_generator);
  ASSERT_EQ(rc->GetMoveState(yielded), MoveState::MOVED);

  std::vector<ObjectID> out;
  for (const ObjectID &id :
       {yielded, plain_yielded, consume_once_generator, plain_generator}) {
    rc->RemoveLocalReference(id, &out);
  }
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
}

TEST_F(ReferenceCountTest, TestOwnedObjectCounters) {
  rpc::Address addr;
  addr.set_worker_id(WorkerID::FromRandom().Binary());

  // Test 1: Objects in pending creation state
  ObjectID pending_id1 = ObjectID::FromRandom();
  ObjectID pending_id2 = ObjectID::FromRandom();

  rc->AddOwnedObject(pending_id1,
                     {},
                     addr,
                     "",
                     100,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  rc->AddOwnedObject(pending_id2,
                     {},
                     addr,
                     "",
                     200,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);

  rc->RecordOwnerMetrics();

  // Both should be in pending_creation state initially
  auto count_metrics = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count_metrics[{{"State", "PendingCreation"}}]), 2);
  ASSERT_EQ((count_metrics[{{"State", "InMemory"}}]), 0);
  ASSERT_EQ((count_metrics[{{"State", "InPlasma"}}]), 0);
  ASSERT_EQ((count_metrics[{{"State", "Spilled"}}]), 0);

  // Test 2: Transition from pending to in_memory (no pinned_at_node_id, not spilled)
  rc->UpdateObjectPendingCreation(pending_id1, false);
  rc->RecordOwnerMetrics();
  count_metrics = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count_metrics[{{"State", "PendingCreation"}}]), 1);
  ASSERT_EQ((count_metrics[{{"State", "InMemory"}}]), 1);
  auto size_metrics = owned_object_size_metric_->GetTagToValue();
  ASSERT_EQ((size_metrics[{{"State", "InMemory"}}]), 100);

  // Test 3: Transition from pending to in_plasma (has pinned_at_node_id, not spilled)
  NodeID node1 = NodeID::FromRandom();
  rc->UpdateObjectPendingCreation(pending_id2, false);
  rc->UpdateObjectPinnedAtRaylet(pending_id2, node1);
  rc->RecordOwnerMetrics();
  count_metrics = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count_metrics[{{"State", "PendingCreation"}}]), 0);
  ASSERT_EQ((count_metrics[{{"State", "InMemory"}}]), 1);
  ASSERT_EQ((count_metrics[{{"State", "InPlasma"}}]), 1);
  size_metrics = owned_object_size_metric_->GetTagToValue();
  ASSERT_EQ((size_metrics[{{"State", "InPlasma"}}]), 200);

  // Test 4: Object spilling
  rc->HandleObjectSpilled(pending_id2, "s3://bucket/object", node1, node1);
  rc->RecordOwnerMetrics();
  count_metrics = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count_metrics[{{"State", "InPlasma"}}]), 0);
  ASSERT_EQ((count_metrics[{{"State", "Spilled"}}]), 1);
  size_metrics = owned_object_size_metric_->GetTagToValue();
  ASSERT_EQ((size_metrics[{{"State", "Spilled"}}]), 200);
  ASSERT_EQ((size_metrics[{{"State", "InPlasma"}}]), 0);

  // Test 5: Update object size
  rc->UpdateObjectSize(pending_id1, 150);
  rc->RecordOwnerMetrics();
  size_metrics = owned_object_size_metric_->GetTagToValue();
  ASSERT_EQ((size_metrics[{{"State", "InMemory"}}]), 150);

  // Test 6: Delete objects
  std::vector<ObjectID> deleted;
  rc->RemoveLocalReference(pending_id1, &deleted);
  rc->RecordOwnerMetrics();
  count_metrics = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count_metrics[{{"State", "InMemory"}}]), 0);
  size_metrics = owned_object_size_metric_->GetTagToValue();
  ASSERT_EQ((size_metrics[{{"State", "InMemory"}}]), 0);

  rc->RemoveLocalReference(pending_id2, &deleted);
  rc->RecordOwnerMetrics();
  count_metrics = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count_metrics[{{"State", "Spilled"}}]), 0);
  size_metrics = owned_object_size_metric_->GetTagToValue();
  ASSERT_EQ((size_metrics[{{"State", "Spilled"}}]), 0);

  // All counters should be zero now
  count_metrics = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count_metrics[{{"State", "PendingCreation"}}]), 0);
  ASSERT_EQ((count_metrics[{{"State", "InMemory"}}]), 0);
  ASSERT_EQ((count_metrics[{{"State", "InPlasma"}}]), 0);
  ASSERT_EQ((count_metrics[{{"State", "Spilled"}}]), 0);
  size_metrics = owned_object_size_metric_->GetTagToValue();
  ASSERT_EQ((size_metrics[{{"State", "InMemory"}}]), 0);
  ASSERT_EQ((size_metrics[{{"State", "InPlasma"}}]), 0);
  ASSERT_EQ((size_metrics[{{"State", "Spilled"}}]), 0);
}

// This test verifies the `has_ever_owned_objects_` flag for metric emission
// A worker emits owned-object series IF AND ONLY IF it has owned at least one
// non-actor object in its lifetime. Once this flag is set to true,
// it remains true forever, preventing emission drops when the active count hits 0
TEST_F(ReferenceCountTest, TestRecordOwnerMetricsGate) {
  rpc::Address addr;
  addr.set_worker_id(WorkerID::FromRandom().Binary());

  rc->RecordOwnerMetrics();
  ASSERT_TRUE(owned_object_count_metric_->GetTagToValue().empty());
  ASSERT_TRUE(owned_object_size_metric_->GetTagToValue().empty());

  // Add one owned object that is PendingCreation. the gate must
  // flip and all four state series get written. We assert via the
  // PendingCreation value moving from "absent" to 1.
  ObjectID owned = ObjectID::FromRandom();
  ASSERT_FALSE(ObjectID::IsActorID(owned));
  rc->AddOwnedObject(owned,
                     {},
                     addr,
                     "",
                     100,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  rc->RecordOwnerMetrics();
  auto count = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count[{{"State", "PendingCreation"}}]), 1);
  ASSERT_TRUE(count.contains({{"State", "InMemory"}}));
  ASSERT_TRUE(count.contains({{"State", "InPlasma"}}));
  ASSERT_TRUE(count.contains({{"State", "Spilled"}}));

  // Remove the only owned ref so the count returns to 0. The sticky
  // flag must keep emitting
  std::vector<ObjectID> deleted;
  rc->RemoveLocalReference(owned, &deleted);
  ASSERT_EQ(deleted.size(), 1);
  ASSERT_EQ(rc->NumObjectIDsInScope(), 0);
  rc->RecordOwnerMetrics();
  count = owned_object_count_metric_->GetTagToValue();
  ASSERT_EQ((count[{{"State", "PendingCreation"}}]), 0)
      << "Sticky broken: RecordOwnerMetrics did not re-emit after "
         "owned count returned to 0";
}

// Actor ObjectIDs are excluded from owned-object metrics.
TEST_F(ReferenceCountTest, TestRecordOwnerMetricsIgnoresActorOwnership) {
  rpc::Address addr;
  addr.set_worker_id(WorkerID::FromRandom().Binary());

  ObjectID actor_id =
      ObjectID::ForActorHandle(ActorID::Of(JobID::FromInt(1), TaskID::Nil(), 1));
  ASSERT_TRUE(ObjectID::IsActorID(actor_id));
  rc->AddOwnedObject(actor_id,
                     {},
                     addr,
                     "",
                     /*object_size=*/0,
                     LineageReconstructionEligibility::INELIGIBLE_PUT,
                     /*add_local_ref=*/true);
  rc->RecordOwnerMetrics();
  ASSERT_TRUE(owned_object_count_metric_->GetTagToValue().empty())
      << "Owning an actor ObjectID must not flip has_ever_owned_objects_";
  ASSERT_TRUE(owned_object_size_metric_->GetTagToValue().empty());

  // Cleanup so the fixture teardown's AssertNoLeaks passes.
  std::vector<ObjectID> deleted;
  rc->RemoveLocalReference(actor_id, &deleted);
}

TEST(DistributedReferenceCountTest, TestAddNestedObjectIdsIdempotency) {
  auto caller = std::make_shared<FakeWorkerClient>("1");
  auto executor = std::make_shared<FakeWorkerClient>(
      "2", [&](const rpc::Address &addr) { return caller; });

  {
    // Case 1: ray.put a nested object
    // object_id_1 = ray.put([object_id_2])
    auto object_id_1 = ObjectID::FromRandom();
    auto object_id_2 = ObjectID::FromRandom();
    executor->rc_.AddOwnedObject(object_id_1,
                                 {},
                                 executor->address_,
                                 "",
                                 0,
                                 LineageReconstructionEligibility::INELIGIBLE_PUT,
                                 /*add_local_ref=*/true);
    executor->rc_.AddNestedObjectIds(object_id_1, {object_id_2}, executor->address_);
    executor->rc_.AddNestedObjectIds(object_id_1, {object_id_2}, executor->address_);
    ASSERT_TRUE(executor->rc_.HasReference(object_id_1));
    ASSERT_TRUE(executor->rc_.HasReference(object_id_2));
    executor->rc_.RemoveLocalReference(object_id_1, nullptr);
    executor->rc_.RemoveLocalReference(object_id_2, nullptr);
    ASSERT_FALSE(executor->rc_.HasReference(object_id_1));
    ASSERT_FALSE(executor->rc_.HasReference(object_id_2));
  }

  {
    // Case 2: task returns an owned nested object
    auto object_id_3 = ObjectID::FromRandom();
    auto object_id_4 = ObjectID::FromRandom();
    executor->rc_.AddOwnedObject(object_id_3,
                                 {},
                                 executor->address_,
                                 "",
                                 0,
                                 LineageReconstructionEligibility::INELIGIBLE_PUT,
                                 /*add_local_ref=*/true);
    executor->rc_.AddNestedObjectIds(object_id_4, {object_id_3}, caller->address_);
    executor->rc_.AddNestedObjectIds(object_id_4, {object_id_3}, caller->address_);
    ASSERT_TRUE(executor->rc_.HasReference(object_id_3));
    // There should be one WaitForRefRemoved call due to idempotency.
    ASSERT_EQ(caller->num_requests_, 1);
    executor->rc_.RemoveLocalReference(object_id_3, nullptr);
    // Caller is still borrowing
    ASSERT_TRUE(executor->rc_.HasReference(object_id_3));
    // Caller is no longer borrowing
    caller->FlushBorrowerCallbacks();
    ASSERT_FALSE(executor->rc_.HasReference(object_id_3));
  }

  {
    // Case 3: task returns a borrowed nested object
    auto object_id_5 = ObjectID::FromRandom();
    auto object_id_6 = ObjectID::FromRandom();
    executor->rc_.AddBorrowedObject(object_id_5, ObjectID::Nil(), caller->address_);
    executor->rc_.AddNestedObjectIds(object_id_6, {object_id_5}, caller->address_);
    executor->rc_.AddNestedObjectIds(object_id_6, {object_id_5}, caller->address_);
    ASSERT_TRUE(executor->rc_.HasReference(object_id_5));
    // Task finishes and we return the borrower info to the owner.
    ReferenceCounterInterface::ReferenceTableProto refs;
    executor->rc_.PopAndClearLocalBorrowers({object_id_5}, &refs, nullptr);
    ASSERT_EQ(refs.size(), 1);
    ASSERT_EQ(refs[0].stored_in_objects().size(), 1);
    ASSERT_EQ(refs[0].stored_in_objects()[0].object_id(), object_id_6.Binary());
    ASSERT_FALSE(executor->rc_.HasReference(object_id_5));
  }
}

}  // namespace core
}  // namespace ray
