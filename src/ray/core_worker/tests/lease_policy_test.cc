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

#include "ray/core_worker/lease_policy.h"

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "ray/common/constants.h"
#include "ray/common/lease/lease_spec.h"

namespace ray {
namespace core {

LeaseSpecification CreateFakeLease(std::vector<ObjectID> deps) {
  rpc::LeaseSpec spec;
  for (auto &dep : deps) {
    spec.add_dependencies()->set_object_id(dep.Binary());
  }
  spec.set_lease_id(LeaseID::FromRandom().Binary());
  spec.mutable_scheduling_strategy()->mutable_default_scheduling_strategy();
  return LeaseSpecification(spec);
}

class FakeLocalityDataProvider : public LocalityDataProviderInterface {
 public:
  FakeLocalityDataProvider() {}

  explicit FakeLocalityDataProvider(
      absl::flat_hash_map<ObjectID, LocalityData> locality_data)
      : locality_data_(locality_data) {}

  std::optional<LocalityData> GetLocalityData(const ObjectID &object_id) const {
    num_locality_data_fetches++;
    return locality_data_[object_id];
  };

  ~FakeLocalityDataProvider() {}

  mutable int num_locality_data_fetches = 0;
  mutable absl::flat_hash_map<ObjectID, LocalityData> locality_data_;
};

std::optional<rpc::Address> FakeNodeAddrFactory(const NodeID &node_id) {
  rpc::Address fake_rpc_address;
  fake_rpc_address.set_node_id(node_id.Binary());
  std::optional<rpc::Address> opt_fake_rpc_address = fake_rpc_address;
  return opt_fake_rpc_address;
}

std::optional<rpc::Address> FakeNodeAddrFactoryAlwaysNull(const NodeID &node_id) {
  return absl::nullopt;
}

TEST(LocalLeasePolicyTest, TestReturnFallback) {
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  LocalLeasePolicy local_lease_policy(fallback_rpc_address);
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  std::vector<ObjectID> deps{obj1, obj2};
  auto lease_spec = CreateFakeLease(deps);
  auto [best_node_address, is_selected_based_on_locality] =
      local_lease_policy.GetBestNodeForLease(lease_spec);
  // Test that fallback node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), fallback_node);
  ASSERT_FALSE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestBestLocalityFallbackSpreadSchedulingStrategy) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  // Both objects are local on best_node.
  locality_data.emplace(obj1, LocalityData{8, {best_node}});
  locality_data.emplace(obj2, LocalityData{16, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  std::vector<ObjectID> deps{obj1, obj2};
  auto lease_spec = CreateFakeLease(deps);
  lease_spec.GetMutableMessage()
      .mutable_scheduling_strategy()
      ->mutable_spread_scheduling_strategy();
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality logic is not run since it's a spread scheduling strategy.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, 0);
  // Test that fallback node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), fallback_node);
  ASSERT_FALSE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest,
     TestBestLocalityFallbackNodeAffinitySchedulingStrategy) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  // Both objects are local on best_node.
  locality_data.emplace(obj1, LocalityData{8, {best_node}});
  locality_data.emplace(obj2, LocalityData{16, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  std::vector<ObjectID> deps{obj1, obj2};
  auto lease_spec = CreateFakeLease(deps);
  NodeID node_affinity_node = NodeID::FromRandom();
  lease_spec.GetMutableMessage()
      .mutable_scheduling_strategy()
      ->mutable_node_affinity_scheduling_strategy()
      ->set_node_id(node_affinity_node.Binary());
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality logic is not run since it's a node affinity scheduling strategy.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, 0);
  // Test that node affinity node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), node_affinity_node);
  ASSERT_FALSE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestBestLocalityDominatingNode) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  // Both objects are local on best_node.
  locality_data.emplace(obj1, LocalityData{8, {best_node}});
  locality_data.emplace(obj2, LocalityData{16, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  std::vector<ObjectID> deps{obj1, obj2};
  auto lease_spec = CreateFakeLease(deps);
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality data provider should be called once for each dependency.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, deps.size());
  // Test that best node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), best_node);
  ASSERT_TRUE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestBestLocalityBiggerObject) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  NodeID bad_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  // Larger object is local on best_node.
  locality_data.emplace(obj1, LocalityData{8, {bad_node}});
  locality_data.emplace(obj2, LocalityData{16, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  std::vector<ObjectID> deps{obj1, obj2};
  auto lease_spec = CreateFakeLease(deps);
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality data provider should be called once for each dependency.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, deps.size());
  // Test that best node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), best_node);
  ASSERT_TRUE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestBestLocalityBetterNode) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  NodeID bad_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  ObjectID obj3 = ObjectID::FromRandom();
  // fallback_node:  8 bytes local
  // bad_node:      24 bytes local
  // best_node:     28 bytes local
  locality_data.emplace(obj1, LocalityData{8, {fallback_node, bad_node}});
  locality_data.emplace(obj2, LocalityData{16, {best_node, bad_node}});
  locality_data.emplace(obj3, LocalityData{12, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  std::vector<ObjectID> deps{obj1, obj2, obj3};
  auto lease_spec = CreateFakeLease(deps);
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality data provider should be called once for each dependency.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, deps.size());
  // Test that best node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), best_node);
  ASSERT_TRUE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestBestLocalityFallbackNoLocations) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  // No known object locations.
  locality_data.emplace(obj1, LocalityData{8, {}});
  locality_data.emplace(obj2, LocalityData{16, {}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  std::vector<ObjectID> deps{obj1, obj2};
  auto lease_spec = CreateFakeLease(deps);
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality data provider should be called once for each dependency.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, deps.size());
  // Test that fallback node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), fallback_node);
  ASSERT_FALSE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestBestLocalityFallbackNoDeps) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  auto fake_locality_data_provider = std::make_shared<FakeLocalityDataProvider>();
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  // No lease dependencies.
  std::vector<ObjectID> deps;
  auto lease_spec = CreateFakeLease(deps);
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality data provider should be called once for each dependency.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, deps.size());
  // Test that fallback node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), fallback_node);
  ASSERT_FALSE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestBestLocalityFallbackAddrFetchFail) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  ObjectID obj2 = ObjectID::FromRandom();
  locality_data.emplace(obj1, LocalityData{8, {best_node}});
  locality_data.emplace(obj2, LocalityData{16, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  // Provided node address factory always returns absl::nullopt.
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactoryAlwaysNull, fallback_rpc_address);
  std::vector<ObjectID> deps{obj1, obj2};
  auto lease_spec = CreateFakeLease(deps);
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  // Locality data provider should be called once for each dependency.
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, deps.size());
  // Test that fallback node was chosen.
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), fallback_node);
  ASSERT_FALSE(is_selected_based_on_locality);
}

LeaseSpecification CreateFakeLeaseWithNodeIdSelector(
    const std::vector<ObjectID> &deps, const std::vector<std::string> &node_id_values) {
  rpc::LeaseSpec spec;
  for (const auto &dep : deps) {
    spec.add_dependencies()->set_object_id(dep.Binary());
  }
  spec.set_lease_id(LeaseID::FromRandom().Binary());
  spec.mutable_scheduling_strategy()->mutable_default_scheduling_strategy();
  auto *constraint = spec.mutable_label_selector()->add_label_constraints();
  constraint->set_label_key(kLabelKeyNodeID);
  constraint->set_operator_(rpc::LabelSelectorOperator::LABEL_OPERATOR_IN);
  for (const auto &value : node_id_values) {
    constraint->add_label_values(value);
  }
  return LeaseSpecification(spec);
}

TEST(LocalityAwareLeasePolicyTest, TestLabelSelectorValidNodeId) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  NodeID target_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  locality_data.emplace(obj1, LocalityData{8, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, FakeNodeAddrFactory, fallback_rpc_address);
  auto lease_spec = CreateFakeLeaseWithNodeIdSelector({obj1}, {target_node.Hex()});
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  ASSERT_EQ(fake_locality_data_provider->num_locality_data_fetches, 0);
  ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), target_node);
  ASSERT_FALSE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestLabelSelectorMalformedNodeIdSkipsNilLookup) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  locality_data.emplace(obj1, LocalityData{8, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  int factory_calls = 0;
  auto strict_node_addr_factory = [&factory_calls](const NodeID &node_id) {
    factory_calls++;
    EXPECT_FALSE(node_id.IsNil());
    return FakeNodeAddrFactory(node_id);
  };
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, strict_node_addr_factory, fallback_rpc_address);

  const std::vector<std::string> malformed_values = {
      "123",
      "",
      std::string(2 * NodeID::Size(), 'z'),
      NodeID::Nil().Hex(),
  };
  for (const auto &malformed : malformed_values) {
    SCOPED_TRACE("malformed=\"" + malformed + "\"");
    factory_calls = 0;
    fake_locality_data_provider->num_locality_data_fetches = 0;
    auto lease_spec = CreateFakeLeaseWithNodeIdSelector({obj1}, {malformed});
    auto [best_node_address, is_selected_based_on_locality] =
        locality_lease_policy.GetBestNodeForLease(lease_spec);
    EXPECT_EQ(factory_calls, 0);
    EXPECT_EQ(fake_locality_data_provider->num_locality_data_fetches, 0);
    EXPECT_EQ(NodeID::FromBinary(best_node_address.node_id()), fallback_node);
    EXPECT_FALSE(is_selected_based_on_locality);
  }
}

TEST(LocalityAwareLeasePolicyTest,
     TestLabelSelectorMixedMalformedAndUnresolvedValidNodeId) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  NodeID best_node = NodeID::FromRandom();
  NodeID unresolved_target_node = NodeID::FromRandom();
  ObjectID obj1 = ObjectID::FromRandom();
  locality_data.emplace(obj1, LocalityData{8, {best_node}});
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  int factory_calls = 0;
  auto strict_unresolved_factory =
      [&factory_calls](const NodeID &node_id) -> std::optional<rpc::Address> {
    factory_calls++;
    EXPECT_FALSE(node_id.IsNil());
    return std::nullopt;
  };
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, strict_unresolved_factory, fallback_rpc_address);

  auto lease_spec =
      CreateFakeLeaseWithNodeIdSelector({obj1}, {"123", unresolved_target_node.Hex()});
  auto [best_node_address, is_selected_based_on_locality] =
      locality_lease_policy.GetBestNodeForLease(lease_spec);
  EXPECT_EQ(factory_calls, 1);
  EXPECT_EQ(fake_locality_data_provider->num_locality_data_fetches, 0);
  EXPECT_EQ(NodeID::FromBinary(best_node_address.node_id()), fallback_node);
  EXPECT_FALSE(is_selected_based_on_locality);
}

TEST(LocalityAwareLeasePolicyTest, TestLabelSelectorMixedMalformedAndValidNodeId) {
  absl::flat_hash_map<ObjectID, LocalityData> locality_data;
  NodeID fallback_node = NodeID::FromRandom();
  rpc::Address fallback_rpc_address = FakeNodeAddrFactory(fallback_node).value();
  ObjectID obj1 = ObjectID::FromRandom();
  auto fake_locality_data_provider =
      std::make_shared<FakeLocalityDataProvider>(locality_data);
  auto strict_node_addr_factory = [](const NodeID &node_id) {
    EXPECT_FALSE(node_id.IsNil());
    return FakeNodeAddrFactory(node_id);
  };
  LocalityAwareLeasePolicy locality_lease_policy(
      *fake_locality_data_provider, strict_node_addr_factory, fallback_rpc_address);

  // Run across multiple random IDs so absl::flat_hash_set visits both orderings
  // of the malformed and valid values.
  for (int i = 0; i < 32; ++i) {
    NodeID target_node = NodeID::FromRandom();
    auto lease_spec =
        CreateFakeLeaseWithNodeIdSelector({obj1}, {"123", target_node.Hex()});
    auto [best_node_address, is_selected_based_on_locality] =
        locality_lease_policy.GetBestNodeForLease(lease_spec);
    ASSERT_EQ(NodeID::FromBinary(best_node_address.node_id()), target_node);
    ASSERT_FALSE(is_selected_based_on_locality);
  }
}

}  // namespace core
}  // namespace ray
