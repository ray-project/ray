// Copyright 2025 The Ray Authors.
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
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "google/protobuf/map.h"
#include "ray/common/constants.h"
#include "src/ray/protobuf/common.pb.h"

namespace ray {

enum class LabelSelectorOperator {
  LABEL_OPERATOR_UNSPECIFIED = 0,
  // This is to support equality or in semantics.
  LABEL_IN = 1,
  // This is to support not equal or not in semantics.
  LABEL_NOT_IN = 2,
  // The node has the label key, with any value.
  LABEL_EXISTS = 3,
  // The node does not have the label key.
  LABEL_DOES_NOT_EXIST = 4
};

// Short name of an operator for debug output, such as "in" or "!exists".
std::string_view LabelSelectorOperatorName(LabelSelectorOperator op);

// Defines requirements for a label key and value.
class LabelConstraint {
 public:
  LabelConstraint() = default;

  LabelConstraint(std::string key,
                  LabelSelectorOperator op,
                  absl::flat_hash_set<std::string> values)
      : key_(std::move(key)), op_(op), values_(std::move(values)) {}

  // Constructor to parse LabelConstraint data type from proto message.
  explicit LabelConstraint(const rpc::LabelSelectorConstraint &proto)
      : key_(proto.label_key()),
        op_(static_cast<LabelSelectorOperator>(proto.operator_())) {
    for (const auto &value : proto.label_values()) {
      values_.insert(value);
    }
  }

  const std::string &GetLabelKey() const { return key_; }

  LabelSelectorOperator GetOperator() const { return op_; }

  const absl::flat_hash_set<std::string> &GetLabelValues() const { return values_; }

 private:
  std::string key_;
  LabelSelectorOperator op_;
  absl::flat_hash_set<std::string> values_;
};

bool operator==(const LabelConstraint &lhs, const LabelConstraint &rhs);

// Label Selector data type. Defines a list of label constraints
// required for scheduling on a node.
class LabelSelector {
 public:
  LabelSelector() = default;

  // Constructor for parsing user-input label selector string maps to LabelSelector class.
  template <typename MapType>
  explicit LabelSelector(const MapType &label_selector) {
    // Label selector keys and values are validated before construction in
    // `prepare_label_selector`.
    // https://github.com/ray-project/ray/blob/feb1c6180655b69fc64c5e0c25cc56cbe96e0b26/python/ray/_raylet.pyx#L782C1-L784C70
    for (const auto &[key, value] : label_selector) {
      AddConstraint(key, value);
    }
  }

  // Constructor to parse LabelSelector data type from proto message.
  explicit LabelSelector(const rpc::LabelSelector &proto) {
    constraints_.reserve(proto.label_constraints_size());
    for (const auto &proto_constraint : proto.label_constraints()) {
      // Use AddConstraint to ensure duplicates are filtered out during deserialization.
      AddConstraint(LabelConstraint(proto_constraint));
    }
  }

  // Convert LabelSelector object to rpc::LabelSelector proto message.
  void ToProto(rpc::LabelSelector *proto) const;

  // Convert the LabelSelector object back into a string map. Constraints on the same key
  // are joined with commas in the order they were added.
  google::protobuf::Map<std::string, std::string> ToStringMap() const;

  // Parse a label selector value and add one constraint for each expression in it. A
  // value holds one or more expressions separated by commas outside parentheses, such
  // as "in(a,b),!c". A node must satisfy every expression.
  void AddConstraint(const std::string &key, const std::string &value);

  void AddConstraint(LabelConstraint constraint);

  const std::vector<LabelConstraint> &GetConstraints() const { return constraints_; }

  std::string DebugString() const;

  // Parse a single expression: "v", "!v", "in(a,b)", "!in(a,b)", "exists()" or
  // "!exists()".
  std::pair<LabelSelectorOperator, absl::flat_hash_set<std::string>>
  ParseLabelSelectorValue(const std::string &key, const std::string &value);

  // Split a label selector value into its expressions at the commas outside
  // parentheses, so "in(a,b),!c" gives "in(a,b)" and "!c".
  static std::vector<std::string> SplitLabelSelectorValue(const std::string &value);

 private:
  std::vector<LabelConstraint> constraints_;
};

inline bool operator==(const LabelConstraint &lhs, const LabelConstraint &rhs) {
  return lhs.GetLabelKey() == rhs.GetLabelKey() &&
         lhs.GetOperator() == rhs.GetOperator() &&
         lhs.GetLabelValues() == rhs.GetLabelValues();
}

inline bool operator==(const LabelSelector &lhs, const LabelSelector &rhs) {
  return lhs.GetConstraints() == rhs.GetConstraints();
}

template <typename H>
H AbslHashValue(H h, const LabelConstraint &constraint) {
  // Hash the values set as a set, the way operator== above compares it. absl hashes its
  // unordered containers order-independently and mixes in the size.
  return H::combine(std::move(h),
                    constraint.GetLabelKey(),
                    static_cast<int>(constraint.GetOperator()),
                    constraint.GetLabelValues());
}

template <typename H>
H AbslHashValue(H h, const LabelSelector &label_selector) {
  return H::combine(std::move(h), label_selector.GetConstraints());
}

// The node IDs in every in() on the node ID label, minus those in any !in(). Returns
// nullopt when no in() names the node ID label.
inline std::optional<absl::flat_hash_set<std::string>> GetHardNodeAffinityValues(
    const LabelSelector &label_selector) {
  const std::string hard_affinity_key(kLabelKeyNodeID);
  std::optional<absl::flat_hash_set<std::string>> node_ids;
  absl::flat_hash_set<std::string> excluded_node_ids;

  for (const auto &constraint : label_selector.GetConstraints()) {
    if (constraint.GetLabelKey() != hard_affinity_key) {
      continue;
    }
    const auto &values = constraint.GetLabelValues();
    if (constraint.GetOperator() == LabelSelectorOperator::LABEL_IN) {
      if (!node_ids.has_value()) {
        node_ids = values;
        continue;
      }
      absl::flat_hash_set<std::string> in_both;
      for (const auto &node_id : *node_ids) {
        if (values.contains(node_id)) {
          in_both.insert(node_id);
        }
      }
      node_ids = std::move(in_both);
    } else if (constraint.GetOperator() == LabelSelectorOperator::LABEL_NOT_IN) {
      excluded_node_ids.insert(values.begin(), values.end());
    }
  }
  if (node_ids.has_value()) {
    for (const auto &node_id : excluded_node_ids) {
      node_ids->erase(node_id);
    }
  }
  return node_ids;
}

// True when an in() names node IDs, even if !in() excludes all of them, so the lease
// fails right away instead of waiting as infeasible.
inline bool HasHardNodeAffinity(const LabelSelector &label_selector) {
  const std::string hard_affinity_key(kLabelKeyNodeID);
  for (const auto &constraint : label_selector.GetConstraints()) {
    if (constraint.GetLabelKey() == hard_affinity_key &&
        constraint.GetOperator() == LabelSelectorOperator::LABEL_IN &&
        !constraint.GetLabelValues().empty()) {
      return true;
    }
  }
  return false;
}

}  // namespace ray
