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

#include "ray/common/ray_config.h"

#include <cstdint>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "ray/common/grpc_util.h"
#include "ray/util/env.h"

namespace ray {
class RayConfigTest : public ::testing::Test {};

TEST_F(RayConfigTest, ConvertValueTrimsVectorElements) {
  const std::string type_string = "std::vector";
  const std::string input = "no_spaces, with spaces ";
  const std::vector<std::string> expected_output{"no_spaces", "with spaces"};
  auto output = ConvertValue<std::vector<std::string>>(type_string, input);
  ASSERT_EQ(output, expected_output);
}

TEST_F(RayConfigTest, ConvertValueBoolAcceptsExplicitValues) {
  EXPECT_TRUE(ConvertValue<bool>("bool", "true"));
  EXPECT_TRUE(ConvertValue<bool>("bool", "TRUE"));
  EXPECT_TRUE(ConvertValue<bool>("bool", "True"));
  EXPECT_TRUE(ConvertValue<bool>("bool", "1"));
  EXPECT_FALSE(ConvertValue<bool>("bool", "false"));
  EXPECT_FALSE(ConvertValue<bool>("bool", "FALSE"));
  EXPECT_FALSE(ConvertValue<bool>("bool", "False"));
  EXPECT_FALSE(ConvertValue<bool>("bool", "0"));
}

TEST_F(RayConfigTest, ConvertValueBoolRejectsMalformedValues) {
  EXPECT_DEATH(ConvertValue<bool>("bool", "yes"), "Cannot parse");
  EXPECT_DEATH(ConvertValue<bool>("bool", "on"), "Cannot parse");
  EXPECT_DEATH(ConvertValue<bool>("bool", "ture"), "Cannot parse");
  EXPECT_DEATH(ConvertValue<bool>("bool", "1 "), "Cannot parse");
}

TEST_F(RayConfigTest, ConvertValueUnsignedRejectsNegativeValues) {
  EXPECT_EQ(ConvertValue<uint32_t>("uint32_t", "250"), 250u);
  EXPECT_EQ(ConvertValue<uint32_t>("uint32_t", " 250"), 250u);
  EXPECT_DEATH(ConvertValue<uint32_t>("uint32_t", "-1"), "Cannot parse");
  EXPECT_DEATH(ConvertValue<uint32_t>("uint32_t", " -1"), "Cannot parse");
}

TEST_F(RayConfigTest, InitializeRereadsJobIdFromEnv) {
  SetEnv("RAY_JOB_ID", "01000000");
  RayConfig::instance().initialize("");
  EXPECT_EQ(RayConfig::instance().JOB_ID(), "01000000");

  SetEnv("RAY_JOB_ID", "02000000");
  RayConfig::instance().initialize("");
  EXPECT_EQ(RayConfig::instance().JOB_ID(), "02000000");

  UnsetEnv("RAY_JOB_ID");
  RayConfig::instance().initialize("");
  EXPECT_EQ(RayConfig::instance().JOB_ID(), "");
}

}  // namespace ray
