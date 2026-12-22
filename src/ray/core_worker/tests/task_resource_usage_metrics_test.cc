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

#include "ray/core_worker/task_resource_usage_metrics.h"

#include <memory>
#include <string>
#include <utility>

#include "gtest/gtest.h"
#include "ray/observability/fake_metric.h"

namespace ray {
namespace core {

class TaskResourceUsageMetricsTest : public ::testing::Test {
 public:
  TaskResourceUsageMetricsTest() {
    auto make_fake = [](observability::FakeCounter **fake) {
      auto metric = std::make_unique<observability::FakeCounter>();
      *fake = metric.get();
      return metric;
    };
    metrics_ =
        std::make_unique<TaskResourceUsageMetrics>(make_fake(&avg_cpu_cores_),
                                                   make_fake(&peak_cpu_cores_),
                                                   make_fake(&memory_growth_bytes_),
                                                   make_fake(&peak_memory_bytes_),
                                                   make_fake(&gpu_utilization_percent_),
                                                   make_fake(&peak_gpu_memory_bytes_));
  }

  // The fakes add up the values recorded for each set of tags.
  observability::FakeCounter *avg_cpu_cores_;
  observability::FakeCounter *peak_cpu_cores_;
  observability::FakeCounter *memory_growth_bytes_;
  observability::FakeCounter *peak_memory_bytes_;
  observability::FakeCounter *gpu_utilization_percent_;
  observability::FakeCounter *peak_gpu_memory_bytes_;
  std::unique_ptr<TaskResourceUsageMetrics> metrics_;
};

TEST_F(TaskResourceUsageMetricsTest, RecordsEachFieldByTaskName) {
  rpc::TaskResourceUsage usage;
  usage.set_avg_cpu_cores(1.5);
  usage.set_peak_cpu_cores(4);
  usage.set_start_memory_bytes(100);
  usage.set_peak_memory_bytes(700);
  usage.set_gpu_utilization_percent(85);
  usage.set_start_gpu_memory_bytes(300);
  usage.set_peak_gpu_memory_bytes(900);
  metrics_->Add("f", usage);
  metrics_->Flush();

  using Values = decltype(avg_cpu_cores_->GetTagToValue());
  EXPECT_EQ(avg_cpu_cores_->GetTagToValue(), (Values{{{{"Name", "f"}}, 1.5}}));
  EXPECT_EQ(peak_cpu_cores_->GetTagToValue(), (Values{{{{"Name", "f"}}, 4}}));
  EXPECT_EQ(memory_growth_bytes_->GetTagToValue(), (Values{{{{"Name", "f"}}, 600}}));
  EXPECT_EQ(peak_memory_bytes_->GetTagToValue(), (Values{{{{"Name", "f"}}, 700}}));
  EXPECT_EQ(gpu_utilization_percent_->GetTagToValue(), (Values{{{{"Name", "f"}}, 85}}));
  EXPECT_EQ(peak_gpu_memory_bytes_->GetTagToValue(), (Values{{{{"Name", "f"}}, 900}}));
}

TEST_F(TaskResourceUsageMetricsTest, SkipsFieldsThatWereNotMeasured) {
  rpc::TaskResourceUsage usage;
  usage.set_avg_cpu_cores(1.5);
  metrics_->Add("f", usage);
  metrics_->Flush();

  EXPECT_EQ(avg_cpu_cores_->GetTagToValue().size(), 1);
  EXPECT_TRUE(peak_cpu_cores_->GetTagToValue().empty());
  EXPECT_TRUE(memory_growth_bytes_->GetTagToValue().empty());
  EXPECT_TRUE(peak_memory_bytes_->GetTagToValue().empty());
  EXPECT_TRUE(gpu_utilization_percent_->GetTagToValue().empty());
  EXPECT_TRUE(peak_gpu_memory_bytes_->GetTagToValue().empty());
}

TEST_F(TaskResourceUsageMetricsTest, LimitsTheNumberOfNames) {
  rpc::TaskResourceUsage usage;
  usage.set_avg_cpu_cores(1);
  const int num_names = TaskResourceUsageMetrics::kMaxNames + 50;
  for (int round = 0; round < 2; round++) {
    for (int i = 0; i < num_names; i++) {
      metrics_->Add("task_" + std::to_string(i), usage);
    }
  }
  metrics_->Flush();
  const auto values = avg_cpu_cores_->GetTagToValue();
  EXPECT_EQ(values.size(), TaskResourceUsageMetrics::kMaxNames + 1);
  // Names that were there first keep their own series.
  EXPECT_EQ(values.at({{"Name", "task_0"}}), 2);
  EXPECT_EQ(values.at({{"Name", TaskResourceUsageMetrics::kOtherName}}), 2 * 50);
}

TEST_F(TaskResourceUsageMetricsTest, RecordsInBatches) {
  rpc::TaskResourceUsage usage;
  usage.set_avg_cpu_cores(1);
  // The sum of the values recorded for f.
  const auto recorded = [this] {
    const auto tag_to_value = avg_cpu_cores_->GetTagToValue();
    return tag_to_value.empty() ? 0 : tag_to_value.at({{"Name", "f"}});
  };
  for (size_t i = 1; i < TaskResourceUsageMetrics::kBatchSize; i++) {
    metrics_->Add("f", usage);
  }
  EXPECT_EQ(recorded(), 0);
  metrics_->Add("f", usage);
  EXPECT_EQ(recorded(), TaskResourceUsageMetrics::kBatchSize);

  metrics_->Add("f", usage);
  metrics_->Flush();
  EXPECT_EQ(recorded(), TaskResourceUsageMetrics::kBatchSize + 1);
  metrics_->Flush();
  EXPECT_EQ(recorded(), TaskResourceUsageMetrics::kBatchSize + 1);
}

}  // namespace core
}  // namespace ray
