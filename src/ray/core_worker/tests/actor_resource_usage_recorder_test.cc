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

#include "ray/core_worker/actor_resource_usage_recorder.h"

#include <memory>
#include <optional>

#include "absl/time/time.h"
#include "gtest/gtest.h"
#include "ray/observability/fake_metric.h"

namespace ray {
namespace core {

class ActorResourceUsageRecorderTest : public ::testing::Test {
 public:
  ActorResourceUsageRecorderTest() {
    auto make_fake = [](observability::FakeCounter **fake) {
      auto metric = std::make_unique<observability::FakeCounter>();
      *fake = metric.get();
      return metric;
    };
    recorder_ =
        std::make_unique<ActorResourceUsageRecorder>(make_fake(&avg_cpu_cores_),
                                                     make_fake(&peak_cpu_cores_),
                                                     make_fake(&peak_memory_bytes_),
                                                     [this] { return usage_; });
  }

  /// Take samples 100 ms apart while the actor uses `cores` CPU cores.
  void RunFor(int64_t num_samples, double cores, int64_t memory_bytes) {
    for (int64_t i = 0; i < num_samples; i++) {
      usage_->time += absl::Milliseconds(100);
      usage_->cpu += absl::Milliseconds(100) * cores;
      usage_->memory_bytes = memory_bytes;
      recorder_->Sample();
    }
  }

  /// The sum of the values recorded for the class, or nullopt if there are none.
  static std::optional<double> Recorded(const observability::FakeCounter *metric) {
    const auto values = metric->GetTagToValue();
    if (values.empty()) {
      return std::nullopt;
    }
    EXPECT_EQ(values.size(), 1);
    return values.at({{"Name", "Model"}});
  }

  static constexpr int64_t kWindow = ActorResourceUsageRecorder::kSamplesPerWindow;
  std::optional<ProcessUsage> usage_ = ProcessUsage{
      /*time=*/absl::Seconds(1000),
      /*cpu=*/absl::Seconds(50),
      /*exited_children_cpu=*/absl::ZeroDuration(),
      /*exited_children_page_faults=*/0,
      /*disk_read_bytes=*/0,
      /*disk_write_bytes=*/0,
      /*has_unaccounted_children=*/false,
      /*memory_bytes=*/100,
  };
  // The fakes add up the values recorded for each set of tags.
  observability::FakeCounter *avg_cpu_cores_;
  observability::FakeCounter *peak_cpu_cores_;
  observability::FakeCounter *peak_memory_bytes_;
  std::unique_ptr<ActorResourceUsageRecorder> recorder_;
};

TEST_F(ActorResourceUsageRecorderTest, RecordsEachWindowWhileTheActorRuns) {
  recorder_->Start("Model");
  RunFor(kWindow - 1, /*cores=*/2, /*memory_bytes=*/500);
  EXPECT_FALSE(Recorded(avg_cpu_cores_).has_value());
  RunFor(1, /*cores=*/2, /*memory_bytes=*/500);
  EXPECT_NEAR(*Recorded(avg_cpu_cores_), 2, 1e-6);
  EXPECT_NEAR(*Recorded(peak_cpu_cores_), 2, 1e-6);
  EXPECT_EQ(Recorded(peak_memory_bytes_), 500);

  // The next window starts over, so the first one's peaks don't carry over.
  avg_cpu_cores_->Clear();
  peak_cpu_cores_->Clear();
  peak_memory_bytes_->Clear();
  RunFor(kWindow, /*cores=*/0.5, /*memory_bytes=*/300);
  EXPECT_NEAR(*Recorded(avg_cpu_cores_), 0.5, 1e-6);
  EXPECT_NEAR(*Recorded(peak_cpu_cores_), 0.5, 1e-6);
  // The window starts with the memory that the actor had at the end of the last one.
  EXPECT_EQ(Recorded(peak_memory_bytes_), 500);
}

TEST_F(ActorResourceUsageRecorderTest, LeavesOutNoCpuTimeBetweenWindows) {
  recorder_->Start("Model");
  RunFor(kWindow / 2, /*cores=*/4, /*memory_bytes=*/100);
  RunFor(kWindow / 2, /*cores=*/0, /*memory_bytes=*/100);
  RunFor(kWindow, /*cores=*/1, /*memory_bytes=*/100);
  RunFor(kWindow, /*cores=*/3, /*memory_bytes=*/100);
  // The windows' averages: 2, 1 and 3.
  EXPECT_NEAR(*Recorded(avg_cpu_cores_), 6, 1e-6);
}

TEST_F(ActorResourceUsageRecorderTest, StopRecordsTheLastWindowOnce) {
  recorder_->Start("Model");
  RunFor(20, /*cores=*/1, /*memory_bytes=*/900);
  recorder_->Stop();
  EXPECT_NEAR(*Recorded(avg_cpu_cores_), 1, 1e-6);
  EXPECT_EQ(Recorded(peak_memory_bytes_), 900);

  recorder_->Stop();
  RunFor(kWindow, /*cores=*/1, /*memory_bytes=*/900);
  EXPECT_NEAR(*Recorded(avg_cpu_cores_), 1, 1e-6);
  EXPECT_EQ(Recorded(peak_memory_bytes_), 900);
}

TEST_F(ActorResourceUsageRecorderTest, UsesTheLastPartOfTheClassName) {
  recorder_->Start("make_actor.<locals>.Model");
  RunFor(20, /*cores=*/1, /*memory_bytes=*/900);
  recorder_->Stop();
  EXPECT_NEAR(*Recorded(avg_cpu_cores_), 1, 1e-6);
}

TEST_F(ActorResourceUsageRecorderTest, RecordsNothingForAWorkerWithoutAnActor) {
  RunFor(kWindow, /*cores=*/1, /*memory_bytes=*/500);
  recorder_->Stop();
  EXPECT_FALSE(Recorded(avg_cpu_cores_).has_value());
  EXPECT_FALSE(Recorded(peak_memory_bytes_).has_value());
}

TEST_F(ActorResourceUsageRecorderTest, SkipsValuesThatCantBeMeasured) {
  recorder_->Start("Model");
  RunFor(10, /*cores=*/1, /*memory_bytes=*/100);
  // A child process runs and exits, and the samples don't cover its memory.
  usage_->exited_children_cpu += absl::Seconds(6);
  usage_->exited_children_page_faults += 100;
  RunFor(kWindow - 10, /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_NEAR(*Recorded(avg_cpu_cores_), 1.1, 1e-6);
  EXPECT_FALSE(Recorded(peak_cpu_cores_).has_value());
  EXPECT_FALSE(Recorded(peak_memory_bytes_).has_value());

  // The window after it has every value again.
  RunFor(kWindow, /*cores=*/1, /*memory_bytes=*/100);
  EXPECT_EQ(Recorded(peak_memory_bytes_), 100);
}

}  // namespace core
}  // namespace ray
