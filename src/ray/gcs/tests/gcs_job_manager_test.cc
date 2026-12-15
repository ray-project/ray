// Copyright 2020-2021 The Ray Authors.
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

#include "ray/gcs/gcs_job_manager.h"

#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "ray/common/test_utils.h"
#include "ray/core_worker_rpc_client/core_worker_client_pool.h"
#include "ray/core_worker_rpc_client/fake_core_worker_client.h"
#include "ray/gcs/fake_gcs_kv_manager.h"
#include "ray/gcs/gcs_kv_manager.h"
#include "ray/gcs/store_client/in_memory_store_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/observability/fake_ray_event_recorder.h"
#include "ray/pubsub/fake_publisher.h"
#include "ray/pubsub/gcs_publisher.h"
#include "ray/util/clock.h"

namespace ray {

// Fake core worker client whose NumPendingTasks reply reports a configurable
// number of running tasks.
class FakeCoreWorkerClientConfigurableRunningTasks : public rpc::FakeCoreWorkerClient {
 public:
  explicit FakeCoreWorkerClientConfigurableRunningTasks(int num_running_tasks)
      : num_running_tasks_(num_running_tasks) {}

  void NumPendingTasks(std::unique_ptr<rpc::NumPendingTasksRequest> request,
                       const rpc::ClientCallback<rpc::NumPendingTasksReply> &callback,
                       int64_t timeout_ms = -1) override {
    rpc::NumPendingTasksReply reply;
    reply.set_num_pending_tasks(num_running_tasks_);
    callback(Status::OK(), std::move(reply));
  }

 private:
  int num_running_tasks_;
};

class GcsJobManagerTest : public ::testing::Test {
 public:
  GcsJobManagerTest() : runtime_env_manager_(nullptr) {
    std::promise<bool> promise;
    thread_io_service_ = std::make_unique<std::thread>([this, &promise] {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_.get_executor());
      promise.set_value(true);
      io_service_.run();
    });
    (void)promise.get_future().get();

    gcs_publisher_ =
        std::make_unique<pubsub::GcsPublisher>(std::make_unique<pubsub::FakePublisher>());
    store_client_ = std::make_shared<gcs::InMemoryStoreClient>();
    gcs_table_storage_ = std::make_shared<gcs::GcsTableStorage>(store_client_);
    kv_ = std::make_unique<gcs::FakeInternalKV>();
    fake_kv_ = std::make_unique<gcs::FakeInternalKV>();
    function_manager_ = std::make_unique<gcs::GCSFunctionManager>(*kv_, io_service_);

    // Fake client pool which abuses the "address" argument to return a
    // CoreWorkerClient whose number of running tasks equal to the address port. This is
    // just for testing purposes.
    worker_client_pool_ =
        std::make_unique<rpc::CoreWorkerClientPool>([](const rpc::Address &address) {
          return std::make_shared<FakeCoreWorkerClientConfigurableRunningTasks>(
              address.port());
        });
    fake_ray_event_recorder_ = std::make_unique<observability::FakeRayEventRecorder>();
    gcs_job_manager_ =
        std::make_unique<gcs::GcsJobManager>(*gcs_table_storage_,
                                             *gcs_publisher_,
                                             runtime_env_manager_,
                                             *function_manager_,
                                             *fake_kv_,
                                             io_service_,
                                             *worker_client_pool_,
                                             *fake_ray_event_recorder_,
                                             "test_session_name",
                                             fake_running_job_gauge_,
                                             fake_finished_job_counter_,
                                             fake_job_duration_in_seconds_gauge_,
                                             clock_);
  }

  ~GcsJobManagerTest() {
    io_service_.stop();
    thread_io_service_->join();
  }

  std::unique_ptr<gcs::GcsJobManager> NewJobManager(ClockInterface &clock) {
    return std::make_unique<gcs::GcsJobManager>(*gcs_table_storage_,
                                                *gcs_publisher_,
                                                runtime_env_manager_,
                                                *function_manager_,
                                                *fake_kv_,
                                                io_service_,
                                                *worker_client_pool_,
                                                *fake_ray_event_recorder_,
                                                "test_session_name",
                                                fake_running_job_gauge_,
                                                fake_finished_job_counter_,
                                                fake_job_duration_in_seconds_gauge_,
                                                clock);
  }

  void AddJob(gcs::GcsJobManager &job_manager, const JobID &job_id) {
    rpc::AddJobReply reply;
    std::promise<bool> promise;
    job_manager.HandleAddJob(
        *GenAddJobRequest(job_id, "namespace_" + job_id.Hex()),
        &reply,
        [&promise](Status, std::function<void()>, std::function<void()>) {
          promise.set_value(true);
        });
    (void)promise.get_future().get();
  }

  void FinishJob(gcs::GcsJobManager &job_manager, const JobID &job_id) {
    rpc::MarkJobFinishedRequest request;
    request.set_job_id(job_id.Binary());
    rpc::MarkJobFinishedReply reply;
    std::promise<bool> promise;
    job_manager.HandleMarkJobFinished(
        request,
        &reply,
        [&promise](Status, std::function<void()>, std::function<void()>) {
          promise.set_value(true);
        });
    (void)promise.get_future().get();
  }

  void Evict(gcs::GcsJobManager &job_manager, absl::flat_hash_set<JobID> jobs_in_use) {
    io_service_.post(
        [&job_manager, jobs_in_use = std::move(jobs_in_use)]() {
          job_manager.EvictFinishedJobs([jobs_in_use] { return jobs_in_use; });
        },
        "GcsJobManagerTest.Evict");
  }

  std::vector<JobID> StoredJobIds() {
    std::promise<std::vector<JobID>> promise;
    gcs_table_storage_->JobTable().GetAll(
        {[&promise](absl::flat_hash_map<JobID, rpc::JobTableData> &&result) {
           std::vector<JobID> job_ids;
           for (const auto &[job_id, _] : result) {
             job_ids.push_back(job_id);
           }
           std::sort(job_ids.begin(), job_ids.end(), [](JobID a, JobID b) {
             return a.ToInt() < b.ToInt();
           });
           promise.set_value(std::move(job_ids));
         },
         io_service_});
    return promise.get_future().get();
  }

  bool StoredJobsBecome(const std::vector<JobID> &expected) {
    return WaitForCondition([&] { return StoredJobIds() == expected; }, 5000);
  }

 protected:
  instrumented_io_context io_service_;
  std::unique_ptr<std::thread> thread_io_service_;
  std::shared_ptr<gcs::StoreClient> store_client_;
  std::shared_ptr<gcs::GcsTableStorage> gcs_table_storage_;
  std::shared_ptr<pubsub::GcsPublisher> gcs_publisher_;
  std::unique_ptr<gcs::GCSFunctionManager> function_manager_;
  std::unique_ptr<gcs::FakeInternalKV> kv_;
  std::unique_ptr<gcs::FakeInternalKV> fake_kv_;
  std::unique_ptr<rpc::CoreWorkerClientPool> worker_client_pool_;
  RuntimeEnvManager runtime_env_manager_;
  const std::chrono::milliseconds timeout_ms_{5000};
  std::unique_ptr<gcs::GcsJobManager> gcs_job_manager_;
  std::unique_ptr<observability::FakeRayEventRecorder> fake_ray_event_recorder_;

  // Fake metrics for testing
  ray::observability::FakeGauge fake_running_job_gauge_;
  ray::observability::FakeCounter fake_finished_job_counter_;
  ray::observability::FakeGauge fake_job_duration_in_seconds_gauge_;
  Clock clock_;
};

TEST_F(GcsJobManagerTest, TestFakeInternalKV) {
  fake_kv_->Put(
      "ns", "key", "value", /*overwrite=*/true, /*callback=*/{[](auto) {}, io_service_});
  fake_kv_->Get(
      "ns",
      "key",
      {[](std::optional<std::string> v) { ASSERT_EQ(v.value(), "value"); }, io_service_});
  fake_kv_->Put("ns",
                "key2",
                "value2",
                /*overwrite=*/true,
                /*callback=*/{[](auto) {}, io_service_});

  fake_kv_->MultiGet("ns",
                     {"key", "key2"},
                     {[](const absl::flat_hash_map<std::string, std::string> &result) {
                        ASSERT_EQ(result.size(), 2);
                        ASSERT_EQ(result.at("key"), "value");
                        ASSERT_EQ(result.at("key2"), "value2");
                      },
                      io_service_});
}

TEST_F(GcsJobManagerTest, TestIsRunningTasks) {
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager_->Initialize(/*init_data=*/gcs_init_data);

  // Add 100 jobs. Job i should have i running tasks.
  int num_jobs = 100;
  for (int i = 0; i < num_jobs; ++i) {
    auto job_id = JobID::FromInt(i);
    // Create an address with port equal to the number of running tasks. We use the mock
    // client factory to create a core worker client with number of running tasks
    // equal to the address port.
    rpc::Address address;
    // Set the number of running tasks to 0 for even jobs and i for odd jobs.
    int num_running_tasks = i % 2 == 0 ? 0 : i;
    address.set_port(num_running_tasks);

    // Populate other fields, the value is not important.
    address.set_node_id(NodeID::FromRandom().Binary());
    address.set_ip_address("123.456.7.8");
    address.set_worker_id(WorkerID::FromRandom().Binary());

    auto add_job_request =
        GenAddJobRequest(job_id, std::to_string(i), std::to_string(i), address);
    rpc::AddJobReply empty_reply;
    std::promise<bool> promise;
    gcs_job_manager_->HandleAddJob(
        *add_job_request,
        &empty_reply,
        [&promise](Status, std::function<void()>, std::function<void()>) {
          promise.set_value(true);
        });
    (void)promise.get_future().get();
  }

  // Get all jobs.
  rpc::GetAllJobInfoRequest all_job_info_request;
  rpc::GetAllJobInfoReply all_job_info_reply;
  std::promise<bool> all_job_info_promise;

  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request,
      &all_job_info_reply,
      [&all_job_info_promise](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise.set_value(true);
      });
  (void)all_job_info_promise.get_future().get();

  ASSERT_EQ(all_job_info_reply.job_info_list().size(), num_jobs);

  // Check that the is_running_tasks field is correct for each job.
  for (int i = 0; i < num_jobs; ++i) {
    auto job_info = all_job_info_reply.job_info_list(i);
    int job_id = JobID::FromBinary(job_info.job_id()).ToInt();
    ASSERT_EQ(job_info.is_running_tasks(), job_id % 2 != 0);
  }

  gcs_job_manager_->RecordMetrics();
  auto running_tag_to_value = fake_running_job_gauge_.GetTagToValue();
  ASSERT_EQ(running_tag_to_value.size(), 1);
  ASSERT_EQ(running_tag_to_value.begin()->second, num_jobs);
  auto job_duration_tag_to_value = fake_job_duration_in_seconds_gauge_.GetTagToValue();
  ASSERT_EQ(job_duration_tag_to_value.size(), num_jobs);
  auto finished_tag_to_value = fake_finished_job_counter_.GetTagToValue();
  ASSERT_EQ(finished_tag_to_value.size(), 1);
  ASSERT_EQ(finished_tag_to_value.begin()->second, 0);
}

TEST_F(GcsJobManagerTest, TestGetAllJobInfo) {
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager_->Initialize(/*init_data=*/gcs_init_data);

  // Add 100 jobs.
  for (int i = 0; i < 100; ++i) {
    auto job_id = JobID::FromInt(i);
    auto add_job_request = GenAddJobRequest(job_id, "namespace_" + std::to_string(i));
    rpc::AddJobReply empty_reply;
    std::promise<bool> promise;
    gcs_job_manager_->HandleAddJob(
        *add_job_request,
        &empty_reply,
        [&promise](Status, std::function<void()>, std::function<void()>) {
          promise.set_value(true);
        });
    (void)promise.get_future().get();
  }

  // Get all jobs.
  rpc::GetAllJobInfoRequest all_job_info_request;
  rpc::GetAllJobInfoReply all_job_info_reply;
  std::promise<bool> all_job_info_promise;

  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request,
      &all_job_info_reply,
      [&all_job_info_promise](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise.set_value(true);
      });
  (void)all_job_info_promise.get_future().get();

  ASSERT_EQ(all_job_info_reply.job_info_list().size(), 100);

  // Add a job with a submission id (simulate a job being "submitted via the Ray Job
  // API.")
  auto job_api_job_id = JobID::FromInt(100);
  std::string submission_id = "submission_id_100";
  auto add_job_request = GenAddJobRequest(job_api_job_id, "namespace_100", submission_id);
  rpc::AddJobReply empty_reply;
  std::promise<bool> promise;
  gcs_job_manager_->HandleAddJob(
      *add_job_request,
      &empty_reply,
      [&promise](Status, std::function<void()>, std::function<void()>) {
        promise.set_value(true);
      });
  (void)promise.get_future().get();

  // Manually put sample JobInfo for that job into the internal kv.
  // This is ordinarily done in Python by the Ray Job API.
  std::string job_info_json = R"(
    {
      "status": "PENDING",
      "entrypoint": "echo hi",
      "entrypoint_num_cpus": 1,
      "entrypoint_num_gpus": 1,
      "entrypoint_resources": {
        "Custom": 1
      },
      "runtime_env_json": "{\"pip\": [\"pkg\"]}"
    }
  )";

  std::promise<bool> kv_promise;
  fake_kv_->Put("job",
                gcs::JobDataKey(submission_id),
                job_info_json,
                /*overwrite=*/true,
                {[&kv_promise](auto) { kv_promise.set_value(true); }, io_service_});
  (void)kv_promise.get_future().get();

  // Get all job info again.
  rpc::GetAllJobInfoRequest all_job_info_request2;
  rpc::GetAllJobInfoReply all_job_info_reply2;
  std::promise<bool> all_job_info_promise2;

  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request2,
      &all_job_info_reply2,
      [&all_job_info_promise2](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise2.set_value(true);
      });
  (void)all_job_info_promise2.get_future().get();

  ASSERT_EQ(all_job_info_reply2.job_info_list().size(), 101);

  // From the reply, get the job info for the job "submitted via the Ray Job API."
  rpc::JobTableData job_table_data_for_api_job;
  for (auto job_info : all_job_info_reply2.job_info_list()) {
    if (job_info.job_id() == job_api_job_id.Binary()) {
      job_table_data_for_api_job = job_info;
      break;
    }
  }

  // Verify the contents of the job info proto from the reply.
  auto job_info = job_table_data_for_api_job.job_info();
  ASSERT_EQ(job_info.status(), "PENDING");
  ASSERT_EQ(job_info.entrypoint(), "echo hi");
  ASSERT_EQ(job_info.entrypoint_num_cpus(), 1);
  ASSERT_EQ(job_info.entrypoint_num_gpus(), 1);
  ASSERT_EQ(job_info.entrypoint_resources().size(), 1);
  ASSERT_EQ(job_info.entrypoint_resources().at("Custom"), 1);
  ASSERT_EQ(job_info.runtime_env_json(), "{\"pip\": [\"pkg\"]}");

  // Manually overwrite with bad JobInfo JSON to test error handling on parse.
  job_info_json = R"(
    {
      "status": "PENDING",
      "entrypoint": "echo hi",
      "not_a_real_field": 1
    }
  )";

  std::promise<bool> kv_promise2;
  fake_kv_->Put("job",
                gcs::JobDataKey(submission_id),
                job_info_json,
                /*overwrite=*/true,
                {[&kv_promise2](auto) { kv_promise2.set_value(true); }, io_service_});
  (void)kv_promise2.get_future().get();

  // Get all job info again.
  rpc::GetAllJobInfoRequest all_job_info_request3;
  rpc::GetAllJobInfoReply all_job_info_reply3;
  std::promise<bool> all_job_info_promise3;

  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request3,
      &all_job_info_reply3,
      [&all_job_info_promise3](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise3.set_value(true);
      });

  // Make sure the GCS didn't hang or crash.
  (void)all_job_info_promise3.get_future().get();

  // Add another job with the *same* submission ID. This can happen if the entrypoint
  // script calls ray.init() multiple times.
  auto job_id2 = JobID::FromInt(2);
  auto add_job_request2 = GenAddJobRequest(job_id2, "namespace_100", submission_id);
  std::promise<bool> promise4;
  gcs_job_manager_->HandleAddJob(
      *add_job_request2,
      &empty_reply,
      [&promise4](Status, std::function<void()>, std::function<void()>) {
        promise4.set_value(true);
      });
  (void)promise4.get_future().get();

  // Get all job info again.
  rpc::GetAllJobInfoRequest all_job_info_request4;
  rpc::GetAllJobInfoReply all_job_info_reply4;
  std::promise<bool> all_job_info_promise4;

  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request4,
      &all_job_info_reply4,
      [&all_job_info_promise4](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise4.set_value(true);
      });
  (void)all_job_info_promise4.get_future().get();

  ASSERT_EQ(all_job_info_reply4.job_info_list().size(), 101);
}

TEST_F(GcsJobManagerTest, TestGetAllJobInfoWithFilter) {
  auto job_id1 = JobID::FromInt(1);
  auto job_id2 = JobID::FromInt(2);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager_->Initialize(/*init_data=*/gcs_init_data);

  rpc::AddJobReply empty_reply;
  std::promise<bool> promise1;
  std::promise<bool> promise2;

  auto add_job_request1 = GenAddJobRequest(job_id1, "namespace_1", "submission_1");
  gcs_job_manager_->HandleAddJob(
      *add_job_request1,
      &empty_reply,
      [&promise1](Status, std::function<void()>, std::function<void()>) {
        promise1.set_value(true);
      });
  (void)promise1.get_future().get();

  auto add_job_request2 = GenAddJobRequest(job_id2, "namespace_2", "submission_2");
  gcs_job_manager_->HandleAddJob(
      *add_job_request2,
      &empty_reply,
      [&promise2](Status, std::function<void()>, std::function<void()>) {
        promise2.set_value(true);
      });
  (void)promise2.get_future().get();

  // Get all jobs with job_id filter.
  rpc::GetAllJobInfoRequest all_job_info_request;
  rpc::GetAllJobInfoReply all_job_info_reply;
  std::promise<bool> all_job_info_promise;

  all_job_info_request.set_job_or_submission_id(job_id2.Hex());
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request,
      &all_job_info_reply,
      [&all_job_info_promise](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise.set_value(true);
      });
  (void)all_job_info_promise.get_future().get();
  ASSERT_EQ(all_job_info_reply.job_info_list().size(), 1);
  ASSERT_EQ(all_job_info_reply.job_info_list(0).job_id(), job_id2.Binary());

  // Get all jobs with job_submission_id filter.
  rpc::GetAllJobInfoRequest all_job_info_request2;
  rpc::GetAllJobInfoReply all_job_info_reply2;
  std::promise<bool> all_job_info_promise2;

  all_job_info_request2.set_job_or_submission_id("submission_1");
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request2,
      &all_job_info_reply2,
      [&all_job_info_promise2](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise2.set_value(true);
      });
  (void)all_job_info_promise2.get_future().get();
  ASSERT_EQ(all_job_info_reply2.job_info_list().size(), 1);
  ASSERT_EQ(all_job_info_reply2.job_info_list(0).job_id(), job_id1.Binary());

  // Get all jobs with mismatched filter.
  rpc::GetAllJobInfoRequest all_job_info_request3;
  rpc::GetAllJobInfoReply all_job_info_reply3;
  std::promise<bool> all_job_info_promise3;

  all_job_info_request3.set_job_or_submission_id("does_not_exist");
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request3,
      &all_job_info_reply3,
      [&all_job_info_promise3](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise3.set_value(true);
      });
  (void)all_job_info_promise3.get_future().get();
  ASSERT_EQ(all_job_info_reply3.job_info_list().size(), 0);
}

TEST_F(GcsJobManagerTest, TestGetAllJobInfoWithLimit) {
  auto job_id1 = JobID::FromInt(1);
  auto job_id2 = JobID::FromInt(2);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager_->Initialize(/*init_data=*/gcs_init_data);

  rpc::AddJobReply empty_reply;
  std::promise<bool> promise1;
  std::promise<bool> promise2;

  auto add_job_request1 = GenAddJobRequest(job_id1, "namespace_1");
  gcs_job_manager_->HandleAddJob(
      *add_job_request1,
      &empty_reply,
      [&promise1](Status, std::function<void()>, std::function<void()>) {
        promise1.set_value(true);
      });
  (void)promise1.get_future().get();

  auto add_job_request2 = GenAddJobRequest(job_id2, "namespace_2");
  gcs_job_manager_->HandleAddJob(
      *add_job_request2,
      &empty_reply,
      [&promise2](Status, std::function<void()>, std::function<void()>) {
        promise2.set_value(true);
      });
  (void)promise2.get_future().get();

  // Get all jobs with limit.
  rpc::GetAllJobInfoRequest all_job_info_request;
  rpc::GetAllJobInfoReply all_job_info_reply;
  std::promise<bool> all_job_info_promise;

  all_job_info_request.set_limit(1);
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request,
      &all_job_info_reply,
      [&all_job_info_promise](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise.set_value(true);
      });
  (void)all_job_info_promise.get_future().get();

  ASSERT_EQ(all_job_info_reply.job_info_list().size(), 1);

  // Test edge case of limit=0.
  rpc::GetAllJobInfoRequest all_job_info_request2;
  rpc::GetAllJobInfoReply all_job_info_reply2;
  std::promise<bool> all_job_info_promise2;

  all_job_info_request2.set_limit(0);
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request2,
      &all_job_info_reply2,
      [&all_job_info_promise2](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise2.set_value(true);
      });
  (void)all_job_info_promise2.get_future().get();

  ASSERT_EQ(all_job_info_reply2.job_info_list().size(), 0);

  // Test get all jobs with limit larger than the number of jobs.
  rpc::GetAllJobInfoRequest all_job_info_request3;
  rpc::GetAllJobInfoReply all_job_info_reply3;
  std::promise<bool> all_job_info_promise3;

  all_job_info_request3.set_limit(100);
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request3,
      &all_job_info_reply3,
      [&all_job_info_promise3](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise3.set_value(true);
      });
  (void)all_job_info_promise3.get_future().get();

  ASSERT_EQ(all_job_info_reply3.job_info_list().size(), 2);

  // Test get all jobs with limit -1. Should fail validation.
  rpc::GetAllJobInfoRequest all_job_info_request4;
  rpc::GetAllJobInfoReply all_job_info_reply4;
  std::promise<bool> all_job_info_promise4;

  all_job_info_request4.set_limit(-1);
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request4,
      &all_job_info_reply4,
      [&all_job_info_promise4](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise4.set_value(true);
      });
  (void)all_job_info_promise4.get_future().get();

  // Check that the reply has the invalid status.
  ASSERT_EQ(all_job_info_reply4.status().code(), (int)StatusCode::Invalid);
  // Check that the reply has the correct error message.
  ASSERT_EQ(all_job_info_reply4.status().message(), "Invalid limit");
}

TEST_F(GcsJobManagerTest, TestGetJobConfig) {
  auto job_id1 = JobID::FromInt(1);
  auto job_id2 = JobID::FromInt(2);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager_->Initialize(/*init_data=*/gcs_init_data);

  rpc::AddJobReply empty_reply;
  std::promise<bool> promise1;
  std::promise<bool> promise2;

  auto add_job_request1 = GenAddJobRequest(job_id1, "namespace_1");
  gcs_job_manager_->HandleAddJob(
      *add_job_request1,
      &empty_reply,
      [&promise1](Status, std::function<void()>, std::function<void()>) {
        promise1.set_value(true);
      });
  (void)promise1.get_future().get();

  auto add_job_request2 = GenAddJobRequest(job_id2, "namespace_2");
  gcs_job_manager_->HandleAddJob(
      *add_job_request2,
      &empty_reply,
      [&promise2](Status, std::function<void()>, std::function<void()>) {
        promise2.set_value(true);
      });
  (void)promise2.get_future().get();

  auto job_config1 = gcs_job_manager_->GetJobConfig(job_id1);
  ASSERT_EQ("namespace_1", job_config1->ray_namespace());

  auto job_config2 = gcs_job_manager_->GetJobConfig(job_id2);
  ASSERT_EQ("namespace_2", job_config2->ray_namespace());
}

TEST_F(GcsJobManagerTest, TestPreserveDriverInfo) {
  auto job_id = JobID::FromInt(1);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager_->Initialize(/*init_data=*/gcs_init_data);
  auto add_job_request = GenAddJobRequest(job_id, "namespace");

  rpc::Address address;
  address.set_ip_address("10.0.0.1");
  address.set_port(8264);
  address.set_node_id(NodeID::FromRandom().Binary());
  address.set_worker_id(WorkerID::FromRandom().Binary());
  add_job_request->mutable_data()->set_driver_ip_address("10.0.0.1");
  add_job_request->mutable_data()->mutable_driver_address()->CopyFrom(address);

  add_job_request->mutable_data()->set_driver_pid(8264);

  rpc::AddJobReply empty_reply;
  std::promise<bool> promise;

  gcs_job_manager_->HandleAddJob(
      *add_job_request,
      &empty_reply,
      [&promise](Status, std::function<void()>, std::function<void()>) {
        promise.set_value(true);
      });
  (void)promise.get_future().get();

  rpc::MarkJobFinishedRequest job_finished_request;
  rpc::MarkJobFinishedReply job_finished_reply;
  std::promise<bool> job_finished_promise;

  job_finished_request.set_job_id(JobID::FromInt(1).Binary());

  gcs_job_manager_->HandleMarkJobFinished(
      job_finished_request,
      &job_finished_reply,
      [&job_finished_promise](Status, std::function<void()>, std::function<void()>) {
        job_finished_promise.set_value(true);
      });
  (void)job_finished_promise.get_future().get();

  rpc::GetAllJobInfoRequest all_job_info_request;
  rpc::GetAllJobInfoReply all_job_info_reply;
  std::promise<bool> all_job_info_promise;

  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request,
      &all_job_info_reply,
      [&all_job_info_promise](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise.set_value(true);
      });
  (void)all_job_info_promise.get_future().get();

  ASSERT_EQ(all_job_info_reply.job_info_list().size(), 1);
  rpc::JobTableData data = all_job_info_reply.job_info_list().Get(0);
  ASSERT_EQ(data.driver_address().ip_address(), "10.0.0.1");
  ASSERT_EQ(data.driver_ip_address(), "10.0.0.1");
  ASSERT_EQ(data.driver_pid(), 8264);
}

TEST_F(GcsJobManagerTest, TestMarkJobFinishedIdempotency) {
  // Test that MarkJobFinished can be called multiple times with the same job ID
  // without crashing, simulating network retries.
  gcs::GcsJobManager gcs_job_manager(*gcs_table_storage_,
                                     *gcs_publisher_,
                                     runtime_env_manager_,
                                     *function_manager_,
                                     *fake_kv_,
                                     io_service_,
                                     *worker_client_pool_,
                                     *fake_ray_event_recorder_,
                                     "test_session_name",
                                     fake_running_job_gauge_,
                                     fake_finished_job_counter_,
                                     fake_job_duration_in_seconds_gauge_,
                                     clock_);

  auto job_id = JobID::FromInt(1);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager.Initialize(/*init_data=*/gcs_init_data);

  // Add a job first
  auto add_job_request = GenAddJobRequest(job_id, "namespace");
  rpc::AddJobReply add_job_reply;
  std::promise<bool> add_promise;
  gcs_job_manager.HandleAddJob(
      *add_job_request,
      &add_job_reply,
      [&add_promise](Status, std::function<void()>, std::function<void()>) {
        add_promise.set_value(true);
      });
  (void)add_promise.get_future().get();

  // Call MarkJobFinished multiple times to simulate retry scenarios
  rpc::MarkJobFinishedRequest job_finished_request;
  job_finished_request.set_job_id(job_id.Binary());

  // First call - should succeed
  {
    rpc::MarkJobFinishedReply job_finished_reply;
    std::promise<bool> promise;
    gcs_job_manager.HandleMarkJobFinished(
        job_finished_request,
        &job_finished_reply,
        [&promise](Status status, std::function<void()>, std::function<void()>) {
          EXPECT_TRUE(status.ok());
          promise.set_value(true);
        });
    (void)promise.get_future().get();
  }

  // Second call - should handle gracefully (idempotent)
  {
    rpc::MarkJobFinishedReply job_finished_reply;
    std::promise<bool> promise;
    gcs_job_manager.HandleMarkJobFinished(
        job_finished_request,
        &job_finished_reply,
        [&promise](Status status, std::function<void()>, std::function<void()>) {
          EXPECT_TRUE(status.ok());
          promise.set_value(true);
        });
    (void)promise.get_future().get();
  }

  // Third call - should still handle gracefully
  {
    rpc::MarkJobFinishedReply job_finished_reply;
    std::promise<bool> promise;
    gcs_job_manager.HandleMarkJobFinished(
        job_finished_request,
        &job_finished_reply,
        [&promise](Status status, std::function<void()>, std::function<void()>) {
          EXPECT_TRUE(status.ok());
          promise.set_value(true);
        });
    (void)promise.get_future().get();
  }

  // Verify job is still marked as finished correctly
  rpc::GetAllJobInfoRequest all_job_info_request;
  rpc::GetAllJobInfoReply all_job_info_reply;
  std::promise<bool> get_promise;
  gcs_job_manager.HandleGetAllJobInfo(
      all_job_info_request,
      &all_job_info_reply,
      [&get_promise](Status, std::function<void()>, std::function<void()>) {
        get_promise.set_value(true);
      });
  (void)get_promise.get_future().get();

  ASSERT_EQ(all_job_info_reply.job_info_list_size(), 1);
  auto job_table_data = all_job_info_reply.job_info_list(0);
  ASSERT_TRUE(job_table_data.is_dead());

  gcs_job_manager.RecordMetrics();
  auto tag_to_value = fake_finished_job_counter_.GetTagToValue();
  ASSERT_EQ(tag_to_value.size(), 1);
  ASSERT_EQ(tag_to_value.begin()->second, 1);
}

TEST_F(GcsJobManagerTest, TestNodeFailure) {
  auto job_id1 = JobID::FromInt(1);
  auto job_id2 = JobID::FromInt(2);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  gcs_job_manager_->Initialize(/*init_data=*/gcs_init_data);

  rpc::AddJobReply empty_reply;
  std::promise<bool> promise1;
  std::promise<bool> promise2;

  auto add_job_request1 = GenAddJobRequest(job_id1, "namespace_1");
  gcs_job_manager_->HandleAddJob(
      *add_job_request1,
      &empty_reply,
      [&promise1](Status, std::function<void()>, std::function<void()>) {
        promise1.set_value(true);
      });
  (void)promise1.get_future().get();

  auto add_job_request2 = GenAddJobRequest(job_id2, "namespace_2");
  gcs_job_manager_->HandleAddJob(
      *add_job_request2,
      &empty_reply,
      [&promise2](Status, std::function<void()>, std::function<void()>) {
        promise2.set_value(true);
      });
  (void)promise2.get_future().get();

  rpc::GetAllJobInfoRequest all_job_info_request;
  rpc::GetAllJobInfoReply all_job_info_reply;
  std::promise<bool> all_job_info_promise;

  // Check if all job are not dead
  gcs_job_manager_->HandleGetAllJobInfo(
      all_job_info_request,
      &all_job_info_reply,
      [&all_job_info_promise](Status, std::function<void()>, std::function<void()>) {
        all_job_info_promise.set_value(true);
      });
  (void)all_job_info_promise.get_future().get();
  for (auto job_info : all_job_info_reply.job_info_list()) {
    ASSERT_TRUE(!job_info.is_dead());
  }

  // Remove node and then check that the job is dead.
  auto address = all_job_info_reply.job_info_list().Get(0).driver_address();
  auto node_id = NodeID::FromBinary(address.node_id());
  gcs_job_manager_->OnNodeDead(node_id);

  // Test get all jobs and check if killed node jobs marked as finished
  auto condition = [this, node_id]() -> bool {
    rpc::GetAllJobInfoRequest all_job_info_request2;
    rpc::GetAllJobInfoReply all_job_info_reply2;
    std::promise<bool> all_job_info_promise2;
    gcs_job_manager_->HandleGetAllJobInfo(
        all_job_info_request2,
        &all_job_info_reply2,
        [&all_job_info_promise2](Status, std::function<void()>, std::function<void()>) {
          all_job_info_promise2.set_value(true);
        });
    (void)all_job_info_promise2.get_future().get();

    bool job_condition = true;
    // job1 from the current node should dead, while job2 is still alive
    for (auto job_info : all_job_info_reply2.job_info_list()) {
      auto job_node_id = NodeID::FromBinary(job_info.driver_address().node_id());
      job_condition = job_condition && (job_info.is_dead() == (job_node_id == node_id));
    }
    return job_condition;
  };

  EXPECT_TRUE(WaitForCondition(condition, 2000));
}

TEST_F(GcsJobManagerTest, TestEvictsOldestFinishedJobsBeyondLimit) {
  RayConfig::instance().initialize(R"({"maximum_gcs_finished_job_cached_count": 2})");
  FakeClock clock;
  auto job_manager = NewJobManager(clock);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  job_manager->Initialize(gcs_init_data);

  for (int i = 1; i <= 5; ++i) {
    AddJob(*job_manager, JobID::FromInt(i));
  }
  // Finish jobs 4, 1, 3, 2 in that order: eviction follows end time, not job id.
  for (int i : {4, 1, 3, 2}) {
    FinishJob(*job_manager, JobID::FromInt(i));
    clock.AdvanceTime(absl::Seconds(1));
  }

  Evict(*job_manager, {});

  // The two newest finished jobs stay, and running job 5 does not count toward the limit.
  EXPECT_TRUE(
      StoredJobsBecome({JobID::FromInt(2), JobID::FromInt(3), JobID::FromInt(5)}));
  EXPECT_EQ(job_manager->GetJobConfig(JobID::FromInt(3))->ray_namespace(),
            "namespace_" + JobID::FromInt(3).Hex());
  // An evicted job has no config, so late requests for it are rejected.
  EXPECT_EQ(job_manager->GetJobConfig(JobID::FromInt(4)), nullptr);
}

TEST_F(GcsJobManagerTest, TestKeepsFinishedJobsThatAreInUse) {
  RayConfig::instance().initialize(R"({"maximum_gcs_finished_job_cached_count": 0})");
  FakeClock clock;
  auto job_manager = NewJobManager(clock);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  job_manager->Initialize(gcs_init_data);

  const auto detached_actor_job = JobID::FromInt(1);
  const auto plain_job = JobID::FromInt(2);
  for (const auto &job_id : {detached_actor_job, plain_job}) {
    AddJob(*job_manager, job_id);
    FinishJob(*job_manager, job_id);
  }

  // Job 1 still has a live detached actor, so a placement group it creates later must
  // resolve the job's namespace.
  Evict(*job_manager, {detached_actor_job});
  EXPECT_TRUE(StoredJobsBecome({detached_actor_job}));
  EXPECT_EQ(job_manager->GetJobConfig(detached_actor_job)->ray_namespace(),
            "namespace_" + detached_actor_job.Hex());

  // Once the actor is gone the job goes too.
  Evict(*job_manager, {});
  EXPECT_TRUE(StoredJobsBecome({}));
  EXPECT_EQ(job_manager->GetJobConfig(detached_actor_job), nullptr);
}

TEST_F(GcsJobManagerTest, TestEnforcesLimitOnJobsRecoveredAfterRestart) {
  // Finished jobs written by an earlier GCS, which kept more of them than the limit
  // now configured.
  for (int i = 1; i <= 4; ++i) {
    rpc::JobTableData job_data;
    job_data.set_job_id(JobID::FromInt(i).Binary());
    job_data.set_is_dead(true);
    job_data.set_end_time(i * 1000);
    std::promise<bool> promise;
    gcs_table_storage_->JobTable().Put(
        JobID::FromInt(i),
        job_data,
        {[&promise](Status status) { promise.set_value(status.ok()); }, io_service_});
    ASSERT_TRUE(promise.get_future().get());
  }
  RayConfig::instance().initialize(
      R"({"maximum_gcs_finished_job_cached_count": 1,
          "maximum_gcs_deletion_batch_size": 2})");

  FakeClock clock;
  auto job_manager = NewJobManager(clock);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  std::promise<void> loaded;
  gcs_init_data.AsyncLoad({[&loaded] { loaded.set_value(); }, io_service_});
  loaded.get_future().get();
  job_manager->Initialize(gcs_init_data);

  // Three jobs over the limit with a batch size of two: the pass keeps deleting until
  // only the newest finished job is left.
  Evict(*job_manager, {});
  EXPECT_TRUE(StoredJobsBecome({JobID::FromInt(4)}));
}

TEST_F(GcsJobManagerTest, TestHidesConfigsWhileTheirDeleteIsInFlight) {
  RayConfig::instance().initialize(R"({"maximum_gcs_finished_job_cached_count": 0})");
  FakeClock clock;
  auto job_manager = NewJobManager(clock);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  job_manager->Initialize(gcs_init_data);
  const auto job_id = JobID::FromInt(1);
  AddJob(*job_manager, job_id);
  FinishJob(*job_manager, job_id);

  // The delete completes on a later turn of the io_context, so this lookup runs while it
  // is in flight: a late actor or placement group request for the job must already be
  // rejected.
  std::promise<bool> config_hidden;
  io_service_.post(
      [&] {
        job_manager->EvictFinishedJobs([] { return absl::flat_hash_set<JobID>(); });
        config_hidden.set_value(job_manager->GetJobConfig(job_id) == nullptr);
      },
      "GcsJobManagerTest.EvictAndLookUp");
  EXPECT_TRUE(config_hidden.get_future().get());
  EXPECT_TRUE(StoredJobsBecome({}));
}

TEST_F(GcsJobManagerTest, TestChecksJobsInUseForEveryBatch) {
  RayConfig::instance().initialize(
      R"({"maximum_gcs_finished_job_cached_count": 0,
          "maximum_gcs_deletion_batch_size": 1})");
  FakeClock clock;
  auto job_manager = NewJobManager(clock);
  gcs::GcsInitData gcs_init_data(*gcs_table_storage_);
  job_manager->Initialize(gcs_init_data);
  for (int i = 1; i <= 3; ++i) {
    AddJob(*job_manager, JobID::FromInt(i));
    FinishJob(*job_manager, JobID::FromInt(i));
    clock.AdvanceTime(absl::Seconds(1));
  }

  // Job 2 gets a live actor after the first batch was picked, e.g. from a registration
  // that was already queued: the later batches must see it.
  int batches = 0;
  io_service_.post(
      [&] {
        job_manager->EvictFinishedJobs([&batches] {
          return ++batches == 1 ? absl::flat_hash_set<JobID>()
                                : absl::flat_hash_set<JobID>{JobID::FromInt(2)};
        });
      },
      "GcsJobManagerTest.EvictWithChangingJobsInUse");

  EXPECT_TRUE(StoredJobsBecome({JobID::FromInt(2)}));
  EXPECT_EQ(job_manager->GetJobConfig(JobID::FromInt(2))->ray_namespace(),
            "namespace_" + JobID::FromInt(2).Hex());
}

}  // namespace ray
