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

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "gtest/gtest.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/constants.h"
#include "ray/common/ray_config.h"
#include "ray/common/test_utils.h"
#include "ray/gcs/gcs_server.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/leader_election/leader_election_client_interface.h"
#include "ray/gcs/metrics.h"
#include "ray/gcs/store_client/redis_store_client.h"
#include "ray/gcs/store_client_kv.h"
#include "ray/gcs_rpc_client/rpc_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/rpc/authentication/authentication_token_loader.h"
#include "ray/util/clock.h"
#include "src/proto/grpc/health/v1/health.grpc.pb.h"
#include "src/ray/protobuf/ray_syncer.grpc.pb.h"

extern "C" {
#include "hiredis/hiredis.h"
}

namespace ray {

class GcsServerTest : public ::testing::Test {
 public:
  GcsServerTest()
      : fake_metrics_{
            /*actor_by_state_gauge=*/actor_by_state_gauge_,
            /*gcs_actor_by_state_gauge=*/gcs_actor_by_state_gauge_,
            /*running_job_gauge=*/running_job_gauge_,
            /*finished_job_counter=*/finished_job_counter_,
            /*job_duration_in_seconds_gauge=*/job_duration_in_seconds_gauge_,
            /*placement_group_gauge=*/placement_group_gauge_,
            /*placement_group_creation_latency_in_ms_histogram=*/
            placement_group_creation_latency_in_ms_histogram_,
            /*placement_group_scheduling_latency_in_ms_histogram=*/
            placement_group_scheduling_latency_in_ms_histogram_,
            /*placement_group_count_gauge=*/placement_group_count_gauge_,
            /*task_events_reported_gauge=*/task_events_reported_gauge_,
            /*task_events_dropped_gauge=*/task_events_dropped_gauge_,
            /*task_events_stored_gauge=*/task_events_stored_gauge_,
            /*event_recorder_dropped_events_counter=*/fake_dropped_events_counter_,
            /*storage_operation_latency_in_ms_histogram=*/
            storage_operation_latency_in_ms_histogram_,
            /*storage_operation_count_counter=*/storage_operation_count_counter_,
            /*redis_request_payload_bytes_sum=*/redis_request_payload_bytes_sum_,
            /*redis_response_payload_bytes_sum=*/redis_response_payload_bytes_sum_,
            /*redis_command_count_counter=*/redis_command_count_counter_,
            /*resource_usage_gauge=*/fake_resource_usage_gauge_,
            fake_scheduler_placement_time_ms_histogram_,
            /*health_check_rpc_latency_ms_histogram=*/
            fake_health_check_rpc_latency_ms_histogram_,
            /*io_context_monitor_latency_ms_gauge=*/
            fake_io_context_monitor_latency_ms_gauge_,
            /*io_context_monitor_unhealthy_counter=*/
            fake_io_context_monitor_unhealthy_counter_,
        } {
    TestSetupUtil::StartUpRedisServers(std::vector<int>());
  }

  virtual ~GcsServerTest() { TestSetupUtil::ShutDownRedisServers(); }

  void SetUp() override {
    RayConfig::instance().io_context_monitor_healthy_deadline_ms() = 5000;

    gcs::GcsServerConfig config;
    config.grpc_server_port = 0;
    config.grpc_server_name = "MockedGcsServer";
    config.grpc_server_thread_num = 1;
    config.redis_address = "127.0.0.1";
    config.node_ip_address = "127.0.0.1";
    config.enable_sharding_conn = false;
    config.redis_port = TEST_REDIS_SERVER_PORTS.front();

    gcs_server_ = std::make_unique<gcs::GcsServer>(config, fake_metrics_, io_service_);
    gcs_server_->Start();

    StartMainIOServiceThread();

    // Wait until server starts listening.
    while (gcs_server_->GetPort() == 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Create gcs rpc client
    client_call_manager_.reset(new rpc::ClientCallManager(
        io_service_, /*record_stats=*/false, /*local_address=*/""));
    client_.reset(
        new rpc::GcsRpcClient("0.0.0.0", gcs_server_->GetPort(), *client_call_manager_));

    // Create health check stub.
    auto channel =
        grpc::CreateChannel("localhost:" + std::to_string(gcs_server_->GetPort()),
                            grpc::InsecureChannelCredentials());
    health_check_stub_ = grpc::health::v1::Health::NewStub(channel);
  }

  void TearDown() override {
    io_service_.stop();
    rpc::DrainServerCallExecutor();
    gcs_server_->Stop();
    if (thread_io_service_ && thread_io_service_->joinable()) {
      thread_io_service_->join();
    }
    gcs_server_.reset();
    rpc::ResetServerCallExecutor();
  }

  // Issues a health Check RPC and returns the reported serving status, or
  // std::nullopt if the RPC itself failed (e.g. timed out).
  std::optional<grpc::health::v1::HealthCheckResponse::ServingStatus> CheckHealth(
      std::chrono::milliseconds timeout) {
    grpc::health::v1::HealthCheckRequest request;
    grpc::health::v1::HealthCheckResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout);
    auto status = health_check_stub_->Check(&context, request, &response);
    if (!status.ok()) {
      return std::nullopt;
    }
    return response.status();
  }

  // Polls the health check until it reports `expected` or the timeout elapses,
  // returning whether `expected` was observed.
  bool WaitForHealthStatus(grpc::health::v1::HealthCheckResponse::ServingStatus expected,
                           std::chrono::seconds timeout) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    do {
      if (CheckHealth(std::chrono::milliseconds(1000)) == expected) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
  }

  void StartMainIOServiceThread() {
    thread_io_service_ = std::make_unique<std::thread>([this] {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_.get_executor());
      io_service_.run();
    });
  }

  bool AddJob(rpc::AddJobRequest request) {
    std::promise<bool> promise;
    client_->AddJob(std::move(request),
                    [&promise](const Status &status, const rpc::AddJobReply &reply) {
                      RAY_CHECK_OK(status);
                      promise.set_value(true);
                    });
    return WaitReady(promise.get_future(), client_timeout_ms_);
  }

  bool MarkJobFinished(rpc::MarkJobFinishedRequest request) {
    std::promise<bool> promise;
    client_->MarkJobFinished(
        std::move(request),
        [&promise](const Status &status, const rpc::MarkJobFinishedReply &reply) {
          RAY_CHECK_OK(status);
          promise.set_value(true);
        });
    return WaitReady(promise.get_future(), client_timeout_ms_);
  }

  std::optional<rpc::ActorTableData> GetActorInfo(const std::string &actor_id) {
    rpc::GetActorInfoRequest request;
    request.set_actor_id(actor_id);
    std::optional<rpc::ActorTableData> actor_table_data_opt;
    std::promise<bool> promise;
    client_->GetActorInfo(std::move(request),
                          [&actor_table_data_opt, &promise](
                              const Status &status, const rpc::GetActorInfoReply &reply) {
                            RAY_CHECK_OK(status);
                            if (reply.has_actor_table_data()) {
                              actor_table_data_opt = reply.actor_table_data();
                            } else {
                              actor_table_data_opt = std::nullopt;
                            }
                            promise.set_value(true);
                          });
    EXPECT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
    return actor_table_data_opt;
  }

  bool RegisterNode(rpc::RegisterNodeRequest request) {
    std::promise<bool> promise;
    client_->RegisterNode(
        std::move(request),
        [&promise](const Status &status, const rpc::RegisterNodeReply &reply) {
          RAY_CHECK_OK(status);
          promise.set_value(true);
        });

    return WaitReady(promise.get_future(), client_timeout_ms_);
  }

  bool UnregisterNode(rpc::UnregisterNodeRequest request) {
    std::promise<bool> promise;
    client_->UnregisterNode(
        std::move(request),
        [&promise](const Status &status, const rpc::UnregisterNodeReply &reply) {
          RAY_CHECK_OK(status);
          promise.set_value(true);
        });

    return WaitReady(promise.get_future(), client_timeout_ms_);
  }

  std::vector<rpc::GcsNodeInfo> GetAllNodeInfo() {
    std::vector<rpc::GcsNodeInfo> node_info_list;
    rpc::GetAllNodeInfoRequest request;
    std::promise<bool> promise;
    client_->GetAllNodeInfo(
        std::move(request),
        [&node_info_list, &promise](const Status &status,
                                    const rpc::GetAllNodeInfoReply &reply) {
          RAY_CHECK_OK(status);
          for (int index = 0; index < reply.node_info_list_size(); ++index) {
            node_info_list.push_back(reply.node_info_list(index));
          }
          promise.set_value(true);
        });
    EXPECT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
    return node_info_list;
  }

  bool ReportWorkerFailure(rpc::ReportWorkerFailureRequest request) {
    std::promise<bool> promise;
    client_->ReportWorkerFailure(
        std::move(request),
        [&promise](const Status &status, const rpc::ReportWorkerFailureReply &reply) {
          RAY_CHECK_OK(status);
          promise.set_value(status.ok());
        });
    return WaitReady(promise.get_future(), client_timeout_ms_);
  }

  std::optional<rpc::WorkerTableData> GetWorkerInfo(const std::string &worker_id) {
    rpc::GetWorkerInfoRequest request;
    request.set_worker_id(worker_id);
    std::optional<rpc::WorkerTableData> worker_table_data_opt;
    std::promise<bool> promise;
    client_->GetWorkerInfo(
        std::move(request),
        [&worker_table_data_opt, &promise](const Status &status,
                                           const rpc::GetWorkerInfoReply &reply) {
          RAY_CHECK_OK(status);
          if (reply.has_worker_table_data()) {
            worker_table_data_opt = reply.worker_table_data();
          } else {
            worker_table_data_opt = std::nullopt;
          }
          promise.set_value(true);
        });
    EXPECT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
    return worker_table_data_opt;
  }

  std::vector<rpc::WorkerTableData> GetAllWorkerInfo() {
    std::vector<rpc::WorkerTableData> worker_table_data;
    rpc::GetAllWorkerInfoRequest request;
    std::promise<bool> promise;
    client_->GetAllWorkerInfo(
        std::move(request),
        [&worker_table_data, &promise](const Status &status,
                                       const rpc::GetAllWorkerInfoReply &reply) {
          RAY_CHECK_OK(status);
          for (int index = 0; index < reply.worker_table_data_size(); ++index) {
            worker_table_data.push_back(reply.worker_table_data(index));
          }
          promise.set_value(true);
        });
    EXPECT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
    return worker_table_data;
  }

  bool AddWorkerInfo(rpc::AddWorkerInfoRequest request) {
    std::promise<bool> promise;
    client_->AddWorkerInfo(
        std::move(request),
        [&promise](const Status &status, const rpc::AddWorkerInfoReply &reply) {
          RAY_CHECK_OK(status);
          promise.set_value(true);
        });
    return WaitReady(promise.get_future(), client_timeout_ms_);
  }

  // Reads a key from the shared KV store, or nullopt if it is absent.
  std::optional<std::string> InternalKVGet(const std::string &ns,
                                           const std::string &key) {
    rpc::InternalKVGetRequest request;
    request.set_namespace_(ns);
    request.set_key(key);
    std::promise<bool> promise;
    std::optional<std::string> value;
    client_->InternalKVGet(
        std::move(request),
        [&promise, &value](const Status &status, const rpc::InternalKVGetReply &reply) {
          if (status.ok()) {
            value = reply.value();
          }
          promise.set_value(true);
        });
    EXPECT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
    return value;
  }

 protected:
  // Server-related fields.
  std::unique_ptr<gcs::GcsServer> gcs_server_;
  std::unique_ptr<std::thread> thread_io_service_;
  instrumented_io_context io_service_;

  // Client-related fields.
  std::unique_ptr<rpc::GcsRpcClient> client_;
  std::unique_ptr<rpc::ClientCallManager> client_call_manager_;
  std::unique_ptr<grpc::health::v1::Health::Stub> health_check_stub_;
  const std::chrono::milliseconds client_timeout_ms_{5000};

  // Fake metrics for testing
  observability::FakeGauge actor_by_state_gauge_;
  observability::FakeGauge gcs_actor_by_state_gauge_;
  observability::FakeGauge running_job_gauge_;
  observability::FakeCounter finished_job_counter_;
  observability::FakeGauge job_duration_in_seconds_gauge_;
  observability::FakeGauge placement_group_gauge_;
  observability::FakeHistogram placement_group_creation_latency_in_ms_histogram_;
  observability::FakeHistogram placement_group_scheduling_latency_in_ms_histogram_;
  observability::FakeGauge placement_group_count_gauge_;
  observability::FakeGauge task_events_reported_gauge_;
  observability::FakeGauge task_events_dropped_gauge_;
  observability::FakeGauge task_events_stored_gauge_;
  observability::FakeHistogram storage_operation_latency_in_ms_histogram_;
  observability::FakeCounter storage_operation_count_counter_;
  observability::FakeCounter redis_request_payload_bytes_sum_;
  observability::FakeCounter redis_response_payload_bytes_sum_;
  observability::FakeCounter redis_command_count_counter_;
  observability::FakeCounter fake_dropped_events_counter_;
  observability::FakeGauge fake_resource_usage_gauge_;
  observability::FakeHistogram fake_scheduler_placement_time_ms_histogram_;
  observability::FakeHistogram fake_health_check_rpc_latency_ms_histogram_;
  observability::FakeGauge fake_io_context_monitor_latency_ms_gauge_;
  observability::FakeCounter fake_io_context_monitor_unhealthy_counter_;

  // Fake metrics struct
  gcs::GcsServerMetrics fake_metrics_;
};

TEST_F(GcsServerTest, TestActorInfo) {
  // Create actor_table_data
  JobID job_id = JobID::FromInt(1);
  auto actor_table_data = GenActorTableData(job_id);
  // TODO(sand): Add tests that don't require checkponit.
}

TEST_F(GcsServerTest, TestJobInfo) {
  // Create job_table_data
  JobID job_id = JobID::FromInt(1);
  auto job_table_data = GenJobTableData(job_id);

  // Add job
  rpc::AddJobRequest add_job_request;
  add_job_request.mutable_data()->CopyFrom(*job_table_data);
  ASSERT_TRUE(AddJob(add_job_request));

  // Mark job finished
  rpc::MarkJobFinishedRequest mark_job_finished_request;
  mark_job_finished_request.set_job_id(job_table_data->job_id());
  ASSERT_TRUE(MarkJobFinished(mark_job_finished_request));
}

TEST_F(GcsServerTest, TestJobGarbageCollection) {
  // Create job_table_data
  JobID job_id = JobID::FromInt(1);
  auto job_table_data = GenJobTableData(job_id);

  // Add job
  rpc::AddJobRequest add_job_request;
  add_job_request.mutable_data()->CopyFrom(*job_table_data);
  ASSERT_TRUE(AddJob(add_job_request));

  auto actor_table_data = GenActorTableData(job_id);

  // Register detached actor for job
  auto detached_actor_table_data = GenActorTableData(job_id);
  detached_actor_table_data->set_is_detached(true);

  // Mark job finished
  rpc::MarkJobFinishedRequest mark_job_finished_request;
  mark_job_finished_request.set_job_id(job_table_data->job_id());
  ASSERT_TRUE(MarkJobFinished(mark_job_finished_request));

  std::function<bool()> condition_func = [this, &actor_table_data]() -> bool {
    return !GetActorInfo(actor_table_data->actor_id()).has_value();
  };
  ASSERT_TRUE(WaitForCondition(condition_func, 10 * 1000));
}

TEST_F(GcsServerTest, TestNodeInfo) {
  // Create gcs node info
  auto gcs_node_info = GenNodeInfo();

  // Register node info
  rpc::RegisterNodeRequest register_node_info_request;
  register_node_info_request.mutable_node_info()->CopyFrom(*gcs_node_info);
  ASSERT_TRUE(RegisterNode(register_node_info_request));
  std::vector<rpc::GcsNodeInfo> node_info_list = GetAllNodeInfo();
  ASSERT_EQ(node_info_list.size(), 1);
  ASSERT_EQ(node_info_list[0].state(), rpc::GcsNodeInfo::ALIVE);

  // Unregister node info
  rpc::UnregisterNodeRequest unregister_node_request;
  unregister_node_request.set_node_id(gcs_node_info->node_id());
  rpc::NodeDeathInfo node_death_info;
  node_death_info.set_reason(rpc::NodeDeathInfo::EXPECTED_TERMINATION);
  std::string reason_message = "Terminate node for testing.";
  node_death_info.set_reason_message(reason_message);
  unregister_node_request.mutable_node_death_info()->CopyFrom(node_death_info);
  ASSERT_TRUE(UnregisterNode(unregister_node_request));
  node_info_list = GetAllNodeInfo();
  ASSERT_EQ(node_info_list.size(), 1);
  ASSERT_TRUE(node_info_list[0].state() == rpc::GcsNodeInfo::DEAD);
  ASSERT_TRUE(node_info_list[0].death_info().reason() ==
              rpc::NodeDeathInfo::EXPECTED_TERMINATION);
  ASSERT_TRUE(node_info_list[0].death_info().reason_message() == reason_message);
}

TEST_F(GcsServerTest, TestNodeInfoFilters) {
  // Create gcs node info
  auto node1 = GenNodeInfo(1, "127.0.0.1", "node1");
  auto node2 = GenNodeInfo(2, "127.0.0.2", "node2");
  auto node3 = GenNodeInfo(3, "127.0.0.3", "node3");

  // Register node infos
  for (auto &node : {node1, node2, node3}) {
    rpc::RegisterNodeRequest register_node_info_request;
    register_node_info_request.mutable_node_info()->CopyFrom(*node);
    ASSERT_TRUE(RegisterNode(register_node_info_request));
  }

  // Kill node3
  rpc::UnregisterNodeRequest unregister_node_request;
  unregister_node_request.set_node_id(node3->node_id());
  rpc::NodeDeathInfo node_death_info;
  node_death_info.set_reason(rpc::NodeDeathInfo::EXPECTED_TERMINATION);
  std::string reason_message = "Terminate node for testing.";
  node_death_info.set_reason_message(reason_message);
  unregister_node_request.mutable_node_death_info()->CopyFrom(node_death_info);
  ASSERT_TRUE(UnregisterNode(unregister_node_request));

  {
    // Get all
    rpc::GetAllNodeInfoRequest request;
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));

    ASSERT_EQ(reply.node_info_list_size(), 3);
    ASSERT_EQ(reply.num_filtered(), 0);
    ASSERT_EQ(reply.total(), 3);
  }
  {
    // Get 2 by node id
    rpc::GetAllNodeInfoRequest request;
    request.add_node_selectors()->set_node_id(node1->node_id());
    request.add_node_selectors()->set_node_id(node2->node_id());
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));

    ASSERT_EQ(reply.node_info_list_size(), 2);
    ASSERT_EQ(reply.num_filtered(), 1);
    ASSERT_EQ(reply.total(), 3);
  }
  {
    // Get by state == ALIVE
    rpc::GetAllNodeInfoRequest request;
    request.set_state_filter(rpc::GcsNodeInfo::ALIVE);
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));

    ASSERT_EQ(reply.node_info_list_size(), 2);
    ASSERT_EQ(reply.num_filtered(), 1);
    ASSERT_EQ(reply.total(), 3);
  }

  {
    // Get by state == DEAD
    rpc::GetAllNodeInfoRequest request;
    request.set_state_filter(rpc::GcsNodeInfo::DEAD);
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));

    ASSERT_EQ(reply.node_info_list_size(), 1);
    ASSERT_EQ(reply.num_filtered(), 2);
    ASSERT_EQ(reply.total(), 3);
  }

  {
    // Get 2 by node_name
    rpc::GetAllNodeInfoRequest request;
    request.add_node_selectors()->set_node_name("node1");
    request.add_node_selectors()->set_node_name("node2");
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));

    ASSERT_EQ(reply.node_info_list_size(), 2);
    ASSERT_EQ(reply.num_filtered(), 1);
    ASSERT_EQ(reply.total(), 3);
  }

  {
    // Get 2 by node_ip_address
    rpc::GetAllNodeInfoRequest request;
    request.add_node_selectors()->set_node_ip_address("127.0.0.1");
    request.add_node_selectors()->set_node_ip_address("127.0.0.2");
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));

    ASSERT_EQ(reply.node_info_list_size(), 2);
    ASSERT_EQ(reply.num_filtered(), 1);
    ASSERT_EQ(reply.total(), 3);
  }

  {
    // Get 2 by node_id and node_name
    rpc::GetAllNodeInfoRequest request;
    request.add_node_selectors()->set_node_id(node1->node_id());
    request.add_node_selectors()->set_node_name("node2");
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));
    ASSERT_EQ(reply.node_info_list_size(), 2);
    ASSERT_EQ(reply.num_filtered(), 1);
    ASSERT_EQ(reply.total(), 3);
  }

  {
    // Get by node_id and state filter
    rpc::GetAllNodeInfoRequest request;
    request.add_node_selectors()->set_node_id(node1->node_id());
    request.add_node_selectors()->set_node_id(node3->node_id());
    request.set_state_filter(rpc::GcsNodeInfo::ALIVE);
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));
    ASSERT_EQ(reply.node_info_list_size(), 1);
    ASSERT_EQ(reply.num_filtered(), 2);
    ASSERT_EQ(reply.total(), 3);
  }

  {
    // Get by node_id, node_name and state filter
    rpc::GetAllNodeInfoRequest request;
    request.add_node_selectors()->set_node_id(node1->node_id());
    request.add_node_selectors()->set_node_name("node3");
    request.set_state_filter(rpc::GcsNodeInfo::DEAD);
    rpc::GetAllNodeInfoReply reply;
    RAY_CHECK_OK(client_->SyncGetAllNodeInfo(std::move(request), &reply));
    ASSERT_EQ(reply.node_info_list_size(), 1);
    ASSERT_EQ(reply.num_filtered(), 2);
    ASSERT_EQ(reply.total(), 3);
  }
}

TEST_F(GcsServerTest, TestWorkerInfo) {
  // Report worker failure
  auto worker_failure_data = GenWorkerTableData();
  worker_failure_data->mutable_worker_address()->set_ip_address("127.0.0.1");
  worker_failure_data->mutable_worker_address()->set_port(5566);
  rpc::ReportWorkerFailureRequest report_worker_failure_request;
  report_worker_failure_request.mutable_worker_failure()->CopyFrom(*worker_failure_data);
  ASSERT_TRUE(ReportWorkerFailure(report_worker_failure_request));
  std::vector<rpc::WorkerTableData> worker_table_data = GetAllWorkerInfo();
  ASSERT_EQ(worker_table_data.size(), 1);

  // Add worker info
  auto worker_data = GenWorkerTableData();
  worker_data->mutable_worker_address()->set_worker_id(WorkerID::FromRandom().Binary());
  rpc::AddWorkerInfoRequest add_worker_request;
  add_worker_request.mutable_worker_data()->CopyFrom(*worker_data);
  ASSERT_TRUE(AddWorkerInfo(add_worker_request));
  ASSERT_EQ(GetAllWorkerInfo().size(), 2);

  // Get worker info
  std::optional<rpc::WorkerTableData> result =
      GetWorkerInfo(worker_data->worker_address().worker_id());
  ASSERT_TRUE(result->worker_address().worker_id() ==
              worker_data->worker_address().worker_id());
}
// TODO(sang): Add tests after adding asyncAdd

TEST_F(GcsServerTest, HealthCheckSucceeds) {
  // The IOContextMonitor drives the serving status; poll until it reports SERVING.
  EXPECT_TRUE(WaitForHealthStatus(grpc::health::v1::HealthCheckResponse::SERVING,
                                  std::chrono::seconds(10)));
}

TEST_F(GcsServerTest, HealthCheckReflectsMainIOContextHealth) {
  // Healthy while the main io_context is running.
  ASSERT_TRUE(WaitForHealthStatus(grpc::health::v1::HealthCheckResponse::SERVING,
                                  std::chrono::seconds(10)));

  // Block the main io_context by occupying its (single-threaded) event loop with a
  // task that waits until released. The IOContextMonitor's probe can no longer
  // complete, so once it exceeds the healthy deadline the GCS reports NOT_SERVING.
  // The health check itself still responds since it runs on gRPC's own threads.
  // We block rather than stop the io_context so it keeps running on its original
  // thread (GCS components are pinned to it via thread checkers).
  std::promise<void> release;
  std::future<void> released = release.get_future();
  io_service_.post([&released]() { released.wait(); }, "BlockMainIOContextForTest");

  EXPECT_TRUE(WaitForHealthStatus(grpc::health::v1::HealthCheckResponse::NOT_SERVING,
                                  std::chrono::seconds(30)));

  // Release the io_context; probes complete again and the GCS recovers to SERVING.
  release.set_value();
  EXPECT_TRUE(WaitForHealthStatus(grpc::health::v1::HealthCheckResponse::SERVING,
                                  std::chrono::seconds(30)));
}

// Owns a GcsServer plus the io_context and thread it runs on, so several servers can
// coexist in one test process.
class GcsServerWithThread {
 public:
  GcsServerWithThread(const gcs::GcsServerConfig &config,
                      const gcs::GcsServerMetrics &metrics)
      : server_(std::make_unique<gcs::GcsServer>(config, metrics, io_service_)) {}

  ~GcsServerWithThread() { Stop(); }

  void Start() {
    server_->Start();
    thread_ = std::make_unique<std::thread>([this] {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_.get_executor());
      io_service_.run();
    });
  }

  void Stop() {
    if (!server_) {
      return;
    }
    io_service_.stop();
    server_->Stop();
    if (thread_ && thread_->joinable()) {
      thread_->join();
    }
    server_.reset();
  }

  // Polls until the server finishes DoStart() or the timeout elapses.
  bool WaitForStarted(std::chrono::seconds timeout) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      if (server_->IsStarted()) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return server_->IsStarted();
  }

  gcs::GcsServer &server() { return *server_; }
  instrumented_io_context &io_service() { return io_service_; }

  // Owned here so the client and its call manager cannot outlive the io context they
  // borrow. Lazy because tests that only inspect server state need no connection.
  rpc::GcsRpcClient &Client() {
    if (client_ == nullptr) {
      call_manager_ = std::make_unique<rpc::ClientCallManager>(
          io_service_, /*record_stats=*/false, /*local_address=*/"");
      client_ = std::make_unique<rpc::GcsRpcClient>(
          "0.0.0.0", server_->GetPort(), *call_manager_);
    }
    return *client_;
  }

 private:
  instrumented_io_context io_service_;
  std::unique_ptr<gcs::GcsServer> server_;
  std::unique_ptr<rpc::ClientCallManager> call_manager_;
  std::unique_ptr<rpc::GcsRpcClient> client_;
  std::unique_ptr<std::thread> thread_;
};

// A lease always held by another head, so the GCS stays passive until a test promotes it.
class HeldElsewhereLeaseClient : public gcs::LeaderLeaseClientInterface {
 public:
  Status TryAcquire(const std::string &,
                    int,
                    std::string &current_leader,
                    int64_t &) override {
    current_leader = "another-head";
    return Status::OK();
  }
  Status Renew(const std::string &,
               int,
               std::string &current_leader,
               int64_t &) override {
    current_leader = "another-head";
    return Status::OK();
  }
  void Release(const std::string &) override {}
};

// One lease shared by every GCS in a test, standing in for the Kubernetes Lease.
class InMemoryLeaseClient : public gcs::LeaderLeaseClientInterface {
 public:
  Status TryAcquire(const std::string &holder_id,
                    int ttl_seconds,
                    std::string &current_leader,
                    int64_t &lease_transitions) override {
    absl::MutexLock lock(&mutex_);
    if (unreachable_) {
      return Status::IOError("Lease store unreachable.");
    }
    auto now = absl::Now();
    if (holder_.empty() || holder_ == holder_id || now >= expires_at_) {
      // Like the Kubernetes Lease: every change of holder is a transition, also
      // after a release.
      if (holder_ != holder_id) {
        ++transitions_;
      }
      holder_ = holder_id;
      expires_at_ = now + absl::Seconds(ttl_seconds);
    }
    current_leader = holder_;
    lease_transitions = transitions_;
    return Status::OK();
  }

  Status Renew(const std::string &holder_id,
               int ttl_seconds,
               std::string &current_leader,
               int64_t &lease_transitions) override {
    absl::MutexLock lock(&mutex_);
    if (unreachable_) {
      return Status::IOError("Lease store unreachable.");
    }
    if (holder_ == holder_id) {
      expires_at_ = absl::Now() + absl::Seconds(ttl_seconds);
    }
    current_leader = holder_;
    lease_transitions = transitions_;
    return Status::OK();
  }

  void Release(const std::string &holder_id) override {
    absl::MutexLock lock(&mutex_);
    if (holder_ == holder_id) {
      holder_.clear();
    }
  }

  std::string Holder() {
    absl::MutexLock lock(&mutex_);
    return holder_;
  }

  // The epoch of the lease: how many times it has changed holder.
  int64_t Transitions() {
    absl::MutexLock lock(&mutex_);
    return transitions_;
  }

  // Another head takes the lease, as it would once this holder's lease expired.
  void TakeOver(const std::string &holder_id) {
    absl::MutexLock lock(&mutex_);
    holder_ = holder_id;
    expires_at_ = absl::InfiniteFuture();
    ++transitions_;
  }

  void SetUnreachable(bool unreachable) {
    absl::MutexLock lock(&mutex_);
    unreachable_ = unreachable;
  }

 private:
  absl::Mutex mutex_;
  std::string holder_ ABSL_GUARDED_BY(mutex_);
  absl::Time expires_at_ ABSL_GUARDED_BY(mutex_) = absl::InfinitePast();
  int64_t transitions_ ABSL_GUARDED_BY(mutex_) = 0;
  bool unreachable_ ABSL_GUARDED_BY(mutex_) = false;
};

// With leader election on and no `lease_client`, the lease is held elsewhere, and
// the GCS only leads once a test promotes it.
gcs::GcsServerConfig MakeGcsServerConfig(
    const std::string &name,
    bool leader_elect,
    std::shared_ptr<gcs::LeaderLeaseClientInterface> lease_client = nullptr) {
  gcs::GcsServerConfig config;
  // The leader election holder ID is derived from the node ID. Servers that compete
  // for a lease need distinct ones. Servers that only a test promotes share one:
  // Redis records the holder ID with the leader epoch and refuses a second leader with
  // the same epoch and another holder ID, and several tests keep two such servers
  // leading side by side with one epoch.
  static const std::string promoted_by_test_node_id = NodeID::FromRandom().Hex();
  config.node_id = leader_elect && lease_client == nullptr ? promoted_by_test_node_id
                                                           : NodeID::FromRandom().Hex();
  if (leader_elect) {
    config.lease_client = lease_client != nullptr
                              ? std::move(lease_client)
                              : std::make_shared<HeldElsewhereLeaseClient>();
  }
  config.grpc_server_port = 0;
  config.grpc_server_name = name;
  config.grpc_server_thread_num = 1;
  config.redis_address = "127.0.0.1";
  config.node_ip_address = "127.0.0.1";
  config.enable_sharding_conn = false;
  config.redis_port = TEST_REDIS_SERVER_PORTS.front();
  config.enable_gcs_leader_election = leader_elect;
  return config;
}

// Guards the WriteGcsPid()/WriteAutoscalerV2Flag() extraction: an active GCS must still
// perform both shared-storage writes during startup.
TEST_F(GcsServerTest, TestActiveWritesSharedStorage) {
  EXPECT_TRUE(InternalKVGet("", kGcsPidKey).has_value());
  EXPECT_TRUE(InternalKVGet(kGcsAutoscalerStateNamespace, kGcsAutoscalerV2EnabledKey)
                  .has_value());
}

// A passive GCS boots against storage that an active GCS has already initialized: it
// adopts the existing cluster ID, serves health checks, and reports is_leader=false.
TEST_F(GcsServerTest, TestPassiveServerReadiness) {
  // The fixture's active GCS has already written the cluster ID.
  ASSERT_TRUE(WaitForHealthStatus(grpc::health::v1::HealthCheckResponse::SERVING,
                                  std::chrono::seconds(10)));

  gcs::GcsServerConfig passive_config =
      MakeGcsServerConfig("MockedPassiveGcsServer", /*leader_elect=*/true);

  GcsServerWithThread passive(passive_config, fake_metrics_);
  passive.Start();
  ASSERT_TRUE(passive.WaitForStarted(std::chrono::seconds(30)));

  EXPECT_FALSE(passive.server().IsLeader());
  // It adopted the active GCS's cluster ID rather than minting a new one.
  EXPECT_EQ(passive.server().GetClusterId(), gcs_server_->GetClusterId());

  rpc::ClientCallManager passive_call_manager(
      passive.io_service(), /*record_stats=*/false, /*local_address=*/"");
  rpc::GcsRpcClient passive_client(
      "0.0.0.0", passive.server().GetPort(), passive_call_manager);

  std::promise<bool> promise;
  std::optional<bool> is_leader;
  passive_client.CheckAlive(
      rpc::CheckAliveRequest(),
      [&promise, &is_leader](const Status &status, const rpc::CheckAliveReply &reply) {
        RAY_CHECK_OK(status);
        if (reply.has_is_leader()) {
          is_leader = reply.is_leader();
        }
        promise.set_value(true);
      });
  ASSERT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
  ASSERT_TRUE(is_leader.has_value());
  EXPECT_FALSE(*is_leader);

  passive.Stop();
}

namespace {
// Runs one command against the test Redis on a connection of its own.
std::string RedisCommandText(const std::vector<std::string> &args) {
  redisContext *redis = redisConnect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front());
  RAY_CHECK(redis != nullptr && redis->err == 0);
  std::vector<const char *> argv;
  std::vector<size_t> argvlen;
  for (const auto &arg : args) {
    argv.push_back(arg.data());
    argvlen.push_back(arg.size());
  }
  auto *reply = static_cast<redisReply *>(
      redisCommandArgv(redis, args.size(), argv.data(), argvlen.data()));
  RAY_CHECK(reply != nullptr);
  std::string text =
      reply->type == REDIS_REPLY_STRING || reply->type == REDIS_REPLY_STATUS
          ? std::string(reply->str, reply->len)
      : reply->type == REDIS_REPLY_INTEGER ? std::to_string(reply->integer)
                                           : "";
  freeReplyObject(reply);
  redisFree(redis);
  return text;
}

// Records the commands the test Redis runs, from construction on.
class RedisCommandMonitor {
 public:
  RedisCommandMonitor() {
    redis_ = redisConnect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front());
    RAY_CHECK(redis_ != nullptr && redis_->err == 0);
    auto *reply = static_cast<redisReply *>(redisCommand(redis_, "MONITOR"));
    RAY_CHECK(reply != nullptr && reply->type == REDIS_REPLY_STATUS);
    freeReplyObject(reply);
  }

  ~RedisCommandMonitor() { redisFree(redis_); }

  // The commands run so far, read until Redis has been quiet for a second. Call it
  // once: the read that times out leaves the connection unusable.
  std::vector<std::string> Drain() {
    const timeval quiet{1, 0};
    RAY_CHECK(redisSetTimeout(redis_, quiet) == REDIS_OK);
    std::vector<std::string> commands;
    void *raw_reply = nullptr;
    while (redisGetReply(redis_, &raw_reply) == REDIS_OK) {
      auto *reply = static_cast<redisReply *>(raw_reply);
      if (reply->type == REDIS_REPLY_STATUS || reply->type == REDIS_REPLY_STRING) {
        commands.emplace_back(reply->str, reply->len);
      }
      freeReplyObject(reply);
    }
    return commands;
  }

 private:
  redisContext *redis_;
};

// The incarnation that last wrote a client's watermark field, or "" if none.
std::string WatermarkIncarnation(const std::string &field = "gcs_tables") {
  const std::string value = RedisCommandText(
      {"HGET",
       absl::StrCat(
           "RAY", RayConfig::instance().external_storage_namespace(), "@WriteWatermark"),
       field});
  return value.substr(0, value.find(':'));
}

// What Redis records about the last leader of the storage namespace,
// "<epoch>:<lease holder ID>", or "" if nothing.
std::string StoredLeaderRecord() {
  return RedisCommandText(
      {"GET",
       absl::StrCat("RAY",
                    RayConfig::instance().external_storage_namespace(),
                    "@GCS_LEADER_EPOCH")});
}

// The leader epoch Redis holds for the storage namespace, or "" if none.
std::string StoredLeaderEpoch() {
  const std::string record = StoredLeaderRecord();
  return record.substr(0, record.find(':'));
}

// How many HSCANs Redis has run, asked over `redis`. Loading the GCS tables is what
// sends them.
int64_t HscanCalls(redisContext *redis) {
  auto *reply = static_cast<redisReply *>(redisCommand(redis, "INFO commandstats"));
  RAY_CHECK(reply != nullptr && reply->type == REDIS_REPLY_STRING);
  const std::string stats(reply->str, reply->len);
  freeReplyObject(reply);
  const std::string prefix = "cmdstat_hscan:calls=";
  const size_t at = stats.find(prefix);
  return at == std::string::npos ? 0 : std::stoll(stats.substr(at + prefix.size()));
}

// The same, over a connection of its own.
int64_t HscanCalls() {
  std::shared_ptr<redisContext> redis(
      redisConnect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front()), redisFree);
  RAY_CHECK(redis != nullptr && redis->err == 0);
  return HscanCalls(redis.get());
}

// Whether a line of MONITOR output is `verb` sent by a client, not run by a script.
// A client's command reads `<time> [<db> <address>] "<verb>" ...`, one run from a
// script `<time> [<db> lua] "<verb>" ...`.
bool IsClientCommand(const std::string &monitor_line, std::string_view verb) {
  const std::string upper = absl::AsciiStrToUpper(monitor_line);
  return absl::StrContains(upper, absl::StrCat("] \"", verb, "\"")) &&
         !absl::StrContains(upper, " LUA] ");
}
}  // namespace

// Starts no GCS of its own, so storage is empty and nothing has claimed leadership.
// Holds the helpers the active-passive tests share.
class GcsLeaderElectionTestBase : public GcsServerTest {
 public:
  // Skip the base SetUp: it starts an active GCS, which would write the cluster ID.
  void SetUp() override { TestSetupUtil::FlushAllRedisServers(); }

  void TearDown() override {
    rpc::DrainServerCallExecutor();
    rpc::ResetServerCallExecutor();
  }

 protected:
  // Started but not waited on: a passive GCS does not finish starting until some leader
  // has written the cluster ID.
  std::unique_ptr<GcsServerWithThread> MakePassiveServer(
      const std::string &name,
      std::shared_ptr<gcs::LeaderLeaseClientInterface> lease_client = nullptr) {
    auto server = std::make_unique<GcsServerWithThread>(
        MakeGcsServerConfig(name, /*leader_elect=*/true, std::move(lease_client)),
        fake_metrics_);
    server->Start();
    return server;
  }

  // For storage that already has a cluster ID, so the passive GCS can finish starting.
  std::unique_ptr<GcsServerWithThread> StartPassiveServer(
      const std::string &name = "MockedPassiveGcsServer",
      std::shared_ptr<gcs::LeaderLeaseClientInterface> lease_client = nullptr) {
    auto server = MakePassiveServer(name, std::move(lease_client));
    EXPECT_TRUE(server->WaitForStarted(std::chrono::seconds(30)));
    return server;
  }

  // PromoteToLeader() must run on the promoted server's own io context. The leader
  // election client will post it the same way once it is wired up.
  //
  // Every head promoted by a test gets the same leader epoch unless the test says
  // otherwise, and they share a lease holder ID (see MakeGcsServerConfig), so that
  // none of them is fenced by another: several of these tests keep two leaders
  // running side by side.
  void Promote(gcs::GcsServer &server,
               instrumented_io_context &io_service,
               int64_t epoch = 1) {
    std::promise<void> posted;
    io_service.post(
        [&server, &posted, epoch] {
          server.PromoteToLeader(epoch);
          posted.set_value();
        },
        "test.PromoteToLeader");
    posted.get_future().wait();
  }

  void Promote(GcsServerWithThread &server, int64_t epoch = 1) {
    Promote(server.server(), server.io_service(), epoch);
  }

  // Stops the server and then promotes it, in one handler on its io context, the way the
  // SIGTERM handler stops the GCS. The io context stops too, so no timer left behind by
  // the stopped server can fire. Returns whether the server became the leader.
  bool StopThenPromote(GcsServerWithThread &server) {
    std::promise<bool> is_leader;
    server.io_service().post(
        [&server, &is_leader] {
          server.io_service().stop();
          server.server().Stop();
          server.server().PromoteToLeader(/*epoch=*/1);
          is_leader.set_value(server.server().IsLeader());
        },
        "test.StopThenPromote");
    return is_leader.get_future().get();
  }

  // Promotion loads the GCS tables asynchronously and only then flips is_leader_.
  bool WaitForLeader(GcsServerWithThread &server, std::chrono::seconds timeout) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline && !server.server().IsLeader()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return server.server().IsLeader();
  }

  std::vector<rpc::GcsNodeInfo> GetAllNodeInfoFrom(rpc::GcsRpcClient &client) {
    std::vector<rpc::GcsNodeInfo> node_info_list;
    std::promise<bool> promise;
    client.GetAllNodeInfo(
        rpc::GetAllNodeInfoRequest(),
        [&node_info_list, &promise](const Status &status,
                                    const rpc::GetAllNodeInfoReply &reply) {
          RAY_CHECK_OK(status);
          for (const auto &node_info : reply.node_info_list()) {
            node_info_list.push_back(node_info);
          }
          promise.set_value(true);
        });
    EXPECT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
    return node_info_list;
  }

  std::vector<rpc::TotalResources> GetAllTotalResourcesFrom(rpc::GcsRpcClient &client) {
    std::vector<rpc::TotalResources> resources;
    std::promise<bool> promise;
    client.GetAllTotalResources(
        rpc::GetAllTotalResourcesRequest(),
        [&resources, &promise](const Status &status,
                               const rpc::GetAllTotalResourcesReply &reply) {
          RAY_CHECK_OK(status);
          for (const auto &entry : reply.resources_list()) {
            resources.push_back(entry);
          }
          promise.set_value(true);
        });
    EXPECT_TRUE(WaitReady(promise.get_future(), client_timeout_ms_));
    return resources;
  }

  Status RegisterNodeOn(rpc::GcsRpcClient &client, const rpc::GcsNodeInfo &node_info) {
    rpc::RegisterNodeRequest request;
    request.mutable_node_info()->CopyFrom(node_info);
    std::promise<Status> promise;
    client.RegisterNode(std::move(request),
                        [&promise](const Status &status, const rpc::RegisterNodeReply &) {
                          promise.set_value(status);
                        });
    auto future = promise.get_future();
    EXPECT_EQ(future.wait_for(std::chrono::milliseconds(client_timeout_ms_)),
              std::future_status::ready);
    return future.get();
  }

  // The helpers below talk to Redis directly rather than through a GCS. A server would
  // answer reads from memory, and starting one just to read would itself write the very
  // keys some of these tests are about.
  std::unique_ptr<gcs::RedisStoreClient> MakeStoreClient(instrumented_io_context &io,
                                                         ClockInterface &clock) {
    gcs::RedisClientOptions options{"127.0.0.1",
                                    TEST_REDIS_SERVER_PORTS.front(),
                                    /*username=*/"",
                                    /*password=*/"",
                                    /*enable_ssl=*/false};
    return std::make_unique<gcs::RedisStoreClient>(io, options, clock);
  }

  absl::flat_hash_map<NodeID, rpc::GcsNodeInfo> NodesInStorage() {
    instrumented_io_context io_context("TestStorage");
    Clock clock;
    gcs::GcsTableStorage storage(MakeStoreClient(io_context, clock));
    absl::flat_hash_map<NodeID, rpc::GcsNodeInfo> nodes;
    bool done = false;
    storage.NodeTable().GetAll(
        {[&nodes, &done](absl::flat_hash_map<NodeID, rpc::GcsNodeInfo> result) {
           nodes = std::move(result);
           done = true;
         },
         io_context});
    RunUntil(io_context, done);
    return nodes;
  }

  std::optional<std::string> StorageGet(const std::string &ns, const std::string &key) {
    instrumented_io_context io_context("TestStorage");
    Clock clock;
    gcs::StoreClientInternalKV kv(MakeStoreClient(io_context, clock));
    bool done = false;
    std::optional<std::string> result;
    kv.Get(ns,
           key,
           {[&done, &result](std::optional<std::string> value) {
              result = std::move(value);
              done = true;
            },
            io_context});
    RunUntil(io_context, done);
    return result;
  }

  bool StorageHas(const std::string &ns, const std::string &key) {
    return StorageGet(ns, key).has_value();
  }

  void PutInStorage(const std::string &ns, const std::string &key, std::string value) {
    instrumented_io_context io_context("TestStorage");
    Clock clock;
    gcs::StoreClientInternalKV kv(MakeStoreClient(io_context, clock));
    bool done = false;
    kv.Put(ns,
           key,
           std::move(value),
           /*overwrite=*/true,
           {[&done](bool) { done = true; }, io_context});
    RunUntil(io_context, done);
  }

  // Runs `fn` on the server's io context once the server's promotion is loading the
  // GCS tables, before the load can complete. Call it before the promotion starts.
  // The load has started once Redis has run an HSCAN, and its continuation takes
  // several more handlers on this io context. This check runs between any two of
  // them, by posting itself again, so `fn` gets in before the continuation, which
  // cannot run until `fn` returns.
  void RunOnceTableLoadStarts(GcsServerWithThread &server, std::function<void()> fn) {
    std::shared_ptr<redisContext> redis(
        redisConnect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front()), redisFree);
    RAY_CHECK(redis != nullptr && redis->err == 0);
    const int64_t hscans_before = HscanCalls(redis.get());
    PollForTableLoad(server.io_service(),
                     std::move(redis),
                     hscans_before,
                     std::chrono::steady_clock::now() + std::chrono::seconds(30),
                     std::move(fn));
  }

 private:
  static void RunUntil(instrumented_io_context &io_context, const bool &done) {
    while (!done) {
      io_context.run_one();
    }
  }

  static void PollForTableLoad(instrumented_io_context &io_service,
                               std::shared_ptr<redisContext> redis,
                               int64_t hscans_before,
                               std::chrono::steady_clock::time_point deadline,
                               std::function<void()> fn) {
    io_service.post(
        [&io_service, redis, hscans_before, deadline, fn]() {
          if (HscanCalls(redis.get()) > hscans_before) {
            fn();
            return;
          }
          RAY_CHECK(std::chrono::steady_clock::now() < deadline)
              << "The GCS did not start loading its tables.";
          PollForTableLoad(io_service, redis, hscans_before, deadline, fn);
        },
        "test.PollForTableLoad");
  }
};

// A cluster coming up for the first time: storage is empty, so both candidates park in
// the cluster-ID wait and neither may write anything. Promoting one has to release its
// own wait rather than deadlock -- that wait only ends when a leader writes the ID, and
// that leader is now itself -- perform the shared-storage writes it skipped as a
// passive, and thereby unblock the other candidate.
TEST_F(GcsLeaderElectionTestBase, TestColdStartPromotionBootsWinnerAndLoser) {
  // Private to GcsServer::GetOrGenerateClusterId. Getting it wrong here surfaces as the
  // post-promotion assertion failing, not as a silent pass.
  const std::string cluster_id_ns = "cluster";

  auto winner = MakePassiveServer("MockedWinnerGcsServer");
  auto loser = MakePassiveServer("MockedLoserGcsServer");

  // Had either written the cluster ID, it would have finished starting. The retry runs
  // every second, so this window covers several attempts for both.
  EXPECT_FALSE(winner->WaitForStarted(std::chrono::seconds(5)));
  EXPECT_FALSE(loser->server().IsStarted());
  ASSERT_FALSE(StorageHas(cluster_id_ns, kClusterIdKey));
  ASSERT_FALSE(StorageHas("", kGcsPidKey));
  ASSERT_FALSE(StorageHas(kGcsAutoscalerStateNamespace, kGcsAutoscalerV2EnabledKey));

  Promote(*winner);

  EXPECT_TRUE(winner->WaitForStarted(std::chrono::seconds(30)));
  EXPECT_TRUE(WaitForCondition(
      [this, &cluster_id_ns]() {
        return StorageHas(cluster_id_ns, kClusterIdKey) && StorageHas("", kGcsPidKey) &&
               StorageHas(kGcsAutoscalerStateNamespace, kGcsAutoscalerV2EnabledKey);
      },
      /*timeout_ms=*/30000));

  // The loser adopts the ID the winner minted and finishes starting, still passive.
  EXPECT_TRUE(loser->WaitForStarted(std::chrono::seconds(30)));
  EXPECT_FALSE(loser->server().IsLeader());
  EXPECT_EQ(loser->server().GetClusterId(), winner->server().GetClusterId());
}

// The cold start driven by the elector instead of the test: both heads compete for one
// lease, and exactly the winner is promoted.
TEST_F(GcsLeaderElectionTestBase, TestElectorPromotesExactlyOneHead) {
  const std::string cluster_id_ns = "cluster";
  auto lease = std::make_shared<InMemoryLeaseClient>();
  auto first = MakePassiveServer("MockedFirstGcsServer", lease);
  auto second = MakePassiveServer("MockedSecondGcsServer", lease);

  ASSERT_TRUE(WaitForCondition(
      [&first, &second]() {
        return first->server().IsLeader() || second->server().IsLeader();
      },
      /*timeout_ms=*/30000));
  GcsServerWithThread &leader = first->server().IsLeader() ? *first : *second;
  GcsServerWithThread &standby = first->server().IsLeader() ? *second : *first;
  const std::string winner = lease->Holder();
  EXPECT_FALSE(winner.empty());

  // The winner wrote the cluster ID, so the standby finishes starting and stays passive.
  EXPECT_TRUE(leader.WaitForStarted(std::chrono::seconds(30)));
  EXPECT_TRUE(standby.WaitForStarted(std::chrono::seconds(30)));
  EXPECT_FALSE(standby.server().IsLeader());
  EXPECT_EQ(standby.server().GetClusterId(), leader.server().GetClusterId());
  EXPECT_EQ(lease->Holder(), winner);

  // The stored cluster ID is the one both heads adopted, and the winner wrote the
  // active-only keys it skipped while it was still a candidate.
  EXPECT_EQ(StorageGet(cluster_id_ns, kClusterIdKey),
            leader.server().GetClusterId().Binary());
  const auto expected_v2_flag =
      std::to_string(static_cast<int>(RayConfig::instance().enable_autoscaler_v2()));
  EXPECT_TRUE(WaitForCondition(
      [this, &expected_v2_flag]() {
        return StorageGet("", kGcsPidKey) == std::to_string(getpid()) &&
               StorageGet(kGcsAutoscalerStateNamespace, kGcsAutoscalerV2EnabledKey) ==
                   expected_v2_flag;
      },
      /*timeout_ms=*/30000));
}

// Stopping the leader releases the lease, so the standby takes over well before the
// lease would have expired.
TEST_F(GcsLeaderElectionTestBase, TestStoppedLeaderHandsOverToStandby) {
  const std::string cluster_id_ns = "cluster";
  auto lease = std::make_shared<InMemoryLeaseClient>();
  auto leader = MakePassiveServer("MockedLeaderGcsServer", lease);
  ASSERT_TRUE(WaitForLeader(*leader, std::chrono::seconds(30)));
  // Client() caches the port, which is only bound once startup finishes.
  ASSERT_TRUE(leader->WaitForStarted(std::chrono::seconds(30)));
  const std::string leader_holder = lease->Holder();
  EXPECT_EQ(lease->Transitions(), 1);
  // The leader recorded its epoch in Redis under its lease holder ID.
  EXPECT_EQ(StoredLeaderRecord(), absl::StrCat("1:", leader_holder));

  // Both heads run in this process, so their real pids match; a sentinel makes the
  // takeover's rewrite observable. Wait for the leader's own write first so it cannot
  // land after the sentinel.
  ASSERT_TRUE(WaitForCondition(
      [this]() { return StorageGet("", kGcsPidKey) == std::to_string(getpid()); },
      /*timeout_ms=*/30000));
  PutInStorage("", kGcsPidKey, "old-leader-pid");

  // State the new leader must load back from storage rather than inherit in memory.
  auto seeded_node = GenNodeInfo(1, "127.0.0.1", "seeded_node");
  ASSERT_TRUE(RegisterNodeOn(leader->Client(), *seeded_node).ok());
  ASSERT_TRUE(NodesInStorage().contains(NodeID::FromBinary(seeded_node->node_id())));

  auto standby = StartPassiveServer("MockedStandbyGcsServer", lease);
  EXPECT_FALSE(standby->server().IsLeader());
  const ClusterID cluster_id = leader->server().GetClusterId();
  EXPECT_EQ(StorageGet("", kGcsPidKey), "old-leader-pid");

  leader->Stop();
  EXPECT_TRUE(WaitForLeader(
      *standby,
      std::chrono::seconds(RayConfig::instance().gcs_leader_election_lease_duration_s() -
                           1)));
  EXPECT_NE(lease->Holder(), leader_holder);
  EXPECT_FALSE(lease->Holder().empty());
  EXPECT_EQ(standby->server().GetClusterId(), cluster_id);
  // The new leader acquired the lease after a release, which is a transition too, and
  // claimed that epoch in Redis.
  EXPECT_EQ(lease->Transitions(), 2);
  EXPECT_EQ(StoredLeaderRecord(), absl::StrCat("2:", lease->Holder()));

  // The cluster ID is untouched, the active-only keys now belong to the new leader, and
  // the node the old leader persisted is visible through the new one.
  EXPECT_EQ(StorageGet(cluster_id_ns, kClusterIdKey), cluster_id.Binary());
  EXPECT_TRUE(WaitForCondition(
      [this]() { return StorageGet("", kGcsPidKey) == std::to_string(getpid()); },
      /*timeout_ms=*/30000));
  auto nodes = GetAllNodeInfoFrom(standby->Client());
  ASSERT_EQ(nodes.size(), 1);
  EXPECT_EQ(nodes[0].node_id(), seeded_node->node_id());
}

// A leader that finds another head holding the lease must exit at once, since the new
// leader may already be writing to storage.
TEST_F(GcsLeaderElectionTestBase, TestLeaderExitsWhenLeaseIsTakenOver) {
  EXPECT_DEATH(
      {
        auto lease = std::make_shared<InMemoryLeaseClient>();
        auto leader = MakePassiveServer("MockedLeaderGcsServer", lease);
        RAY_CHECK(WaitForLeader(*leader, std::chrono::seconds(30)));
        lease->TakeOver("another-head");
        // The next renewal, one retry period away, sees the new holder.
        std::this_thread::sleep_for(std::chrono::seconds(
            RayConfig::instance().gcs_leader_election_lease_duration_s()));
      },
      "GCS lost the leader lease");
}

// A leader that cannot renew must exit before its lease can expire, because it cannot
// tell an API server outage from its own network partition.
TEST_F(GcsLeaderElectionTestBase, TestLeaderExitsWhenRenewalsKeepFailing) {
  EXPECT_DEATH(
      {
        // Short timings so the watchdog fires quickly; this runs in the forked child
        // only.
        RayConfig::instance().gcs_leader_election_lease_duration_s() = 3;
        RayConfig::instance().gcs_leader_election_renew_deadline_s() = 2;
        RayConfig::instance().gcs_leader_election_retry_period_s() = 1;
        auto lease = std::make_shared<InMemoryLeaseClient>();
        auto leader = MakePassiveServer("MockedLeaderGcsServer", lease);
        RAY_CHECK(WaitForLeader(*leader, std::chrono::seconds(30)));
        lease->SetUnreachable(true);
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "GCS lost the leader lease");
}

// A lease lost while promotion is in flight must abort it, even before the process exits:
// another head may already be writing as the leader.
TEST_F(GcsLeaderElectionTestBase, TestLeaseLostDuringPromotionAbortsIt) {
  EXPECT_DEATH(
      {
        PutInStorage("cluster", kClusterIdKey, ClusterID::FromRandom().Binary());
        PutInStorage("", kGcsPidKey, "leader-pid");
        // Faster acquire and renew attempts; this runs in the forked child only.
        RayConfig::instance().gcs_leader_election_retry_period_s() = 1;
        auto lease = std::make_shared<InMemoryLeaseClient>();
        lease->TakeOver("another-head");
        auto passive = StartPassiveServer("MockedPassiveGcsServer", lease);
        const std::string tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string kv_watermark = WatermarkIncarnation("gcs_internal_kv");

        // Hold the exit on lease loss until the aborted promotion has been checked.
        std::promise<void> lost;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&lost, checked_future](const std::string &, const std::string &) {
              lost.set_value();
              checked_future.wait();
            }});

        // Block the io context so the promotion stays queued until the lease is lost.
        std::promise<void> blocked;
        std::promise<void> release;
        auto release_future = release.get_future();
        passive->io_service().post(
            [&blocked, &release_future] {
              blocked.set_value();
              release_future.wait();
            },
            "test.BlockIoContext");
        blocked.get_future().wait();

        lease->Release("another-head");
        RAY_CHECK(WaitForCondition(
            [&lease]() {
              auto holder = lease->Holder();
              return !holder.empty() && holder != "another-head";
            },
            /*timeout_ms=*/10000));
        lease->TakeOver("another-head");
        RAY_CHECK(lost.get_future().wait_for(std::chrono::seconds(10)) ==
                  std::future_status::ready);

        release.set_value();
        RAY_CHECK(!WaitForLeader(*passive, std::chrono::seconds(3)));
        RAY_CHECK(StorageGet("", kGcsPidKey) == "leader-pid");
        // Taking the watermark over would make the real leader's next Redis reconnect
        // report lost writes.
        RAY_CHECK(WatermarkIncarnation("gcs_tables") == tables_watermark);
        RAY_CHECK(WatermarkIncarnation("gcs_internal_kv") == kv_watermark);
        std::cerr << "Promotion aborted after lease loss." << std::endl;
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "Promotion aborted after lease loss");
}

// The same during startup: a GCS that won and then lost the lease before it finished
// starting must not mint a cluster ID or boot as the leader.
TEST_F(GcsLeaderElectionTestBase, TestLeaseLostDuringStartupPromotionAbortsIt) {
  EXPECT_DEATH(
      {
        // Faster acquire and renew attempts; this runs in the forked child only.
        RayConfig::instance().gcs_leader_election_retry_period_s() = 1;
        auto lease = std::make_shared<InMemoryLeaseClient>();
        lease->TakeOver("another-head");
        // Empty storage, so it stays parked on the cluster-ID wait.
        auto passive = MakePassiveServer("MockedPassiveGcsServer", lease);
        RAY_CHECK(!passive->WaitForStarted(std::chrono::seconds(2)));

        std::promise<void> lost;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&lost, checked_future](const std::string &, const std::string &) {
              lost.set_value();
              checked_future.wait();
            }});

        std::promise<void> blocked;
        std::promise<void> release;
        auto release_future = release.get_future();
        passive->io_service().post(
            [&blocked, &release_future] {
              blocked.set_value();
              release_future.wait();
            },
            "test.BlockIoContext");
        blocked.get_future().wait();

        lease->Release("another-head");
        RAY_CHECK(WaitForCondition(
            [&lease]() {
              auto holder = lease->Holder();
              return !holder.empty() && holder != "another-head";
            },
            /*timeout_ms=*/10000));
        lease->TakeOver("another-head");
        RAY_CHECK(lost.get_future().wait_for(std::chrono::seconds(10)) ==
                  std::future_status::ready);

        release.set_value();
        // The cluster-ID wait retries every second, so this covers several attempts.
        RAY_CHECK(!passive->WaitForStarted(std::chrono::seconds(3)));
        RAY_CHECK(!passive->server().IsLeader());
        RAY_CHECK(!StorageHas("cluster", kClusterIdKey));
        std::cerr << "Startup promotion aborted after lease loss." << std::endl;
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "Startup promotion aborted after lease loss");
}

// The same when the lease is lost while the promotion is claiming its epoch in Redis,
// before the table load: it must not start the load or take the write watermark over.
TEST_F(GcsLeaderElectionTestBase, TestLeaseLostDuringEpochClaimAbortsPromotion) {
  EXPECT_DEATH(
      {
        PutInStorage("cluster", kClusterIdKey, ClusterID::FromRandom().Binary());
        PutInStorage("", kGcsPidKey, "leader-pid");
        // Faster acquire and renew attempts; this runs in the forked child only.
        RayConfig::instance().gcs_leader_election_retry_period_s() = 1;
        auto lease = std::make_shared<InMemoryLeaseClient>();
        lease->TakeOver("another-head");
        auto passive = StartPassiveServer("MockedPassiveGcsServer", lease);
        const std::string tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string kv_watermark = WatermarkIncarnation("gcs_internal_kv");
        const int64_t hscans_before = HscanCalls();

        // Hold the exit on lease loss until the aborted promotion has been checked.
        std::promise<void> lost;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&lost, checked_future](const std::string &, const std::string &) {
              lost.set_value();
              checked_future.wait();
            }});

        // Send the epoch claim once the lease is won, then hold the io context so the
        // claim's continuation cannot run until the lease is lost.
        std::promise<void> won;
        std::promise<void> claiming;
        std::promise<void> release;
        auto won_future = won.get_future();
        auto release_future = release.get_future();
        passive->io_service().post(
            [&passive, &won_future, &claiming, &release_future] {
              won_future.wait();
              passive->server().PromoteToLeader(/*epoch=*/1);
              claiming.set_value();
              release_future.wait();
            },
            "test.PromoteThenBlockIoContext");

        lease->Release("another-head");
        RAY_CHECK(WaitForCondition(
            [&lease]() {
              auto holder = lease->Holder();
              return !holder.empty() && holder != "another-head";
            },
            /*timeout_ms=*/10000));
        won.set_value();
        claiming.get_future().wait();
        lease->TakeOver("another-head");
        RAY_CHECK(lost.get_future().wait_for(std::chrono::seconds(10)) ==
                  std::future_status::ready);

        release.set_value();
        RAY_CHECK(!WaitForLeader(*passive, std::chrono::seconds(3)));
        RAY_CHECK(StorageGet("", kGcsPidKey) == "leader-pid");
        RAY_CHECK(WatermarkIncarnation("gcs_tables") == tables_watermark);
        RAY_CHECK(WatermarkIncarnation("gcs_internal_kv") == kv_watermark);
        // The table load did not even start. Without this, the check after the load
        // would hide a missing check after the claim.
        RAY_CHECK(HscanCalls() == hscans_before);
        std::cerr << "Promotion aborted after lease loss during the epoch claim."
                  << std::endl;
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "Promotion aborted after lease loss during the epoch claim");
}

// The same for a GCS that has not finished starting, stopped while it claims its
// epoch. No table load follows the claim there, so the check after the claim is what
// keeps a stopped GCS from marking itself the leader.
TEST_F(GcsLeaderElectionTestBase, TestStopDuringStartupEpochClaimAbortsPromotion) {
  auto lease = std::make_shared<InMemoryLeaseClient>();
  lease->TakeOver("another-head");
  // Empty storage, so it stays parked on the cluster-ID wait.
  auto passive = MakePassiveServer("MockedPassiveGcsServer", lease);
  ASSERT_FALSE(passive->WaitForStarted(std::chrono::seconds(2)));

  // Same handler, so the claim cannot complete before Stop(). The io context keeps
  // running, so the claim's continuation does run afterwards.
  std::promise<void> posted;
  passive->io_service().post(
      [&passive, &posted] {
        passive->server().PromoteToLeader(/*epoch=*/1);
        passive->server().Stop();
        posted.set_value();
      },
      "test.PromoteThenStop");
  posted.get_future().wait();

  EXPECT_FALSE(WaitForLeader(*passive, std::chrono::seconds(3)));
  EXPECT_FALSE(StorageHas("cluster", kClusterIdKey));
}

// The same for a GCS that has not finished starting and loses the lease while it
// claims its epoch. Later checks keep it from booting as the leader, but only the
// check after the claim keeps it from taking the write watermark over.
TEST_F(GcsLeaderElectionTestBase, TestLeaseLostDuringStartupEpochClaimAbortsPromotion) {
  EXPECT_DEATH(
      {
        // Faster acquire and renew attempts; this runs in the forked child only.
        RayConfig::instance().gcs_leader_election_retry_period_s() = 1;
        auto lease = std::make_shared<InMemoryLeaseClient>();
        lease->TakeOver("another-head");
        // Empty storage, so it stays parked on the cluster-ID wait.
        auto passive = MakePassiveServer("MockedPassiveGcsServer", lease);
        RAY_CHECK(!passive->WaitForStarted(std::chrono::seconds(2)));
        const std::string tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string kv_watermark = WatermarkIncarnation("gcs_internal_kv");

        std::promise<void> lost;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&lost, checked_future](const std::string &, const std::string &) {
              lost.set_value();
              checked_future.wait();
            }});

        // Send the epoch claim once the lease is won, then hold the io context so the
        // claim's continuation cannot run until the lease is lost.
        std::promise<void> won;
        std::promise<void> claiming;
        std::promise<void> release;
        auto won_future = won.get_future();
        auto release_future = release.get_future();
        passive->io_service().post(
            [&passive, &won_future, &claiming, &release_future] {
              won_future.wait();
              passive->server().PromoteToLeader(/*epoch=*/1);
              claiming.set_value();
              release_future.wait();
            },
            "test.PromoteThenBlockIoContext");

        lease->Release("another-head");
        RAY_CHECK(WaitForCondition(
            [&lease]() {
              auto holder = lease->Holder();
              return !holder.empty() && holder != "another-head";
            },
            /*timeout_ms=*/10000));
        won.set_value();
        claiming.get_future().wait();
        lease->TakeOver("another-head");
        RAY_CHECK(lost.get_future().wait_for(std::chrono::seconds(10)) ==
                  std::future_status::ready);

        release.set_value();
        // The cluster-ID wait retries every second, so this covers several attempts.
        RAY_CHECK(!passive->WaitForStarted(std::chrono::seconds(3)));
        RAY_CHECK(!passive->server().IsLeader());
        RAY_CHECK(!StorageHas("cluster", kClusterIdKey));
        RAY_CHECK(WatermarkIncarnation("gcs_tables") == tables_watermark);
        RAY_CHECK(WatermarkIncarnation("gcs_internal_kv") == kv_watermark);
        std::cerr << "Startup promotion aborted after lease loss during the epoch claim."
                  << std::endl;
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "Startup promotion aborted after lease loss during the epoch claim");
}

// Fenced writes cannot carry a batch larger than the script can unpack. A standby
// configured with one must fail when it starts, not when it is promoted in the middle
// of a failover.
TEST_F(GcsLeaderElectionTestBase, TestStandbyWithTooLargeABatchSizeFailsAtStartup) {
  EXPECT_DEATH(
      {
        RayConfig::instance().maximum_gcs_storage_operation_batch_size() =
            gcs::RedisAsyncContext::kMaxFencedWriteArguments + 1;
        // Another head holds the lease, so this one is never promoted.
        auto lease = std::make_shared<InMemoryLeaseClient>();
        lease->TakeOver("another-head");
        auto passive = MakePassiveServer("MockedPassiveGcsServer", lease);
      },
      "maximum_gcs_storage_operation_batch_size must not exceed");
}

// The same when the lease is lost while the promotion is loading tables, after its
// epoch claim succeeded: the load's continuation must not finish the promotion or take
// the write watermark over.
TEST_F(GcsLeaderElectionTestBase, TestLeaseLostDuringTableLoadAbortsPromotion) {
  EXPECT_DEATH(
      {
        PutInStorage("cluster", kClusterIdKey, ClusterID::FromRandom().Binary());
        PutInStorage("", kGcsPidKey, "leader-pid");
        // Faster acquire and renew attempts; this runs in the forked child only.
        RayConfig::instance().gcs_leader_election_retry_period_s() = 1;
        auto lease = std::make_shared<InMemoryLeaseClient>();
        lease->TakeOver("another-head");
        auto passive = StartPassiveServer("MockedPassiveGcsServer", lease);
        const std::string tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string kv_watermark = WatermarkIncarnation("gcs_internal_kv");

        // Hold the exit on lease loss until the aborted promotion has been checked.
        std::promise<void> lost;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&lost, checked_future](const std::string &, const std::string &) {
              lost.set_value();
              checked_future.wait();
            }});

        // Once the promotion is loading the tables, hold the io context so the load's
        // continuation cannot run until the lease is lost.
        std::promise<void> loading;
        std::promise<void> release;
        auto release_future = release.get_future().share();
        RunOnceTableLoadStarts(*passive, [&loading, release_future] {
          loading.set_value();
          release_future.wait();
        });

        // The elector wins the lease and promotes the server.
        lease->Release("another-head");
        RAY_CHECK(loading.get_future().wait_for(std::chrono::seconds(30)) ==
                  std::future_status::ready);
        // The claim went through, so this is past the check that follows it.
        RAY_CHECK(StoredLeaderRecord() == absl::StrCat("2:", lease->Holder()));
        lease->TakeOver("another-head");
        RAY_CHECK(lost.get_future().wait_for(std::chrono::seconds(10)) ==
                  std::future_status::ready);

        release.set_value();
        RAY_CHECK(!WaitForLeader(*passive, std::chrono::seconds(3)));
        RAY_CHECK(StorageGet("", kGcsPidKey) == "leader-pid");
        RAY_CHECK(WatermarkIncarnation("gcs_tables") == tables_watermark);
        RAY_CHECK(WatermarkIncarnation("gcs_internal_kv") == kv_watermark);
        std::cerr << "Promotion aborted after lease loss during the table load."
                  << std::endl;
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "Promotion aborted after lease loss during the table load");
}

// A head that wins the lease on a cold start writes the active-only keys once. A second
// write would overwrite the first, which the pid write logs as a failure.
TEST_F(GcsLeaderElectionTestBase, TestColdStartWritesActiveOnlyKeysOnce) {
  RedisCommandMonitor monitor;
  auto lease = std::make_shared<InMemoryLeaseClient>();
  auto leader = MakePassiveServer("MockedLeaderGcsServer", lease);
  ASSERT_TRUE(WaitForLeader(*leader, std::chrono::seconds(30)));
  ASSERT_TRUE(leader->WaitForStarted(std::chrono::seconds(30)));
  // A running leader keeps writing to Redis, so the monitor would never go quiet.
  leader->Stop();

  int pid_writes = 0;
  for (const auto &command : monitor.Drain()) {
    // The write goes out inside the fencing script. MONITOR also lists the HSET the
    // script runs, so count what the GCS sent.
    if (IsClientCommand(command, "EVAL") &&
        absl::StrContains(absl::AsciiStrToUpper(command), "\"HSET\"") &&
        absl::StrContains(command, kGcsPidKey)) {
      ++pid_writes;
    }
  }
  EXPECT_EQ(pid_writes, 1);
}

// A promotion that arrives after Stop() released the lease must not make a GCS that never
// finished starting the leader: it would then mint a cluster ID as if it held the lease.
TEST_F(GcsLeaderElectionTestBase, TestPromotionAfterStopBeforeStartupIsIgnored) {
  const std::string cluster_id_ns = "cluster";
  auto passive = MakePassiveServer("MockedPassiveGcsServer");
  // Empty storage, so it stays parked on the cluster-ID wait.
  ASSERT_FALSE(passive->WaitForStarted(std::chrono::seconds(2)));

  EXPECT_FALSE(StopThenPromote(*passive));
  EXPECT_FALSE(StorageHas(cluster_id_ns, kClusterIdKey));
}

// Stop() resets the KV manager, so the cluster-ID retry must not run after it. The io
// context keeps running here, unlike in the GCS binary, so the 1s retry timer does fire.
TEST_F(GcsLeaderElectionTestBase, TestStopDuringClusterIdWaitStopsRetrying) {
  auto passive = MakePassiveServer("MockedPassiveGcsServer");
  // Empty storage, so it stays parked on the cluster-ID wait.
  ASSERT_FALSE(passive->WaitForStarted(std::chrono::seconds(2)));

  std::promise<void> stopped;
  passive->io_service().post(
      [&passive, &stopped] {
        passive->server().Stop();
        stopped.set_value();
      },
      "test.StopDuringClusterIdWait");
  stopped.get_future().wait();

  // Covers several retry attempts.
  std::this_thread::sleep_for(std::chrono::seconds(3));
  EXPECT_FALSE(passive->server().IsStarted());
  EXPECT_FALSE(StorageHas("cluster", kClusterIdKey));
}

// Leader election needs a node ID: the holder ID is derived from it, and without it two
// heads on one host would compete under the same identity.
TEST_F(GcsLeaderElectionTestBase, TestLeaderElectionRequiresNodeId) {
  gcs::GcsServerConfig config =
      MakeGcsServerConfig("MockedGcsServerWithoutNodeId", /*leader_elect=*/true);
  config.node_id = "";
  EXPECT_DEATH(
      {
        instrumented_io_context io_service;
        gcs::GcsServer server(config, fake_metrics_, io_service);
      },
      "GCS leader election requires a node ID");
}

// Without a test lease the GCS uses the Kubernetes one, which needs a lease name.
TEST_F(GcsLeaderElectionTestBase, TestLeaderElectionRequiresLeaseName) {
  gcs::GcsServerConfig config =
      MakeGcsServerConfig("MockedGcsServerWithoutLease", /*leader_elect=*/true);
  config.lease_client = nullptr;
  EXPECT_DEATH(
      {
        RayConfig::instance().gcs_leader_election_lease_name() = "";
        instrumented_io_context io_service;
        gcs::GcsServer server(config, fake_metrics_, io_service);
      },
      "gcs_leader_election_lease_name must be set");
}

// The heads only agree on a leader's writes through storage they share. In-memory and
// RocksDB storage are both local to one head.
TEST_F(GcsLeaderElectionTestBase, TestLeaderElectionRequiresRedisStorage) {
  gcs::GcsServerConfig config =
      MakeGcsServerConfig("MockedGcsServerWithoutRedis", /*leader_elect=*/true);
  config.redis_address = "";
  EXPECT_DEATH(
      {
        RayConfig::instance().gcs_storage() = gcs::GcsServer::kInMemoryStorage;
        instrumented_io_context io_service;
        gcs::GcsServer server(config, fake_metrics_, io_service);
      },
      "GCS leader election requires Redis storage");
#if defined(__linux__)
  EXPECT_DEATH(
      {
        RayConfig::instance().gcs_storage() = gcs::GcsServer::kRocksDbStorage;
        RayConfig::instance().gcs_storage_path() = ::testing::TempDir();
        instrumented_io_context io_service;
        gcs::GcsServer server(config, fake_metrics_, io_service);
      },
      "GCS leader election requires Redis storage");
#endif
}

// Stop() must return, and release the lease, while a raylet still holds a RaySyncer
// stream open. Cancelling the stream finishes it on the syncer's io context, so that io
// context has to outlive the gRPC shutdown.
TEST_F(GcsLeaderElectionTestBase, TestStopWithOpenSyncerStreamReleasesLease) {
  auto lease = std::make_shared<InMemoryLeaseClient>();
  auto leader = MakePassiveServer("MockedLeaderGcsServer", lease);
  ASSERT_TRUE(WaitForLeader(*leader, std::chrono::seconds(30)));
  ASSERT_TRUE(leader->WaitForStarted(std::chrono::seconds(30)));
  ASSERT_FALSE(lease->Holder().empty());

  auto channel =
      grpc::CreateChannel("localhost:" + std::to_string(leader->server().GetPort()),
                          grpc::InsecureChannelCredentials());
  auto stub = rpc::syncer::RaySyncer::NewStub(channel);
  grpc::ClientContext context;
  context.AddMetadata("node_id", NodeID::FromRandom().Hex());
  auto auth_token = rpc::AuthenticationTokenLoader::instance().GetToken();
  if (auth_token && !auth_token->empty()) {
    auth_token->SetMetadata(context);
  }
  auto stream = stub->StartSync(&context);
  // The server answers with its own node ID once its side of the stream is up.
  stream->WaitForInitialMetadata();
  ASSERT_EQ(context.GetServerInitialMetadata().count("node_id"), 1);

  // If Stop() hangs, so does this future's destructor, and the test times out.
  auto stopped = std::async(std::launch::async, [&leader]() { leader->Stop(); });
  ASSERT_EQ(stopped.wait_for(std::chrono::seconds(30)), std::future_status::ready);
  EXPECT_TRUE(lease->Holder().empty());
}

// With leader election off, nothing about leader epochs reaches Redis: writes go out
// as plain commands, as before.
TEST_F(GcsServerTest, TestWritesAreNotFencedWithoutLeaderElection) {
  auto node = GenNodeInfo(1, "127.0.0.1", "node");
  rpc::RegisterNodeRequest request;
  request.mutable_node_info()->CopyFrom(*node);
  ASSERT_TRUE(RegisterNode(request));
  EXPECT_TRUE(InternalKVGet("", kGcsPidKey).has_value());

  EXPECT_EQ(StoredLeaderEpoch(), "");
  EXPECT_FALSE(
      absl::StrContains(RedisCommandText({"INFO", "commandstats"}), "cmdstat_eval"));
}

// A cold start through the elector: the winner claims the lease's epoch before it
// writes anything, and from then on every write of both its Redis clients -- the GCS
// tables, the internal KV, and their write watermark markers -- goes through the
// fencing script.
TEST_F(GcsLeaderElectionTestBase, TestColdStartPromotionFencesBothRedisClients) {
  RedisCommandMonitor monitor;
  auto lease = std::make_shared<InMemoryLeaseClient>();
  auto leader = MakePassiveServer("MockedLeaderGcsServer", lease);
  ASSERT_TRUE(WaitForLeader(*leader, std::chrono::seconds(30)));
  ASSERT_TRUE(leader->WaitForStarted(std::chrono::seconds(30)));
  auto node = GenNodeInfo(1, "127.0.0.1", "node");
  ASSERT_TRUE(RegisterNodeOn(leader->Client(), *node).ok());
  EXPECT_EQ(lease->Transitions(), 1);
  EXPECT_EQ(StoredLeaderEpoch(), "1");
  // A running leader keeps writing to Redis, so the monitor would never go quiet.
  leader->Stop();

  const std::string ns = RayConfig::instance().external_storage_namespace();
  const std::string epoch_key = absl::StrCat("RAY", ns, "@GCS_LEADER_EPOCH");
  bool claimed = false;
  bool wrote_tables = false;
  bool wrote_kv = false;
  bool wrote_watermark = false;
  for (const auto &command : monitor.Drain()) {
    for (std::string_view verb : {"HSET", "HSETNX", "HDEL", "INCRBY", "SET"}) {
      EXPECT_FALSE(IsClientCommand(command, verb)) << "unfenced write: " << command;
    }
    if (!IsClientCommand(command, "EVAL")) {
      continue;
    }
    // Every script names the epoch key and the epoch.
    EXPECT_TRUE(absl::StrContains(command, absl::StrCat("\"", epoch_key, "\" \"1\"")))
        << command;
    if (absl::StrContains(command, "\"SETNX\"")) {
      // The claim comes before any other write.
      EXPECT_FALSE(wrote_tables || wrote_kv || wrote_watermark) << command;
      claimed = true;
      continue;
    }
    EXPECT_TRUE(claimed) << "write before the epoch was claimed: " << command;
    wrote_tables |= absl::StrContains(command, absl::StrCat("\"RAY", ns, "@NODE\""));
    wrote_kv |= absl::StrContains(command, absl::StrCat("\"RAY", ns, "@KV\""));
    wrote_watermark |=
        absl::StrContains(command, absl::StrCat("\"RAY", ns, "@WriteWatermark\""));
  }
  EXPECT_TRUE(claimed);
  EXPECT_TRUE(wrote_tables);
  EXPECT_TRUE(wrote_kv);
  EXPECT_TRUE(wrote_watermark);
}

// The split brain the fencing is for. The old leader does not notice that it was
// replaced -- its lease client never tells it -- and keeps writing: every leader
// reports its usage counters to the internal KV on a timer, which no RPC gate is in
// the way of. Once the new leader has claimed its epoch, Redis refuses the old
// leader's next write without changing anything, and the old leader exits.
//
// No RPC clients in here: a gRPC client created in the forked death test child never
// connects.
TEST_F(GcsLeaderElectionTestBase, TestStaleLeaderIsFencedAndExits) {
  EXPECT_DEATH(
      {
        // The timer above runs at half this interval; this runs in the forked child
        // only.
        RayConfig::instance().metrics_report_interval_ms() = 400;
        // Both heads use a lease that never promotes or demotes them, so the test
        // decides who leads and with which epoch.
        auto old_leader = MakePassiveServer("MockedOldLeaderGcsServer");
        Promote(*old_leader, /*epoch=*/1);
        RAY_CHECK(old_leader->WaitForStarted(std::chrono::seconds(30)));
        RAY_CHECK(old_leader->server().IsLeader());
        RAY_CHECK(StoredLeaderEpoch() == "1");
        const std::string old_tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string old_kv_watermark = WatermarkIncarnation("gcs_internal_kv");
        RAY_CHECK(!old_tables_watermark.empty() && !old_kv_watermark.empty());

        // Hold the exit until the outcome has been checked. Either Redis client of
        // the old leader can be the one fenced, and both can be, on their own threads.
        std::mutex mutex;
        std::string fatal_message;
        std::promise<void> fenced;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&mutex, &fatal_message, &fenced, checked_future](
                 const std::string &, const std::string &message) {
              {
                std::lock_guard<std::mutex> lock(mutex);
                if (fatal_message.empty()) {
                  fatal_message = message;
                  fenced.set_value();
                }
              }
              checked_future.wait();
            }});

        auto new_leader = StartPassiveServer("MockedNewLeaderGcsServer");
        Promote(*new_leader, /*epoch=*/2);
        RAY_CHECK(WaitForLeader(*new_leader, std::chrono::seconds(30)));

        // The old leader's next periodic write is refused.
        RAY_CHECK(fenced.get_future().wait_for(std::chrono::seconds(30)) ==
                  std::future_status::ready);
        {
          std::lock_guard<std::mutex> lock(mutex);
          RAY_CHECK(absl::StrContains(fatal_message, "GCS Redis write fenced"))
              << fatal_message;
          RAY_CHECK(absl::StrContains(fatal_message, "@GCS_LEADER_EPOCH"))
              << fatal_message;
        }
        // The leader gate closes before the exit.
        RAY_CHECK(!old_leader->server().IsLeader());

        // Long enough for several more timer rounds of both heads. The refused write
        // and the watermark marker behind it left no trace: both watermark fields
        // belong to the new leader, whose reconnect check would otherwise fail, and
        // the epoch is still the new leader's.
        std::this_thread::sleep_for(std::chrono::seconds(2));
        const std::string tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string kv_watermark = WatermarkIncarnation("gcs_internal_kv");
        RAY_CHECK(!tables_watermark.empty() && tables_watermark != old_tables_watermark);
        RAY_CHECK(!kv_watermark.empty() && kv_watermark != old_kv_watermark);
        RAY_CHECK(StoredLeaderEpoch() == "2");
        RAY_CHECK(new_leader->server().IsLeader());
        std::cerr << "Stale leader fenced without touching storage." << std::endl;
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "Stale leader fenced without touching storage");
}

// Two heads with the same lease epoch, which can happen if the lease is deleted and
// created again within the same second while the first leader is still running. Redis
// has the first leader's lease holder ID on record with the epoch, so the second
// head is refused when it claims the epoch and exits before it loads or writes
// anything; the first carries on.
TEST_F(GcsLeaderElectionTestBase, TestPromotionWithAnotherLeadersEpochExits) {
  EXPECT_DEATH(
      {
        auto leader = MakePassiveServer("MockedLeaderGcsServer");
        Promote(*leader, /*epoch=*/1);
        RAY_CHECK(leader->WaitForStarted(std::chrono::seconds(30)));
        PutInStorage("", kGcsPidKey, "leader-pid");
        const std::string record = StoredLeaderRecord();
        RAY_CHECK(absl::StartsWith(record, "1:")) << record;
        const std::string tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string kv_watermark = WatermarkIncarnation("gcs_internal_kv");

        std::promise<void> fenced;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&fenced, checked_future](const std::string &, const std::string &) {
              fenced.set_value();
              checked_future.wait();
            }});

        // Given a lease client of its own, this head gets a lease holder ID of its
        // own, unlike the heads that share the one the tests promote with.
        auto other = StartPassiveServer("MockedOtherGcsServer",
                                        std::make_shared<HeldElsewhereLeaseClient>());
        Promote(*other, /*epoch=*/1);
        RAY_CHECK(fenced.get_future().wait_for(std::chrono::seconds(30)) ==
                  std::future_status::ready);
        RAY_CHECK(!other->server().IsLeader());
        RAY_CHECK(leader->server().IsLeader());
        RAY_CHECK(StoredLeaderRecord() == record);
        RAY_CHECK(StorageGet("", kGcsPidKey) == "leader-pid");
        RAY_CHECK(WatermarkIncarnation("gcs_tables") == tables_watermark);
        RAY_CHECK(WatermarkIncarnation("gcs_internal_kv") == kv_watermark);
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "GCS Redis write fenced: this GCS writes with leader epoch 1 as lease holder");
}

// A head whose lease epoch is lower than the one Redis holds must not become the
// leader. That is a lease that was deleted and created again by a head whose clock is
// behind the recorded epoch, or a head that was paused between winning the
// lease and promoting while a successor took over. It exits before it loads or writes
// anything.
TEST_F(GcsLeaderElectionTestBase, TestPromotionWithAStaleEpochExits) {
  EXPECT_DEATH(
      {
        auto leader = MakePassiveServer("MockedLeaderGcsServer");
        Promote(*leader, /*epoch=*/5);
        RAY_CHECK(leader->WaitForStarted(std::chrono::seconds(30)));
        PutInStorage("", kGcsPidKey, "leader-pid");
        const std::string tables_watermark = WatermarkIncarnation("gcs_tables");
        const std::string kv_watermark = WatermarkIncarnation("gcs_internal_kv");

        std::promise<void> fenced;
        std::promise<void> checked;
        auto checked_future = checked.get_future().share();
        RayLog::AddFatalLogCallbacks(
            {[&fenced, checked_future](const std::string &, const std::string &) {
              fenced.set_value();
              checked_future.wait();
            }});

        auto stale = StartPassiveServer("MockedStaleGcsServer");
        Promote(*stale, /*epoch=*/1);
        RAY_CHECK(fenced.get_future().wait_for(std::chrono::seconds(30)) ==
                  std::future_status::ready);
        RAY_CHECK(!stale->server().IsLeader());
        RAY_CHECK(StoredLeaderEpoch() == "5");
        RAY_CHECK(StorageGet("", kGcsPidKey) == "leader-pid");
        RAY_CHECK(WatermarkIncarnation("gcs_tables") == tables_watermark);
        RAY_CHECK(WatermarkIncarnation("gcs_internal_kv") == kv_watermark);
        checked.set_value();
        std::this_thread::sleep_for(std::chrono::seconds(10));
      },
      "GCS Redis write fenced: this GCS writes with leader epoch 1");
}

// Adds a promoted leader, for the cases that need a standing leader to observe or to
// initialize storage. Both heads run with leader election enabled and start as
// candidates, which is the only topology a real cluster produces.
class GcsLeaderElectionTest : public GcsLeaderElectionTestBase {
 public:
  void SetUp() override {
    GcsLeaderElectionTestBase::SetUp();
    leader_ = MakePassiveServer("MockedLeaderGcsServer");
    // Cold start: storage has no cluster ID, so this head stays parked until it wins
    // the election, then mints the ID itself. Same as a real cluster coming up.
    Promote(*leader_);
    ASSERT_TRUE(leader_->WaitForStarted(std::chrono::seconds(30)));
    ASSERT_TRUE(leader_->server().IsLeader());
  }

  void TearDown() override {
    leader_.reset();
    GcsLeaderElectionTestBase::TearDown();
  }

 protected:
  rpc::GcsRpcClient &LeaderClient() { return leader_->Client(); }

  std::unique_ptr<GcsServerWithThread> leader_;
};

// What a passive gains by being promoted: the node table it never loaded, and an RPC
// gate that lets mutations through. A leader missing either one is not running the
// cluster.
TEST_F(GcsLeaderElectionTest, TestPromotionActivatesTheServer) {
  // Seed storage through the current leader.
  auto seeded_node = GenNodeInfo(1, "127.0.0.1", "seeded_node");
  (*seeded_node->mutable_resources_total())["CPU"] = 4;
  ASSERT_TRUE(RegisterNodeOn(LeaderClient(), *seeded_node).ok());

  auto passive = StartPassiveServer();

  // The node table was never loaded, so the seeded node is invisible here even though
  // the leader already persisted it.
  EXPECT_TRUE(GetAllNodeInfoFrom(passive->Client()).empty());

  auto rejected_node = GenNodeInfo(2, "127.0.0.2", "rejected_node");
  EXPECT_EQ(RegisterNodeOn(passive->Client(), *rejected_node).code(),
            StatusCode::GcsPassive);

  Promote(*passive);
  ASSERT_TRUE(WaitForLeader(*passive, std::chrono::seconds(30)));

  // Hydrated from storage, so the seeded node is now visible.
  auto nodes = GetAllNodeInfoFrom(passive->Client());
  ASSERT_EQ(nodes.size(), 1);
  EXPECT_EQ(nodes[0].node_id(), seeded_node->node_id());
  EXPECT_EQ(nodes[0].state(), rpc::GcsNodeInfo::ALIVE);

  // Hydration has to reach the resource manager too, not just the node table. The node
  // table load no longer fans out to the node-added listeners, so nothing else would
  // populate this view, and the managers hydrated after it schedule against it.
  auto resources = GetAllTotalResourcesFrom(passive->Client());
  ASSERT_EQ(resources.size(), 1);
  EXPECT_EQ(resources[0].node_id(), seeded_node->node_id());
  ASSERT_EQ(resources[0].resources_total().count("CPU"), 1);
  EXPECT_EQ(resources[0].resources_total().at("CPU"), 4);

  // The gate is open: the registration that was rejected while passive now succeeds.
  ASSERT_TRUE(RegisterNodeOn(passive->Client(), *rejected_node).ok());
  EXPECT_EQ(GetAllNodeInfoFrom(passive->Client()).size(), 2);

  passive->Stop();
}

// The head node handover, which is what a failover comes down to: the head this GCS
// cached while passive has to become durable, and the head it replaces -- still recorded
// ALIVE in storage, and loaded back by hydration -- has to be retired.
TEST_F(GcsLeaderElectionTest, TestPromotionHandsOverTheHeadNode) {
  // The previous leader's head, persisted before this GCS takes over.
  auto stale_head = GenNodeInfo(1, "127.0.0.2", "stale_head");
  stale_head->set_is_head_node(true);
  const NodeID stale_id = NodeID::FromBinary(stale_head->node_id());
  ASSERT_TRUE(RegisterNodeOn(LeaderClient(), *stale_head).ok());

  auto passive = StartPassiveServer();

  // This GCS's own head, on a different machine. Allowed through so the colocated
  // services can start; a remote worker node is not.
  auto new_head = GenNodeInfo(2, "127.0.0.3", "new_head");
  new_head->set_is_head_node(true);
  const NodeID new_id = NodeID::FromBinary(new_head->node_id());
  ASSERT_TRUE(RegisterNodeOn(passive->Client(), *new_head).ok());
  auto worker_node = GenNodeInfo(3, "127.0.0.4", "worker_node");
  EXPECT_EQ(RegisterNodeOn(passive->Client(), *worker_node).code(),
            StatusCode::GcsPassive);

  // Visible, but only from the cache: nothing reached storage.
  auto before = GetAllNodeInfoFrom(passive->Client());
  ASSERT_EQ(before.size(), 1);
  EXPECT_EQ(before[0].node_id(), new_head->node_id());
  EXPECT_FALSE(NodesInStorage().contains(new_id));

  Promote(*passive);
  ASSERT_TRUE(WaitForLeader(*passive, std::chrono::seconds(30)));

  // Neither head has a raylet behind it, so health checks would eventually mark both
  // dead on their own: ~20s here (health_check_initial_delay_ms +
  // health_check_failure_threshold * health_check_period_ms). Promotion takes well under
  // a second, so keep this timeout far below that -- raising it would let a broken
  // ordering pass on the health checker's back.
  EXPECT_TRUE(WaitForCondition(
      [this, stale_id, new_id]() {
        auto stored = NodesInStorage();
        auto stale = stored.find(stale_id);
        auto fresh = stored.find(new_id);
        return stale != stored.end() && stale->second.state() == rpc::GcsNodeInfo::DEAD &&
               fresh != stored.end() && fresh->second.state() == rpc::GcsNodeInfo::ALIVE;
      },
      /*timeout_ms=*/10000));

  int alive_heads = 0;
  for (const auto &entry : NodesInStorage()) {
    if (entry.second.is_head_node() && entry.second.state() == rpc::GcsNodeInfo::ALIVE) {
      ++alive_heads;
    }
  }
  EXPECT_EQ(alive_heads, 1);

  passive->Stop();
}

// The active-only keys across a takeover. A passive GCS has to leave the leader's values
// alone while passive and has to claim them once promoted, rather than leaving a dead
// leader's behind. Both GCS run in this one process, so their real pid and autoscaler
// flag are identical; stamping a sentinel first is what makes either half observable.
TEST_F(GcsLeaderElectionTest, TestPromotionRewritesActiveOnlyKeys) {
  PutInStorage("", kGcsPidKey, "leader-pid");
  PutInStorage(kGcsAutoscalerStateNamespace, kGcsAutoscalerV2EnabledKey, "leader-flag");

  // Running all the way through DoStart is the steady state of a standby: it joins a
  // cluster someone else initialized and then waits to be promoted.
  auto passive = StartPassiveServer();
  EXPECT_EQ(StorageGet("", kGcsPidKey), "leader-pid");
  EXPECT_EQ(StorageGet(kGcsAutoscalerStateNamespace, kGcsAutoscalerV2EnabledKey),
            "leader-flag");

  Promote(*passive);
  ASSERT_TRUE(WaitForLeader(*passive, std::chrono::seconds(30)));

  const auto expected_v2_flag =
      std::to_string(static_cast<int>(RayConfig::instance().enable_autoscaler_v2()));
  EXPECT_TRUE(WaitForCondition(
      [this, &expected_v2_flag]() {
        return StorageGet("", kGcsPidKey) == std::to_string(getpid()) &&
               StorageGet(kGcsAutoscalerStateNamespace, kGcsAutoscalerV2EnabledKey) ==
                   expected_v2_flag;
      },
      /*timeout_ms=*/30000));

  passive->Stop();
}

// A passive GCS writes nothing to Redis, its write watermark included. It shares
// the watermark's fields with the leader, so writing its own incarnation there would
// make the leader's next reconnect check report lost writes.
TEST_F(GcsLeaderElectionTest, TestPassiveLeavesTheWriteWatermarkAlone) {
  const std::string leader_tables = WatermarkIncarnation("gcs_tables");
  const std::string leader_kv = WatermarkIncarnation("gcs_internal_kv");
  ASSERT_FALSE(leader_tables.empty());
  ASSERT_FALSE(leader_kv.empty());

  auto passive = StartPassiveServer();
  // A marker the passive queued at startup would reach Redis within a round
  // trip on its connection; give both clients time to send one.
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  EXPECT_EQ(WatermarkIncarnation("gcs_tables"), leader_tables);
  EXPECT_EQ(WatermarkIncarnation("gcs_internal_kv"), leader_kv);

  passive->Stop();
}

// A passive GCS can sit through Redis reconnects before it is promoted, and a
// reconnect re-establishes only its async connection. Promotion must still take
// the watermark over instead of failing on the connection that was not.
TEST_F(GcsLeaderElectionTest, TestPromotionAfterARedisReconnectTakesOverTheWatermark) {
  const std::string leader_incarnation = WatermarkIncarnation();
  ASSERT_FALSE(leader_incarnation.empty());
  auto passive = StartPassiveServer();

  // The leader goes away first: a leader still running would read the promoted
  // server's markers on its next reconnect and, rightly, exit.
  leader_->Stop();
  // Close the passive's connections, as a Redis restart would; the data stays.
  ASSERT_NE(RedisCommandText({"CLIENT", "KILL", "TYPE", "normal"}), "0");

  Promote(*passive);
  ASSERT_TRUE(WaitForLeader(*passive, std::chrono::seconds(30)));
  auto node = GenNodeInfo(1, "127.0.0.1", "node_after_promotion");
  ASSERT_TRUE(RegisterNodeOn(passive->Client(), *node).ok());

  const std::string incarnation = WatermarkIncarnation();
  EXPECT_FALSE(incarnation.empty());
  EXPECT_NE(incarnation, leader_incarnation);

  passive->Stop();
}

// A promotion that arrives after Stop() released the lease must be ignored: the next
// leader may already hold the lease, so this GCS must not load tables or write the
// active-only keys.
TEST_F(GcsLeaderElectionTest, TestPromotionAfterStopIsIgnored) {
  PutInStorage("", kGcsPidKey, "leader-pid");
  auto passive = StartPassiveServer();
  ASSERT_FALSE(passive->server().IsLeader());

  EXPECT_FALSE(StopThenPromote(*passive));
  EXPECT_EQ(StorageGet("", kGcsPidKey), "leader-pid");
}

// A Stop() that lands while promotion is still claiming its epoch in Redis must abort
// the promotion: the lease is released by then, so finishing it could overlap the next
// leader.
TEST_F(GcsLeaderElectionTest, TestStopDuringEpochClaimAbortsPromotion) {
  PutInStorage("", kGcsPidKey, "leader-pid");
  auto passive = StartPassiveServer();
  ASSERT_FALSE(passive->server().IsLeader());

  const int64_t hscans_before = HscanCalls();
  // Same handler, so the claim cannot complete before Stop(). The io context keeps
  // running, so the claim's continuation does run afterwards.
  std::promise<void> posted;
  passive->io_service().post(
      [&passive, &posted] {
        passive->server().PromoteToLeader(/*epoch=*/1);
        passive->server().Stop();
        posted.set_value();
      },
      "test.PromoteThenStop");
  posted.get_future().wait();

  EXPECT_FALSE(WaitForLeader(*passive, std::chrono::seconds(3)));
  EXPECT_EQ(StorageGet("", kGcsPidKey), "leader-pid");
  // The table load did not even start. Without this, the check after the load would
  // hide a missing check after the claim.
  EXPECT_EQ(HscanCalls(), hscans_before);
}

// The same for a Stop() that lands while promotion is loading tables, after the claim.
TEST_F(GcsLeaderElectionTest, TestStopDuringPromotionAbortsIt) {
  auto passive = StartPassiveServer();
  ASSERT_FALSE(passive->server().IsLeader());
  // The promotion below uses a higher epoch than the leader's, to show in Redis that
  // its claim went through. That fences the leader, so the leader goes first.
  leader_->Stop();
  PutInStorage("", kGcsPidKey, "leader-pid");

  // Stops the server on its io context while the table load is in flight. The io
  // context keeps running, so the load's continuation does run afterwards.
  std::promise<void> stopped;
  RunOnceTableLoadStarts(*passive, [&passive, &stopped] {
    passive->server().Stop();
    stopped.set_value();
  });
  Promote(*passive, /*epoch=*/2);
  ASSERT_EQ(stopped.get_future().wait_for(std::chrono::seconds(30)),
            std::future_status::ready);
  // The claim went through, so this is past the check that follows it.
  EXPECT_EQ(StoredLeaderEpoch(), "2");

  EXPECT_FALSE(WaitForLeader(*passive, std::chrono::seconds(3)));
  EXPECT_EQ(StorageGet("", kGcsPidKey), "leader-pid");
}

// Promotion must tolerate being driven more than once: the elector re-invokes
// on_started_leading on every renewal, and a GCS that never was passive has nothing to
// promote out of. The second call is issued from the same handler as the first, so it
// also covers the harder case where it lands while the first is still loading tables:
// the IsLeader() guard is still open then, and a second load would hydrate twice.
TEST_F(GcsLeaderElectionTest, TestPromotionIsIdempotent) {
  auto seeded_node = GenNodeInfo(1, "127.0.0.1", "seeded_node");
  ASSERT_TRUE(RegisterNodeOn(LeaderClient(), *seeded_node).ok());

  auto passive = StartPassiveServer();

  std::promise<void> posted;
  passive->io_service().post(
      [&passive, &posted] {
        passive->server().PromoteToLeader(/*epoch=*/1);
        passive->server().PromoteToLeader(/*epoch=*/1);
        posted.set_value();
      },
      "test.PromoteToLeaderTwice");
  posted.get_future().wait();
  ASSERT_TRUE(WaitForLeader(*passive, std::chrono::seconds(30)));

  // Hydrated exactly once: a second load would re-apply the same node table.
  EXPECT_EQ(GetAllNodeInfoFrom(passive->Client()).size(), 1);

  // Once promoted, further calls are no-ops.
  Promote(*passive);
  EXPECT_TRUE(passive->server().IsLeader());

  // And the head that is already the leader has nothing to promote out of.
  Promote(*leader_);
  EXPECT_TRUE(leader_->server().IsLeader());

  passive->Stop();
}

// A standby's promotion claims its epoch in Redis before it loads the tables: a
// previous leader that still writes is fenced out first, so the tables cannot change
// under the load.
TEST_F(GcsLeaderElectionTest, TestPromotionClaimsTheEpochBeforeLoadingTables) {
  auto seeded_node = GenNodeInfo(1, "127.0.0.1", "seeded_node");
  ASSERT_TRUE(RegisterNodeOn(LeaderClient(), *seeded_node).ok());
  ASSERT_EQ(StoredLeaderEpoch(), "1");
  auto passive = StartPassiveServer();
  // Otherwise its periodic writes would show up between the standby's commands.
  leader_->Stop();

  RedisCommandMonitor monitor;
  Promote(*passive, /*epoch=*/4);
  ASSERT_TRUE(WaitForLeader(*passive, std::chrono::seconds(30)));
  EXPECT_EQ(StoredLeaderEpoch(), "4");
  EXPECT_EQ(GetAllNodeInfoFrom(passive->Client()).size(), 1);
  passive->Stop();

  const auto commands = monitor.Drain();
  auto first = [&commands](const std::function<bool(const std::string &)> &matches) {
    return std::find_if(commands.begin(), commands.end(), matches) - commands.begin();
  };
  const auto claim = first([](const std::string &command) {
    return IsClientCommand(command, "EVAL") && absl::StrContains(command, "\"SETNX\"");
  });
  const auto load =
      first([](const std::string &command) { return IsClientCommand(command, "HSCAN"); });
  const auto write = first([](const std::string &command) {
    return IsClientCommand(command, "EVAL") && !absl::StrContains(command, "\"SETNX\"");
  });
  ASSERT_LT(claim, static_cast<std::ptrdiff_t>(commands.size()));
  ASSERT_LT(load, static_cast<std::ptrdiff_t>(commands.size()));
  EXPECT_LT(claim, load);
  EXPECT_LT(claim, write);
}

}  // namespace ray
