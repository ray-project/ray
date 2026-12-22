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

#include "ray/raylet/worker_pool.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <list>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#ifdef __linux__
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>
#endif

#include "absl/container/flat_hash_set.h"
#include "absl/time/time.h"
#include "nlohmann/json.hpp"
#include "ray/asio/asio_util.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/asio/periodical_runner.h"
#include "ray/common/constants.h"
#include "ray/common/lease/lease_spec.h"
#include "ray/core_worker_rpc_client/fake_core_worker_client.h"
#include "ray/gcs_rpc_client/fake_gcs_client.h"
#include "ray/observability/fake_metric.h"
#include "ray/raylet/runtime_env_agent_client.h"
#include "ray/raylet/worker.h"
#include "ray/util/clock.h"
#include "ray/util/fake_process.h"
#include "ray/util/path_utils.h"
#include "ray/util/process.h"
#include "ray/util/process_interface.h"
#include "ray/util/raii.h"
#include "src/ray/protobuf/runtime_env_agent.pb.h"

using json = nlohmann::json;

namespace ray::raylet {

int MAXIMUM_STARTUP_CONCURRENCY = 15;
int PYTHON_PRESTART_WORKERS = 15;
int MAX_IO_WORKER_SIZE = 2;
int POOL_SIZE_SOFT_LIMIT = 3;
int WORKER_REGISTER_TIMEOUT_SECONDS = 1;
JobID JOB_ID = JobID::FromInt(1);
JobID JOB_ID_2 = JobID::FromInt(2);
constexpr std::string_view kBadRuntimeEnv = "bad runtime env";
constexpr std::string_view kBadRuntimeEnvErrorMsg = "bad runtime env";

std::vector<Language> LANGUAGES = {Language::PYTHON, Language::JAVA};

TEST(WorkerGrpcThreadsWarningTest, WarnsAboveThresholdWhenNotConfigured) {
  ASSERT_FALSE(
      GetWorkerGrpcThreadsWarning(kWorkerGrpcThreadsWarningThreshold, 0).has_value());

  const auto warning =
      GetWorkerGrpcThreadsWarning(kWorkerGrpcThreadsWarningThreshold + 1, 0);
  ASSERT_TRUE(warning.has_value());
  EXPECT_NE(warning->find("Ray detected 17 CPUs"), std::string::npos);
  EXPECT_NE(warning->find("RAY_worker_num_grpc_internal_threads"), std::string::npos);
  EXPECT_TRUE(GetWorkerGrpcThreadsWarning(kWorkerGrpcThreadsWarningThreshold + 1, -1)
                  .has_value());
}

TEST(WorkerGrpcThreadsWarningTest, ExplicitConfigurationSuppressesWarning) {
  EXPECT_FALSE(
      GetWorkerGrpcThreadsWarning(kWorkerGrpcThreadsWarningThreshold + 1, 1).has_value());
}

class FakeWorkerClient : public rpc::FakeCoreWorkerClient {
 public:
  FakeWorkerClient() = default;

  void Exit(const rpc::ExitRequest &request,
            const rpc::ClientCallback<rpc::ExitReply> &callback) {
    exit_count++;
    last_exit_forced = request.force_exit();
    callbacks_.push_back(callback);
  }

  bool ExitReplySucceed() {
    if (callbacks_.size() == 0) {
      return false;
    }
    const auto &callback = callbacks_.front();
    rpc::ExitReply exit_reply;
    exit_reply.set_success(true);
    callback(Status::OK(), std::move(exit_reply));
    callbacks_.pop_front();
    return true;
  }

  bool ExitReplyFailed() {
    if (callbacks_.size() == 0) {
      return false;
    }
    const auto &callback = callbacks_.front();
    rpc::ExitReply exit_reply;
    exit_reply.set_success(false);
    callback(Status::OK(), std::move(exit_reply));
    callbacks_.pop_front();
    return true;
  }

  bool last_exit_forced = false;
  int64_t exit_count = 0;
  std::list<rpc::ClientCallback<rpc::ExitReply>> callbacks_;
};

static std::unordered_map<std::string, int> runtime_env_reference;

// The number of requests that the fake runtime env agent client has received.
static int num_create_runtime_env_requests = 0;
static int num_delete_runtime_env_requests = 0;

static int GetReferenceCount(const std::string &serialized_runtime_env) {
  auto it = runtime_env_reference.find(serialized_runtime_env);
  return it == runtime_env_reference.end() ? 0 : it->second;
}

// When true, FakeRuntimeEnvAgentClient never answers GetOrCreateRuntimeEnv, like a
// runtime env agent that hasn't answered yet, and counts the requests instead.
static bool hold_runtime_env_replies = false;
static int num_held_runtime_env_requests = 0;

class FakeRuntimeEnvAgentClient : public RuntimeEnvAgentClient {
 public:
  void GetOrCreateRuntimeEnv(const JobID &job_id,
                             const std::string &serialized_runtime_env,
                             const rpc::RuntimeEnvConfig &runtime_env_config,
                             GetOrCreateRuntimeEnvCallback callback) override {
    num_create_runtime_env_requests++;
    if (hold_runtime_env_replies) {
      num_held_runtime_env_requests++;
      return;
    }
    if (serialized_runtime_env == kBadRuntimeEnv) {
      callback(false, "", std::string(kBadRuntimeEnvErrorMsg));
    } else {
      rpc::GetOrCreateRuntimeEnvReply reply;
      auto it = runtime_env_reference.find(serialized_runtime_env);
      if (it == runtime_env_reference.end()) {
        runtime_env_reference[serialized_runtime_env] = 1;
      } else {
        runtime_env_reference[serialized_runtime_env] += 1;
      }
      callback(true, R"({"dummy":"dummy"})", "");
    }
  };

  void DeleteRuntimeEnvIfPossible(const std::string &serialized_runtime_env,
                                  DeleteRuntimeEnvIfPossibleCallback callback) override {
    num_delete_runtime_env_requests++;
    if (serialized_runtime_env == kBadRuntimeEnv) {
      // The runtime env was never created, so there is no reference to remove.
      callback(false);
      return;
    }
    auto it = runtime_env_reference.find(serialized_runtime_env);
    RAY_CHECK(it != runtime_env_reference.end());
    runtime_env_reference[serialized_runtime_env] -= 1;
    RAY_CHECK(runtime_env_reference[serialized_runtime_env] >= 0);
    callback(true);
  };
};

class FakeWorkerPoolForTest : public WorkerPool {
 public:
  explicit FakeWorkerPoolForTest(
      instrumented_io_context &io_service,
      const WorkerCommandMap &worker_commands,
      gcs::GcsClient &gcs_client,
      absl::flat_hash_map<WorkerID, std::shared_ptr<FakeWorkerClient>>
          &fake_worker_rpc_clients,
      WorkerPoolMetrics &worker_pool_metrics,
      ClockInterface &clock,
      int min_worker_port = 0,
      int max_worker_port = 0,
      const std::vector<int> &worker_ports = {},
      NodeID node_id = NodeID::FromRandom())
      : WorkerPool(
            io_service,
            PeriodicalRunner::Create(io_service),
            node_id,
            "",
            [this]() { return num_available_cpus_; },
            PYTHON_PRESTART_WORKERS,
            MAXIMUM_STARTUP_CONCURRENCY,
            min_worker_port,
            max_worker_port,
            worker_ports,
            gcs_client,
            worker_commands,
            "",
            []() {},
            0,
            clock,
            worker_pool_metrics),
        test_node_id_(node_id),
        last_worker_pid_(-1),
        instrumented_io_service_(io_service),
        client_call_manager_(instrumented_io_service_, false, /*local_address=*/""),
        fake_worker_rpc_clients_(fake_worker_rpc_clients) {
    SetNodeManagerPort(1);
  }

  ~FakeWorkerPoolForTest() {
    // Avoid killing real processes
    states_by_lang_.clear();
  }

  using WorkerPool::StartWorkerProcess;  // we need this to be public for testing

  using WorkerPool::PopWorkerCallbackInternal;

  // Mock `PopWorkerCallbackAsync` to synchronized function.
  void PopWorkerCallbackAsync(PopWorkerCallback callback,
                              std::shared_ptr<WorkerInterface> worker,
                              PopWorkerStatus status = PopWorkerStatus::OK) override {
    PopWorkerCallbackInternal(callback, worker, status);
  }

  std::unique_ptr<ProcessInterface> StartProcess(
      const std::vector<std::string> &worker_command_args,
      const ProcessEnvironment &env,
      const WorkerID &worker_id) override {
    // Use a bogus process ID that won't conflict with those in the system
    pid_t pid =
        static_cast<pid_t>(Process::PID_MAX_LIMIT + 1 + worker_commands_by_proc_.size());
    last_worker_pid_ = pid;
    worker_commands_by_proc_[pid] = worker_command_args;
    worker_ids_by_proc_[pid] = worker_id;
    return std::make_unique<Process>(pid);
  }

  void WarnAboutSize() override {}

  std::unique_ptr<ProcessInterface> LastStartedWorkerProcess() const {
    if (last_worker_pid_ == -1) {
      return nullptr;
    }
    return std::make_unique<Process>(last_worker_pid_);
  }

  const std::vector<std::string> &GetWorkerCommand(const ProcessInterface &proc) {
    return worker_commands_by_proc_[proc.GetId()];
  }

  int NumWorkersStarting() const {
    int total = 0;
    for (auto &state_entry : states_by_lang_) {
      for (auto &process_entry : state_entry.second.worker_processes) {
        total += process_entry.second.is_pending_registration ? 1 : 0;
      }
    }
    return total;
  }

  int NumPendingStartRequests() const {
    int total = 0;
    for (auto &entry : states_by_lang_) {
      total += entry.second.pending_start_requests.size();
    }
    return total;
  }

  int NumPendingRegistrationRequests() const {
    int total = 0;
    for (auto &entry : states_by_lang_) {
      total += entry.second.pending_registration_requests.size();
    }
    return total;
  }

  int NumSpillWorkerStarting() const {
    const State &state = states_by_lang_.find(Language::PYTHON)->second;
    return state.spill_io_worker_state.num_starting_io_workers;
  }

  int NumSpillWorkerStarted() const {
    const State &state = states_by_lang_.find(Language::PYTHON)->second;
    return state.spill_io_worker_state.started_io_workers.size();
  }

  int NumRestoreWorkerStarting() const {
    const State &state = states_by_lang_.find(Language::PYTHON)->second;
    return state.restore_io_worker_state.num_starting_io_workers;
  }

  WorkerID GetWorkerId(pid_t pid) { return worker_ids_by_proc_[pid]; }

  int GetProcessSize() const { return worker_commands_by_proc_.size(); }

  const absl::flat_hash_map<pid_t, std::vector<std::string>> &GetProcesses() {
    return worker_commands_by_proc_;
  }

  void ClearProcesses() { worker_commands_by_proc_.clear(); }

  size_t GetIdleWorkerSize() { return idle_of_all_languages_.size(); }

  std::list<IdleWorkerEntry> &GetIdleWorkers() { return idle_of_all_languages_; }

  std::shared_ptr<WorkerInterface> CreateWorker(
      const WorkerID &worker_id,
      std::unique_ptr<ProcessInterface> proc = nullptr,
      const Language &language = Language::PYTHON,
      const JobID &job_id = JOB_ID,
      const rpc::WorkerType worker_type = rpc::WorkerType::WORKER,
      int runtime_env_hash = 0) {
    auto noop_message_handler = [](std::shared_ptr<ClientConnection> client,
                                   int64_t message_type,
                                   const std::vector<uint8_t> &message) {};

    auto connection_error_handler = [](std::shared_ptr<ClientConnection> client,
                                       const boost::system::error_code &error) {
      RAY_CHECK(false) << "Unexpected connection error: " << error.message();
    };
    local_stream_socket socket(instrumented_io_service_);
    std::shared_ptr<ClientConnection> conn =
        ClientConnection::Create(std::move(noop_message_handler),
                                 std::move(connection_error_handler),
                                 std::move(socket),
                                 "worker",
                                 {});
    std::shared_ptr<Worker> worker_ = std::make_shared<Worker>(job_id,
                                                               runtime_env_hash,
                                                               worker_id,
                                                               language,
                                                               worker_type,
                                                               "127.0.0.1",
                                                               conn,
                                                               client_call_manager_,
                                                               clock_);
    if (proc != nullptr) {
      worker_->SetProcess(std::move(proc));
    }
    std::shared_ptr<WorkerInterface> worker =
        std::dynamic_pointer_cast<WorkerInterface>(worker_);
    std::shared_ptr<FakeWorkerClient> rpc_client = std::make_shared<FakeWorkerClient>();
    worker->Connect(rpc_client);
    fake_worker_rpc_clients_.emplace(worker->WorkerId(), rpc_client);
    return worker;
  }

  void PushAvailableWorker(const std::shared_ptr<WorkerInterface> &worker) {
    if (worker->GetWorkerType() == rpc::WorkerType::SPILL_WORKER) {
      PushSpillWorker(worker);
      return;
    }
    if (worker->GetWorkerType() == rpc::WorkerType::RESTORE_WORKER) {
      PushRestoreWorker(worker);
      return;
    }
    PushWorker(worker);
  }

  // Create workers for processes and push them to worker pool.
  // \param[in] timeout_worker_number Don't register some workers to simulate worker
  // registration timeout.
  void PushWorkers(int timeout_worker_number, JobID job_id) {
    const absl::flat_hash_map<pid_t, std::vector<std::string>> &processes =
        GetProcesses();
    for (auto it = processes.begin(); it != processes.end(); ++it) {
      pid_t pid = it->first;
      auto pushed_it = pushedProcesses_.find(pid);
      if (pushed_it == pushedProcesses_.end()) {
        int runtime_env_hash = 0;
        bool is_java = false;
        // Parses runtime env hash to make sure the pushed workers can be popped out.
        for (const std::string &command_args : it->second) {
          std::string runtime_env_key = "--runtime-env-hash=";
          std::string::size_type pos = command_args.find(runtime_env_key);
          if (pos != std::string::npos) {
            runtime_env_hash =
                std::stoi(command_args.substr(pos + runtime_env_key.size()));
          }
          pos = command_args.find("java");
          if (pos != std::string::npos) {
            is_java = true;
          }
        }
        // TODO(SongGuyang): support C++ language workers.
        int num_workers = 1;
        RAY_CHECK(timeout_worker_number <= num_workers)
            << "The timeout worker number cannot exceed the total number of workers";
        int register_workers = num_workers - timeout_worker_number;
        for (int i = 0; i < register_workers; i++) {
          auto worker = CreateWorker(GetWorkerId(it->first),
                                     nullptr,
                                     is_java ? Language::JAVA : Language::PYTHON,
                                     job_id,
                                     rpc::WorkerType::WORKER,
                                     runtime_env_hash);
          RAY_CHECK_OK(RegisterWorker(worker, pid, [](Status, int) {}));
          OnWorkerStarted(worker);
          PushAvailableWorker(worker);
        }
        pushedProcesses_[pid] = it->second;
      }
    }
  }

  // We have mocked worker starting and runtime env creation to make the execution of pop
  // worker synchronously.
  // \param[in] push_workers If true, tries to push the workers from the started
  // processes.
  std::shared_ptr<WorkerInterface> PopWorkerSync(
      const LeaseSpecification &lease_spec,
      bool push_workers = true,
      PopWorkerStatus *worker_status = nullptr,
      int timeout_worker_number = 0,
      std::string *runtime_env_error_msg = nullptr) {
    std::shared_ptr<WorkerInterface> popped_worker = nullptr;
    std::promise<bool> promise;
    this->PopWorker(lease_spec,
                    [&popped_worker, worker_status, &promise, runtime_env_error_msg](
                        const std::shared_ptr<WorkerInterface> worker,
                        PopWorkerStatus status,
                        const std::string &runtime_env_setup_error_message) -> bool {
                      popped_worker = worker;
                      if (worker_status != nullptr) {
                        *worker_status = status;
                      }
                      if (runtime_env_error_msg) {
                        *runtime_env_error_msg = runtime_env_setup_error_message;
                      }
                      promise.set_value(true);
                      return true;
                    });
    if (push_workers) {
      PushWorkers(timeout_worker_number, lease_spec.JobId());
    }
    (void)promise.get_future().get();
    return popped_worker;
  }

  const NodeID &GetNodeId() const { return test_node_id_; }

  int num_available_cpus_ = POOL_SIZE_SOFT_LIMIT;

 private:
  const NodeID test_node_id_;
  pid_t last_worker_pid_;
  // The worker commands by process.
  absl::flat_hash_map<pid_t, std::vector<std::string>> worker_commands_by_proc_;
  // Maps process to the WorkerID assigned when the process was started.
  absl::flat_hash_map<pid_t, WorkerID> worker_ids_by_proc_;
  absl::flat_hash_map<pid_t, std::vector<std::string>> pushedProcesses_;
  instrumented_io_context &instrumented_io_service_;
  rpc::ClientCallManager client_call_manager_;
  absl::flat_hash_map<WorkerID, std::shared_ptr<FakeWorkerClient>>
      &fake_worker_rpc_clients_;
};

class WorkerPoolTest : public ::testing::Test {
 public:
  void SetUp() override {
    RayConfig::instance().initialize(
        R"({"worker_register_timeout_seconds": )" +
        std::to_string(WORKER_REGISTER_TIMEOUT_SECONDS) +
        R"(, "object_spilling_config": "dummy", "max_io_workers": )" +
        std::to_string(MAX_IO_WORKER_SIZE) + R"(, "kill_idle_workers_interval_ms": 0)" +
        R"(, "enable_worker_prestart": true)" + "}");
    SetWorkerCommands({{Language::PYTHON, {"dummy_py_worker_command"}},
                       {Language::JAVA,
                        {"java", "RAY_WORKER_DYNAMIC_OPTION_PLACEHOLDER", "MainClass"}}});
    std::promise<bool> promise;
    thread_io_service_.reset(new std::thread([this, &promise] {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_.get_executor());
      promise.set_value(true);
      io_service_.run();
    }));
    (void)promise.get_future().get();
    worker_pool_->SetRuntimeEnvAgentClient(std::make_unique<FakeRuntimeEnvAgentClient>());
    num_create_runtime_env_requests = 0;
    num_delete_runtime_env_requests = 0;
  }

  void TearDown() override {
    io_service_.stop();
    thread_io_service_->join();
    AssertNoLeaks();
    runtime_env_reference.clear();
    hold_runtime_env_replies = false;
    num_held_runtime_env_requests = 0;
    worker_pool_->all_jobs_.clear();
  }

  void AssertNoLeaks() { ASSERT_EQ(worker_pool_->pending_exit_idle_workers_.size(), 0); }

  std::shared_ptr<WorkerInterface> CreateSpillWorker(
      const WorkerID &worker_id, std::unique_ptr<ProcessInterface> proc = nullptr) {
    return worker_pool_->CreateWorker(worker_id,
                                      std::move(proc),
                                      Language::PYTHON,
                                      JobID::Nil(),
                                      rpc::WorkerType::SPILL_WORKER);
  }

  std::shared_ptr<WorkerInterface> CreateRestoreWorker(
      const WorkerID &worker_id, std::unique_ptr<ProcessInterface> proc = nullptr) {
    return worker_pool_->CreateWorker(worker_id,
                                      std::move(proc),
                                      Language::PYTHON,
                                      JobID::Nil(),
                                      rpc::WorkerType::RESTORE_WORKER);
  }

  std::shared_ptr<WorkerInterface> RegisterDriver(
      const Language &language = Language::PYTHON,
      const JobID &job_id = JOB_ID,
      const rpc::JobConfig &job_config = rpc::JobConfig()) {
    std::shared_ptr<WorkerInterface> driver =
        worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                   std::make_unique<FakeProcess>(),
                                   Language::PYTHON,
                                   job_id);
    RAY_CHECK_OK(worker_pool_->RegisterDriver(driver, job_config, [](Status, int) {}));
    return driver;
  }

  void SetWorkerCommands(const WorkerCommandMap &worker_commands,
                         int min_worker_port = 0,
                         int max_worker_port = 0,
                         const std::vector<int> &worker_ports = {}) {
    worker_pool_ = std::make_unique<FakeWorkerPoolForTest>(io_service_,
                                                           worker_commands,
                                                           *fake_gcs_client_,
                                                           fake_worker_rpc_clients_,
                                                           worker_pool_metrics_,
                                                           fake_clock_,
                                                           min_worker_port,
                                                           max_worker_port,
                                                           worker_ports);
  }

  void TestStartupWorkerProcessCount(Language language, int num_workers_per_process) {
    int desired_initial_worker_process_count = 100;
    int expected_worker_process_count = static_cast<int>(std::ceil(
        static_cast<double>(MAXIMUM_STARTUP_CONCURRENCY) / num_workers_per_process));
    ASSERT_TRUE(expected_worker_process_count <
                static_cast<int>(desired_initial_worker_process_count));
    std::unique_ptr<ProcessInterface> last_started_worker_process;
    for (int i = 0; i < desired_initial_worker_process_count; i++) {
      PopWorkerStatus status;
      worker_pool_->StartWorkerProcess(
          language, rpc::WorkerType::WORKER, JOB_ID, &status);
      ASSERT_TRUE(worker_pool_->NumWorkersStarting() <= expected_worker_process_count);
      std::unique_ptr<ProcessInterface> prev = worker_pool_->LastStartedWorkerProcess();
      if (last_started_worker_process && prev &&
          last_started_worker_process->GetId() == prev->GetId()) {
        ASSERT_EQ(worker_pool_->NumWorkersStarting(), expected_worker_process_count);
        ASSERT_TRUE(i >= expected_worker_process_count);
      }
      last_started_worker_process = std::move(prev);
    }
    // Check number of starting workers
    ASSERT_EQ(worker_pool_->NumWorkersStarting(), expected_worker_process_count);
  }

  absl::flat_hash_map<WorkerID, std::shared_ptr<FakeWorkerClient>>
      fake_worker_rpc_clients_;

 protected:
  FakeClock fake_clock_{absl::FromUnixMillis(1)};
  instrumented_io_context io_service_;
  std::unique_ptr<std::thread> thread_io_service_;
  std::unique_ptr<FakeWorkerPoolForTest> worker_pool_;
  std::unique_ptr<gcs::FakeGcsClient> fake_gcs_client_ =
      std::make_unique<gcs::FakeGcsClient>();

  ray::observability::FakeGauge fake_num_workers_started_metric_;
  ray::observability::FakeGauge fake_num_cached_workers_skipped_job_mismatch_metric_;
  ray::observability::FakeGauge
      fake_num_cached_workers_skipped_runtime_environment_mismatch_metric_;
  ray::observability::FakeGauge
      fake_num_cached_workers_skipped_dynamic_options_mismatch_metric_;
  ray::observability::FakeGauge fake_num_workers_started_from_cache_metric_;
  ray::observability::FakeHistogram fake_worker_register_time_ms_histogram_;
  WorkerPoolMetrics worker_pool_metrics_ = {
      fake_num_workers_started_metric_,
      fake_num_cached_workers_skipped_job_mismatch_metric_,
      fake_num_cached_workers_skipped_runtime_environment_mismatch_metric_,
      fake_num_cached_workers_skipped_dynamic_options_mismatch_metric_,
      fake_num_workers_started_from_cache_metric_,
      fake_worker_register_time_ms_histogram_};
};

class WorkerPoolDriverRegisteredTest : public WorkerPoolTest {
 public:
  void SetUp() override {
    WorkerPoolTest::SetUp();
    rpc::JobConfig job_config;
    RegisterDriver(Language::PYTHON, JOB_ID, job_config);
  }
};

static inline rpc::RuntimeEnvInfo ExampleRuntimeEnvInfo(
    const std::vector<std::string> uris, bool eager_install = false) {
  json runtime_env;
  runtime_env["py_modules"] = uris;
  rpc::RuntimeEnvInfo runtime_env_info;
  runtime_env_info.set_serialized_runtime_env(runtime_env.dump());
  for (auto &uri : uris) {
    runtime_env_info.mutable_uris()->add_py_modules_uris(std::string(uri));
  }
  runtime_env_info.mutable_runtime_env_config()->set_eager_install(eager_install);
  return runtime_env_info;
}

static inline rpc::RuntimeEnvInfo ExampleRuntimeEnvInfoFromString(
    std::string_view serialized_runtime_env) {
  rpc::RuntimeEnvInfo runtime_env_info;
  runtime_env_info.set_serialized_runtime_env(serialized_runtime_env);
  return runtime_env_info;
}

static inline LeaseSpecification ExampleLeaseSpec(
    const ActorID actor_creation_id = ActorID::Nil(),
    const Language &language = Language::PYTHON,
    const JobID &job_id = JOB_ID,
    const std::vector<std::string> &dynamic_worker_options = {},
    const LeaseID &lease_id = LeaseID::Nil(),
    const rpc::RuntimeEnvInfo runtime_env_info = rpc::RuntimeEnvInfo(),
    std::unordered_map<std::string, double> resources = {{"CPU", 1}}) {
  rpc::LeaseSpec message;
  message.set_job_id(job_id.Binary());
  message.set_language(language);
  message.set_lease_id(lease_id.Binary());
  if (!actor_creation_id.IsNil()) {
    message.set_type(TaskType::ACTOR_CREATION_TASK);
    message.set_actor_id(actor_creation_id.Binary());
    for (const auto &option : dynamic_worker_options) {
      message.add_dynamic_worker_options(option);
    }
  } else {
    message.set_type(TaskType::NORMAL_TASK);
  }
  message.mutable_required_resources()->insert(resources.begin(), resources.end());

  message.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
  return LeaseSpecification(std::move(message));
}

TEST_F(WorkerPoolDriverRegisteredTest, TestGetRegisteredDriver) {
  rpc::JobConfig job_config;
  JobID job_id = JobID::FromInt(11111);
  std::shared_ptr<WorkerInterface> driver =
      RegisterDriver(Language::PYTHON, job_id, job_config);
  ASSERT_EQ(worker_pool_->GetRegisteredDriver(driver->WorkerId()), driver);
  ASSERT_EQ(worker_pool_->GetRegisteredDriver(WorkerID::FromRandom()), nullptr);
}

TEST_F(WorkerPoolDriverRegisteredTest, HandleWorkerRegistration) {
  PopWorkerStatus status;
  auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
      Language::JAVA, rpc::WorkerType::WORKER, JOB_ID, &status);
  std::vector<std::shared_ptr<WorkerInterface>> workers;
  workers.push_back(worker_pool_->CreateWorker(worker_id, nullptr, Language::JAVA));
  for (const auto &worker : workers) {
    // Check that there's still a starting worker process
    // before all workers have been registered
    ASSERT_EQ(worker_pool_->NumWorkersStarting(), 1);
    // Check that we cannot lookup the worker before it's registered.
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->Connection()), nullptr);
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->WorkerId()), nullptr);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, proc.GetId(), [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    // Check that we can lookup the worker after it's registered.
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->Connection()), worker);
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->WorkerId()), worker);
  }
  // Check that there's no starting worker process
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 0);
  for (const auto &worker : workers) {
    worker_pool_->DisconnectWorker(
        worker, /*disconnect_type=*/rpc::WorkerExitType::INTENDED_USER_EXIT);
    // Check that we cannot lookup the worker after it's disconnected.
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->Connection()), nullptr);
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->WorkerId()), nullptr);
  }

  {
    // Test the case where DisconnectClient happens after RegisterClientRequest but before
    // AnnounceWorkerPort.
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::WORKER, JOB_ID, &status);
    auto worker = worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON);
    ASSERT_EQ(worker_pool_->NumWorkersStarting(), 1);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, proc.GetId(), [](Status, int) {}));
    worker_pool_->DisconnectWorker(
        worker, /*disconnect_type=*/rpc::WorkerExitType::INTENDED_USER_EXIT);
    ASSERT_EQ(worker_pool_->NumWorkersStarting(), 0);
  }
}

TEST_F(WorkerPoolDriverRegisteredTest, HandleUnknownWorkerRegistration) {
  auto worker =
      worker_pool_->CreateWorker(WorkerID::FromRandom(), nullptr, Language::PYTHON);
  auto status = worker_pool_->RegisterWorker(
      worker, 1234, [](const Status & /*unused*/, int /*unused*/) {});
  ASSERT_FALSE(status.ok());
}

TEST_F(WorkerPoolDriverRegisteredTest, StartupPythonWorkerProcessCount) {
  TestStartupWorkerProcessCount(Language::PYTHON, 1);
}

TEST_F(WorkerPoolDriverRegisteredTest, StartupJavaWorkerProcessCount) {
  TestStartupWorkerProcessCount(Language::JAVA, 1);
}

TEST_F(WorkerPoolDriverRegisteredTest, InitialWorkerProcessCount) {
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 0);
}

TEST_F(WorkerPoolDriverRegisteredTest, TestPrestartingWorkers) {
  LeaseSpecification lease_spec = ExampleLeaseSpec();
  lease_spec.GetMutableMessage().set_lease_id(LeaseID::FromRandom().Binary());
  // Prestarts 2 workers.
  worker_pool_->PrestartWorkers(lease_spec, 2);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 2);
  // Prestarts 1 more worker.
  worker_pool_->PrestartWorkers(lease_spec, 3);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 3);
  // No more needed.
  worker_pool_->PrestartWorkers(lease_spec, 1);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 3);
  // Capped by soft limit.
  worker_pool_->PrestartWorkers(lease_spec, 20);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), POOL_SIZE_SOFT_LIMIT);
}

TEST_F(WorkerPoolDriverRegisteredTest, TestPrestartingWorkersWithRuntimeEnv) {
  LeaseSpecification lease_spec = ExampleLeaseSpec();
  const std::string serialized_env = "{\"env_vars\": {\"FOO\": \"bar\"}}";
  lease_spec.GetMutableMessage().mutable_runtime_env_info()->set_serialized_runtime_env(
      serialized_env);
  // Prestarts 2 workers.
  worker_pool_->PrestartWorkers(lease_spec, 2);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 2);
  ASSERT_EQ(GetReferenceCount(serialized_env), 2);
  // Prestarts 1 more worker.
  worker_pool_->PrestartWorkers(lease_spec, 3);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 3);
  ASSERT_EQ(GetReferenceCount(serialized_env), 3);
  // No more needed.
  worker_pool_->PrestartWorkers(lease_spec, 1);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 3);
  // Capped by soft limit.
  worker_pool_->PrestartWorkers(lease_spec, 20);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), POOL_SIZE_SOFT_LIMIT);
  ASSERT_EQ(GetReferenceCount(serialized_env), POOL_SIZE_SOFT_LIMIT);
  // Rate-limited prestarts exceeding MAXIMUM_STARTUP_CONCURRENCY must release their
  // runtime_env references instead of leaking pins in RuntimeEnvAgent.
  worker_pool_->PrestartWorkersInternal(lease_spec, MAXIMUM_STARTUP_CONCURRENCY + 3);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), MAXIMUM_STARTUP_CONCURRENCY);
  ASSERT_EQ(GetReferenceCount(serialized_env), MAXIMUM_STARTUP_CONCURRENCY);
}

TEST_F(WorkerPoolDriverRegisteredTest,
       TestPrestartingWorkersCountsWorkersPendingRuntimeEnv) {
  LeaseSpecification lease_spec = ExampleLeaseSpec();
  lease_spec.GetMutableMessage().mutable_runtime_env_info()->set_serialized_runtime_env(
      "{\"env_vars\": {\"FOO\": \"bar\"}}");
  hold_runtime_env_replies = true;
  // Prestarts 2 workers. They wait for the agent and have no process yet.
  worker_pool_->PrestartWorkers(lease_spec, 2);
  ASSERT_EQ(num_held_runtime_env_requests, 2);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 0);
  // More lease requests arrive before the agent answers. The 2 prestarts that wait
  // for the agent count, so a backlog of 2 needs no more and a backlog of 3 needs 1.
  worker_pool_->PrestartWorkers(lease_spec, 2);
  ASSERT_EQ(num_held_runtime_env_requests, 2);
  worker_pool_->PrestartWorkers(lease_spec, 3);
  ASSERT_EQ(num_held_runtime_env_requests, 3);
}

TEST_F(WorkerPoolDriverRegisteredTest, HandleWorkerPushPop) {
  std::shared_ptr<WorkerInterface> popped_worker;
  const LeaseSpecification lease_spec = ExampleLeaseSpec();
  // Create some workers.
  std::unordered_set<std::shared_ptr<WorkerInterface>> workers;
  workers.insert(worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                            std::make_unique<FakeProcess>()));
  workers.insert(worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                            std::make_unique<FakeProcess>()));
  // Add the workers to the pool.
  for (auto &worker : workers) {
    worker_pool_->PushWorker(worker);
  }
  // Pop two workers and make sure they're one of the workers we created.
  popped_worker = worker_pool_->PopWorkerSync(lease_spec);
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_GT(workers.count(popped_worker), 0);
  popped_worker = worker_pool_->PopWorkerSync(lease_spec);
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_GT(workers.count(popped_worker), 0);
  // Pop a worker from the empty pool and make sure it isn't one of the workers we
  // created.
  popped_worker = worker_pool_->PopWorkerSync(lease_spec);
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(workers.count(popped_worker), 0);
}

TEST_F(WorkerPoolDriverRegisteredTest, PopWorkerSyncsOfMultipleLanguages) {
  // Create a Python Worker, and add it to the pool
  auto py_worker = worker_pool_->CreateWorker(
      WorkerID::FromRandom(), std::make_unique<FakeProcess>(), Language::PYTHON);
  worker_pool_->PushWorker(py_worker);
  // Check that the Python worker will not be popped if the given lease is a Java lease
  const LeaseSpecification java_lease_spec =
      ExampleLeaseSpec(ActorID::Nil(), Language::JAVA);
  ASSERT_NE(worker_pool_->PopWorkerSync(java_lease_spec), py_worker);
  // Check that the Python worker can be popped if the given lease is a Python lease
  const LeaseSpecification py_lease_spec =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON);
  ASSERT_EQ(worker_pool_->PopWorkerSync(py_lease_spec), py_worker);

  // Create a Java Worker, and add it to the pool
  auto java_worker = worker_pool_->CreateWorker(
      WorkerID::FromRandom(), std::make_unique<FakeProcess>(), Language::JAVA);
  worker_pool_->PushWorker(java_worker);
  // Check that the Java worker will be popped now for Java lease
  ASSERT_EQ(worker_pool_->PopWorkerSync(java_lease_spec), java_worker);
}

TEST_F(WorkerPoolDriverRegisteredTest, StartWorkerWithNodeIdArg) {
  LeaseID lease_id = LeaseID::FromRandom();
  LeaseSpecification lease_spec =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, JOB_ID, {}, lease_id);
  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec), nullptr);
  const std::vector<std::string> &real_command =
      worker_pool_->GetWorkerCommand(*worker_pool_->LastStartedWorkerProcess());

  std::ostringstream stringStream;
  stringStream << "--node-id=" << worker_pool_->GetNodeID();
  std::string expected_node_id_arg = stringStream.str();

  bool node_id_arg_found = false;
  for (const auto &arg : real_command) {
    if (arg.find(expected_node_id_arg) != std::string::npos) {
      node_id_arg_found = true;
      break;
    }
  }
  ASSERT_TRUE(node_id_arg_found);
}

TEST_F(WorkerPoolDriverRegisteredTest, StartWorkerWithDynamicOptionsCommand) {
  std::vector<std::string> actor_jvm_options;
  actor_jvm_options.insert(
      actor_jvm_options.end(),
      {"-Dmy-actor.hello=foo", "-Dmy-actor.world=bar", "-Xmx2g", "-Xms1g"});
  JobID job_id = JobID::FromInt(12345);
  ActorID actor_creation_id = ActorID::Of(job_id, TaskID::ForDriverTask(job_id), 1);
  LeaseSpecification lease_spec = ExampleLeaseSpec(actor_creation_id,
                                                   Language::JAVA,
                                                   job_id,
                                                   actor_jvm_options,
                                                   LeaseID::FromRandom());

  rpc::JobConfig job_config = rpc::JobConfig();
  job_config.add_code_search_path("/test/code_search_path");
  job_config.add_jvm_options("-Xmx1g");
  job_config.add_jvm_options("-Xms500m");
  job_config.add_jvm_options("-Dmy-job.hello=world");
  job_config.add_jvm_options("-Dmy-job.foo=bar");
  worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/false);

  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec), nullptr);
  std::vector<std::string> real_command =
      worker_pool_->GetWorkerCommand(*worker_pool_->LastStartedWorkerProcess());

  // NOTE: When adding a new parameter to Java worker command, think carefully about the
  // position of this new parameter. Do not modify the order of existing parameters.
  // Remove the dynamically generated worker-id from real_command before comparing.
  auto it =
      std::find_if(real_command.begin(), real_command.end(), [](const std::string &s) {
        return s.find("-Dray.worker.id=") == 0;
      });
  ASSERT_NE(it, real_command.end());
  real_command.erase(it);

  std::vector<std::string> expected_command;
  expected_command.push_back("java");
  // Ray-defined per-job options
  expected_command.insert(expected_command.end(),
                          {"-Dray.job.code-search-path=/test/code_search_path"});
  // User-defined per-job options
  expected_command.insert(
      expected_command.end(),
      {"-Xmx1g", "-Xms500m", "-Dmy-job.hello=world", "-Dmy-job.foo=bar"});
  // Ray-defined per-process options
  expected_command.push_back("-Dray.internal.runtime-env-hash=0");
  // User-defined per-process options
  expected_command.insert(
      expected_command.end(), actor_jvm_options.begin(), actor_jvm_options.end());
  // Entry point
  expected_command.push_back("MainClass");
  expected_command.push_back("--language=JAVA");
  ASSERT_EQ(real_command, expected_command);
  worker_pool_->HandleJobFinished(job_id);
}

TEST_F(WorkerPoolDriverRegisteredTest, TestWorkerStartupKeepAliveDuration) {
  // Test starting workers with keep alive duration.
  // To make sure they are killable, start POOL_SIZE_SOFT_LIMIT + 2 workers.
  // On creation: StartNewWorker does not respect POOL_SIZE_SOFT_LIMIT, can start more
  // workers than POOL_SIZE_SOFT_LIMIT.
  // On idle killing: KillIdleWorkers respects keep alive duration, not killing anyone.
  // After keep alive duration expires: KillIdleWorkers kills 2 workers, leaving
  // POOL_SIZE_SOFT_LIMIT workers.
  constexpr char kRuntimeEnvJson[] = R"({"env_vars": {"FOO": "BAR"}})";
  rpc::RuntimeEnvInfo runtime_env_info;
  runtime_env_info.set_serialized_runtime_env(kRuntimeEnvJson);

  absl::Duration keep_alive_duration = absl::Seconds(10);
  std::shared_ptr<PopWorkerRequest> pop_worker_request =
      std::make_shared<PopWorkerRequest>(
          Language::PYTHON,
          rpc::WorkerType::WORKER,
          JOB_ID,
          ActorID::Nil(),
          /*gpu=*/std::nullopt,
          /*actor_worker=*/std::nullopt,
          runtime_env_info,
          CalculateRuntimeEnvHash(runtime_env_info.serialized_runtime_env()),
          /*options=*/std::vector<std::string>{},
          keep_alive_duration,
          /*callback=*/
          [](const std::shared_ptr<WorkerInterface> &worker,
             PopWorkerStatus status,
             const std::string &runtime_env_setup_error_message) { return false; });

  // Before starting the worker, it's empty.
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 0);
  ASSERT_EQ(worker_pool_->GetProcessSize(), 0);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Start the worker
  for (int i = 0; i < POOL_SIZE_SOFT_LIMIT + 2; i++) {
    worker_pool_->StartNewWorker(pop_worker_request);
  }
  // Worker started but not registered.
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), POOL_SIZE_SOFT_LIMIT + 2);
  ASSERT_EQ(worker_pool_->GetProcessSize(), POOL_SIZE_SOFT_LIMIT + 2);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // The worker registered. There's no pending leases so it becomes idle.
  worker_pool_->PushWorkers(0, JOB_ID);
  ASSERT_EQ(worker_pool_->NumWorkersStarting(), 0);
  ASSERT_EQ(worker_pool_->GetProcessSize(), POOL_SIZE_SOFT_LIMIT + 2);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT + 2);

  // Time passes. The worker is not killed because it's protected by keep-alive.
  fake_clock_.SetTime(absl::FromUnixMillis(2000));
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT + 2);

  // After the keep-alive expires, the worker is killed.
  fake_clock_.SetTime(absl::FromUnixMillis(2000) + keep_alive_duration);
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);

  // Finish the job, all workers killed.
  worker_pool_->HandleJobFinished(JOB_ID);
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
  for (const auto &[worker_id, fake_rpc_client] : fake_worker_rpc_clients_) {
    fake_rpc_client->ExitReplySucceed();
  }
}

TEST_F(WorkerPoolDriverRegisteredTest, PopWorkerMultiTenancy) {
  JobID job_id1 = JOB_ID;
  JobID job_id2 = JobID::FromInt(2);
  ASSERT_NE(job_id1, job_id2);
  JobID job_ids[] = {job_id1, job_id2};

  // The driver of job 1 is already registered. Here we register the driver for job 2.
  RegisterDriver(Language::PYTHON, job_id2);

  // Register 2 workers for each job.
  for (auto job_id : job_ids) {
    for (int i = 0; i < 2; i++) {
      int runtime_env_hash = 0;
      // Make the first worker an actor worker.
      if (i == 0) {
        ActorID actor_creation_id = ActorID::Of(job_id, TaskID::ForDriverTask(job_id), 1);
        LeaseSpecification lease_spec =
            ExampleLeaseSpec(actor_creation_id, Language::PYTHON, job_id);
        runtime_env_hash = lease_spec.GetRuntimeEnvHash();
      }
      auto worker = worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                               std::make_unique<FakeProcess>(),
                                               Language::PYTHON,
                                               job_id,
                                               rpc::WorkerType::WORKER,
                                               runtime_env_hash);
      worker_pool_->PushWorker(worker);
    }
  }
  std::unordered_set<WorkerID> worker_ids;
  for (int round = 0; round < 2; round++) {
    std::vector<std::shared_ptr<WorkerInterface>> workers;

    // Pop workers for actor.
    for (auto job_id : job_ids) {
      ActorID actor_creation_id = ActorID::Of(job_id, TaskID::ForDriverTask(job_id), 1);
      // Pop workers for actor creation leases.
      LeaseSpecification lease_spec =
          ExampleLeaseSpec(actor_creation_id, Language::PYTHON, job_id);
      std::shared_ptr<WorkerInterface> worker = worker_pool_->PopWorkerSync(lease_spec);
      ASSERT_TRUE(worker);
      ASSERT_EQ(worker->GetAssignedJobId(), job_id);
      workers.push_back(worker);
    }

    // Pop workers for normal leases.
    for (auto job_id : job_ids) {
      LeaseSpecification lease_spec =
          ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_id);
      std::shared_ptr<WorkerInterface> worker = worker_pool_->PopWorkerSync(lease_spec);
      ASSERT_TRUE(worker);
      ASSERT_EQ(worker->GetAssignedJobId(), job_id);
      workers.push_back(worker);
    }

    // Return all workers.
    for (auto worker : workers) {
      worker_pool_->PushWorker(worker);
      if (round == 0) {
        // For the first round, all workers are new.
        ASSERT_TRUE(worker_ids.insert(worker->WorkerId()).second);
      } else {
        // For the second round, all workers are existing ones.
        ASSERT_GT(worker_ids.count(worker->WorkerId()), 0);
      }
    }
  }
}

// Tests the worker assignment logic for lease specs that have a root detached actor ID.
// These leases:
//   - Must be matched to workers that have a matching job ID (or no job ID).
//   - Must be matched to workers that have a matching detached actor ID (or no detached
//   actor ID).
TEST_F(WorkerPoolDriverRegisteredTest, PopWorkerForRequestWithRootDetachedActor) {
  JobID job_1_id = JOB_ID;
  JobID job_2_id = JOB_ID_2;

  // NOTE: in all test cases the request has job_1_detached_actor_1 as its root detached
  // actor.
  ActorID detached_actor_id_1_job_1 =
      ActorID::Of(job_1_id, TaskID::ForDriverTask(job_1_id), 0);
  LeaseSpecification lease_spec_job_1_detached_actor_1 =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_1_id);
  lease_spec_job_1_detached_actor_1.GetMutableMessage().set_root_detached_actor_id(
      detached_actor_id_1_job_1.Binary());

  // Case 1 (match):
  //   worker has no root detached actor ID and no job ID
  std::shared_ptr<WorkerInterface> worker_no_job_no_detached_actor =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 JobID::Nil());

  worker_pool_->PushWorker(worker_no_job_no_detached_actor);
  ASSERT_EQ(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_no_job_no_detached_actor);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 2 (match):
  //   worker has no root detached actor ID and matching job ID
  std::shared_ptr<WorkerInterface> worker_job_1_no_detached_actor =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 job_1_id);

  worker_pool_->PushWorker(worker_job_1_no_detached_actor);
  ASSERT_EQ(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_job_1_no_detached_actor);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 3 (match):
  //   worker has matching root detached actor ID and job ID
  std::shared_ptr<WorkerInterface> worker_job_1_detached_actor_1 =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 job_1_id);
  RayLease job_1_detached_actor_1_lease(lease_spec_job_1_detached_actor_1);
  worker_job_1_detached_actor_1->GrantLease(job_1_detached_actor_1_lease);
  worker_job_1_detached_actor_1->GrantLeaseId(LeaseID::Nil());

  worker_pool_->PushWorker(worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 4 (mismatch):
  //   worker has no root detached actor ID and mismatched job ID
  std::shared_ptr<WorkerInterface> worker_job_2_no_detached_actor =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 job_2_id);

  worker_pool_->PushWorker(worker_job_2_no_detached_actor);
  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_job_2_no_detached_actor);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
  worker_job_2_no_detached_actor->MarkDead();
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 5 (mismatch):
  //   worker has mismatched detached actor ID and mismatched job ID
  std::shared_ptr<WorkerInterface> worker_job_2_detached_actor_3 =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 job_2_id);
  ActorID detached_actor_3_id_job_2 =
      ActorID::Of(job_2_id, TaskID::ForDriverTask(job_2_id), 0);
  LeaseSpecification lease_spec_job_2_detached_actor_3 =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_2_id);
  lease_spec_job_2_detached_actor_3.GetMutableMessage().set_root_detached_actor_id(
      detached_actor_3_id_job_2.Binary());
  RayLease job_2_detached_actor_3_lease(lease_spec_job_2_detached_actor_3);
  worker_job_2_detached_actor_3->GrantLease(job_2_detached_actor_3_lease);
  worker_job_2_detached_actor_3->GrantLeaseId(LeaseID::Nil());

  worker_pool_->PushWorker(worker_job_2_detached_actor_3);
  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_job_2_detached_actor_3);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
  worker_job_2_detached_actor_3->MarkDead();
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 6 (mismatch):
  //   worker has mismatched detached actor ID and matching job ID
  std::shared_ptr<WorkerInterface> worker_job_1_detached_actor_2 =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 job_1_id);
  ActorID detached_actor_id_2_job_1 =
      ActorID::Of(job_1_id, TaskID::ForDriverTask(job_1_id), 1);
  LeaseSpecification lease_spec_job_1_detached_actor_2 =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_1_id);
  lease_spec_job_1_detached_actor_2.GetMutableMessage().set_root_detached_actor_id(
      detached_actor_id_2_job_1.Binary());
  RayLease job_1_detached_actor_2_lease(lease_spec_job_1_detached_actor_2);
  worker_job_1_detached_actor_2->GrantLease(job_1_detached_actor_2_lease);
  worker_job_1_detached_actor_2->GrantLeaseId(LeaseID::Nil());

  worker_pool_->PushWorker(worker_job_1_detached_actor_2);
  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_job_1_detached_actor_2);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
  worker_job_1_detached_actor_2->MarkDead();
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 7 (mismatch):
  //   worker has matching detached actor ID and mismatched job ID
  //
  // NOTE(edoakes): this case should never happen in practice because all tasks rooted
  // in a detached actor ID should have the job ID that created the detached actor.
  // Test the worker pool logic regardless for completeness.
  std::shared_ptr<WorkerInterface> worker_job_2_detached_actor_1 =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 job_2_id);
  LeaseSpecification lease_spec_job_2_detached_actor_1 =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_2_id);
  lease_spec_job_2_detached_actor_1.GetMutableMessage().set_root_detached_actor_id(
      detached_actor_id_1_job_1.Binary());
  RayLease job_2_detached_actor_1_lease(lease_spec_job_2_detached_actor_1);
  worker_job_2_detached_actor_1->GrantLease(job_2_detached_actor_1_lease);
  worker_job_2_detached_actor_1->GrantLeaseId(LeaseID::Nil());

  worker_pool_->PushWorker(worker_job_2_detached_actor_1);
  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_job_2_detached_actor_1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
  worker_job_2_detached_actor_1->MarkDead();
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
}

// Tests the worker assignment logic for workers that have a root detached actor ID
// but leases that *don't* have one.
//
// Workers with a root detached actor ID can be used so long as their job ID matches
// or hasn't been assigned yet.
TEST_F(WorkerPoolDriverRegisteredTest, PopWorkerWithRootDetachedActorID) {
  JobID job_1_id = JOB_ID;
  JobID job_2_id = JOB_ID_2;

  // NOTE: in all test cases the only worker in the pool is worker_job_1_detached_actor_1.
  std::shared_ptr<WorkerInterface> worker_job_1_detached_actor_1 =
      worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                 std::make_unique<FakeProcess>(),
                                 Language::PYTHON,
                                 job_1_id);
  LeaseSpecification lease_spec_job_1_detached_actor_1 =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_1_id);
  ActorID detached_actor_id_1_job_1 =
      ActorID::Of(job_1_id, TaskID::ForDriverTask(job_1_id), 0);
  lease_spec_job_1_detached_actor_1.GetMutableMessage().set_root_detached_actor_id(
      detached_actor_id_1_job_1.Binary());
  RayLease job_1_detached_actor_1_lease(lease_spec_job_1_detached_actor_1);
  worker_job_1_detached_actor_1->GrantLease(job_1_detached_actor_1_lease);
  worker_job_1_detached_actor_1->GrantLeaseId(LeaseID::Nil());

  // Case 1 (match):
  //   request has no root detached actor ID and matching job ID
  LeaseSpecification lease_spec_job_1_no_detached_actor =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_1_id);

  worker_pool_->PushWorker(worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->PopWorkerSync(lease_spec_job_1_no_detached_actor),
            worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 2 (match):
  //   request has matching root detached actor ID and matching job ID
  worker_pool_->PushWorker(worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->PopWorkerSync(lease_spec_job_1_detached_actor_1),
            worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  // Case 3 (mismatch):
  //   request has no root detached actor ID and mismatched job ID
  LeaseSpecification lease_spec_job_2_no_detached_actor =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_2_id);

  worker_pool_->PushWorker(worker_job_1_detached_actor_1);
  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec_job_2_no_detached_actor),
            worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);

  // Case 4 (mismatch):
  //   request has mismatched root detached actor ID and mismatched job ID
  LeaseSpecification lease_spec_job_2_detached_actor_2 =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_2_id);
  ActorID job_2_detached_actor_2_id =
      ActorID::Of(job_2_id, TaskID::ForDriverTask(job_2_id), 0);
  lease_spec_job_2_detached_actor_2.GetMutableMessage().set_root_detached_actor_id(
      job_2_detached_actor_2_id.Binary());

  ASSERT_NE(worker_pool_->PopWorkerSync(lease_spec_job_2_detached_actor_2),
            worker_job_1_detached_actor_1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
}

TEST_F(WorkerPoolDriverRegisteredTest, MaximumStartupConcurrency) {
  LeaseSpecification lease_spec = ExampleLeaseSpec();
  std::vector<std::unique_ptr<ProcessInterface>> started_processes;

  // Try to pop some workers. Some worker processes will be started.
  for (int i = 0; i < MAXIMUM_STARTUP_CONCURRENCY; i++) {
    worker_pool_->PopWorker(
        lease_spec,
        [](const std::shared_ptr<WorkerInterface> worker,
           PopWorkerStatus status,
           const std::string &runtime_env_setup_error_message) -> bool { return true; });
    std::unique_ptr<ProcessInterface> last_process =
        worker_pool_->LastStartedWorkerProcess();
    RAY_CHECK(last_process->IsValid());
    started_processes.push_back(std::move(last_process));
  }
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  ASSERT_EQ(0, worker_pool_->NumPendingStartRequests());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumPendingRegistrationRequests());

  // Can't start a new worker process at this point.
  worker_pool_->PopWorker(
      lease_spec,
      [](const std::shared_ptr<WorkerInterface> worker,
         PopWorkerStatus status,
         const std::string &runtime_env_setup_error_message) -> bool { return true; });
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  ASSERT_EQ(1, worker_pool_->NumPendingStartRequests());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumPendingRegistrationRequests());

  std::vector<std::shared_ptr<WorkerInterface>> workers;
  // Call `RegisterWorker` to emulate worker registration.
  for (const auto &process : started_processes) {
    std::shared_ptr<WorkerInterface> worker =
        worker_pool_->CreateWorker(worker_pool_->GetWorkerId(process->GetId()));
    RAY_CHECK_OK(
        worker_pool_->RegisterWorker(worker, process->GetId(), [](Status, int) {}));
    // Calling `RegisterWorker` won't affect the counter of starting worker processes.
    ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
    ASSERT_EQ(1, worker_pool_->NumPendingStartRequests());
    ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY,
              worker_pool_->NumPendingRegistrationRequests());

    workers.push_back(worker);
  }

  // Can't start a new worker process at this point.
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  worker_pool_->PopWorker(
      lease_spec,
      [](const std::shared_ptr<WorkerInterface> worker,
         PopWorkerStatus status,
         const std::string &runtime_env_setup_error_message) -> bool { return true; });
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  ASSERT_EQ(2, worker_pool_->NumPendingStartRequests());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumPendingRegistrationRequests());

  // Call `OnWorkerStarted` to emulate worker port announcement.
  worker_pool_->OnWorkerStarted(workers[0]);
  worker_pool_->PushWorker(workers[0]);
  // Calling `OnWorkerStarted` will affect the counter of starting worker processes.
  // One pending pop worker request now can be fulfilled.
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY + 1, worker_pool_->GetProcessSize());
  ASSERT_EQ(1, worker_pool_->NumPendingStartRequests());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumPendingRegistrationRequests());

  // Can't start a new worker process at this point.
  worker_pool_->PopWorker(
      lease_spec,
      [](const std::shared_ptr<WorkerInterface> worker,
         PopWorkerStatus status,
         const std::string &runtime_env_setup_error_message) -> bool { return true; });
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY + 1, worker_pool_->GetProcessSize());
  ASSERT_EQ(2, worker_pool_->NumPendingStartRequests());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumPendingRegistrationRequests());

  // Return a worker.
  worker_pool_->PushWorker(workers[0]);
  // The pushed worker fulfills a pending registration request, not a pending start
  // request.
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY + 1, worker_pool_->GetProcessSize());
  ASSERT_EQ(2, worker_pool_->NumPendingStartRequests());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY - 1,
            worker_pool_->NumPendingRegistrationRequests());

  ASSERT_EQ(0, worker_pool_->GetIdleWorkerSize());

  // Disconnect a worker.
  worker_pool_->DisconnectWorker(workers[1], rpc::WorkerExitType::SYSTEM_ERROR);
  // We have 1 more slot to start a new worker process.
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumWorkersStarting());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY + 2, worker_pool_->GetProcessSize());
  ASSERT_EQ(1, worker_pool_->NumPendingStartRequests());
  ASSERT_EQ(MAXIMUM_STARTUP_CONCURRENCY, worker_pool_->NumPendingRegistrationRequests());
  ASSERT_EQ(0, worker_pool_->GetIdleWorkerSize());

  worker_pool_->ClearProcesses();
}

TEST_F(WorkerPoolDriverRegisteredTest, HandleIOWorkersPushPop) {
  std::unordered_set<std::shared_ptr<WorkerInterface>> spill_pushed_worker;
  std::unordered_set<std::shared_ptr<WorkerInterface>> restore_pushed_worker;
  auto spill_worker_callback =
      [&spill_pushed_worker](std::shared_ptr<WorkerInterface> worker) {
        spill_pushed_worker.emplace(worker);
      };
  auto restore_worker_callback =
      [&restore_pushed_worker](std::shared_ptr<WorkerInterface> worker) {
        restore_pushed_worker.emplace(worker);
      };

  // Popping spill worker shouldn't invoke callback because there's no workers pushed yet.
  worker_pool_->PopSpillWorker(spill_worker_callback);
  worker_pool_->PopSpillWorker(spill_worker_callback);
  worker_pool_->PopRestoreWorker(restore_worker_callback);
  ASSERT_EQ(spill_pushed_worker.size(), 0);
  ASSERT_EQ(restore_pushed_worker.size(), 0);

  // Create some workers.
  std::unordered_set<std::shared_ptr<WorkerInterface>> spill_workers;
  // Add the workers to the pool.
  // 2 pending leases / 2 new idle workers.
  for (int i = 0; i < 2; i++) {
    auto status = PopWorkerStatus::OK;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        rpc::Language::PYTHON, rpc::WorkerType::SPILL_WORKER, JobID::Nil(), &status);
    ASSERT_EQ(status, PopWorkerStatus::OK);
    pid_t pid = proc.GetId();
    auto worker = CreateSpillWorker(worker_id);
    spill_workers.insert(worker);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushSpillWorker(worker);
  }
  ASSERT_EQ(spill_pushed_worker.size(), 2);
  // Restore workers haven't pushed yet.
  ASSERT_EQ(restore_pushed_worker.size(), 0);

  // Create a new idle worker.
  {
    auto status = PopWorkerStatus::OK;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        rpc::Language::PYTHON, rpc::WorkerType::SPILL_WORKER, JobID::Nil(), &status);
    ASSERT_EQ(status, PopWorkerStatus::OK);
    pid_t pid = proc.GetId();
    auto worker = CreateSpillWorker(worker_id);
    spill_workers.insert(worker);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
  }
  // Now push back to used workers
  // 0 pending lease, 3 idle workers.
  for (const auto &worker : spill_workers) {
    worker_pool_->PushSpillWorker(worker);
  }
  for (size_t i = 0; i < spill_workers.size(); i++) {
    worker_pool_->PopSpillWorker(spill_worker_callback);
  }
  ASSERT_EQ(spill_pushed_worker.size(), 3);

  // At the same time push an idle worker to the restore worker pool.
  std::unordered_set<std::shared_ptr<WorkerInterface>> restore_workers;
  {
    auto status = PopWorkerStatus::OK;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        rpc::Language::PYTHON, rpc::WorkerType::RESTORE_WORKER, JobID::Nil(), &status);
    ASSERT_EQ(status, PopWorkerStatus::OK);
    pid_t pid = proc.GetId();
    auto worker = CreateRestoreWorker(worker_id);
    restore_workers.insert(worker);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushRestoreWorker(worker);
  }
  ASSERT_EQ(restore_pushed_worker.size(), 1);
}

TEST_F(WorkerPoolDriverRegisteredTest, MaxIOWorkerSimpleTest) {
  // Make sure max number of spill workers are respected.
  auto callback = [](std::shared_ptr<WorkerInterface> worker) {};
  std::vector<std::unique_ptr<ProcessInterface>> started_processes;
  pid_t last_process_id = -1;
  for (int i = 0; i < 10; i++) {
    worker_pool_->PopSpillWorker(callback);
    std::unique_ptr<ProcessInterface> current_process =
        worker_pool_->LastStartedWorkerProcess();
    pid_t current_id = current_process ? current_process->GetId() : -1;
    if (last_process_id != current_id) {
      last_process_id = current_id;
      started_processes.push_back(std::move(current_process));
    }
  }
  // Make sure process size is not exceeding max io worker size + worker prestarted.
  ASSERT_EQ(worker_pool_->GetProcessSize(), MAX_IO_WORKER_SIZE);
  ASSERT_EQ(started_processes.size(), MAX_IO_WORKER_SIZE);
  ASSERT_EQ(worker_pool_->NumSpillWorkerStarting(), MAX_IO_WORKER_SIZE);
  ASSERT_EQ(worker_pool_->NumRestoreWorkerStarting(), 0);

  // Make sure process size doesn't exceed the max size when some of workers are
  // registered.
  std::unordered_set<std::shared_ptr<WorkerInterface>> spill_workers;
  for (auto &process : started_processes) {
    WorkerID worker_id = worker_pool_->GetWorkerId(process->GetId());
    std::shared_ptr<WorkerInterface> worker =
        CreateSpillWorker(worker_id, std::move(process));
    spill_workers.insert(worker);
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushSpillWorker(worker);
  }
  ASSERT_EQ(worker_pool_->NumSpillWorkerStarting(), 0);
}

TEST_F(WorkerPoolDriverRegisteredTest, MaxIOWorkerComplicateTest) {
  // Make sure max number of restore workers are respected.
  // This test will test a little more complicated scneario.
  // For example, it tests scenarios where there are
  // mix of starting / registered workers.
  auto callback = [](std::shared_ptr<WorkerInterface> worker) {};
  std::vector<std::unique_ptr<ProcessInterface>> started_processes;
  pid_t last_process_id = -1;
  worker_pool_->PopSpillWorker(callback);
  std::unique_ptr<ProcessInterface> current_process =
      worker_pool_->LastStartedWorkerProcess();
  pid_t current_id = current_process ? current_process->GetId() : -1;
  if (last_process_id != current_id) {
    last_process_id = current_id;
    started_processes.push_back(std::move(current_process));
  }
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  ASSERT_EQ(started_processes.size(), 1);
  ASSERT_EQ(worker_pool_->NumSpillWorkerStarting(), 1);

  // Worker is started and registered.
  std::unordered_set<std::shared_ptr<WorkerInterface>> spill_workers;
  for (auto &process : started_processes) {
    WorkerID worker_id = worker_pool_->GetWorkerId(process->GetId());
    std::shared_ptr<WorkerInterface> worker =
        CreateSpillWorker(worker_id, std::move(process));
    spill_workers.insert(worker);
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushSpillWorker(worker);
    started_processes.pop_back();
  }

  // Try pop multiple workers and make sure it doesn't exceed max_io_workers.
  for (int i = 0; i < 10; i++) {
    worker_pool_->PopSpillWorker(callback);
    std::unique_ptr<ProcessInterface> current_process =
        worker_pool_->LastStartedWorkerProcess();
    pid_t current_id = current_process ? current_process->GetId() : -1;
    if (last_process_id != current_id) {
      last_process_id = current_id;
      started_processes.push_back(std::move(current_process));
    }
  }
  ASSERT_EQ(worker_pool_->GetProcessSize(), MAX_IO_WORKER_SIZE);
  ASSERT_EQ(started_processes.size(), 1);
  ASSERT_EQ(worker_pool_->NumSpillWorkerStarting(), 1);

  // Register the worker.
  for (auto &process : started_processes) {
    WorkerID worker_id = worker_pool_->GetWorkerId(process->GetId());
    std::shared_ptr<WorkerInterface> worker =
        CreateSpillWorker(worker_id, std::move(process));
    spill_workers.insert(worker);
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushSpillWorker(worker);
    started_processes.pop_back();
  }
  ASSERT_EQ(worker_pool_->GetProcessSize(), MAX_IO_WORKER_SIZE);
  ASSERT_EQ(started_processes.size(), 0);
  ASSERT_EQ(worker_pool_->NumSpillWorkerStarting(), 0);
}

TEST_F(WorkerPoolDriverRegisteredTest, MaxSpillRestoreWorkersIntegrationTest) {
  auto callback = [](std::shared_ptr<WorkerInterface> worker) {};
  // Run many pop spill/restore workers and make sure the max worker size doesn't exceed.
  std::vector<std::unique_ptr<ProcessInterface>> started_restore_processes;
  pid_t last_restore_process_id = -1;
  std::vector<std::unique_ptr<ProcessInterface>> started_spill_processes;
  pid_t last_spill_process_id = -1;
  // NOTE: Should be a multiplication of MAX_IO_WORKER_SIZE.
  int max_time = 30;
  for (int i = 0; i <= max_time; i++) {
    // Pop spill worker
    worker_pool_->PopSpillWorker(callback);
    std::unique_ptr<ProcessInterface> current_process =
        worker_pool_->LastStartedWorkerProcess();
    pid_t current_id = current_process ? current_process->GetId() : -1;
    if (last_spill_process_id != current_id) {
      last_spill_process_id = current_id;
      started_spill_processes.push_back(std::move(current_process));
    }
    // Pop Restore Worker
    worker_pool_->PopRestoreWorker(callback);
    current_process = worker_pool_->LastStartedWorkerProcess();
    current_id = current_process ? current_process->GetId() : -1;
    if (last_restore_process_id != current_id) {
      last_restore_process_id = current_id;
      started_restore_processes.push_back(std::move(current_process));
    }
    // Register workers with 10% probability at each time.
    if (rand() % 100 < 10) {  // NOLINT(runtime/threadsafe_fn)
      // Push spill worker if there's a process.
      if (started_spill_processes.size() > 0) {
        auto &proc = started_spill_processes[started_spill_processes.size() - 1];
        WorkerID worker_id = worker_pool_->GetWorkerId(proc->GetId());
        auto spill_worker =
            CreateSpillWorker(worker_id, std::make_unique<Process>(proc->GetId()));
        worker_pool_->OnWorkerStarted(spill_worker);
        worker_pool_->PushSpillWorker(spill_worker);
        started_spill_processes.pop_back();
      }
      // Push restore worker if there's a process.
      if (started_restore_processes.size() > 0) {
        auto &proc = started_restore_processes[started_restore_processes.size() - 1];
        WorkerID worker_id = worker_pool_->GetWorkerId(proc->GetId());
        auto restore_worker =
            CreateRestoreWorker(worker_id, std::make_unique<Process>(proc->GetId()));
        worker_pool_->OnWorkerStarted(restore_worker);
        worker_pool_->PushRestoreWorker(restore_worker);
        started_restore_processes.pop_back();
      }
    }
  }

  ASSERT_EQ(worker_pool_->GetProcessSize(), 2 * MAX_IO_WORKER_SIZE);
}

TEST_F(WorkerPoolDriverRegisteredTest, DeleteWorkerPushPop) {
  /// Make sure delete workers always pop an I/O worker that has more idle worker in their
  /// pools.
  // 2 spill worker and 1 restore worker.
  std::unordered_set<std::shared_ptr<WorkerInterface>> spill_workers;
  spill_workers.insert(
      CreateSpillWorker(WorkerID::FromRandom(), std::make_unique<FakeProcess>()));
  spill_workers.insert(
      CreateSpillWorker(WorkerID::FromRandom(), std::make_unique<FakeProcess>()));

  std::unordered_set<std::shared_ptr<WorkerInterface>> restore_workers;
  restore_workers.insert(
      CreateRestoreWorker(WorkerID::FromRandom(), std::make_unique<FakeProcess>()));

  for (const auto &worker : spill_workers) {
    worker_pool_->PushSpillWorker(worker);
  }
  for (const auto &worker : restore_workers) {
    worker_pool_->PushRestoreWorker(worker);
  }

  // PopDeleteWorker should pop a spill worker in this case.
  worker_pool_->PopDeleteWorker([this](std::shared_ptr<WorkerInterface> worker) {
    ASSERT_EQ(worker->GetWorkerType(), rpc::WorkerType::SPILL_WORKER);
    worker_pool_->PushDeleteWorker(worker);
  });

  // Add 2 more restore workers. Now we have 2 spill workers and 3 restore workers.
  for (int i = 0; i < 2; i++) {
    std::shared_ptr<WorkerInterface> restore_worker =
        CreateRestoreWorker(WorkerID::FromRandom(), std::make_unique<FakeProcess>());
    restore_workers.insert(restore_worker);
    worker_pool_->PushRestoreWorker(restore_worker);
  }

  // PopDeleteWorker should pop a spill worker in this case.
  worker_pool_->PopDeleteWorker([this](std::shared_ptr<WorkerInterface> worker) {
    ASSERT_EQ(worker->GetWorkerType(), rpc::WorkerType::RESTORE_WORKER);
    worker_pool_->PushDeleteWorker(worker);
  });
}

TEST_F(WorkerPoolDriverRegisteredTest, TestWorkerCapping) {
  JobID job_id = JOB_ID;

  // The driver of job 1 is already registered. Here we register the driver for job 2.
  RegisterDriver(Language::PYTHON, job_id);

  ///
  /// Register 4 workers (2 more than soft limit).
  ///
  std::vector<std::shared_ptr<WorkerInterface>> workers;
  int num_workers = POOL_SIZE_SOFT_LIMIT + 2;
  for (int i = 0; i < num_workers; i++) {
    PopWorkerStatus status;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::WORKER, job_id, &status);
    pid_t pid = proc.GetId();
    auto worker =
        worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON, job_id);
    workers.push_back(worker);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->Connection()), worker);
    worker_pool_->PushWorker(worker);
  }
  ///
  /// Pop all workers to reset their order.
  ///
  std::vector<std::shared_ptr<WorkerInterface>> popped_workers;
  for (int i = 0; i < num_workers; i++) {
    // Pop workers for actor creation leases.
    LeaseSpecification lease_spec = ExampleLeaseSpec(
        /*actor_id=*/ActorID::Nil(), Language::PYTHON, job_id, {}, LeaseID::FromRandom());
    std::shared_ptr<WorkerInterface> worker =
        worker_pool_->PopWorkerSync(lease_spec, false);
    // Simulate granting the lease and finish. This is to set last_lease_grant_time_.
    RayLease lease(lease_spec);
    worker->GrantLease(lease);
    popped_workers.push_back(worker);
    ASSERT_TRUE(worker);
    ASSERT_EQ(worker->GetAssignedJobId(), job_id);
  }
  // After granting a lease to each worker, there should be no idle workers.
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  ///
  /// Return workers and test KillingIdleWorkers
  ///
  // Return all workers.
  for (const auto &worker : popped_workers) {
    worker->GrantLeaseId(LeaseID::Nil());
    worker_pool_->PushWorker(worker);
  }
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), num_workers);
  // It is supposed to be no-op here.
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), num_workers);

  // 2000 ms has passed, so idle workers should be killed.
  fake_clock_.SetTime(absl::FromUnixMillis(2000));
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);

  // The first core worker exits, so one of idle workers should've been killed.
  // Since the idle workers are killed in FIFO if they've been granted a lease, we can
  // assume the first entry in the idle workers will be killed.
  auto fake_rpc_client_it = fake_worker_rpc_clients_.find(popped_workers[0]->WorkerId());
  ASSERT_EQ(fake_rpc_client_it->second->exit_count, 1)
      << " expected pid " << popped_workers[0]->GetProcess().GetId();
  ASSERT_EQ(fake_rpc_client_it->second->last_exit_forced, false);
  fake_rpc_client_it->second->ExitReplySucceed();
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);

  // The second core worker doesn't exit, meaning idle worker shouldn't have been killed.
  fake_rpc_client_it = fake_worker_rpc_clients_.find(popped_workers[1]->WorkerId());
  ASSERT_EQ(fake_rpc_client_it->second->exit_count, 1);
  ASSERT_EQ(fake_rpc_client_it->second->last_exit_forced, false);
  fake_rpc_client_it->second->ExitReplyFailed();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT + 1);
  // Try killing the idle workers again.
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);

  // We retry the exit request at the next worker in the queue.
  // This tests that if a worker can't be killed (e.g., because it owns
  // objects), we will still try to cap the workers by killing other workers
  // that may have been idle for less time.
  fake_rpc_client_it = fake_worker_rpc_clients_.find(popped_workers[2]->WorkerId());
  fake_rpc_client_it->second->ExitReplySucceed();

  // Now that we have the number of workers == soft limit, it shouldn't kill any idle
  // worker.
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);

  // Try decreasing and increasing the soft limit.
  worker_pool_->num_available_cpus_ = 2;
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), worker_pool_->num_available_cpus_);
  fake_rpc_client_it = fake_worker_rpc_clients_.find(popped_workers[3]->WorkerId());
  fake_rpc_client_it->second->ExitReplyFailed();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);
  worker_pool_->num_available_cpus_ = POOL_SIZE_SOFT_LIMIT;

  // Start two IO workers. These don't count towards the limit.
  {
    PopWorkerStatus status;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::SPILL_WORKER, job_id, &status);
    pid_t pid = proc.GetId();
    auto worker = CreateSpillWorker(worker_id);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->Connection()), worker);
    worker_pool_->PushSpillWorker(worker);
  }
  {
    PopWorkerStatus status;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::RESTORE_WORKER, job_id, &status);
    pid_t pid = proc.GetId();
    auto worker = CreateRestoreWorker(worker_id);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->Connection()), worker);
    worker_pool_->PushRestoreWorker(worker);
  }
  // All workers still alive.
  fake_clock_.SetTime(absl::FromUnixMillis(10000));
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), POOL_SIZE_SOFT_LIMIT);
  for (auto &entry : worker_pool_->GetIdleWorkers()) {
    fake_rpc_client_it = fake_worker_rpc_clients_.find(entry.worker->WorkerId());
    ASSERT_EQ(fake_rpc_client_it->second->last_exit_forced, false);
    ASSERT_FALSE(fake_rpc_client_it->second->ExitReplySucceed());
  }
  int num_callbacks = 0;
  auto callback = [&](std::shared_ptr<WorkerInterface> worker) { num_callbacks++; };
  worker_pool_->PopSpillWorker(callback);
  worker_pool_->PopRestoreWorker(callback);
  ASSERT_EQ(num_callbacks, 2);
  worker_pool_->ClearProcesses();
}

TEST_F(WorkerPoolDriverRegisteredTest, TestWorkerCappingWithExitDelay) {
  ///
  /// When there are multiple workers in a worker process, and the worker process's Exit
  /// reply is delayed, We shouldn't send more Exit requests to workers in this process
  /// until we received all Exit replies form this process.
  ///

  ///
  /// Register some idle Python and Java (w/ multi-worker enabled) workers
  ///
  std::vector<std::shared_ptr<WorkerInterface>> workers;
  std::vector<Language> languages({Language::PYTHON, Language::JAVA});
  for (int i = 0; i < POOL_SIZE_SOFT_LIMIT * 2; i++) {
    for (const auto &language : languages) {
      PopWorkerStatus status;
      auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
          language, rpc::WorkerType::WORKER, JOB_ID, &status);
      pid_t pid = proc.GetId();
      int workers_to_start = 1;
      for (int j = 0; j < workers_to_start; j++) {
        auto worker = worker_pool_->CreateWorker(worker_id, nullptr, language);
        workers.push_back(worker);
        RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
        worker_pool_->OnWorkerStarted(worker);
        ASSERT_EQ(worker_pool_->GetRegisteredWorker(worker->Connection()), worker);
        worker_pool_->PushWorker(worker);
      }
    }
  }
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), workers.size());

  // 1000 ms has passed, so idle workers should be killed.
  fake_clock_.SetTime(absl::FromUnixMillis(1000));
  worker_pool_->TryKillingIdleWorkers();

  // Let's assume that all workers own objects, so they won't be killed.

  // Due to the heavy load on this machine, some workers may reply Exit with a delay, so
  // only a part of workers replied before the next round of killing.
  std::vector<std::shared_ptr<WorkerInterface>> delayed_workers;
  bool delay = false;
  for (auto worker : workers) {
    auto fake_rpc_client_it = fake_worker_rpc_clients_.find(worker->WorkerId());
    if (fake_rpc_client_it->second->callbacks_.size() == 0) {
      // This worker is not being killed. Skip it.
      continue;
    }
    if (!delay) {
      ASSERT_TRUE(fake_rpc_client_it->second->ExitReplyFailed());
    } else {
      delayed_workers.push_back(worker);
    }
    delay = !delay;
  }
  // No workers are killed because they own objects.
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), workers.size());

  // The second round of killing starts.
  fake_clock_.SetTime(absl::FromUnixMillis(2000));
  worker_pool_->TryKillingIdleWorkers();

  // Delayed workers reply first, then all workers reply the second time.
  for (auto worker : delayed_workers) {
    auto fake_rpc_client_it = fake_worker_rpc_clients_.find(worker->WorkerId());
    ASSERT_TRUE(fake_rpc_client_it->second->ExitReplyFailed());
  }

  for (auto worker : workers) {
    auto fake_rpc_client_it = fake_worker_rpc_clients_.find(worker->WorkerId());
    if (fake_rpc_client_it->second->callbacks_.size() == 0) {
      // This worker is not being killed. Skip it.
      continue;
    }
    ASSERT_TRUE(fake_rpc_client_it->second->ExitReplyFailed());
  }

  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), workers.size());
}

TEST_F(WorkerPoolDriverRegisteredTest, TestJobFinishedForPopWorker) {
  // Test to make sure that if job finishes,
  // PopWorker should fail with PopWorkerStatus::JobFinished

  JobID job_id = JOB_ID;

  /// Add worker to the pool.
  PopWorkerStatus status;
  auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
      Language::PYTHON, rpc::WorkerType::WORKER, job_id, &status);
  pid_t pid = proc.GetId();
  auto worker = worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON, job_id);
  RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
  worker_pool_->OnWorkerStarted(worker);
  worker_pool_->PushWorker(worker);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);

  auto fake_rpc_client_it = fake_worker_rpc_clients_.find(worker->WorkerId());
  std::shared_ptr<FakeWorkerClient> fake_rpc_client = fake_rpc_client_it->second;

  // Finish the job.
  worker_pool_->HandleJobFinished(job_id);

  LeaseSpecification lease_spec =
      ExampleLeaseSpec(/*actor_creation_id=*/ActorID::Nil(), Language::PYTHON, job_id);
  PopWorkerStatus pop_worker_status;
  // This PopWorker should fail since the job finished.
  worker = worker_pool_->PopWorkerSync(lease_spec, false, &pop_worker_status);
  ASSERT_EQ(pop_worker_status, PopWorkerStatus::JobFinished);
  ASSERT_FALSE(worker);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);

  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(fake_rpc_client->exit_count, 1);
  ASSERT_EQ(fake_rpc_client->last_exit_forced, true);
  fake_rpc_client->ExitReplySucceed();

  job_id = JOB_ID_2;
  rpc::JobConfig job_config;
  RegisterDriver(Language::PYTHON, job_id, job_config);
  lease_spec =
      ExampleLeaseSpec(/*actor_creation_id=*/ActorID::Nil(), Language::PYTHON, job_id);
  pop_worker_status = PopWorkerStatus::OK;
  // This will start a new worker.
  std::promise<bool> promise;
  worker_pool_->PopWorker(
      lease_spec,
      [&](const std::shared_ptr<WorkerInterface> worker,
          PopWorkerStatus status,
          const std::string &runtime_env_setup_error_message) -> bool {
        pop_worker_status = status;
        promise.set_value(true);
        return false;
      });
  std::unique_ptr<ProcessInterface> last_process =
      worker_pool_->LastStartedWorkerProcess();
  RAY_CHECK(last_process->IsValid());
  ASSERT_EQ(1, worker_pool_->NumWorkersStarting());

  // Starts a worker for JOB_ID_2.
  pid_t last_pid = last_process->GetId();
  WorkerID last_worker_id = worker_pool_->GetWorkerId(last_pid);
  worker = worker_pool_->CreateWorker(last_worker_id, nullptr, Language::PYTHON, job_id);
  RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, last_pid, [](Status, int) {}));
  // Call `OnWorkerStarted` to emulate worker port announcement.
  worker_pool_->OnWorkerStarted(worker);

  fake_rpc_client_it = fake_worker_rpc_clients_.find(worker->WorkerId());
  fake_rpc_client = fake_rpc_client_it->second;

  // Finish the job.
  worker_pool_->HandleJobFinished(job_id);

  // This will trigger the PopWorker callback in async.
  worker_pool_->PushWorker(worker);
  (void)promise.get_future().get();

  ASSERT_EQ(pop_worker_status, PopWorkerStatus::JobFinished);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);

  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(fake_rpc_client->exit_count, 1);
  ASSERT_EQ(fake_rpc_client->last_exit_forced, true);
  fake_rpc_client->ExitReplySucceed();
}

TEST_F(WorkerPoolDriverRegisteredTest, TestJobFinishedForceKillIdleWorker) {
  JobID job_id = JOB_ID;

  /// Add worker to the pool.
  PopWorkerStatus status;
  auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
      Language::PYTHON, rpc::WorkerType::WORKER, job_id, &status);
  pid_t pid = proc.GetId();
  auto worker = worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON, job_id);
  RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
  worker_pool_->OnWorkerStarted(worker);
  worker_pool_->PushWorker(worker);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);

  /// Grant some lease with the worker.
  LeaseSpecification lease_spec =
      ExampleLeaseSpec(/*actor_creation_id=*/ActorID::Nil(), Language::PYTHON, job_id);
  worker = worker_pool_->PopWorkerSync(lease_spec, false);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);

  /// Return the worker.
  worker_pool_->PushWorker(worker);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);

  auto fake_rpc_client_it = fake_worker_rpc_clients_.find(worker->WorkerId());
  std::shared_ptr<FakeWorkerClient> fake_rpc_client = fake_rpc_client_it->second;

  fake_clock_.SetTime(absl::FromUnixMillis(2000));

  // Won't kill the worker since job hasn't finished and we are under
  // the soft limit (5).
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(fake_rpc_client->exit_count, 0);

  // Finish the job.
  worker_pool_->HandleJobFinished(job_id);

  // The pool should try to force kill the worker.
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(fake_rpc_client->exit_count, 1);
  ASSERT_EQ(fake_rpc_client->last_exit_forced, true);

  fake_rpc_client->ExitReplySucceed();
}

TEST_F(WorkerPoolDriverRegisteredTest,
       WorkerFromAliveJobDoesNotBlockWorkerFromDeadJobFromGettingKilled) {
  rpc::JobConfig job_config;

  /// Add worker to the pool whose job will stay alive.
  JobID job_id_alive = JobID::FromInt(11111);
  RegisterDriver(Language::PYTHON, job_id_alive, job_config);
  {
    PopWorkerStatus status;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::WORKER, job_id_alive, &status);
    pid_t pid = proc.GetId();
    auto worker =
        worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON, job_id_alive);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushWorker(worker);
  }
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);

  /// Add worker to the pool whose job will be killed.
  JobID job_id_dead = JobID::FromInt(22222);
  RegisterDriver(Language::PYTHON, job_id_dead, job_config);
  std::shared_ptr<WorkerInterface> worker_to_kill;
  {
    PopWorkerStatus status;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::WORKER, job_id_dead, &status);
    pid_t pid = proc.GetId();
    auto worker =
        worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON, job_id_dead);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushWorker(worker);

    worker_to_kill = worker;
  }
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 2);

  auto fake_rpc_client_it = fake_worker_rpc_clients_.find(worker_to_kill->WorkerId());
  std::shared_ptr<FakeWorkerClient> fake_rpc_client = fake_rpc_client_it->second;

  fake_clock_.SetTime(absl::FromUnixMillis(2000));

  // Won't kill the workers since neither job has finished.
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(fake_rpc_client->exit_count, 0);

  // Finish the job of the second worker.
  worker_pool_->HandleJobFinished(job_id_dead);

  // The pool should try to force kill the second worker whose job is dead,
  // and keep the first worker whose job is alive.
  worker_pool_->TryKillingIdleWorkers();
  ASSERT_EQ(fake_rpc_client->exit_count, 1);
  ASSERT_EQ(fake_rpc_client->last_exit_forced, true);

  fake_rpc_client->ExitReplySucceed();
}

TEST_F(WorkerPoolDriverRegisteredTest, PopWorkerWithRuntimeEnv) {
  ASSERT_EQ(worker_pool_->GetProcessSize(), 0);
  ActorID actor_creation_id = ActorID::Of(JOB_ID, TaskID::ForDriverTask(JOB_ID), 1);
  const LeaseSpecification actor_creation_lease_spec =
      ExampleLeaseSpec(actor_creation_id,
                       Language::PYTHON,
                       JOB_ID,
                       {"XXX=YYY"},
                       LeaseID::FromRandom(),
                       ExampleRuntimeEnvInfo({"XXX"}));
  const LeaseSpecification normal_lease_spec =
      ExampleLeaseSpec(actor_creation_id,
                       Language::PYTHON,
                       JOB_ID,
                       {"XXX=YYY"},
                       LeaseID::FromRandom(),
                       ExampleRuntimeEnvInfo({"XXX"}));
  const LeaseSpecification normal_lease_spec_without_runtime_env =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, JOB_ID, {});
  // Pop worker for actor creation lease again.
  std::shared_ptr<WorkerInterface> popped_worker =
      worker_pool_->PopWorkerSync(actor_creation_lease_spec);
  // Got a worker with correct runtime env hash.
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(popped_worker->GetRuntimeEnvHash(),
            actor_creation_lease_spec.GetRuntimeEnvHash());
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  // Pop worker for normal lease.
  popped_worker = worker_pool_->PopWorkerSync(normal_lease_spec);
  // Got a worker with correct runtime env hash.
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(popped_worker->GetRuntimeEnvHash(), normal_lease_spec.GetRuntimeEnvHash());
  ASSERT_EQ(worker_pool_->GetProcessSize(), 2);
  // Pop worker for normal lease without runtime env.
  popped_worker = worker_pool_->PopWorkerSync(normal_lease_spec_without_runtime_env);
  // Got a worker with correct runtime env hash.
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(popped_worker->GetRuntimeEnvHash(),
            normal_lease_spec_without_runtime_env.GetRuntimeEnvHash());
  ASSERT_EQ(worker_pool_->GetProcessSize(), 3);
}

TEST_F(WorkerPoolDriverRegisteredTest, RuntimeEnvUriReferenceJobLevel) {
  // First part, test start job with eager installed runtime env.
  {
    JobID job_id = JobID::FromInt(12345);
    std::string uri = "s3://123";
    rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({uri}, true);
    rpc::JobConfig job_config;
    job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
    // Start job.
    worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/false);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);
    // Finish the job.
    worker_pool_->HandleJobFinished(job_id);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
  }

  // Second part, test start job without eager installed runtime env.
  {
    JobID job_id = JobID::FromInt(67890);
    std::string uri = "s3://678";
    rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({uri}, false);
    rpc::JobConfig job_config;
    job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
    // Start job.
    worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/false);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
    // Finish the job.
    worker_pool_->HandleJobFinished(job_id);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
  }
}

TEST_F(WorkerPoolDriverRegisteredTest, RuntimeEnvUriReferenceWorkerLevel) {
  // First part, test URI reference with eager install.
  {
    JobID job_id = JobID::FromInt(12345);
    std::string uri = "s3://123";
    rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({uri}, true);
    rpc::JobConfig job_config;
    job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
    // Start job with eager installed runtime env.
    worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/false);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);
    // Start actor with runtime env.
    ActorID actor_creation_id = ActorID::Of(job_id, TaskID::ForDriverTask(job_id), 1);
    const LeaseSpecification actor_creation_lease_spec =
        ExampleLeaseSpec(actor_creation_id,
                         Language::PYTHON,
                         job_id,
                         {"XXX=YYY"},
                         LeaseID::FromRandom(),
                         runtime_env_info);
    std::shared_ptr<WorkerInterface> popped_actor_worker =
        worker_pool_->PopWorkerSync(actor_creation_lease_spec);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 2);
    // Start lease with runtime env.
    const LeaseSpecification normal_lease_spec = ExampleLeaseSpec(ActorID::Nil(),
                                                                  Language::PYTHON,
                                                                  job_id,
                                                                  {"XXX=YYY"},
                                                                  LeaseID::FromRandom(),
                                                                  runtime_env_info);
    std::shared_ptr<WorkerInterface> popped_normal_worker =
        worker_pool_->PopWorkerSync(actor_creation_lease_spec);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 3);
    // Disconnect actor worker.
    worker_pool_->DisconnectWorker(popped_actor_worker,
                                   rpc::WorkerExitType::INTENDED_USER_EXIT);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 2);
    // Disconnect task worker.
    worker_pool_->DisconnectWorker(popped_normal_worker,
                                   rpc::WorkerExitType::INTENDED_USER_EXIT);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);
    // Finish the job.
    worker_pool_->HandleJobFinished(job_id);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
  }

  // Second part, test URI reference without eager install.
  {
    JobID job_id = JobID::FromInt(67890);
    std::string uri = "s3://678";
    rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({uri}, true);
    rpc::RuntimeEnvInfo runtime_env_info_without_eager_install =
        ExampleRuntimeEnvInfo({uri}, false);
    rpc::JobConfig job_config;
    job_config.mutable_runtime_env_info()->CopyFrom(
        runtime_env_info_without_eager_install);
    // Start job without eager installed runtime env.
    worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/false);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
    // Start actor with runtime env.
    ActorID actor_creation_id = ActorID::Of(job_id, TaskID::ForDriverTask(job_id), 2);
    const LeaseSpecification actor_creation_lease_spec =
        ExampleLeaseSpec(actor_creation_id,
                         Language::PYTHON,
                         job_id,
                         {"XXX=YYY"},
                         LeaseID::FromRandom(),
                         runtime_env_info);
    std::shared_ptr<WorkerInterface> popped_actor_worker =
        worker_pool_->PopWorkerSync(actor_creation_lease_spec);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);
    // Start lease with runtime env.
    std::shared_ptr<WorkerInterface> popped_normal_worker =
        worker_pool_->PopWorkerSync(actor_creation_lease_spec);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 2);
    // Disconnect actor worker.
    worker_pool_->DisconnectWorker(popped_actor_worker,
                                   rpc::WorkerExitType::INTENDED_USER_EXIT);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);
    // Disconnect task worker.
    worker_pool_->DisconnectWorker(popped_normal_worker,
                                   rpc::WorkerExitType::INTENDED_USER_EXIT);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
    // Finish the job.
    worker_pool_->HandleJobFinished(job_id);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
  }
}

TEST_F(WorkerPoolDriverRegisteredTest, DeadJobDoesNotEagerlyInstallRuntimeEnv) {
  // A node that starts after a job finished is still notified about the job. It needs
  // the job config, but it mustn't eagerly install the runtime env of the dead job.
  JobID job_id = JobID::FromInt(12345);
  rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({"s3://123"}, true);
  rpc::JobConfig job_config;
  job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
  job_config.set_ray_namespace("dead_job_namespace");

  // The notification is delivered more than once, e.g. when the GCS restarts.
  for (int i = 0; i < 2; i++) {
    worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/true);
    ASSERT_EQ(num_create_runtime_env_requests, 0);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
    worker_pool_->HandleJobFinished(job_id);
    ASSERT_EQ(num_delete_runtime_env_requests, 0);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
  }

  // The job config is still available.
  auto stored_job_config = worker_pool_->GetJobConfig(job_id);
  ASSERT_TRUE(stored_job_config);
  ASSERT_EQ(stored_job_config->ray_namespace(), "dead_job_namespace");
  ASSERT_EQ(stored_job_config->runtime_env_info().serialized_runtime_env(),
            runtime_env_info.serialized_runtime_env());
}

TEST_F(WorkerPoolDriverRegisteredTest, DeadJobDetachedActorInstallsRuntimeEnvLazily) {
  // A detached actor outlives its job. A node that starts after the job finished
  // creates the runtime env on demand when it starts a worker for the actor.
  JobID job_id = JobID::FromInt(12345);
  rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({"s3://123"}, true);
  rpc::JobConfig job_config;
  job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
  worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/true);
  worker_pool_->HandleJobFinished(job_id);
  ASSERT_EQ(num_create_runtime_env_requests, 0);
  ASSERT_EQ(num_delete_runtime_env_requests, 0);

  ActorID detached_actor_id = ActorID::Of(job_id, TaskID::ForDriverTask(job_id), 1);
  LeaseSpecification detached_actor_lease_spec = ExampleLeaseSpec(detached_actor_id,
                                                                  Language::PYTHON,
                                                                  job_id,
                                                                  {"XXX=YYY"},
                                                                  LeaseID::FromRandom(),
                                                                  runtime_env_info);
  detached_actor_lease_spec.GetMutableMessage().set_root_detached_actor_id(
      detached_actor_id.Binary());
  std::shared_ptr<WorkerInterface> detached_actor_worker =
      worker_pool_->PopWorkerSync(detached_actor_lease_spec);
  ASSERT_NE(detached_actor_worker, nullptr);
  ASSERT_EQ(detached_actor_worker->GetRuntimeEnvHash(),
            detached_actor_lease_spec.GetRuntimeEnvHash());
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);

  // The worker releases the only reference to the runtime env.
  worker_pool_->DisconnectWorker(detached_actor_worker,
                                 rpc::WorkerExitType::INTENDED_USER_EXIT);
  ASSERT_EQ(num_delete_runtime_env_requests, 1);
  ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
}

TEST_F(WorkerPoolDriverRegisteredTest, RuntimeEnvUriReferenceSharedByLiveAndDeadJobs) {
  // A dead job mustn't remove the reference that a live job holds to the same
  // runtime env.
  rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({"s3://123"}, true);
  rpc::JobConfig job_config;
  job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
  JobID live_job_id = JobID::FromInt(12345);
  JobID dead_job_id = JobID::FromInt(67890);

  worker_pool_->HandleJobStarted(live_job_id, job_config, /*is_dead=*/false);
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);

  worker_pool_->HandleJobStarted(dead_job_id, job_config, /*is_dead=*/true);
  worker_pool_->HandleJobFinished(dead_job_id);
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(num_delete_runtime_env_requests, 0);
  ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);

  // The live job finishes. The node is notified about the job again, now as dead.
  worker_pool_->HandleJobStarted(live_job_id, job_config, /*is_dead=*/true);
  worker_pool_->HandleJobFinished(live_job_id);
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(num_delete_runtime_env_requests, 1);
  ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);

  // A repeated notification doesn't remove the reference a second time.
  worker_pool_->HandleJobStarted(live_job_id, job_config, /*is_dead=*/true);
  worker_pool_->HandleJobFinished(live_job_id);
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(num_delete_runtime_env_requests, 1);
}

TEST_F(WorkerPoolDriverRegisteredTest, EagerInstallFailureOnlyForLiveJob) {
  // A live job still requests its runtime env eagerly even if the setup then fails,
  // and a dead job with the same runtime env doesn't.
  rpc::RuntimeEnvInfo runtime_env_info =
      ExampleRuntimeEnvInfoFromString(std::string(kBadRuntimeEnv));
  runtime_env_info.mutable_runtime_env_config()->set_eager_install(true);
  rpc::JobConfig job_config;
  job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);

  JobID dead_job_id = JobID::FromInt(67890);
  worker_pool_->HandleJobStarted(dead_job_id, job_config, /*is_dead=*/true);
  worker_pool_->HandleJobFinished(dead_job_id);
  ASSERT_EQ(num_create_runtime_env_requests, 0);

  JobID live_job_id = JobID::FromInt(12345);
  worker_pool_->HandleJobStarted(live_job_id, job_config, /*is_dead=*/false);
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(num_delete_runtime_env_requests, 0);

  // A lease of the live job still gets the setup error.
  const LeaseSpecification lease_spec = ExampleLeaseSpec(ActorID::Nil(),
                                                         Language::PYTHON,
                                                         live_job_id,
                                                         {"XXX=YYY"},
                                                         LeaseID::FromRandom(),
                                                         runtime_env_info);
  PopWorkerStatus status;
  std::string error_msg;
  std::shared_ptr<WorkerInterface> popped_worker =
      worker_pool_->PopWorkerSync(lease_spec, true, &status, 0, &error_msg);
  ASSERT_EQ(popped_worker, nullptr);
  ASSERT_EQ(status, PopWorkerStatus::RuntimeEnvCreationFailed);
  ASSERT_EQ(error_msg, kBadRuntimeEnvErrorMsg);
  ASSERT_EQ(num_delete_runtime_env_requests, 0);

  // The job level reference is still released exactly once when the live job
  // finishes, even though the eager setup failed.
  worker_pool_->HandleJobFinished(live_job_id);
  ASSERT_EQ(num_delete_runtime_env_requests, 1);
  worker_pool_->HandleJobFinished(live_job_id);
  ASSERT_EQ(num_delete_runtime_env_requests, 1);
}

TEST_F(WorkerPoolDriverRegisteredTest, RuntimeEnvUriReferenceOfRegisteredDriverJob) {
  // A job whose driver registers on this node eagerly installs its runtime env once,
  // no matter how often the node is notified about the job afterwards.
  JobID job_id = JobID::FromInt(12345);
  rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({"s3://123"}, true);
  rpc::JobConfig job_config;
  job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
  RegisterDriver(Language::PYTHON, job_id, job_config);
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);

  worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/false);
  ASSERT_EQ(num_create_runtime_env_requests, 1);
  ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 1);

  for (int i = 0; i < 2; i++) {
    worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/true);
    worker_pool_->HandleJobFinished(job_id);
    ASSERT_EQ(num_create_runtime_env_requests, 1);
    ASSERT_EQ(num_delete_runtime_env_requests, 1);
    ASSERT_EQ(GetReferenceCount(runtime_env_info.serialized_runtime_env()), 0);
  }
}

TEST_F(WorkerPoolDriverRegisteredTest, DeadJobWithoutEagerInstallSendsNoRequests) {
  JobID job_id = JobID::FromInt(12345);
  rpc::RuntimeEnvInfo runtime_env_info = ExampleRuntimeEnvInfo({"s3://123"}, false);
  rpc::JobConfig job_config;
  job_config.mutable_runtime_env_info()->CopyFrom(runtime_env_info);
  worker_pool_->HandleJobStarted(job_id, job_config, /*is_dead=*/true);
  worker_pool_->HandleJobFinished(job_id);
  ASSERT_EQ(num_create_runtime_env_requests, 0);
  ASSERT_EQ(num_delete_runtime_env_requests, 0);
  ASSERT_TRUE(worker_pool_->GetJobConfig(job_id));
}

TEST_F(WorkerPoolDriverRegisteredTest, CacheWorkersByRuntimeEnvHash) {
  ///
  /// Check that a worker can be popped only if there is a
  /// worker available whose runtime env matches the runtime env
  /// in the lease spec.
  ///
  ASSERT_EQ(worker_pool_->GetProcessSize(), 0);
  ActorID actor_creation_id = ActorID::Of(JOB_ID, TaskID::ForDriverTask(JOB_ID), 1);
  const LeaseSpecification actor_creation_lease_spec_1 =
      ExampleLeaseSpec(actor_creation_id,
                       Language::PYTHON,
                       JOB_ID,
                       /*dynamic_worker_options=*/{},
                       LeaseID::FromRandom(),
                       ExampleRuntimeEnvInfoFromString("mock_runtime_env_1"));
  const LeaseSpecification lease_spec_1 =
      ExampleLeaseSpec(ActorID::Nil(),
                       Language::PYTHON,
                       JOB_ID,
                       /*dynamic_worker_options=*/{},
                       LeaseID::FromRandom(),
                       ExampleRuntimeEnvInfoFromString("mock_runtime_env_1"));
  const LeaseSpecification lease_spec_2 =
      ExampleLeaseSpec(ActorID::Nil(),
                       Language::PYTHON,
                       JOB_ID,
                       /*dynamic_worker_options=*/{},
                       LeaseID::FromRandom(),
                       ExampleRuntimeEnvInfoFromString("mock_runtime_env_2"));

  const int runtime_env_hash_1 = actor_creation_lease_spec_1.GetRuntimeEnvHash();

  // Push worker with runtime env 1.
  auto worker = worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                           std::make_unique<FakeProcess>(),
                                           Language::PYTHON,
                                           JOB_ID,
                                           rpc::WorkerType::WORKER,
                                           runtime_env_hash_1);
  worker_pool_->PushWorker(worker);

  // Try to pop worker for lease with runtime env 2.
  std::shared_ptr<WorkerInterface> popped_worker =
      worker_pool_->PopWorkerSync(lease_spec_2);
  // Check that popped worker isn't the one we pushed.
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_NE(popped_worker, worker);

  // Try to pop the worker for lease with runtime env 1.
  popped_worker = worker_pool_->PopWorkerSync(lease_spec_1);
  ASSERT_EQ(popped_worker, worker);

  // Push another worker with runtime env 1.
  worker = worker_pool_->CreateWorker(WorkerID::FromRandom(),
                                      std::make_unique<FakeProcess>(),
                                      Language::PYTHON,
                                      JOB_ID,
                                      rpc::WorkerType::WORKER,
                                      runtime_env_hash_1);
  worker_pool_->PushWorker(worker);

  // Try to pop the worker for an actor with runtime env 1.
  popped_worker = worker_pool_->PopWorkerSync(actor_creation_lease_spec_1);
  // Check that we got the pushed worker.
  ASSERT_EQ(popped_worker, worker);
  worker_pool_->ClearProcesses();
}

TEST_F(WorkerPoolDriverRegisteredTest, WorkerNoLeaks) {
  std::shared_ptr<WorkerInterface> popped_worker;
  const LeaseSpecification lease_spec = ExampleLeaseSpec();

  // Pop a worker and don't dispatch.
  worker_pool_->PopWorker(lease_spec,
                          [](const std::shared_ptr<WorkerInterface> worker,
                             PopWorkerStatus status,
                             const std::string &runtime_env_setup_error_message) -> bool {
                            // Don't dispatch this worker.
                            return false;
                          });
  // One worker process has been started.
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  // No idle workers because no workers pushed.
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
  // push workers.
  worker_pool_->PushWorkers(0, lease_spec.JobId());
  // The worker has been pushed but not dispatched.
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
  // Pop a worker and don't dispatch.
  worker_pool_->PopWorker(lease_spec,
                          [](const std::shared_ptr<WorkerInterface> worker,
                             PopWorkerStatus status,
                             const std::string &runtime_env_setup_error_message) -> bool {
                            // Don't dispatch this worker.
                            return false;
                          });
  // The worker is popped but not dispatched.
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  // Pop a worker and dispatch.
  worker_pool_->PopWorker(lease_spec,
                          [](const std::shared_ptr<WorkerInterface> worker,
                             PopWorkerStatus status,
                             const std::string &runtime_env_setup_error_message) -> bool {
                            // Dispatch this worker.
                            return true;
                          });
  // The worker is popped and dispatched.
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  worker_pool_->ClearProcesses();
}

TEST_F(WorkerPoolDriverRegisteredTest, PopWorkerStatus) {
  std::shared_ptr<WorkerInterface> popped_worker;
  PopWorkerStatus status;

  /* Test PopWorkerStatus JobConfigMissing */
  // Create a lease by unregistered job id.
  JobID job_id = JobID::FromInt(123);
  LeaseSpecification lease_spec =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, job_id);
  popped_worker = worker_pool_->PopWorkerSync(lease_spec, true, &status);
  // PopWorker failed and the status is `JobConfigMissing`.
  ASSERT_EQ(popped_worker, nullptr);
  ASSERT_EQ(status, PopWorkerStatus::JobConfigMissing);

  // Register driver fot the job.
  RegisterDriver(Language::PYTHON, job_id);
  popped_worker = worker_pool_->PopWorkerSync(lease_spec, true, &status);
  // PopWorker success.
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(status, PopWorkerStatus::OK);

  /* Test PopWorkerStatus RuntimeEnvCreationFailed */
  // Create a lease with bad runtime env.
  const auto lease_spec_with_bad_runtime_env =
      ExampleLeaseSpec(ActorID::Nil(),
                       Language::PYTHON,
                       job_id,
                       {"XXX=YYY"},
                       LeaseID::FromRandom(),
                       ExampleRuntimeEnvInfoFromString(std::string(kBadRuntimeEnv)));
  std::string error_msg;
  popped_worker = worker_pool_->PopWorkerSync(
      lease_spec_with_bad_runtime_env, true, &status, 0, &error_msg);
  // PopWorker failed and the status is `RuntimeEnvCreationFailed`.
  ASSERT_EQ(popped_worker, nullptr);
  ASSERT_EQ(status, PopWorkerStatus::RuntimeEnvCreationFailed);
  ASSERT_EQ(error_msg, kBadRuntimeEnvErrorMsg);

  // Create a lease with available runtime env.
  const auto lease_spec_with_runtime_env =
      ExampleLeaseSpec(ActorID::Nil(),
                       Language::PYTHON,
                       job_id,
                       {"XXX=YYY"},
                       LeaseID::FromRandom(),
                       ExampleRuntimeEnvInfo({"XXX"}));
  popped_worker = worker_pool_->PopWorkerSync(lease_spec_with_runtime_env, true, &status);
  // PopWorker success.
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(status, PopWorkerStatus::OK);

  /* Test PopWorkerStatus WorkerPendingRegistration */
  // Create a lease without push worker.
  popped_worker = worker_pool_->PopWorkerSync(lease_spec, false, &status);
  ASSERT_EQ(popped_worker, nullptr);
  // PopWorker failed while the timer was triggered and the status is
  // `WorkerPendingRegistration`.
  ASSERT_EQ(status, PopWorkerStatus::WorkerPendingRegistration);
  worker_pool_->ClearProcesses();
}

TEST_F(WorkerPoolDriverRegisteredTest, WorkerPendingRegistrationErasesRequest) {
  std::shared_ptr<WorkerInterface> popped_worker;
  PopWorkerStatus status;
  LeaseSpecification lease_spec = ExampleLeaseSpec();
  // Create a lease without push worker. It should time out (WorkerPendingRegistration).
  popped_worker = worker_pool_->PopWorkerSync(lease_spec, false, &status);
  ASSERT_EQ(popped_worker, nullptr);
  ASSERT_EQ(status, PopWorkerStatus::WorkerPendingRegistration);
  // The request should be erased.
  ASSERT_EQ(worker_pool_->NumPendingRegistrationRequests(), 0);
  worker_pool_->ClearProcesses();
}

TEST_F(WorkerPoolDriverRegisteredTest, TestIOWorkerFailureAndSpawn) {
  std::unordered_set<std::shared_ptr<WorkerInterface>> spill_worker_set;
  auto spill_worker_callback =
      [&spill_worker_set](std::shared_ptr<WorkerInterface> worker) {
        spill_worker_set.emplace(worker);
      };

  // Initialize the worker pool with MAX_IO_WORKER_SIZE idle spill workers.

  std::vector<std::tuple<pid_t, WorkerID>> processes;
  for (int i = 0; i < MAX_IO_WORKER_SIZE; i++) {
    auto status = PopWorkerStatus::OK;
    auto [process, worker_id] = worker_pool_->StartWorkerProcess(
        rpc::Language::PYTHON, rpc::WorkerType::SPILL_WORKER, JobID::Nil(), &status);
    ASSERT_EQ(status, PopWorkerStatus::OK);
    processes.push_back({process.GetId(), worker_id});
  }
  for (const auto &[pid, worker_id] : processes) {
    auto worker = CreateSpillWorker(worker_id);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, pid, [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    worker_pool_->PushSpillWorker(worker);
  }

  {
    // Test the case where DisconnectClient happens after RegisterClientRequest but before
    // AnnounceWorkerPort.
    auto status = PopWorkerStatus::OK;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        rpc::Language::PYTHON, rpc::WorkerType::SPILL_WORKER, JobID::Nil(), &status);
    ASSERT_EQ(status, PopWorkerStatus::OK);
    auto worker = CreateSpillWorker(worker_id);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, proc.GetId(), [](Status, int) {}));
    // The worker failed before announcing the worker port (i.e. OnworkerStarted)
    worker_pool_->DisconnectWorker(worker,
                                   /*disconnect_type=*/rpc::WorkerExitType::SYSTEM_ERROR);
  }

  ASSERT_EQ(worker_pool_->NumSpillWorkerStarting(), 0);
  ASSERT_EQ(worker_pool_->NumSpillWorkerStarted(), MAX_IO_WORKER_SIZE);

  // Pop spill workers should work.

  for (int i = 0; i < MAX_IO_WORKER_SIZE; i++) {
    // Pop a spill worker.
    worker_pool_->PopSpillWorker(spill_worker_callback);
  }
  ASSERT_EQ(spill_worker_set.size(), MAX_IO_WORKER_SIZE);
  std::unordered_set<WorkerID> worker_ids;
  for (const auto &worker : spill_worker_set) {
    worker_ids.emplace(worker->WorkerId());
  }

  // Push them back and mock worker failure.

  for (const auto &worker : spill_worker_set) {
    worker_pool_->PushSpillWorker(worker);
    worker_pool_->DisconnectWorker(worker,
                                   /*disconnect_type=*/rpc::WorkerExitType::SYSTEM_ERROR);
  }
  spill_worker_set.clear();

  // Pop a spill worker.

  worker_pool_->PopSpillWorker(spill_worker_callback);
  // Unable to pop a spill worker from the idle pool, but a new one is being started.
  ASSERT_EQ(spill_worker_set.size(), 0);
  auto status = PopWorkerStatus::OK;
  auto [proc2, worker_id2] = worker_pool_->StartWorkerProcess(
      rpc::Language::PYTHON, rpc::WorkerType::SPILL_WORKER, JobID::Nil(), &status);
  ASSERT_EQ(status, PopWorkerStatus::OK);
  auto worker2 = CreateSpillWorker(worker_id2);
  RAY_CHECK_OK(worker_pool_->RegisterWorker(worker2, proc2.GetId(), [](Status, int) {}));
  worker_pool_->OnWorkerStarted(worker2);
  worker_pool_->PushSpillWorker(worker2);
  ASSERT_EQ(spill_worker_set.size(), 1);
  ASSERT_EQ(worker2, *spill_worker_set.begin());
  // The popped spill worker should be newly created.
  ASSERT_FALSE(worker_ids.count(worker2->WorkerId()));
  worker_ids.emplace(worker2->WorkerId());

  // This time, we mock worker failure before it's returning to worker pool.

  worker_pool_->DisconnectWorker(worker2,
                                 /*disconnect_type=*/rpc::WorkerExitType::SYSTEM_ERROR);
  worker_pool_->PushSpillWorker(worker2);
  spill_worker_set.clear();

  // Pop a spill worker.

  worker_pool_->PopSpillWorker(spill_worker_callback);
  // Unable to pop a spill worker from the idle pool, but a new one is being started.
  ASSERT_EQ(spill_worker_set.size(), 0);
  auto [proc3, worker_id3] = worker_pool_->StartWorkerProcess(
      rpc::Language::PYTHON, rpc::WorkerType::SPILL_WORKER, JobID::Nil(), &status);
  ASSERT_EQ(status, PopWorkerStatus::OK);
  auto worker3 = CreateSpillWorker(worker_id3);
  RAY_CHECK_OK(worker_pool_->RegisterWorker(worker3, proc3.GetId(), [](Status, int) {}));
  worker_pool_->OnWorkerStarted(worker3);
  worker_pool_->PushSpillWorker(worker3);
  ASSERT_EQ(spill_worker_set.size(), 1);
  ASSERT_EQ(worker3, *spill_worker_set.begin());
  // The popped spill worker should be newly created.
  ASSERT_FALSE(worker_ids.count(worker3->WorkerId()));
}

TEST_F(WorkerPoolDriverRegisteredTest, WorkerReuseForPrestartedWorker) {
  const LeaseSpecification lease_spec = ExampleLeaseSpec();
  worker_pool_->PrestartWorkersInternal(lease_spec, /*num_needed=*/1);
  worker_pool_->PushWorkers(0, lease_spec.JobId());
  // One worker process has been prestarted.
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
  // Pop a worker and don't dispatch.
  std::shared_ptr<WorkerInterface> popped_worker =
      worker_pool_->PopWorkerSync(lease_spec);
  ASSERT_NE(popped_worker, nullptr);
  // no new worker started since we can reuse the cached worker.
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  // The worker is popped but not dispatched so the worker is still idle.
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
}

TEST_F(WorkerPoolDriverRegisteredTest, WorkerReuseForSameJobId) {
  const LeaseSpecification lease_spec = ExampleLeaseSpec();

  // start one worker
  std::shared_ptr<WorkerInterface> popped_worker =
      worker_pool_->PopWorkerSync(lease_spec);
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
  worker_pool_->PushWorker(popped_worker);

  // start a new worker withe same job_id resuse the same worker.
  std::shared_ptr<WorkerInterface> popped_worker1 =
      worker_pool_->PopWorkerSync(lease_spec);
  ASSERT_NE(popped_worker1, nullptr);
  ASSERT_EQ(popped_worker1, popped_worker);
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
}

TEST_F(WorkerPoolDriverRegisteredTest, WorkerReuseFailureForDifferentJobId) {
  const LeaseSpecification lease_spec = ExampleLeaseSpec();
  const LeaseSpecification lease_spec1 =
      ExampleLeaseSpec(ActorID::Nil(), Language::PYTHON, JOB_ID_2);

  // start one worker
  std::shared_ptr<WorkerInterface> popped_worker =
      worker_pool_->PopWorkerSync(lease_spec);
  ASSERT_NE(popped_worker, nullptr);
  ASSERT_EQ(worker_pool_->GetProcessSize(), 1);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 0);
  worker_pool_->PushWorker(popped_worker);

  RegisterDriver(Language::PYTHON, JOB_ID_2);

  // start a new worker with different job_id requires a new worker.
  std::shared_ptr<WorkerInterface> popped_worker1 =
      worker_pool_->PopWorkerSync(lease_spec1);
  ASSERT_NE(popped_worker1, nullptr);
  ASSERT_NE(popped_worker1, popped_worker);
  ASSERT_EQ(worker_pool_->GetProcessSize(), 2);
  ASSERT_EQ(worker_pool_->GetIdleWorkerSize(), 1);
}

TEST_F(WorkerPoolTest, RegisterFirstPythonDriverWaitForWorkerStart) {
  std::shared_ptr<WorkerInterface> driver = worker_pool_->CreateWorker(
      WorkerID::FromRandom(), std::make_unique<FakeProcess>(), Language::PYTHON, JOB_ID);
  bool callback_called = false;
  auto callback = [callback_called_ptr = &callback_called](Status, int) mutable {
    *callback_called_ptr = true;
  };
  RAY_CHECK_OK(worker_pool_->RegisterDriver(driver, rpc::JobConfig(), callback));
  ASSERT_FALSE(callback_called);
}

TEST_F(WorkerPoolTest, RegisterSecondPythonDriverCallbackImmediately) {
  std::shared_ptr<WorkerInterface> driver = worker_pool_->CreateWorker(
      WorkerID::FromRandom(), std::make_unique<FakeProcess>(), Language::PYTHON, JOB_ID);
  RAY_CHECK_OK(
      worker_pool_->RegisterDriver(driver, rpc::JobConfig(), [](Status, int) {}));

  bool callback_called = false;
  auto callback = [callback_called_ptr = &callback_called](Status, int) mutable {
    *callback_called_ptr = true;
  };
  std::shared_ptr<WorkerInterface> second_driver = worker_pool_->CreateWorker(
      WorkerID::FromRandom(), std::make_unique<FakeProcess>(), Language::PYTHON, JOB_ID);
  RAY_CHECK_OK(worker_pool_->RegisterDriver(second_driver, rpc::JobConfig(), callback));
  ASSERT_TRUE(callback_called);
}

TEST_F(WorkerPoolTest, RegisterFirstJavaDriverCallbackImmediately) {
  std::shared_ptr<WorkerInterface> driver = worker_pool_->CreateWorker(
      WorkerID::FromRandom(), std::make_unique<FakeProcess>(), Language::JAVA, JOB_ID);

  bool callback_called = false;
  auto callback = [callback_called_ptr = &callback_called](Status, int) mutable {
    *callback_called_ptr = true;
  };
  RAY_CHECK_OK(worker_pool_->RegisterDriver(driver, rpc::JobConfig(), callback));
  ASSERT_TRUE(callback_called);
}

// Tests for the worker port pool that raylet hands ports out from.
TEST(WorkerPortPoolTest, PortRangeIsAPermutationOfTheRange) {
  std::mt19937 gen(42);
  auto ports = BuildWorkerPortPool(/*worker_ports=*/{},
                                   /*min_worker_port=*/20000,
                                   /*max_worker_port=*/20100,
                                   gen);
  std::vector<int> expected_ports;
  expected_ports.reserve(101);
  for (int port = 20000; port <= 20100; port++) {
    expected_ports.push_back(port);
  }
  std::vector<int> sorted_ports = ports;
  std::sort(sorted_ports.begin(), sorted_ports.end());
  EXPECT_EQ(sorted_ports, expected_ports);
}

TEST(WorkerPortPoolTest, ExplicitPortListIsAPermutationOfTheList) {
  const std::vector<int> worker_ports = {30003, 30000, 30002, 30001};
  std::mt19937 gen(42);
  auto ports = BuildWorkerPortPool(
      worker_ports, /*min_worker_port=*/0, /*max_worker_port=*/0, gen);
  std::vector<int> sorted_ports = ports;
  std::sort(sorted_ports.begin(), sorted_ports.end());
  EXPECT_EQ(sorted_ports, (std::vector<int>{30000, 30001, 30002, 30003}));
}

TEST(WorkerPortPoolTest, ExplicitPortListTakesPrecedenceOverThePortRange) {
  const std::vector<int> worker_ports = {30000, 30001};
  std::mt19937 gen(42);
  auto ports = BuildWorkerPortPool(
      worker_ports, /*min_worker_port=*/20000, /*max_worker_port=*/20100, gen);
  std::vector<int> sorted_ports = ports;
  std::sort(sorted_ports.begin(), sorted_ports.end());
  std::vector<int> sorted_expected = worker_ports;
  std::sort(sorted_expected.begin(), sorted_expected.end());
  EXPECT_EQ(sorted_ports, sorted_expected);
}

TEST(WorkerPortPoolTest, MaxPortDefaultsToTheHighestValidPort) {
  std::mt19937 gen(42);
  auto ports = BuildWorkerPortPool(/*worker_ports=*/{},
                                   /*min_worker_port=*/65530,
                                   /*max_worker_port=*/0,
                                   gen);
  ASSERT_EQ(ports.size(), 6);
  ASSERT_EQ(*std::max_element(ports.begin(), ports.end()), 65535);
  ASSERT_EQ(*std::min_element(ports.begin(), ports.end()), 65530);
}

TEST(WorkerPortPoolTest, NoPortPoolIsBuiltWhenNoPortsAreConfigured) {
  std::mt19937 gen(42);
  ASSERT_TRUE(BuildWorkerPortPool(/*worker_ports=*/{},
                                  /*min_worker_port=*/0,
                                  /*max_worker_port=*/0,
                                  gen)
                  .empty());
}

// The point of the shuffle: raylets must not all start at the lower bound of the
// range. Seeds are fixed, so this is deterministic rather than flaky.
TEST(WorkerPortPoolTest, AllocationDoesNotAlwaysStartAtTheLowerBound) {
  std::vector<int> ascending_ports;
  ascending_ports.reserve(101);
  for (int port = 20000; port <= 20100; port++) {
    ascending_ports.push_back(port);
  }

  bool saw_non_ascending_order = false;
  bool saw_non_lower_bound_start = false;
  for (uint32_t seed = 1; seed <= 5; seed++) {
    std::mt19937 gen(seed);
    auto ports = BuildWorkerPortPool(/*worker_ports=*/{},
                                     /*min_worker_port=*/20000,
                                     /*max_worker_port=*/20100,
                                     gen);
    saw_non_ascending_order |= (ports != ascending_ports);
    saw_non_lower_bound_start |= (ports.front() != 20000);
  }
  ASSERT_TRUE(saw_non_ascending_order);
  ASSERT_TRUE(saw_non_lower_bound_start);
}

// Two raylets seeded independently must not walk the range in the same order.
TEST(WorkerPortPoolTest, DifferentSeedsProduceDifferentOrders) {
  std::mt19937 first_gen(1);
  std::mt19937 second_gen(2);
  auto first_ports = BuildWorkerPortPool(/*worker_ports=*/{},
                                         /*min_worker_port=*/20000,
                                         /*max_worker_port=*/20100,
                                         first_gen);
  auto second_ports = BuildWorkerPortPool(/*worker_ports=*/{},
                                          /*min_worker_port=*/20000,
                                          /*max_worker_port=*/20100,
                                          second_gen);
  ASSERT_NE(first_ports, second_ports);
}

TEST(WorkerPortPoolTest, PortRangeBelow1024IsAllowed) {
  std::mt19937 gen(42);
  auto range_ports = BuildWorkerPortPool(/*worker_ports=*/{},
                                         /*min_worker_port=*/1,
                                         /*max_worker_port=*/3,
                                         gen);
  std::vector<int> sorted_ports = range_ports;
  std::sort(sorted_ports.begin(), sorted_ports.end());
  EXPECT_EQ(sorted_ports, (std::vector<int>{1, 2, 3}));
}

class WorkerPoolExplicitZeroPortTest : public WorkerPoolTest {
 public:
  void SetUp() override {
    WorkerPoolTest::SetUp();
    SetWorkerCommands({{Language::PYTHON, {"dummy_py_worker_command"}},
                       {Language::JAVA,
                        {"java", "RAY_WORKER_DYNAMIC_OPTION_PLACEHOLDER", "MainClass"}}},
                      /*min_worker_port=*/0,
                      /*max_worker_port=*/0,
                      /*worker_ports=*/{0});
    worker_pool_->SetRuntimeEnvAgentClient(std::make_unique<FakeRuntimeEnvAgentClient>());
    worker_pool_->HandleJobStarted(JOB_ID, rpc::JobConfig(), /*is_dead=*/false);
  }
};

TEST_F(WorkerPoolExplicitZeroPortTest, ReusesOsAssignedPortAfterWorkerDisconnect) {
  for (int i = 0; i < 2; i++) {
    auto status = PopWorkerStatus::OK;
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::WORKER, JOB_ID, &status);
    ASSERT_EQ(status, PopWorkerStatus::OK);
    auto worker = worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, proc.GetId(), [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    ASSERT_EQ(worker->AssignedPort(), 0);
    worker_pool_->DisconnectWorker(
        worker, /*disconnect_type=*/rpc::WorkerExitType::INTENDED_USER_EXIT);
  }
}

TEST_F(WorkerPoolExplicitZeroPortTest, ReusesOsAssignedPortAfterDriverDisconnect) {
  for (int i = 0; i < 2; i++) {
    auto driver = RegisterDriver(Language::PYTHON, JOB_ID, rpc::JobConfig());
    ASSERT_EQ(driver->AssignedPort(), 0);
    worker_pool_->DisconnectDriver(driver);
  }
}

constexpr int kMinTestWorkerPort = 45000;
constexpr int kMaxTestWorkerPort = 45019;

// Exercises the wiring between the shuffled port pool and port assignment.
class WorkerPoolPortRangeTest : public WorkerPoolTest {
 public:
  void SetUp() override {
    WorkerPoolTest::SetUp();
    // Rebuild the pool with a port range so that ports come from the free port
    // pool instead of being left to the OS.
    SetWorkerCommands({{Language::PYTHON, {"dummy_py_worker_command"}},
                       {Language::JAVA,
                        {"java", "RAY_WORKER_DYNAMIC_OPTION_PLACEHOLDER", "MainClass"}}},
                      kMinTestWorkerPort,
                      kMaxTestWorkerPort);
    worker_pool_->SetRuntimeEnvAgentClient(std::make_unique<FakeRuntimeEnvAgentClient>());
    RegisterDriver(Language::PYTHON, JOB_ID, rpc::JobConfig());
  }
};

TEST_F(WorkerPoolPortRangeTest, AssignsUniquePortsFromTheConfiguredRange) {
  PopWorkerStatus status;
  absl::flat_hash_set<int> assigned_ports;
  for (int i = 0; i < 3; i++) {
    auto [proc, worker_id] = worker_pool_->StartWorkerProcess(
        Language::PYTHON, rpc::WorkerType::WORKER, JOB_ID, &status);
    auto worker = worker_pool_->CreateWorker(worker_id, nullptr, Language::PYTHON);
    RAY_CHECK_OK(worker_pool_->RegisterWorker(worker, proc.GetId(), [](Status, int) {}));
    worker_pool_->OnWorkerStarted(worker);
    const int port = worker->AssignedPort();
    ASSERT_GE(port, kMinTestWorkerPort);
    ASSERT_LE(port, kMaxTestWorkerPort);
    ASSERT_TRUE(assigned_ports.insert(port).second)
        << "Port " << port << " was assigned to two workers.";
  }
}

#ifdef __linux__
namespace {

int SendForkReplyWithLifetimePipe(int conn_fd, pid_t pid) {
  int life_pipe[2] = {-1, -1};
  EXPECT_EQ(pipe2(life_pipe, O_CLOEXEC), 0);
  std::string reply = "{\"pid\": " + std::to_string(pid) + "}\n";
  struct iovec iov = {reply.data(), reply.size()};
  alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(int))] = {};
  struct msghdr msg = {};
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = cmsg_buf;
  msg.msg_controllen = sizeof(cmsg_buf);
  struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
  cmsg->cmsg_level = SOL_SOCKET;
  cmsg->cmsg_type = SCM_RIGHTS;
  cmsg->cmsg_len = CMSG_LEN(sizeof(int));
  std::memcpy(CMSG_DATA(cmsg), &life_pipe[0], sizeof(int));
  ssize_t sent = sendmsg(conn_fd, &msg, 0);
  EXPECT_EQ(sent, static_cast<ssize_t>(reply.size()));
  close(life_pipe[0]);
  return life_pipe[1];
}

std::string ReadForkRequestLine(int conn_fd) {
  std::string request;
  char buf[1024];
  while (request.find('\n') == std::string::npos) {
    ssize_t bytes_read = read(conn_fd, buf, sizeof(buf));
    if (bytes_read <= 0) {
      break;
    }
    request.append(buf, static_cast<size_t>(bytes_read));
  }
  return request;
}

struct MockForkServer {
  explicit MockForkServer(std::string sock_path) : path(std::move(sock_path)) {
    unlink(path.c_str());
    listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    RAY_CHECK_GE(listen_fd, 0);
    struct sockaddr_un addr = {};
    addr.sun_family = AF_UNIX;
    RAY_CHECK_LT(path.size(), sizeof(addr.sun_path));
    std::memcpy(addr.sun_path, path.data(), path.size());
    RAY_CHECK_EQ(
        bind(listen_fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)), 0);
    RAY_CHECK_EQ(listen(listen_fd, 8), 0);
  }

  MockForkServer(const MockForkServer &) = delete;
  MockForkServer &operator=(const MockForkServer &) = delete;

  ~MockForkServer() {
    if (listen_fd >= 0) {
      close(listen_fd);
    }
    unlink(path.c_str());
  }

  std::thread ServeOnce(pid_t reply_pid,
                        int *out_life_w = nullptr,
                        std::string *received_req = nullptr,
                        bool omit_scm_rights = false) const {
    return std::thread(
        [fd = listen_fd, reply_pid, out_life_w, received_req, omit_scm_rights]() {
          int conn_fd = accept(fd, nullptr, nullptr);
          if (conn_fd < 0) {
            return;
          }
          std::string request = ReadForkRequestLine(conn_fd);
          if (received_req != nullptr) {
            *received_req = std::move(request);
          }
          if (omit_scm_rights) {
            std::string reply = "{\"pid\": " + std::to_string(reply_pid) + "}\n";
            EXPECT_EQ(write(conn_fd, reply.data(), reply.size()),
                      static_cast<ssize_t>(reply.size()));
          } else {
            int life_w = SendForkReplyWithLifetimePipe(conn_fd, reply_pid);
            if (out_life_w != nullptr) {
              *out_life_w = life_w;
            } else {
              close(life_w);
            }
          }
          close(conn_fd);
        });
  }

  std::string path;
  int listen_fd = -1;
};

}  // namespace

class WorkerPoolForkServerTest : public WorkerPoolTest {
 public:
  void SetUp() override {
    WorkerPoolTest::SetUp();
    prev_enable_fork_server_ = RayConfig::instance().enable_worker_fork_server();
    prev_fork_timeout_ms_ = RayConfig::instance().worker_fork_server_timeout_ms();
    prev_register_timeout_s_ = RayConfig::instance().worker_register_timeout_seconds();
    prev_enable_prestart_ = RayConfig::instance().enable_worker_prestart();
    prev_prestart_first_driver_ = RayConfig::instance().prestart_worker_first_driver();

    RayConfig::instance().enable_worker_fork_server() = true;
    RayConfig::instance().worker_fork_server_timeout_ms() = 100;
    RayConfig::instance().worker_register_timeout_seconds() = 60;

    static int dir_seq = 0;
    temp_dir_ =
        "/tmp/ray_wp_fs_" + std::to_string(getpid()) + "_" + std::to_string(++dir_seq);
    session_name_ = "session_test";
    sockets_dir_ = temp_dir_ + "/" + session_name_ + "/sockets";
    std::filesystem::create_directories(sockets_dir_);

    ResetWorkerPool();
  }

  void TearDown() override {
    WorkerPoolTest::TearDown();
    retired_pools_.clear();
    std::error_code ec;
    std::filesystem::remove_all(temp_dir_, ec);
    RayConfig::instance().enable_worker_fork_server() = prev_enable_fork_server_;
    RayConfig::instance().worker_fork_server_timeout_ms() = prev_fork_timeout_ms_;
    RayConfig::instance().worker_register_timeout_seconds() = prev_register_timeout_s_;
    RayConfig::instance().enable_worker_prestart() = prev_enable_prestart_;
    RayConfig::instance().prestart_worker_first_driver() = prev_prestart_first_driver_;
  }

  void ResetWorkerPool(std::vector<std::string> extra_py_args = {},
                       std::vector<std::string> py_prefix = {
                           "python", "ray/workers/setup_worker.py"}) {
    if (worker_pool_) {
      retired_pools_.push_back(std::move(worker_pool_));
    }
    std::vector<std::string> py_cmd = std::move(py_prefix);
    py_cmd.insert(py_cmd.end(),
                  {"ray/workers/default_worker.py",
                   "--temp-dir=" + temp_dir_ + "/",
                   "--session-name=" + session_name_,
                   "--node-manager-port=RAY_NODE_MANAGER_PORT_PLACEHOLDER",
                   "RAY_WORKER_DYNAMIC_OPTION_PLACEHOLDER"});
    py_cmd.insert(py_cmd.end(), extra_py_args.begin(), extra_py_args.end());
    SetWorkerCommands({{Language::PYTHON, std::move(py_cmd)},
                       {Language::JAVA,
                        {"java", "RAY_WORKER_DYNAMIC_OPTION_PLACEHOLDER", "MainClass"}}});
    worker_pool_->SetRuntimeEnvAgentClient(std::make_unique<FakeRuntimeEnvAgentClient>());
  }

  std::string DefaultForkServerSocketPath() const {
    return sockets_dir_ + "/fs_" + worker_pool_->GetNodeId().Hex().substr(0, 8) + "_0";
  }

  std::tuple<const ProcessInterface &, WorkerID> StartPyWorker(
      const std::string &ctx_json = "",
      const rpc::RuntimeEnvInfo &env_info = {},
      const std::vector<std::string> &dynamic_options = {},
      int runtime_env_hash = 0) {
    PopWorkerStatus status = PopWorkerStatus::OK;
    return worker_pool_->StartWorkerProcess(Language::PYTHON,
                                            rpc::WorkerType::WORKER,
                                            JOB_ID,
                                            &status,
                                            dynamic_options,
                                            runtime_env_hash,
                                            ctx_json,
                                            env_info);
  }

  static int64_t ElapsedMs(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now() - start)
        .count();
  }

  std::string temp_dir_;
  std::string session_name_;
  std::string sockets_dir_;

 private:
  std::vector<std::unique_ptr<FakeWorkerPoolForTest>> retired_pools_;
  bool prev_enable_fork_server_ = false;
  int64_t prev_fork_timeout_ms_ = 0;
  int64_t prev_register_timeout_s_ = 0;
  bool prev_enable_prestart_ = false;
  bool prev_prestart_first_driver_ = false;
};

TEST_F(WorkerPoolForkServerTest, SuppressesBootPrestartAndUnblocksFirstDriver) {
  // 1. With enable_worker_prestart=true, WorkerPool::Start() skips Python prestart.
  RayConfig::instance().enable_worker_prestart() = true;
  RayConfig::instance().prestart_worker_first_driver() = false;
  ResetWorkerPool();
  worker_pool_->Start();
  EXPECT_EQ(worker_pool_->GetProcessSize(), 0);

  // 2. With production default (prestart_worker_first_driver=true), RegisterDriver()
  // skips prestart and sends the reply immediately.
  RayConfig::instance().enable_worker_prestart() = false;
  RayConfig::instance().prestart_worker_first_driver() = true;
  ResetWorkerPool();
  worker_pool_->Start();
  std::shared_ptr<WorkerInterface> driver = worker_pool_->CreateWorker(
      WorkerID::FromRandom(), std::make_unique<FakeProcess>(), Language::PYTHON, JOB_ID);
  bool driver_reply_sent = false;
  ASSERT_TRUE(worker_pool_
                  ->RegisterDriver(driver,
                                   rpc::JobConfig(),
                                   [&driver_reply_sent](Status s, int) {
                                     EXPECT_TRUE(s.ok());
                                     driver_reply_sent = true;
                                   })
                  .ok());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 0);
  EXPECT_TRUE(driver_reply_sent);
}

TEST_F(WorkerPoolForkServerTest, DefaultSocketLifetimePipeAndLiveBypasses) {
  RegisterDriver();
  MockForkServer default_server(DefaultForkServerSocketPath());

  // 1. SPILL_WORKER and non-empty dynamic_options bypass a live, healthy default socket.
  PopWorkerStatus status = PopWorkerStatus::OK;
  auto [spill_proc, spill_wid] = worker_pool_->StartWorkerProcess(
      Language::PYTHON, rpc::WorkerType::SPILL_WORKER, JobID::Nil(), &status);
  EXPECT_FALSE(spill_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 1);

  auto [dyn_proc, dyn_wid] = StartPyWorker("", {}, {"--custom-flag"});
  EXPECT_FALSE(dyn_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 2);

  // 2. Normal worker hits node-scoped default socket, transfers lifetime pipe, and honors
  // KillAsync safety.
  const pid_t expected_pid = getpid();
  int life_w = -1;
  std::thread server_thread = default_server.ServeOnce(expected_pid, &life_w);
  auto [proc, wid] = StartPyWorker();
  server_thread.join();
  EXPECT_EQ(proc.GetId(), expected_pid);
  ASSERT_FALSE(wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 2);
  EXPECT_TRUE(proc.IsAlive());

  std::shared_ptr<WorkerInterface> registered_worker =
      worker_pool_->CreateWorker(wid, nullptr, Language::PYTHON);
  ASSERT_TRUE(
      worker_pool_->RegisterWorker(registered_worker, proc.GetId(), [](Status, int) {})
          .ok());
  EXPECT_TRUE(registered_worker->GetProcess().IsAlive());

  close(life_w);
  EXPECT_FALSE(proc.IsAlive());
  EXPECT_FALSE(registered_worker->GetProcess().IsAlive());
  // Must skip SIGTERM once the lifetime pipe closes (simulating PID reuse).
  registered_worker->KillAsync(io_service_, /*force=*/false);
  worker_pool_->DisconnectWorker(registered_worker,
                                 rpc::WorkerExitType::INTENDED_USER_EXIT);

  // 3. Interpreter flags (e.g. python -s) or wrapper prefixes before default_worker.py
  // must fall back to execvpe, while a bare interpreter prefix still uses the server.
  for (const std::vector<std::string> &unsupported_prefix :
       std::vector<std::vector<std::string>>{
           {"python", "-s"},
           {"wrapper_bin", "python"},
           {"python", "other_script.py"},
       }) {
    ResetWorkerPool({}, unsupported_prefix);
    RegisterDriver();
    MockForkServer node_server(DefaultForkServerSocketPath());
    auto [bypass_proc, bypass_wid] = StartPyWorker();
    EXPECT_FALSE(bypass_wid.IsNil());
    EXPECT_EQ(worker_pool_->GetProcessSize(), 1);
    struct pollfd pfd = {node_server.listen_fd, POLLIN, 0};
    EXPECT_EQ(poll(&pfd, 1, 0), 0);
  }

  ResetWorkerPool({}, {"python"});
  RegisterDriver();
  MockForkServer bare_py_server(DefaultForkServerSocketPath());
  int bare_life_w = -1;
  std::thread bare_thread = bare_py_server.ServeOnce(expected_pid, &bare_life_w);
  auto [bare_proc, bare_wid] = StartPyWorker();
  bare_thread.join();
  close(bare_life_w);
  EXPECT_EQ(bare_proc.GetId(), expected_pid);
  EXPECT_FALSE(bare_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 0);
}

TEST_F(WorkerPoolForkServerTest, RuntimeEnvFormattingAndClientSideFallbackGuards) {
  RegisterDriver();
  MockForkServer env_server(sockets_dir_ + "/env.sock");
  rpc::RuntimeEnvInfo env_info;
  env_info.set_serialized_runtime_env(
      R"({"preload_modules":["torch"],"env_vars":{"CUSTOM_ENV_VAR":"custom_val"}})");

  // 1. Oversized (> 4 MiB) request falls back before connecting (no cooldown).
  json oversized_ctx = {
      {"fork_server_socket_path", env_server.path},
      {"env_vars", {{"BIG_VAR", std::string(4 * 1024 * 1024 + 1024, 'a')}}},
  };
  auto [big_proc, big_wid] = StartPyWorker(oversized_ctx.dump(), env_info, {}, 123);
  EXPECT_FALSE(big_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 1);

  // 2. Valid request on the same healthy socket still succeeds and formats fields.
  const pid_t expected_fork_pid = static_cast<pid_t>(Process::PID_MAX_LIMIT + 999);
  std::string received_request;
  int fork_life_w = -1;
  std::thread server_thread =
      env_server.ServeOnce(expected_fork_pid, &fork_life_w, &received_request);
  json ctx_json = {
      {"fork_server_socket_path", env_server.path},
      {"env_vars", {{"CUSTOM_ENV_VAR", "custom_val"}}},
  };
  auto [proc, worker_id] = StartPyWorker(ctx_json.dump(), env_info, {}, 123);
  server_thread.join();
  close(fork_life_w);
  EXPECT_EQ(proc.GetId(), expected_fork_pid);
  EXPECT_FALSE(worker_id.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 1);

  const json req_json = json::parse(received_request, nullptr, false);
  ASSERT_FALSE(req_json.is_discarded());
  ASSERT_TRUE(req_json.contains("args"));
  ASSERT_TRUE(req_json.contains("env"));
  ASSERT_TRUE(req_json.contains("runtime_env_vars"));
  EXPECT_FALSE(req_json.contains("deadline_ms"));
  for (const json &arg : req_json["args"]) {
    const std::string arg_str = arg.get<std::string>();
    EXPECT_EQ(arg_str.find("--serialized-runtime-env-context="), std::string::npos);
    EXPECT_EQ(arg_str.find("--language="), std::string::npos);
  }
  EXPECT_EQ(req_json["env"]["RAY_JOB_ID"].get<std::string>(), JOB_ID.Hex());
  EXPECT_FALSE(req_json["env"].contains("CUSTOM_ENV_VAR"));
  EXPECT_EQ(req_json["runtime_env_vars"]["CUSTOM_ENV_VAR"].get<std::string>(),
            "custom_val");

  // 3. Non-UTF-8 worker arg falls back cleanly without connecting or corrupting data.
  ResetWorkerPool({"--bad-utf8=\xff\xfe"});
  RegisterDriver();
  auto [utf8_proc, utf8_wid] = StartPyWorker(ctx_json.dump(), env_info, {}, 123);
  EXPECT_NE(utf8_proc.GetId(), expected_fork_pid);
  EXPECT_FALSE(utf8_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 1);
}

TEST_F(WorkerPoolForkServerTest, TimeoutCooldownRespawnAndMissingFd) {
  RegisterDriver();
  MockForkServer env_server(sockets_dir_ + "/cooldown.sock");
  const std::string ctx = json{{"fork_server_socket_path", env_server.path}}.dump();

  // 1. First timeout immediately triggers cooldown and mints a fresh WorkerID on
  // fallback (rejecting registration from the timed-out WorkerID).
  const auto start_time = std::chrono::steady_clock::now();
  auto [timeout_proc, timeout_wid] = StartPyWorker(ctx, {}, {}, 123);
  const int64_t elapsed_ms = ElapsedMs(start_time);
  EXPECT_FALSE(timeout_wid.IsNil());
  EXPECT_GE(elapsed_ms, 80);
  EXPECT_LT(elapsed_ms, 1000);

  int stalled_fd = accept(env_server.listen_fd, nullptr, nullptr);
  ASSERT_GE(stalled_fd, 0);
  std::string stalled_req = ReadForkRequestLine(stalled_fd);
  close(stalled_fd);
  const json stalled_json = json::parse(stalled_req, nullptr, false);
  ASSERT_TRUE(stalled_json.is_object());
  std::string timed_out_req_worker_id;
  for (const json &arg : stalled_json["args"]) {
    const std::string arg_str = arg.get<std::string>();
    constexpr std::string_view kWidPrefix = "--worker-id=";
    if (arg_str.rfind(kWidPrefix, 0) == 0) {
      timed_out_req_worker_id = arg_str.substr(kWidPrefix.size());
    }
  }
  ASSERT_FALSE(timed_out_req_worker_id.empty());
  EXPECT_NE(timed_out_req_worker_id, timeout_wid.Hex());
  std::shared_ptr<WorkerInterface> stale_worker = worker_pool_->CreateWorker(
      WorkerID::FromHex(timed_out_req_worker_id), nullptr, Language::PYTHON);
  EXPECT_TRUE(
      worker_pool_->RegisterWorker(stale_worker, 12345, [](Status, int) {}).IsInvalid());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 1);

  // 2. While in cooldown, spawns bypass immediately (< 80 ms).
  const auto cooldown_start = std::chrono::steady_clock::now();
  StartPyWorker(ctx, {}, {}, 123);
  EXPECT_LT(ElapsedMs(cooldown_start), 80);
  EXPECT_EQ(worker_pool_->GetProcessSize(), 2);

  // 3. Advancing FakeClock past 5 s retries once; a timeout immediately re-enters
  // cooldown.
  fake_clock_.AdvanceTime(absl::Milliseconds(5001));
  const auto probe_start = std::chrono::steady_clock::now();
  StartPyWorker(ctx, {}, {}, 123);
  EXPECT_GE(ElapsedMs(probe_start), 80);
  int probe_fd = accept(env_server.listen_fd, nullptr, nullptr);
  ASSERT_GE(probe_fd, 0);
  close(probe_fd);

  const auto reentered_start = std::chrono::steady_clock::now();
  StartPyWorker(ctx, {}, {}, 123);
  EXPECT_LT(ElapsedMs(reentered_start), 80);
  EXPECT_EQ(worker_pool_->GetProcessSize(), 4);

  // 4. Atomic rename() with a new inode clears active cooldown immediately without
  // advancing the clock.
  std::string tmp_respawn_sock = env_server.path + ".new";
  MockForkServer respawn_server(tmp_respawn_sock);
  ASSERT_EQ(std::rename(tmp_respawn_sock.c_str(), env_server.path.c_str()), 0);

  const pid_t expected_respawn_pid = static_cast<pid_t>(Process::PID_MAX_LIMIT + 1001);
  int respawn_life_w = -1;
  std::thread respawn_thread =
      respawn_server.ServeOnce(expected_respawn_pid, &respawn_life_w);
  auto [respawn_proc, respawn_wid] = StartPyWorker(ctx, {}, {}, 123);
  respawn_thread.join();
  close(respawn_life_w);
  EXPECT_EQ(respawn_proc.GetId(), expected_respawn_pid);
  EXPECT_FALSE(respawn_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 4);

  // 5. Missing SCM_RIGHTS lifetime fd triggers immediate cooldown; unlinking
  // clears stale cooldown state and falls back cleanly.
  std::thread no_scm_thread =
      respawn_server.ServeOnce(12345, nullptr, nullptr, /*omit_scm_rights=*/true);
  auto [no_scm_proc, no_scm_wid] = StartPyWorker(ctx, {}, {}, 123);
  no_scm_thread.join();
  EXPECT_NE(no_scm_proc.GetId(), 12345);
  EXPECT_FALSE(no_scm_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 5);

  const auto after_no_scm_start = std::chrono::steady_clock::now();
  StartPyWorker(ctx, {}, {}, 123);
  EXPECT_LT(ElapsedMs(after_no_scm_start), 80);
  EXPECT_EQ(worker_pool_->GetProcessSize(), 6);

  unlink(env_server.path.c_str());
  StartPyWorker(ctx, {}, {}, 123);
  EXPECT_EQ(worker_pool_->GetProcessSize(), 7);
}

TEST_F(WorkerPoolForkServerTest, SlowTrickleStaysWithinSingleDeadline) {
  RegisterDriver();
  MockForkServer trickle_server(sockets_dir_ + "/trickle.sock");
  std::thread trickle_thread([listen_fd = trickle_server.listen_fd]() {
    int conn_fd = accept(listen_fd, nullptr, nullptr);
    if (conn_fd >= 0) {
      (void)ReadForkRequestLine(conn_fd);
      const char *partial = "{\"pid\":12345";
      for (size_t i = 0; i < std::strlen(partial); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        if (send(conn_fd, &partial[i], 1, MSG_NOSIGNAL) <= 0) {
          break;
        }
      }
      close(conn_fd);
    }
  });
  const std::string ctx = json{{"fork_server_socket_path", trickle_server.path}}.dump();
  const auto start_time = std::chrono::steady_clock::now();
  auto [trickle_proc, trickle_wid] = StartPyWorker(ctx, {}, {}, 124);
  const int64_t elapsed_ms = ElapsedMs(start_time);
  trickle_thread.join();
  EXPECT_NE(trickle_proc.GetId(), 12345);
  EXPECT_FALSE(trickle_wid.IsNil());
  EXPECT_EQ(worker_pool_->GetProcessSize(), 1);
  EXPECT_LT(elapsed_ms, 400);
}
#endif

}  // namespace ray::raylet
