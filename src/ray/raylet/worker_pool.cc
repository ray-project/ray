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

#ifdef __linux__
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <boost/date_time/posix_time/posix_time.hpp>
#include <chrono>
#include <climits>
#include <cstring>
#include <deque>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "absl/random/random.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_split.h"
#include "nlohmann/json.hpp"
#include "ray/common/constants.h"
#include "ray/common/lease/lease_spec.h"
#include "ray/common/protobuf_utils.h"
#include "ray/common/ray_config.h"
#include "ray/common/runtime_env_common.h"
#include "ray/common/status.h"
#include "ray/core_worker_rpc_client/core_worker_client_interface.h"
#include "ray/raylet/worker_resource_limits.h"
#include "ray/util/container_util.h"
#include "ray/util/logging.h"
#include "ray/util/network_util.h"
#include "ray/util/process_utils.h"
#include "ray/util/subreaper.h"

namespace ray {

namespace raylet {

std::optional<std::string> GetWorkerGrpcThreadsWarning(int64_t detected_cpus,
                                                       int64_t configured_threads) {
  if (detected_cpus <= kWorkerGrpcThreadsWarningThreshold || configured_threads > 0) {
    return std::nullopt;
  }

  return absl::StrFormat(
      "Ray detected %d CPUs on this node. Consider setting "
      "RAY_worker_num_grpc_internal_threads to reduce the number of gRPC threads. See "
      "https://docs.ray.io/en/latest/ray-core/"
      "configure.html#worker-grpc-thread-configuration for details.",
      detected_cpus);
}

namespace {

std::shared_ptr<ray::raylet::WorkerInterface> GetWorker(
    const std::unordered_set<std::shared_ptr<ray::raylet::WorkerInterface>> &worker_pool,
    const std::shared_ptr<ray::ClientConnection> &connection) {
  for (auto it = worker_pool.begin(); it != worker_pool.end(); it++) {
    if ((*it)->Connection() == connection) {
      return (*it);
    }
  }
  return nullptr;
}

std::shared_ptr<ray::raylet::WorkerInterface> GetWorker(
    const std::unordered_set<std::shared_ptr<ray::raylet::WorkerInterface>> &worker_pool,
    const WorkerID &worker_id) {
  for (auto it = worker_pool.begin(); it != worker_pool.end(); it++) {
    if ((*it)->WorkerId() == worker_id) {
      return (*it);
    }
  }
  return nullptr;
}

// Remove the worker from the set, returning true if it was present.
bool RemoveWorker(
    std::unordered_set<std::shared_ptr<ray::raylet::WorkerInterface>> &worker_pool,
    const std::shared_ptr<ray::raylet::WorkerInterface> &worker) {
  return worker_pool.erase(worker) > 0;
}

// Return true if the optionals' values match or if either of them is empty.
bool OptionalsMatchOrEitherEmpty(const std::optional<bool> &ask,
                                 const std::optional<bool> &have) {
  return !ask.has_value() || !have.has_value() || ask.value() == have.value();
}

bool IsBootPythonWorkerPrestartDisabled() {
#ifdef __linux__
  return RayConfig::instance().enable_worker_fork_server();
#else
  return false;
#endif
}

std::string RuntimeEnvSourceProcess(Language language,
                                    const std::vector<std::string> &dynamic_options) {
  return (language == Language::PYTHON && dynamic_options.empty())
             ? "raylet"
             : "raylet_no_fork_server";
}

auto PrestartKeyFor(const LeaseSpecification &lease_spec,
                    const rpc::WorkerResourceLimits &limits) {
  return std::make_tuple(
      HasWorkerResourceLimits(limits) ? lease_spec.GetRuntimeEnvHash() : 0,
      limits.cpu_period_us(),
      limits.cpu_quota_us(),
      limits.memory_bytes());
}

boost::posix_time::seconds WorkerRegistrationTimeout(
    const rpc::WorkerResourceLimits &limits) {
  const int64_t timeout = RayConfig::instance().worker_register_timeout_seconds();
  const int64_t period = limits.cpu_period_us();
  const int64_t quota = limits.cpu_quota_us();
  if (timeout <= 0 || quota <= 0 || quota >= period) {
    return boost::posix_time::seconds(timeout);
  }
  // Allow for throttling during one CPU-second of startup work. Cap the
  // extra wait at one registration window so failed workers can be retried.
  const int64_t extra_seconds = std::min(timeout, (period - 1) / quota);
  return boost::posix_time::seconds(timeout + extra_seconds);
}

#ifdef __linux__
class ScopedFd {
 public:
  explicit ScopedFd(int raw_fd = -1) : fd_(raw_fd) {}
  ScopedFd(const ScopedFd &) = delete;
  ScopedFd &operator=(const ScopedFd &) = delete;
  ~ScopedFd() { Reset(); }

  int Get() const { return fd_; }

  void Reset(int new_fd = -1) {
    if (fd_ >= 0) {
      close(fd_);
    }
    fd_ = new_fd;
  }

  int Release() {
    int released = fd_;
    fd_ = -1;
    return released;
  }

 private:
  int fd_ = -1;
};

bool WaitForSocketFd(int sock_fd,
                     short events,
                     std::chrono::steady_clock::time_point deadline,
                     int &out_errno) {
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      out_errno = ETIMEDOUT;
      return false;
    }
    const int64_t remaining_ms =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count();
    struct pollfd pfd = {sock_fd, events, 0};
    const int poll_result =
        poll(&pfd, 1, static_cast<int>(std::min<int64_t>(remaining_ms, INT_MAX)));
    if (poll_result < 0) {
      if (errno == EINTR) {
        continue;
      }
      out_errno = errno;
      return false;
    }
    if (poll_result == 0) {
      out_errno = ETIMEDOUT;
      return false;
    }
    return true;
  }
}

StatusSet<StatusT::IOError, StatusT::TimedOut> ConnectForkServerSocket(
    int sock_fd,
    const struct sockaddr_un &addr,
    std::chrono::steady_clock::time_point deadline) {
  if (connect(sock_fd, reinterpret_cast<const struct sockaddr *>(&addr), sizeof(addr)) ==
      0) {
    return StatusT::OK();
  }
  int connect_errno = errno;
  if (connect_errno == EINPROGRESS || connect_errno == EINTR) {
    if (WaitForSocketFd(sock_fd, POLLOUT, deadline, connect_errno)) {
      int so_error = 0;
      socklen_t so_len = sizeof(so_error);
      connect_errno = getsockopt(sock_fd, SOL_SOCKET, SO_ERROR, &so_error, &so_len) == -1
                          ? errno
                          : so_error;
    }
  }
  if (connect_errno == 0) {
    return StatusT::OK();
  }
  if (connect_errno == ETIMEDOUT) {
    return StatusT::TimedOut(strerror(connect_errno));
  }
  return StatusT::IOError(strerror(connect_errno));
}

StatusSet<StatusT::IOError, StatusT::TimedOut> SendForkServerRequest(
    int sock_fd,
    std::string_view payload,
    std::chrono::steady_clock::time_point deadline) {
  size_t total_sent = 0;
  while (total_sent < payload.size()) {
    ssize_t sent = send(
        sock_fd, payload.data() + total_sent, payload.size() - total_sent, MSG_NOSIGNAL);
    if (sent < 0) {
      if (errno == EINTR) {
        continue;
      }
      int write_errno = errno;
      if (write_errno == EAGAIN || write_errno == EWOULDBLOCK) {
        if (WaitForSocketFd(sock_fd, POLLOUT, deadline, write_errno)) {
          continue;
        }
      }
      if (write_errno == ETIMEDOUT) {
        return StatusT::TimedOut(strerror(write_errno));
      }
      return StatusT::IOError(strerror(write_errno));
    }
    total_sent += static_cast<size_t>(sent);
  }
  return StatusT::OK();
}

StatusSetOr<std::pair<pid_t, int>, StatusT::IOError, StatusT::TimedOut>
RecvForkServerResponse(int sock_fd, std::chrono::steady_clock::time_point deadline) {
  std::string response;
  ScopedFd lifetime_fd_guard;
  bool io_timed_out = false;
  while (response.find('\n') == std::string::npos && response.size() < 4096) {
    char buf[256];
    struct iovec iov = {buf, sizeof(buf)};
    alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(int) * 4)] = {};
    struct msghdr msg = {};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf;
    msg.msg_controllen = sizeof(cmsg_buf);
    ssize_t bytes_read = recvmsg(sock_fd, &msg, MSG_CMSG_CLOEXEC);
    if (bytes_read < 0) {
      if (errno == EINTR) {
        continue;
      }
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        int poll_errno = 0;
        if (WaitForSocketFd(sock_fd, POLLIN, deadline, poll_errno)) {
          continue;
        }
        if (poll_errno == ETIMEDOUT) {
          io_timed_out = true;
        }
      }
      break;
    }
    if (bytes_read == 0) {
      break;
    }
    const auto *cmsg_buf_end =
        static_cast<const unsigned char *>(msg.msg_control) + msg.msg_controllen;
    for (struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr;
         cmsg = CMSG_NXTHDR(&msg, cmsg)) {
      if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS &&
          cmsg->cmsg_len >= CMSG_LEN(sizeof(int))) {
        const auto *data_begin = CMSG_DATA(cmsg);
        const auto *safe_end = std::min(
            reinterpret_cast<const unsigned char *>(cmsg) + cmsg->cmsg_len, cmsg_buf_end);
        const size_t num_fds =
            safe_end > data_begin
                ? static_cast<size_t>(safe_end - data_begin) / sizeof(int)
                : 0;
        for (size_t i = 0; i < num_fds; ++i) {
          int fd = -1;
          std::memcpy(&fd, data_begin + i * sizeof(int), sizeof(int));
          if (fd < 0) {
            continue;
          }
          if (lifetime_fd_guard.Get() == -1 && !(msg.msg_flags & MSG_CTRUNC)) {
            lifetime_fd_guard.Reset(fd);
          } else {
            close(fd);
          }
        }
      }
    }
    response.append(buf, static_cast<size_t>(bytes_read));
  }

  const size_t newline_pos = response.find('\n');
  pid_t forked_pid = -1;
  if (newline_pos != std::string::npos) {
    const nlohmann::json resp_json = nlohmann::json::parse(
        response.data(), response.data() + newline_pos, nullptr, false);
    if (resp_json.is_object() && resp_json.contains("pid") &&
        resp_json["pid"].is_number_integer()) {
      const int64_t raw_pid = resp_json["pid"].get<int64_t>();
      if (raw_pid > 0 && raw_pid <= std::numeric_limits<pid_t>::max()) {
        forked_pid = static_cast<pid_t>(raw_pid);
      }
    }
  }
  if (forked_pid <= 0 || lifetime_fd_guard.Get() < 0) {
    constexpr size_t kMaxLoggedResponseLen = 256;
    const std::string response_summary =
        response.empty() ? (io_timed_out ? "(timed out)" : "(empty)")
                         : (response.size() > kMaxLoggedResponseLen
                                ? absl::StrCat(std::string_view(response).substr(
                                                   0, kMaxLoggedResponseLen),
                                               "...(truncated)")
                                : response);
    if (io_timed_out) {
      return StatusT::TimedOut(response_summary);
    }
    return StatusT::IOError(response_summary);
  }

  return std::make_pair(forked_pid, lifetime_fd_guard.Release());
}
#endif

}  // namespace

std::vector<int> BuildWorkerPortPool(const std::vector<int> &worker_ports,
                                     int min_worker_port,
                                     int max_worker_port,
                                     absl::BitGenRef gen) {
  std::vector<int> ports;
  if (!worker_ports.empty()) {
    ports = worker_ports;
  } else if (min_worker_port != 0) {
    if (max_worker_port == 0) {
      max_worker_port = 65535;  // Maximum valid port number.
    }
    RAY_CHECK(min_worker_port > 0 && min_worker_port <= 65535);
    RAY_CHECK(max_worker_port >= min_worker_port && max_worker_port <= 65535);
    ports.reserve(max_worker_port - min_worker_port + 1);
    for (int port = min_worker_port; port <= max_worker_port; port++) {
      ports.push_back(port);
    }
  }

  std::shuffle(ports.begin(), ports.end(), gen);
  return ports;
}

WorkerPool::WorkerPool(instrumented_io_context &io_service,
                       std::shared_ptr<PeriodicalRunnerInterface> periodical_runner,
                       const NodeID &node_id,
                       std::string node_address,
                       std::function<int64_t()> get_num_cpus_available,
                       int num_prestarted_python_workers,
                       int maximum_startup_concurrency,
                       int min_worker_port,
                       int max_worker_port,
                       const std::vector<int> &worker_ports,
                       gcs::GcsClient &gcs_client,
                       const WorkerCommandMap &worker_commands,
                       std::string native_library_path,
                       std::function<void()> starting_worker_timeout_callback,
                       int ray_debugger_external,
                       ClockInterface &clock,
                       WorkerPoolMetrics &worker_pool_metrics,
                       AddProcessToCgroupHook add_to_cgroup_hook)
    : clock_(clock),
      io_service_(&io_service),
      node_id_(node_id),
      node_address_(std::move(node_address)),
      node_address_family_(IsIPv6(node_address_) ? AF_INET6 : AF_INET),
      get_num_cpus_available_(std::move(get_num_cpus_available)),
      maximum_startup_concurrency_(
          RayConfig::instance().worker_maximum_startup_concurrency() > 0
              ?
              // Overwrite the maximum concurrency.
              RayConfig::instance().worker_maximum_startup_concurrency()
              : maximum_startup_concurrency),
      gcs_client_(gcs_client),
      native_library_path_(std::move(native_library_path)),
      starting_worker_timeout_callback_(std::move(starting_worker_timeout_callback)),
      ray_debugger_external_(ray_debugger_external),
      first_job_registered_python_worker_count_(0),
      first_job_driver_wait_num_python_workers_(
          std::min(num_prestarted_python_workers, maximum_startup_concurrency_)),
      num_prestart_python_workers(num_prestarted_python_workers),
      periodical_runner_(std::move(periodical_runner)),
      add_to_cgroup_hook_(std::move(add_to_cgroup_hook)),
      worker_pool_metrics_(worker_pool_metrics) {
  RAY_CHECK_GT(maximum_startup_concurrency_, 0);
  // We need to record so that the metric exists. This way, we report that 0
  // processes have started before a task runs on the node (as opposed to the
  // metric not existing at all).
  worker_pool_metrics_.num_workers_started_sum.Record(0);
  worker_pool_metrics_.num_workers_started_from_cache_sum.Record(0);
  worker_pool_metrics_.num_cached_workers_skipped_job_mismatch_sum.Record(0);
  worker_pool_metrics_.num_cached_workers_skipped_dynamic_options_mismatch_sum.Record(0);
  worker_pool_metrics_.num_cached_workers_skipped_runtime_environment_mismatch_sum.Record(
      0);
  // We used to ignore SIGCHLD here. The code is moved to raylet main.cc to support the
  // subreaper feature.
  for (const auto &entry : worker_commands) {
    // Initialize the pool state for this language.
    auto &state = states_by_lang_[entry.first];
    state.multiple_for_warning = maximum_startup_concurrency_;
    // Set worker command for this language.
    state.worker_command = entry.second;
    RAY_CHECK(!state.worker_command.empty()) << "Worker command must not be empty.";
  }
  // Initialize the free ports list with the configured ports, in a random order
  // so that raylets sharing a network namespace don't all start from the low end
  // of the range. See BuildWorkerPortPool.
  absl::BitGen bitgen;
  std::vector<int> ports =
      BuildWorkerPortPool(worker_ports, min_worker_port, max_worker_port, bitgen);
  if (!ports.empty()) {
    free_ports_ =
        std::make_unique<std::queue<int>>(std::deque<int>(ports.begin(), ports.end()));
    RAY_LOG(INFO) << "Initialized the worker port pool with " << ports.size()
                  << " shuffled ports.";
  }
}

WorkerPool::~WorkerPool() {
  absl::flat_hash_map<pid_t, std::unique_ptr<ProcessInterface>> procs_to_kill;
  for (auto &entry : states_by_lang_) {
    // Kill all the worker processes.
    for (auto &worker_process : entry.second.worker_processes) {
      auto pid = worker_process.second.proc->GetId();
      procs_to_kill.try_emplace(pid, std::move(worker_process.second.proc));
    }
  }
  for (const auto &[_, proc] : procs_to_kill) {
    proc->Kill();
    // NOTE: Avoid calling Wait() here. It fails with ECHILD, as SIGCHLD is disabled.
  }
}

void WorkerPool::Start() {
  if (RayConfig::instance().kill_idle_workers_interval_ms() > 0) {
    periodical_runner_->RunFnPeriodically(
        [this] { TryKillingIdleWorkers(); },
        RayConfig::instance().kill_idle_workers_interval_ms(),
        "RayletWorkerPool.deadline_timer.kill_idle_workers");
  }

  if (RayConfig::instance().enable_worker_prestart() &&
      !IsBootPythonWorkerPrestartDisabled()) {
    rpc::LeaseSpec rpc_lease_spec;
    rpc_lease_spec.set_language(Language::PYTHON);
    rpc_lease_spec.mutable_runtime_env_info()->set_serialized_runtime_env("{}");

    LeaseSpecification lease_spec{std::move(rpc_lease_spec)};
    PrestartWorkersInternal(lease_spec, num_prestart_python_workers, {});
  }
}

// NOTE(kfstorm): The node manager cannot be passed via WorkerPool constructor because the
// grpc server is started after the WorkerPool instance is constructed.
void WorkerPool::SetNodeManagerPort(int node_manager_port) {
  node_manager_port_ = node_manager_port;
}

void WorkerPool::SetRuntimeEnvAgentClient(
    std::unique_ptr<RuntimeEnvAgentClient> runtime_env_agent_client) {
  if (!runtime_env_agent_client) {
    RAY_LOG(FATAL) << "SetRuntimeEnvAgentClient requires non empty pointer";
  }
  runtime_env_agent_client_ = std::move(runtime_env_agent_client);
}

void WorkerPool::PopWorkerCallbackAsync(PopWorkerCallback callback,
                                        std::shared_ptr<WorkerInterface> worker,
                                        PopWorkerStatus status) {
  // This method shouldn't be invoked when runtime env creation has failed because
  // when runtime env is failed to be created, they are all
  // invoking the callback immediately.
  RAY_CHECK(status != PopWorkerStatus::RuntimeEnvCreationFailed);
  // Call back this function asynchronously to make sure executed in different stack.
  io_service_->post(
      [this, callback = std::move(callback), worker = std::move(worker), status]() {
        PopWorkerCallbackInternal(callback, worker, status);
      },
      "WorkerPool.PopWorkerCallback");
}

void WorkerPool::PopWorkerCallbackInternal(const PopWorkerCallback &callback,
                                           std::shared_ptr<WorkerInterface> worker,
                                           PopWorkerStatus status) {
  RAY_CHECK(callback);
  auto used = callback(worker, status, /*runtime_env_setup_error_message=*/"");
  if (worker && !used) {
    // The invalid worker not used, restore it to worker pool.
    PushWorker(worker);
  }
}

const ProcessInterface &WorkerPool::AddWorkerProcess(
    State &state,
    const WorkerID &worker_id,
    rpc::WorkerType worker_type,
    std::unique_ptr<ProcessInterface> proc,
    SteadyTimePoint start,
    const rpc::RuntimeEnvInfo &runtime_env_info,
    const std::vector<std::string> &dynamic_options,
    std::optional<absl::Duration> worker_startup_keep_alive_duration,
    const rpc::WorkerResourceLimits &worker_resource_limits,
    bool started_via_fork_server) {
  auto [it, _] =
      state.worker_processes.emplace(worker_id,
                                     WorkerProcessInfo{/*is_pending_registration=*/true,
                                                       worker_type,
                                                       std::move(proc),
                                                       start,
                                                       runtime_env_info,
                                                       worker_resource_limits,
                                                       dynamic_options,
                                                       worker_startup_keep_alive_duration,
                                                       started_via_fork_server});
  return *it->second.proc;
}

void WorkerPool::RemoveWorkerProcess(State &state, const WorkerID &worker_id) {
#ifdef __linux__
  auto it = state.worker_processes.find(worker_id);
  if (it != state.worker_processes.end() && it->second.started_via_fork_server &&
      it->second.proc && it->second.proc->IsValid()) {
    KnownChildrenTracker::instance().RemoveKnownChild(it->second.proc->GetId());
  }
#endif
  state.worker_processes.erase(worker_id);
}

std::pair<std::vector<std::string>, ProcessEnvironment>
WorkerPool::BuildProcessCommandArgs(const Language &language,
                                    rpc::JobConfig *job_config,
                                    const rpc::WorkerType worker_type,
                                    const JobID &job_id,
                                    const WorkerID &worker_id,
                                    const std::vector<std::string> &dynamic_options,
                                    const int runtime_env_hash,
                                    const std::string &serialized_runtime_env_context,
                                    const WorkerPool::State &state) const {
  std::vector<std::string> options;

  // Append Ray-defined per-job options here
  std::string code_search_path;
  if (language == Language::JAVA || language == Language::CPP) {
    if (job_config) {
      std::string code_search_path_str;
      for (int i = 0; i < job_config->code_search_path_size(); i++) {
        auto path = job_config->code_search_path(i);
        if (i != 0) {
          code_search_path_str += ":";
        }
        code_search_path_str += path;
      }
      if (!code_search_path_str.empty()) {
        code_search_path = code_search_path_str;
        if (language == Language::JAVA) {
          code_search_path_str = "-Dray.job.code-search-path=" + code_search_path_str;
        } else if (language == Language::CPP) {
          code_search_path_str = "--ray_code_search_path=" + code_search_path_str;
        } else {
          RAY_LOG(FATAL) << "Unknown language " << Language_Name(language);
        }
        options.push_back(code_search_path_str);
      }
    }
  }

  // Append user-defined per-job options here
  if (language == Language::JAVA) {
    if (!job_config->jvm_options().empty()) {
      options.insert(options.end(),
                     job_config->jvm_options().begin(),
                     job_config->jvm_options().end());
    }
  }

  // Append worker-id for JAVA here
  if (language == Language::JAVA) {
    options.push_back("-Dray.worker.id=" + worker_id.Hex());
    options.push_back("-Dray.internal.runtime-env-hash=" +
                      std::to_string(runtime_env_hash));
  }

  // Append user-defined per-process options here
  options.insert(options.end(), dynamic_options.begin(), dynamic_options.end());

  // Extract pointers from the worker command to pass into execvpe.
  std::vector<std::string> worker_command_args;
  for (const auto &token : state.worker_command) {
    if (token == kWorkerDynamicOptionPlaceholder) {
      worker_command_args.insert(
          worker_command_args.end(), options.begin(), options.end());
      continue;
    }
    RAY_CHECK(node_manager_port_ != 0)
        << "Node manager port is not set yet. This shouldn't happen unless we are trying "
           "to start a worker process before node manager server is started. In this "
           "case, it's a bug and it should be fixed.";
    auto node_manager_port_position = token.find(kNodeManagerPortPlaceholder);
    if (node_manager_port_position != std::string::npos) {
      auto replaced_token = token;
      replaced_token.replace(node_manager_port_position,
                             strlen(kNodeManagerPortPlaceholder),
                             std::to_string(node_manager_port_));
      worker_command_args.push_back(std::move(replaced_token));
      continue;
    }
    worker_command_args.push_back(token);
  }

  if (language == Language::PYTHON) {
    RAY_CHECK(worker_type == rpc::WorkerType::WORKER || IsIOWorkerType(worker_type));
    if (IsIOWorkerType(worker_type)) {
      // Without "--worker-type", by default the worker type is rpc::WorkerType::WORKER.
      worker_command_args.push_back("--worker-type=" + rpc::WorkerType_Name(worker_type));
    }
  }

  if (IsIOWorkerType(worker_type)) {
    RAY_CHECK(!RayConfig::instance().object_spilling_config().empty());
    RAY_LOG(DEBUG) << "Adding object spill config "
                   << RayConfig::instance().object_spilling_config();
    worker_command_args.push_back(
        "--object-spilling-config=" +
        absl::Base64Escape(RayConfig::instance().object_spilling_config()));
  }

  if (language == Language::PYTHON) {
    worker_command_args.push_back("--worker-id=" + worker_id.Hex());
    worker_command_args.push_back("--worker-launch-time-ms=" +
                                  std::to_string(absl::ToUnixMillis(clock_.Now())));
    worker_command_args.push_back("--node-id=" + node_id_.Hex());
    worker_command_args.push_back("--runtime-env-hash=" +
                                  std::to_string(runtime_env_hash));
  } else if (language == Language::CPP) {
    worker_command_args.push_back("--ray_worker_id=" + worker_id.Hex());
    worker_command_args.push_back("--ray_runtime_env_hash=" +
                                  std::to_string(runtime_env_hash));
  }

  if (serialized_runtime_env_context != "{}" && !serialized_runtime_env_context.empty()) {
    worker_command_args.push_back("--language=" + Language_Name(language));
    worker_command_args.push_back("--serialized-runtime-env-context=" +
                                  serialized_runtime_env_context);
  } else if (language == Language::PYTHON && worker_command_args.size() >= 2 &&
             worker_command_args[1].find(kSetupWorkerFilename) != std::string::npos) {
    // Check that the arg really is the path to the setup worker before erasing it, to
    // prevent breaking tests that mock out the worker command args.
    worker_command_args.erase(worker_command_args.begin() + 1,
                              worker_command_args.begin() + 2);
  } else {
    worker_command_args.push_back("--language=" + Language_Name(language));
  }

  if (ray_debugger_external_) {
    worker_command_args.push_back("--ray-debugger-external");
  }

  ProcessEnvironment env;
  if (!IsIOWorkerType(worker_type)) {
    // We pass the job ID to worker processes via an environment variable, so we don't
    // need to add a new CLI parameter for both Python and Java workers.
    env.emplace(kEnvVarKeyJobId, job_id.Hex());
    RAY_LOG(DEBUG) << "Launch worker with " << kEnvVarKeyJobId << " " << job_id.Hex();
  }

  // optionally configure the worker's internal grpc thread count
  int64_t worker_grpc_threads = RayConfig::instance().worker_num_grpc_internal_threads();
  if (worker_grpc_threads > 0) {
    env.emplace(kEnvVarKeyGrpcThreadCount, std::to_string(worker_grpc_threads));
  }

  env.emplace(kEnvVarKeyRayletPid, std::to_string(GetPID()));

  // TODO(SongGuyang): Maybe Python and Java also need native library path in future.
  if (language == Language::CPP) {
    // Set native library path for shared library search.
    if (!native_library_path_.empty() || !code_search_path.empty()) {
#if defined(__APPLE__) || defined(__linux__) || defined(_WIN32)
      auto path_env_p = std::getenv(kLibraryPathEnvName);
      std::string path_env = native_library_path_;
      if (path_env_p != nullptr && strlen(path_env_p) != 0) {
        path_env.append(":").append(path_env_p);
      }
      // Append per-job code search path to library path.
      if (!code_search_path.empty()) {
        path_env.append(":").append(code_search_path);
      }
      auto path_env_iter = env.find(kLibraryPathEnvName);
      if (path_env_iter == env.end()) {
        env.emplace(kLibraryPathEnvName, path_env);
      } else {
        env[kLibraryPathEnvName] = path_env_iter->second.append(":").append(path_env);
      }
#endif
    }
  }

  if (language == Language::PYTHON && worker_type == rpc::WorkerType::WORKER &&
      RayConfig::instance().preload_python_modules().size() > 0) {
    std::string serialized_preload_python_modules =
        absl::StrJoin(RayConfig::instance().preload_python_modules(), ",");
    RAY_LOG(DEBUG) << "Starting worker with preload_python_modules "
                   << serialized_preload_python_modules;
    worker_command_args.push_back("--worker-preload-modules=" +
                                  serialized_preload_python_modules);
  }

  // We use setproctitle to change python worker process title,
  // causing the process's /proc/PID/environ being empty.
  // Add `SPT_NOENV` env to prevent setproctitle breaking /proc/PID/environ.
  // Refer this issue for more details: https://github.com/ray-project/ray/issues/15061
  if (language == Language::PYTHON) {
    env.insert({"SPT_NOENV", "1"});
  }

  if (RayConfig::instance().support_fork()) {
    // Support forking in gRPC.
    env.insert({"GRPC_ENABLE_FORK_SUPPORT", "True"});
    env.insert({"GRPC_POLL_STRATEGY", "poll"});
    env.insert({"RAY_start_python_gc_manager_thread", "0"});
  }

  return {std::move(worker_command_args), std::move(env)};
}

std::tuple<const ProcessInterface &, WorkerID> WorkerPool::StartWorkerProcess(
    const Language &language,
    const rpc::WorkerType worker_type,
    const JobID &job_id,
    PopWorkerStatus *status,
    const std::vector<std::string> &dynamic_options,
    const int runtime_env_hash,
    const std::string &serialized_runtime_env_context,
    const rpc::RuntimeEnvInfo &runtime_env_info,
    std::optional<absl::Duration> worker_startup_keep_alive_duration,
    const rpc::WorkerResourceLimits &worker_resource_limits) {
  rpc::JobConfig *job_config = nullptr;
  if (!job_id.IsNil()) {
    auto it = all_jobs_.find(job_id);
    if (it == all_jobs_.end()) {
      RAY_LOG(DEBUG) << "Job config of job " << job_id << " are not local yet.";
      // Will reschedule ready leases in `NodeManager::HandleJobStarted`.
      *status = PopWorkerStatus::JobConfigMissing;
      process_failed_job_config_missing_++;
      return {kNullProcess, WorkerID::Nil()};
    }
    job_config = &it->second;
  }

  auto &state = GetStateForLanguage(language);
  // If we are already starting up too many workers of the same worker type, then return
  // without starting more.
  int starting_workers = 0;
  for (auto &entry : state.worker_processes) {
    if (entry.second.worker_type == worker_type) {
      starting_workers += entry.second.is_pending_registration ? 1 : 0;
    }
  }

  // Here we consider both task workers and I/O workers.
  if (starting_workers >= maximum_startup_concurrency_) {
    // Workers have been started, but not registered. Force start disabled -- returning.
    RAY_LOG(DEBUG) << "Worker not started, exceeding maximum_startup_concurrency("
                   << maximum_startup_concurrency_ << "), " << starting_workers
                   << " workers of language type " << static_cast<int>(language)
                   << " being started and pending registration";
    *status = PopWorkerStatus::TooManyStartingWorkerProcesses;
    process_failed_rate_limited_++;
    return {kNullProcess, WorkerID::Nil()};
  }
  // Either there are no workers pending registration or the worker start is being forced.
  RAY_LOG(DEBUG) << "Starting new worker process of language "
                 << rpc::Language_Name(language) << " and type "
                 << rpc::WorkerType_Name(worker_type) << ", current pool has "
                 << state.idle.size() << " workers";

  // Generate a unique worker ID for this worker process
  WorkerID worker_id = WorkerID::FromRandom();

  auto [worker_command_args, env] =
      BuildProcessCommandArgs(language,
                              job_config,
                              worker_type,
                              job_id,
                              worker_id,
                              dynamic_options,
                              runtime_env_hash,
                              serialized_runtime_env_context,
                              state);

  SteadyTimePoint start = clock_.SteadyNow();
  // Start a process and measure the startup time.
  ForkServerStartResult fork_result =
      TryStartProcessViaForkServer(language,
                                   worker_type,
                                   worker_command_args,
                                   env,
                                   worker_id,
                                   dynamic_options,
                                   serialized_runtime_env_context,
                                   runtime_env_info);
  std::unique_ptr<ProcessInterface> proc;
  const bool started_via_fork_server = fork_result.has_value();
  if (fork_result.has_value()) {
    proc = std::move(fork_result.value());
  } else {
    const auto &err = fork_result.error();
    if (std::holds_alternative<StatusT::IOError>(err) ||
        std::holds_alternative<StatusT::TimedOut>(err)) {
      // Mint a fresh WorkerID so a late timed-out fork child cannot register with it.
      worker_id = WorkerID::FromRandom();
      std::tie(worker_command_args, env) =
          BuildProcessCommandArgs(language,
                                  job_config,
                                  worker_type,
                                  job_id,
                                  worker_id,
                                  dynamic_options,
                                  runtime_env_hash,
                                  serialized_runtime_env_context,
                                  state);
    }
    proc = StartProcess(worker_command_args, env, worker_id);
  }
  worker_pool_metrics_.num_workers_started_sum.Record(1);
  RAY_LOG(INFO).WithField(worker_id)
      << "Started worker process with pid " << proc->GetId();
  if (!IsIOWorkerType(worker_type)) {
    AdjustWorkerOomScore(proc->GetId());
  }
  MonitorStartingWorkerProcess(worker_id, language, worker_type, worker_resource_limits);
  const ProcessInterface &stored_proc =
      AddWorkerProcess(state,
                       worker_id,
                       worker_type,
                       std::move(proc),
                       start,
                       runtime_env_info,
                       dynamic_options,
                       worker_startup_keep_alive_duration,
                       worker_resource_limits,
                       started_via_fork_server);
  if (IsIOWorkerType(worker_type)) {
    auto &io_worker_state = GetIOWorkerStateFromWorkerType(worker_type, state);
    io_worker_state.num_starting_io_workers++;
  }
  return {stored_proc, worker_id};
}

void WorkerPool::AdjustWorkerOomScore(pid_t pid) const {
#ifdef __linux__
  std::string filename("/proc/" + std::to_string(pid) + "/oom_score_adj");

  // Read the worker's current oom_score_adj as the baseline for the
  // additive adjustment. If the read fails for any reason (the /proc
  // entry is not yet visible, the file is unreadable, the parse fails,
  // etc.), bail out rather than silently writing `0 + delta`: on
  // hardened deployments where the raylet runs with a negative
  // oom_score_adj the worker inherits that negative value, and writing
  // `0 + delta` would make the worker much more kernel-OOM-killable
  // than the operator configured.
  std::ifstream original_oom_score_file(filename, std::ifstream::in);
  if (!original_oom_score_file.is_open()) {
    RAY_LOG(WARNING) << absl::StrFormat(
        "Cannot read OOM score for worker with PID %d, "
        "error: %s, skipping OOM score adjustment",
        pid,
        strerror(errno));
    return;
  }
  int original_oom_score_adj = 0;
  original_oom_score_file >> original_oom_score_adj;
  if (original_oom_score_file.fail()) {
    RAY_LOG(WARNING) << absl::StrFormat(
        "Failed to parse OOM score for worker with PID %d, "
        "error: %s, skipping OOM score adjustment",
        pid,
        strerror(errno));
    return;
  }
  original_oom_score_file.close();

  int relative_oom_score_adj =
      std::clamp(RayConfig::instance().worker_oom_score_adjustment(), 0, 1000);
  // Clamp to the kernel-accepted range [-1000, 1000]. The previous code
  // clamped only the upper bound, which silently accepted out-of-range
  // inputs if either term was negative.
  int oom_score_adj =
      std::clamp(original_oom_score_adj + relative_oom_score_adj, -1000, 1000);

  std::ofstream oom_score_file(filename, std::ofstream::out);
  if (oom_score_file.is_open()) {
    // Adjust worker's OOM score so that the OS prioritizes killing these
    // processes over the raylet.
    oom_score_file << std::to_string(oom_score_adj);
  }
  if (oom_score_file.fail()) {
    RAY_LOG(WARNING) << absl::StrFormat(
        "Failed to set OOM score adjustment for worker with PID %d, "
        "error: %s, skipping OOM score adjustment",
        pid,
        strerror(errno));
  }
  oom_score_file.close();
#endif
}

void WorkerPool::MonitorStartingWorkerProcess(
    const WorkerID &worker_id,
    const Language &language,
    const rpc::WorkerType worker_type,
    const rpc::WorkerResourceLimits &worker_resource_limits) {
  auto timer = std::make_shared<boost::asio::deadline_timer>(
      *io_service_, WorkerRegistrationTimeout(worker_resource_limits));
  // Capture timer in lambda to copy it once, so that it can avoid destructing timer.
  timer->async_wait([timer, language, worker_id, worker_type, this](
                        const boost::system::error_code e) mutable {
    // check the error code.
    auto &state = this->GetStateForLanguage(language);
    // Since this process times out to start, remove it from worker_processes
    // to avoid the zombie worker.
    auto it = state.worker_processes.find(worker_id);
    if (it != state.worker_processes.end() && it->second.is_pending_registration) {
      RAY_LOG(ERROR)
          << "Some workers of the worker process(" << it->second.proc->GetId()
          << ") have not registered within the timeout. "
          << (it->second.proc->IsAlive()
                  ? "The process is still alive, probably it's hanging during start."
                  : "The process is dead, probably it crashed during start.");

      if (it->second.proc->IsAlive()) {
        it->second.proc->Kill();
      }

      process_failed_pending_registration_++;
      DeleteRuntimeEnvIfPossible(
          it->second.runtime_env_info.serialized_runtime_env(),
          RuntimeEnvSourceProcess(language, it->second.dynamic_options));
      RemoveWorkerProcess(state, worker_id);
      if (IsIOWorkerType(worker_type)) {
        // Mark the I/O worker as failed.
        auto &io_worker_state = GetIOWorkerStateFromWorkerType(worker_type, state);
        io_worker_state.num_starting_io_workers--;
      }
      // We may have places to start more workers now.
      TryStartIOWorkers(language);
      if (worker_type == rpc::WorkerType::WORKER) {
        TryPendingStartRequests(language);
      }
      starting_worker_timeout_callback_();
    }
  });
}

void WorkerPool::MonitorPopWorkerRequestForRegistration(
    std::shared_ptr<PopWorkerRequest> pop_worker_request) {
  auto timer = std::make_shared<boost::asio::deadline_timer>(
      *io_service_,
      WorkerRegistrationTimeout(pop_worker_request->worker_resource_limits_));
  // Capture timer in lambda to copy it once, so that it can avoid destructing timer.
  timer->async_wait([timer, pop_worker_request = std::move(pop_worker_request), this](
                        const boost::system::error_code e) mutable {
    auto &state = GetStateForLanguage(pop_worker_request->language_);
    auto &requests = state.pending_registration_requests;
    auto it = std::find(requests.begin(), requests.end(), pop_worker_request);
    if (it != requests.end()) {
      // Pop and fail the lease...
      requests.erase(it);
      PopWorkerStatus status = PopWorkerStatus::WorkerPendingRegistration;
      PopWorkerCallbackAsync(pop_worker_request->callback_, nullptr, status);
    }
  });
}

WorkerPool::ForkServerStartResult WorkerPool::TryStartProcessViaForkServer(
    const Language &language,
    const rpc::WorkerType worker_type,
    const std::vector<std::string> &worker_command_args,
    const ProcessEnvironment &env,
    const WorkerID &worker_id,
    const std::vector<std::string> &dynamic_options,
    const std::string &serialized_runtime_env_context,
    const rpc::RuntimeEnvInfo &runtime_env_info) {
#ifndef __linux__
  return StatusT::NotFound("Fork server is only supported on Linux.");
#else
  if (!RayConfig::instance().enable_worker_fork_server()) {
    return StatusT::NotFound("Worker fork server is disabled.");
  }
  if (language != Language::PYTHON || worker_type != rpc::WorkerType::WORKER ||
      !dynamic_options.empty()) {
    return StatusT::InvalidArgument(
        "Worker type, language, or dynamic options are not eligible for fork server.");
  }

  auto default_worker_it = std::find_if(
      worker_command_args.begin(), worker_command_args.end(), [](const std::string &arg) {
        return arg == "default_worker.py" || absl::EndsWith(arg, "/default_worker.py");
      });
  if (default_worker_it == worker_command_args.end()) {
    return StatusT::InvalidArgument("Worker command does not invoke default_worker.py.");
  }
  constexpr std::string_view kSetupWorkerFilename = "setup_worker.py";
  const size_t prefix_len =
      static_cast<size_t>(default_worker_it - worker_command_args.begin());
  if (prefix_len < 1 || prefix_len > 2 || worker_command_args[0].empty() ||
      worker_command_args[0][0] == '-' ||
      (prefix_len == 2 && worker_command_args[1] != kSetupWorkerFilename &&
       !absl::EndsWith(worker_command_args[1], "/setup_worker.py"))) {
    return StatusT::InvalidArgument(
        "Unsupported interpreter prefix before default_worker.py.");
  }

  constexpr std::string_view kSerializedCtxPrefix = "--serialized-runtime-env-context=";
  constexpr std::string_view kLanguagePrefix = "--language=";
  constexpr std::string_view kTempDirPrefix = "--temp-dir=";
  constexpr std::string_view kSessionNamePrefix = "--session-name=";

  std::vector<std::string> worker_args;
  std::string temp_dir;
  std::string session_name;
  for (auto it = std::next(default_worker_it); it != worker_command_args.end(); ++it) {
    const std::string &arg = *it;
    if (absl::StartsWith(arg, kSerializedCtxPrefix) ||
        absl::StartsWith(arg, kLanguagePrefix)) {
      continue;
    }
    if (!absl::StartsWith(arg, "--")) {
      return StatusT::InvalidArgument("Non-flag worker argument is not supported.");
    }
    if (absl::StartsWith(arg, kTempDirPrefix)) {
      temp_dir = arg.substr(kTempDirPrefix.size());
    } else if (absl::StartsWith(arg, kSessionNamePrefix)) {
      session_name = arg.substr(kSessionNamePrefix.size());
    }
    worker_args.push_back(arg);
  }

  ProcessEnvironment runtime_env_vars;
  std::string fork_server_socket_path;
  if (!serialized_runtime_env_context.empty() && serialized_runtime_env_context != "{}") {
    const nlohmann::json ctx_json =
        nlohmann::json::parse(serialized_runtime_env_context, nullptr, false);
    if (ctx_json.is_object()) {
      if (ctx_json.contains("fork_server_socket_path") &&
          ctx_json["fork_server_socket_path"].is_string()) {
        fork_server_socket_path = ctx_json["fork_server_socket_path"].get<std::string>();
      }
      if (ctx_json.contains("env_vars") && ctx_json["env_vars"].is_object()) {
        for (const auto &[key, value] : ctx_json["env_vars"].items()) {
          if (value.is_string()) {
            runtime_env_vars[key] = value.get<std::string>();
          }
        }
      }
    }
  } else if (IsRuntimeEnvEmpty(runtime_env_info.serialized_runtime_env()) &&
             !temp_dir.empty() && !session_name.empty()) {
    while (temp_dir.size() > 1 && temp_dir.back() == '/') {
      temp_dir.pop_back();
    }
    fork_server_socket_path = absl::StrCat(
        temp_dir, "/", session_name, "/sockets/fs_", node_id_.Hex().substr(0, 8), "_0");
  }

  if (fork_server_socket_path.empty()) {
    return StatusT::NotFound("No fork server socket configured for runtime env.");
  }

  struct sockaddr_un addr = {};
  addr.sun_family = AF_UNIX;
  if (fork_server_socket_path.size() >= sizeof(addr.sun_path)) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Fork server socket path exceeds sun_path limit: " << fork_server_socket_path
        << "; falling back to execvpe.";
    return StatusT::InvalidArgument("Fork server socket path exceeds sun_path limit.");
  }

  struct stat sock_st = {};
  const bool has_live_sock =
      stat(fork_server_socket_path.c_str(), &sock_st) == 0 && S_ISSOCK(sock_st.st_mode);
  if (!has_live_sock) {
    unhealthy_fork_server_sockets_.erase(fork_server_socket_path);
    return StatusT::NotFound("Fork server socket does not exist.");
  }
  const uint64_t cur_dev = static_cast<uint64_t>(sock_st.st_dev);
  const uint64_t cur_ino = static_cast<uint64_t>(sock_st.st_ino);

  constexpr int64_t kUnhealthySocketCooldownMs = 5000;
  const int64_t now_steady_ms = clock_.SteadyNowMillis();
  auto unhealthy_it = unhealthy_fork_server_sockets_.find(fork_server_socket_path);
  if (unhealthy_it != unhealthy_fork_server_sockets_.end()) {
    if (unhealthy_it->second.st_dev != cur_dev ||
        unhealthy_it->second.st_ino != cur_ino) {
      unhealthy_fork_server_sockets_.erase(unhealthy_it);
    } else if (now_steady_ms < unhealthy_it->second.until_ms) {
      return StatusT::NotFound("Fork server socket is in cooldown.");
    } else {
      unhealthy_fork_server_sockets_.erase(unhealthy_it);
    }
  }

  // Serialize strictly as UTF-8 and enforce the 4 MiB server line cap before connecting
  // so invalid or oversized requests fall back to execvpe without poisoning cooldown.
  // Must match _MAX_FORK_REQUEST_BYTES in python/ray/_private/workers/fork_server.py.
  constexpr size_t kMaxForkRequestBytes = 4 * 1024 * 1024;
  std::string payload;
  try {
    nlohmann::json request = {
        {"args", worker_args}, {"env", env}, {"runtime_env_vars", runtime_env_vars}};
    payload = request.dump();
    payload.push_back('\n');
  } catch (const nlohmann::json::type_error &e) {
    RAY_LOG(WARNING).WithField(worker_id) << "Fork request contains non-UTF-8 data ("
                                          << e.what() << "); falling back to execvpe.";
    return StatusT::InvalidArgument("Fork request contains non-UTF-8 data.");
  }
  if (payload.size() > kMaxForkRequestBytes) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Fork request size (" << payload.size() << " bytes) exceeds "
        << kMaxForkRequestBytes << "-byte limit; falling back to execvpe.";
    return StatusT::InvalidArgument("Fork request exceeds max payload size.");
  }

  auto record_failure_and_fallback =
      [&](const std::variant<StatusT::IOError, StatusT::TimedOut> &err)
      -> ForkServerStartResult {
    const int64_t fail_ms = clock_.SteadyNowMillis();
    constexpr size_t kMaxTrackedUnhealthySockets = 64;
    if (unhealthy_fork_server_sockets_.size() >= kMaxTrackedUnhealthySockets &&
        !unhealthy_fork_server_sockets_.contains(fork_server_socket_path)) {
      unhealthy_fork_server_sockets_.clear();
    }
    // Key by pre-connect inode so a newly replaced socket isn't poisoned.
    unhealthy_fork_server_sockets_[fork_server_socket_path] =
        UnhealthyForkServerSocket{fail_ms + kUnhealthySocketCooldownMs, cur_dev, cur_ino};
    return std::visit([](const auto &e) -> ForkServerStartResult { return e; }, err);
  };

  std::memcpy(
      addr.sun_path, fork_server_socket_path.data(), fork_server_socket_path.size());

  int raw_sock_fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  if (raw_sock_fd < 0) {
    return StatusT::NotFound("Failed to create Unix socket.");
  }
  ScopedFd sock_guard(raw_sock_fd);
  const int sock_fd = sock_guard.Get();

  // Single monotonic deadline across connect(), send(), and recvmsg().
  const int64_t timeout_ms =
      std::max<int64_t>(1, RayConfig::instance().worker_fork_server_timeout_ms());
  const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);

  const auto connect_status = ConnectForkServerSocket(sock_fd, addr, deadline);
  if (connect_status.has_error()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Failed to connect to fork server at " << fork_server_socket_path << ": "
        << std::visit([](const auto &e) { return e.message(); }, connect_status.error())
        << "; falling back to execvpe.";
    return record_failure_and_fallback(connect_status.error());
  }

  const auto send_status = SendForkServerRequest(sock_fd, payload, deadline);
  if (send_status.has_error()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Failed to send fork request to " << fork_server_socket_path << ": "
        << std::visit([](const auto &e) { return e.message(); }, send_status.error())
        << "; falling back to execvpe.";
    return record_failure_and_fallback(send_status.error());
  }

  auto recv_result = RecvForkServerResponse(sock_fd, deadline);
  if (recv_result.has_error()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Invalid or timed-out response from fork server at " << fork_server_socket_path
        << ": " << recv_result.message() << "; falling back to execvpe.";
    return record_failure_and_fallback(recv_result.error());
  }

  const pid_t forked_pid = recv_result.value().first;
  const int lifetime_fd = recv_result.value().second;
  unhealthy_fork_server_sockets_.erase(fork_server_socket_path);
  // Forked workers inherit the fork server's cgroup directly; register the PID so
  // subreaper cleanup doesn't kill them if the fork server exits.
  KnownChildrenTracker::instance().AddKnownChild(
      [forked_pid]() -> pid_t { return forked_pid; });

  return std::unique_ptr<ProcessInterface>(
      std::make_unique<Process>(forked_pid, lifetime_fd));
#endif
}

std::unique_ptr<ProcessInterface> WorkerPool::StartProcess(
    const std::vector<std::string> &worker_command_args,
    const ProcessEnvironment &env,
    const WorkerID &worker_id) {
  // Launch the process to create the worker.
  std::error_code ec;
  std::vector<const char *> argv;
  for (const std::string &arg : worker_command_args) {
    argv.push_back(arg.c_str());
  }
  argv.push_back(NULL);

  if (RAY_LOG_ENABLED(DEBUG)) {
    std::string debug_info;
    debug_info.append("Starting worker process with command:");
    for (const char *arg : argv) {
      if (arg != NULL) {
        debug_info.append(" ").append(arg);
      }
    }
    debug_info.append(", and the envs:");
    for (const auto &entry : env) {
      debug_info.append(" ")
          .append(entry.first)
          .append(":")
          .append(entry.second)
          .append(",");
    }
    if (!env.empty()) {
      // Erase the last ","
      debug_info.pop_back();
    }
    debug_info.append(".");
    RAY_LOG(DEBUG) << debug_info;
  }

  // Workers should be placed into their own process groups (if enabled) to enable
  // per-worker cleanup via killpg on worker death.
  const bool new_process_group = RayConfig::instance().process_group_cleanup_enabled();
  std::unique_ptr<ProcessInterface> child =
      std::make_unique<Process>(argv.data(),
                                ec,
                                /*decouple=*/false,
                                env,
                                /*pipe_to_stdin=*/false,
                                add_to_cgroup_hook_,
                                new_process_group);
  if (!child->IsValid() || ec) {
    // errorcode 24: Too many files. This is caused by ulimit.
    if (ec.value() == 24) {
      RAY_LOG(FATAL) << "Too many workers, failed to create a file. Try setting "
                     << "`ulimit -n <num_files>` then restart Ray.";
    } else {
      // The worker failed to start. This is a fatal error.
      RAY_LOG(FATAL) << "Failed to start worker with return value " << ec << ": "
                     << ec.message();
    }
  }
  return child;
}

Status WorkerPool::GetNextFreePort(int *port) {
  if (!free_ports_) {
    *port = 0;
    return Status::OK();
  }

  // Try up to the current number of ports.
  int current_size = free_ports_->size();
  for (int i = 0; i < current_size; i++) {
    *port = free_ports_->front();
    free_ports_->pop();
    if (CheckPortFree(node_address_family_, *port)) {
      return Status::OK();
    }
    // Return to pool to check later.
    free_ports_->push(*port);
  }
  return Status::Invalid(
      "No available ports. Please specify a wider port range using --min-worker-port and "
      "--max-worker-port.");
}

void WorkerPool::MarkPortAsFree(int port) {
  if (free_ports_) {
    free_ports_->push(port);
  }
}

static bool NeedToEagerInstallRuntimeEnv(const rpc::JobConfig &job_config) {
  if (job_config.has_runtime_env_info() &&
      job_config.runtime_env_info().has_runtime_env_config() &&
      job_config.runtime_env_info().runtime_env_config().eager_install()) {
    auto const &runtime_env = job_config.runtime_env_info().serialized_runtime_env();
    return !IsRuntimeEnvEmpty(runtime_env);
  }
  return false;
}

void WorkerPool::HandleJobStarted(const JobID &job_id, const rpc::JobConfig &job_config) {
  if (all_jobs_.find(job_id) != all_jobs_.end()) {
    RAY_LOG(INFO) << "Job " << job_id << " already started in worker pool.";
    return;
  }
  all_jobs_[job_id] = job_config;
  if (NeedToEagerInstallRuntimeEnv(job_config)) {
    auto const &runtime_env = job_config.runtime_env_info().serialized_runtime_env();
    auto const &runtime_env_config = job_config.runtime_env_info().runtime_env_config();
    // NOTE: Technically `HandleJobStarted` isn't idempotent because we'll
    // increment the ref count multiple times. This is fine because
    // `HandleJobFinished` will also decrement the ref count multiple times.
    RAY_LOG(INFO) << "[Eagerly] Start install runtime environment for job " << job_id
                  << ".";
    RAY_LOG(DEBUG) << "Runtime env for job " << job_id << ": " << runtime_env;
    GetOrCreateRuntimeEnv(
        runtime_env,
        runtime_env_config,
        job_id,
        rpc::WorkerResourceLimits(),
        [job_id](bool successful,
                 const std::string &serialized_runtime_env_context,
                 const std::string &setup_error_message) {
          if (successful) {
            RAY_LOG(INFO) << "[Eagerly] Create runtime env successful for job " << job_id
                          << ".";
          } else {
            RAY_LOG(WARNING) << "[Eagerly] Couldn't create a runtime environment for job "
                             << job_id << ". Error message: " << setup_error_message;
          }
        },
        /*source_process=*/"raylet_eager_install");
  }
}

void WorkerPool::HandleJobFinished(const JobID &job_id) {
  // Currently we don't erase the job from `all_jobs_` , as a workaround for
  // https://github.com/ray-project/ray/issues/11437.
  // unfinished_jobs_.erase(job_id);
  auto job_config = GetJobConfig(job_id);
  RAY_CHECK(job_config);
  // Check eager install here because we only add URI reference when runtime
  // env install really happens.
  if (NeedToEagerInstallRuntimeEnv(*job_config)) {
    DeleteRuntimeEnvIfPossible(job_config->runtime_env_info().serialized_runtime_env(),
                               /*source_process=*/"raylet_eager_install");
  }
  finished_jobs_.insert(job_id);
}

boost::optional<const rpc::JobConfig &> WorkerPool::GetJobConfig(
    const JobID &job_id) const {
  auto iter = all_jobs_.find(job_id);
  return iter == all_jobs_.end() ? boost::none
                                 : boost::optional<const rpc::JobConfig &>(iter->second);
}

Status WorkerPool::RegisterWorker(const std::shared_ptr<WorkerInterface> &worker,
                                  pid_t pid,
                                  std::function<void(Status, int)> send_reply_callback) {
  RAY_CHECK(worker);
  auto &state = GetStateForLanguage(worker->GetLanguage());
  const WorkerID &worker_id = worker->WorkerId();
  auto it = state.worker_processes.find(worker_id);
  if (it == state.worker_processes.end()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Received a register request from an unknown worker";
    Status status = Status::Invalid("Unknown worker");
    send_reply_callback(status, /*port=*/0);
    return status;
  }

  auto &starting_process_info = it->second;
  std::unique_ptr<ProcessInterface> process;
#if !defined(_WIN32)
  if (starting_process_info.started_via_fork_server) {
    if (const auto *started_proc =
            dynamic_cast<const Process *>(starting_process_info.proc.get());
        started_proc != nullptr && started_proc->GetId() == pid) {
      int dup_fd = started_proc->DupLifetimeFd();
      if (dup_fd >= 0) {
        process = std::make_unique<Process>(pid, dup_fd);
      }
    }
  }
#endif
  if (!process) {
    process = std::make_unique<Process>(pid);
  }
  worker->SetProcess(std::move(process));
#if !defined(_WIN32)
  if (RayConfig::instance().process_group_cleanup_enabled()) {
    // Save the worker's actual PGID at registration for safe cleanup later.
    // Only save if the worker is its own process group leader (pgid == pid), so cleanup
    // never signals the raylet's, fork server's, or runtime_env_agent's process group.
    pid_t pgid = -1;
    errno = 0;
    pgid = getpgid(pid);
    if (pgid != -1) {
      if (pgid == pid) {
        worker->SetSavedProcessGroupId(pgid);
      } else {
        RAY_LOG(WARNING) << "Worker " << pid << " pgid (" << pgid
                         << ") != pid; skipping SetSavedProcessGroupId to avoid "
                         << "signaling parent process group.";
      }
    } else {
      RAY_LOG(WARNING) << "getpgid(" << pid
                       << ") failed at registration: " << strerror(errno);
    }
  }
#endif

  // The port that this worker's gRPC server should listen on. 0 if the worker
  // should bind on a random port.
  int port = 0;
  Status status = GetNextFreePort(&port);
  if (!status.ok()) {
    send_reply_callback(status, /*port=*/0);
    return status;
  }
  int64_t duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            clock_.SteadyNow() - starting_process_info.start_time)
                            .count();
  worker_pool_metrics_.worker_register_time_ms_histogram.Record(duration_ms);
  RAY_LOG(DEBUG).WithField(worker_id)
      << "Registering worker with pid " << pid << ", port: " << port
      << ", register cost: " << duration_ms
      << ", worker_type: " << rpc::WorkerType_Name(worker->GetWorkerType());
  worker->SetAssignedPort(port);

  state.registered_workers.insert(worker);

  // Send the reply immediately for worker registrations.
  send_reply_callback(Status::OK(), port);
  return Status::OK();
}

bool IsInternalNamespace(const std::string &ray_namespace) {
  return absl::StartsWith(ray_namespace, kRayInternalNamespacePrefix);
}

void WorkerPool::OnWorkerStarted(const std::shared_ptr<WorkerInterface> &worker) {
  auto &state = GetStateForLanguage(worker->GetLanguage());
  const WorkerID &worker_id = worker->WorkerId();
  const auto &worker_type = worker->GetWorkerType();

  auto it = state.worker_processes.find(worker_id);
  if (it != state.worker_processes.end()) {
    it->second.is_pending_registration = false;
    // We may have slots to start more workers now.
    TryStartIOWorkers(worker->GetLanguage());
  }
  if (IsIOWorkerType(worker_type)) {
    auto &io_worker_state = GetIOWorkerStateFromWorkerType(worker_type, state);
    io_worker_state.started_io_workers.insert(worker);
    io_worker_state.num_starting_io_workers--;
  }

  // This is a workaround to finish driver registration after all initial workers are
  // registered to Raylet if and only if Raylet is started by a Python driver and the
  // job config is not set in `ray.init(...)`.
  if (worker_type == rpc::WorkerType::WORKER &&
      worker->GetLanguage() == Language::PYTHON) {
    if (++first_job_registered_python_worker_count_ ==
        first_job_driver_wait_num_python_workers_) {
      if (first_job_send_register_client_reply_to_driver_) {
        first_job_send_register_client_reply_to_driver_();
        first_job_send_register_client_reply_to_driver_ = nullptr;
      }
    }
  }
}

void WorkerPool::ExecuteOnPrestartWorkersStarted(std::function<void()> callback) {
  bool prestart = !IsBootPythonWorkerPrestartDisabled() &&
                  (RayConfig::instance().prestart_worker_first_driver() ||
                   RayConfig::instance().enable_worker_prestart());
  if (first_job_registered_ ||
      first_job_registered_python_worker_count_ >=  // Don't wait if prestart is completed
          first_job_driver_wait_num_python_workers_ ||
      !prestart) {  // Don't wait if prestart is disabled
    callback();
    return;
  }
  first_job_registered_ = true;
  RAY_CHECK(!first_job_send_register_client_reply_to_driver_);
  first_job_send_register_client_reply_to_driver_ = std::move(callback);
}

Status WorkerPool::RegisterDriver(const std::shared_ptr<WorkerInterface> &driver,
                                  const rpc::JobConfig &job_config,
                                  std::function<void(Status, int)> send_reply_callback) {
  int port;
  RAY_CHECK(driver->GetGrantedLeaseId().IsNil());
  Status status = GetNextFreePort(&port);
  if (!status.ok()) {
    send_reply_callback(status, /*port=*/0);
    return status;
  }
  driver->SetAssignedPort(port);
  auto &state = GetStateForLanguage(driver->GetLanguage());
  state.registered_drivers.insert(std::move(driver));
  const auto job_id = driver->GetAssignedJobId();
  // A subset of the Ray Dashboard Modules are registered as drivers under an
  // internal namespace. These are system processes and therefore, do not need to be moved
  // into the workers cgroup.
  if (!IsInternalNamespace(job_config.ray_namespace())) {
    add_to_cgroup_hook_(std::to_string(driver->GetProcess().GetId()));
  }

  HandleJobStarted(job_id, job_config);

  if (driver->GetLanguage() == Language::JAVA) {
    send_reply_callback(Status::OK(), port);
  } else {
    if (!first_job_registered_ && !IsBootPythonWorkerPrestartDisabled() &&
        RayConfig::instance().prestart_worker_first_driver() &&
        !RayConfig::instance().enable_worker_prestart()) {
      RAY_LOG(DEBUG) << "PrestartDefaultCpuWorkers " << num_prestart_python_workers;
      rpc::LeaseSpec rpc_lease_spec;
      rpc_lease_spec.set_language(Language::PYTHON);
      rpc_lease_spec.mutable_runtime_env_info()->set_serialized_runtime_env("{}");

      LeaseSpecification lease_spec{std::move(rpc_lease_spec)};
      PrestartWorkersInternal(lease_spec, num_prestart_python_workers, {});
    }

    // Invoke the `send_reply_callback` later to only finish driver
    // registration after all prestarted workers are registered to Raylet.
    // NOTE(clarng): prestart is only for python workers.
    ExecuteOnPrestartWorkersStarted(
        [send_reply_callback = std::move(send_reply_callback), port]() {
          send_reply_callback(Status::OK(), port);
        });
  }
  return Status::OK();
}

std::shared_ptr<WorkerInterface> WorkerPool::GetRegisteredWorker(
    const WorkerID &worker_id) const {
  for (const auto &entry : states_by_lang_) {
    auto worker = GetWorker(entry.second.registered_workers, worker_id);
    if (worker != nullptr) {
      return worker;
    }
  }
  return nullptr;
}

std::shared_ptr<WorkerInterface> WorkerPool::GetRegisteredWorker(
    const std::shared_ptr<ClientConnection> &connection) const {
  for (const auto &entry : states_by_lang_) {
    auto worker = GetWorker(entry.second.registered_workers, connection);
    if (worker != nullptr) {
      return worker;
    }
  }
  return nullptr;
}

std::shared_ptr<WorkerInterface> WorkerPool::GetRegisteredDriver(
    const WorkerID &worker_id) const {
  for (const auto &entry : states_by_lang_) {
    auto driver = GetWorker(entry.second.registered_drivers, worker_id);
    if (driver != nullptr) {
      return driver;
    }
  }
  return nullptr;
}

std::shared_ptr<WorkerInterface> WorkerPool::GetRegisteredDriver(
    const std::shared_ptr<ClientConnection> &connection) const {
  for (const auto &entry : states_by_lang_) {
    auto driver = GetWorker(entry.second.registered_drivers, connection);
    if (driver != nullptr) {
      return driver;
    }
  }
  return nullptr;
}

void WorkerPool::PushSpillWorker(const std::shared_ptr<WorkerInterface> &worker) {
  PushIOWorkerInternal(worker, rpc::WorkerType::SPILL_WORKER);
}

void WorkerPool::PopSpillWorker(
    std::function<void(std::shared_ptr<WorkerInterface>)> callback) {
  PopIOWorkerInternal(rpc::WorkerType::SPILL_WORKER, callback);
}

void WorkerPool::PushRestoreWorker(const std::shared_ptr<WorkerInterface> &worker) {
  PushIOWorkerInternal(worker, rpc::WorkerType::RESTORE_WORKER);
}

void WorkerPool::PopRestoreWorker(
    std::function<void(std::shared_ptr<WorkerInterface>)> callback) {
  PopIOWorkerInternal(rpc::WorkerType::RESTORE_WORKER, callback);
}

void WorkerPool::PushIOWorkerInternal(const std::shared_ptr<WorkerInterface> &worker,
                                      const rpc::WorkerType &worker_type) {
  RAY_CHECK(IsIOWorkerType(worker->GetWorkerType()));
  auto &state = GetStateForLanguage(Language::PYTHON);
  auto &io_worker_state = GetIOWorkerStateFromWorkerType(worker_type, state);

  if (!io_worker_state.started_io_workers.count(worker)) {
    RAY_LOG(DEBUG)
        << "The IO worker has failed. Skip pushing it to the worker pool. Worker type: "
        << rpc::WorkerType_Name(worker_type) << ", worker id: " << worker->WorkerId();
    return;
  }

  RAY_LOG(DEBUG) << "Pushing an IO worker to the worker pool. Worker type: "
                 << rpc::WorkerType_Name(worker_type)
                 << ", worker id: " << worker->WorkerId();
  if (io_worker_state.pending_io_tasks.empty()) {
    io_worker_state.idle_io_workers.emplace(worker);
  } else {
    auto callback = io_worker_state.pending_io_tasks.front();
    io_worker_state.pending_io_tasks.pop();
    callback(worker);
  }
}

void WorkerPool::PopIOWorkerInternal(
    const rpc::WorkerType &worker_type,
    std::function<void(std::shared_ptr<WorkerInterface>)> callback) {
  auto &state = GetStateForLanguage(Language::PYTHON);
  auto &io_worker_state = GetIOWorkerStateFromWorkerType(worker_type, state);

  if (io_worker_state.idle_io_workers.empty()) {
    // We must fill the pending task first, because 'TryStartIOWorkers' will
    // start I/O workers according to the number of pending tasks.
    io_worker_state.pending_io_tasks.push(callback);
    RAY_LOG(DEBUG) << "There are no idle workers, try starting a new one. Try starting a "
                      "new one. Worker type: "
                   << rpc::WorkerType_Name(worker_type);
    TryStartIOWorkers(Language::PYTHON, worker_type);
  } else {
    const auto it = io_worker_state.idle_io_workers.begin();
    auto io_worker = *it;
    io_worker_state.idle_io_workers.erase(it);
    RAY_LOG(DEBUG) << "Popped an IO worker. Worker type: "
                   << rpc::WorkerType_Name(worker_type)
                   << ", worker ID: " << io_worker->WorkerId();
    callback(io_worker);
  }
}

void WorkerPool::PushDeleteWorker(const std::shared_ptr<WorkerInterface> &worker) {
  RAY_CHECK(IsIOWorkerType(worker->GetWorkerType()));
  if (worker->GetWorkerType() == rpc::WorkerType::RESTORE_WORKER) {
    PushRestoreWorker(worker);
  } else {
    PushSpillWorker(worker);
  }
}

void WorkerPool::PopDeleteWorker(
    std::function<void(std::shared_ptr<WorkerInterface>)> callback) {
  auto &state = GetStateForLanguage(Language::PYTHON);
  // Choose an I/O worker with more idle workers.
  size_t num_spill_idle_workers = state.spill_io_worker_state.idle_io_workers.size();
  size_t num_restore_idle_workers = state.restore_io_worker_state.idle_io_workers.size();

  if (num_restore_idle_workers < num_spill_idle_workers) {
    PopSpillWorker(callback);
  } else {
    PopRestoreWorker(callback);
  }
}

void WorkerPool::PushWorker(const std::shared_ptr<WorkerInterface> &worker) {
  // Since the worker is now idle, verify that it has no assigned lease ID.
  RAY_CHECK(worker->GetGrantedLeaseId().IsNil())
      << "Idle workers cannot have an assigned lease ID";
  RAY_CHECK(worker->GetWorkerType() != rpc::WorkerType::DRIVER)
      << "Idle workers cannot be drivers";
  // Find a lease that this worker can fit. If there's none, put it in the idle pool.
  // First find in pending_registration_requests, then in pending_start_requests.
  std::shared_ptr<PopWorkerRequest> pop_worker_request = nullptr;
  auto &state = GetStateForLanguage(worker->GetLanguage());
  {
    auto it = std::find_if(
        state.pending_registration_requests.begin(),
        state.pending_registration_requests.end(),
        [this, &worker](const std::shared_ptr<PopWorkerRequest> &request) {
          return WorkerFitForLease(*worker, *request) == WorkerUnfitForLeaseReason::NONE;
        });
    if (it != state.pending_registration_requests.end()) {
      pop_worker_request = *it;
      state.pending_registration_requests.erase(it);
    }
  }
  if (!pop_worker_request) {
    auto it = std::find_if(
        state.pending_start_requests.begin(),
        state.pending_start_requests.end(),
        [this, &worker](const std::shared_ptr<PopWorkerRequest> &request) {
          return WorkerFitForLease(*worker, *request) == WorkerUnfitForLeaseReason::NONE;
        });
    if (it != state.pending_start_requests.end()) {
      pop_worker_request = *it;
      state.pending_start_requests.erase(it);
    }
  }

  if (pop_worker_request) {
    bool used = pop_worker_request->callback_(worker, PopWorkerStatus::OK, "");
    if (!used) {
      // Retry PushWorker. Maybe it can be used by other leases.
      // Can we have tail call optimization for this? :)
      return PushWorker(worker);
    }
  } else {
    // Worker pushed without suiting any pending request. Put to idle pool with
    // keep_alive_until.
    state.idle.insert(worker);
    auto now = clock_.Now();
    absl::Time keep_alive_until =
        now +
        absl::Milliseconds(RayConfig::instance().idle_worker_killing_time_threshold_ms());
    if (!worker->GetLastGrantedLeaseTime().has_value()) {
      // Newly registered worker. Respect worker_startup_keep_alive_duration if any.
      auto it = state.worker_processes.find(worker->WorkerId());
      if (it != state.worker_processes.end()) {
        const auto &keep_alive_duration = it->second.worker_startup_keep_alive_duration;
        if (keep_alive_duration.has_value()) {
          keep_alive_until = std::max(keep_alive_until, now + *keep_alive_duration);
        }
      }

      // If the worker never held any leases, then we should consider it first when
      // choosing which idle workers to kill because it is not warmed up and is slower
      // than those workers who held leases before.
      // See https://github.com/ray-project/ray/pull/36766
      //
      // Also, we set keep_alive_until w.r.t. worker_startup_keep_alive_duration.
      idle_of_all_languages_.emplace_front(IdleWorkerEntry{worker, keep_alive_until});
    } else {
      idle_of_all_languages_.emplace_back(IdleWorkerEntry{worker, keep_alive_until});
    }
  }
  // We either have an idle worker or a slot to start a new worker.
  if (worker->GetWorkerType() == rpc::WorkerType::WORKER) {
    TryPendingStartRequests(worker->GetLanguage());
  }
}

void WorkerPool::TryKillingIdleWorkers() {
  const absl::Time now = clock_.Now();

  // Filter out all idle workers that are already dead and/or associated with
  // jobs that have already finished.
  int64_t num_killable_idle_workers = 0;
  auto worker_killable = [now](const IdleWorkerEntry &entry) -> bool {
    return entry.keep_alive_until < now;
  };

  // First, kill must-kill workers: dead ones, job finished ones. Also calculate killable
  // worker count.
  for (auto it = idle_of_all_languages_.begin(); it != idle_of_all_languages_.end();) {
    if (it->worker->IsDead()) {
      it = idle_of_all_languages_.erase(it);
      continue;
    }

    const auto &job_id = it->worker->GetAssignedJobId();
    if (finished_jobs_.contains(job_id)) {
      // The job has finished, so we should kill the worker immediately.
      KillIdleWorker(*it);
      it = idle_of_all_languages_.erase(it);
    } else {
      if (worker_killable(*it)) {
        // The job has not yet finished and the worker has been idle for longer
        // than the timeout.
        num_killable_idle_workers++;
      }
      it++;
    }
  }

  // Compute the soft limit for the number of idle workers to keep around.
  // This assumes the common case where each lease requires 1 CPU.
  const auto num_desired_idle_workers = get_num_cpus_available_();
  RAY_LOG(DEBUG) << "Idle workers: " << idle_of_all_languages_.size()
                 << ", idle workers that are eligible to kill: "
                 << num_killable_idle_workers
                 << ", num desired workers : " << num_desired_idle_workers;

  // Iterate through the list and try to kill enough workers so that we are at
  // the soft limit.
  auto it = idle_of_all_languages_.begin();
  while (num_killable_idle_workers > num_desired_idle_workers &&
         it != idle_of_all_languages_.end()) {
    if (worker_killable(*it)) {
      RAY_LOG(DEBUG) << "Number of idle workers " << num_killable_idle_workers
                     << " is larger than the number of desired workers "
                     << num_desired_idle_workers << " killing idle worker with PID "
                     << it->worker->GetProcess().GetId();
      KillIdleWorker(*it);
      it = idle_of_all_languages_.erase(it);
      num_killable_idle_workers--;
    } else {
      it++;
    }
  }
}

void WorkerPool::KillIdleWorker(const IdleWorkerEntry &entry) {
  const auto &idle_worker = entry.worker;
  // To avoid object lost issue caused by forcibly killing, send an RPC request to the
  // worker to allow it to do cleanup before exiting. We kill it anyway if the driver
  // is already exited.
  RAY_LOG(DEBUG) << "Sending exit message to worker " << idle_worker->WorkerId();
  // Register the worker to pending exit so that we can correctly calculate the
  // running_size.
  // This also means that there's an inflight `Exit` RPC request to the worker.
  pending_exit_idle_workers_.emplace(idle_worker->WorkerId(), idle_worker);
  auto rpc_client = idle_worker->rpc_client();
  RAY_CHECK(rpc_client);
  rpc::ExitRequest request;
  const auto &job_id = idle_worker->GetAssignedJobId();
  if (finished_jobs_.contains(job_id) && idle_worker->GetRootDetachedActorId().IsNil()) {
    RAY_LOG(INFO) << "Force exiting worker whose job has exited "
                  << idle_worker->WorkerId();
    request.set_force_exit(true);
  }
  rpc_client->Exit(
      request, [this, entry](const ray::Status &status, const rpc::ExitReply &r) {
        const auto &worker = entry.worker;

        RAY_CHECK(pending_exit_idle_workers_.erase(worker->WorkerId()));
        if (!status.ok()) {
          RAY_LOG(ERROR) << "Failed to send exit request: " << status.ToString();
        }

        // In case of failed to send request, we remove it from pool as well
        // TODO(iycheng): We should handle the grpc failure in better way.
        if (!status.ok() || r.success()) {
          RAY_LOG(DEBUG) << "Removed worker " << worker->WorkerId();
          auto &worker_state = GetStateForLanguage(worker->GetLanguage());
          // If we could kill the worker properly, we remove them from the idle
          // pool.
          RemoveWorker(worker_state.idle, worker);
          // We always mark the worker as dead.
          // If the worker is not idle at this moment, we'd want to mark it as dead
          // so it won't be reused later.
          if (!worker->IsDead()) {
            worker->MarkDead();
          }
        } else {
          RAY_LOG(DEBUG) << "Failed to remove worker " << worker->WorkerId();
          // We re-insert the idle worker to the back of the queue if it fails to
          // kill the worker (e.g., when the worker owns the object). Without this,
          // if the first N workers own objects, it can't kill idle workers that are
          // >= N+1.
          idle_of_all_languages_.push_back(entry);
        }
      });
}

WorkerUnfitForLeaseReason WorkerPool::WorkerFitForLease(
    const WorkerInterface &worker, const PopWorkerRequest &pop_worker_request) const {
  if (worker.IsDead()) {
    return WorkerUnfitForLeaseReason::OTHERS;
  }
  // These workers are exiting. So skip them.
  if (pending_exit_idle_workers_.contains(worker.WorkerId())) {
    return WorkerUnfitForLeaseReason::OTHERS;
  }
  if (worker.GetLanguage() != pop_worker_request.language_) {
    return WorkerUnfitForLeaseReason::OTHERS;
  }
  if (worker.GetWorkerType() != pop_worker_request.worker_type_) {
    return WorkerUnfitForLeaseReason::OTHERS;
  }

  // For scheduling requests with a root detached actor ID, ensure that either the
  // worker has _no_ detached actor ID or it matches the request.
  // NOTE(edoakes): the job ID for a worker with no detached actor ID must still match,
  // which is checked below. The pop_worker_request for a lease rooted in a detached
  // actor will have the job ID of the job that created the detached actor.
  if (!pop_worker_request.root_detached_actor_id_.IsNil() &&
      !worker.GetRootDetachedActorId().IsNil() &&
      pop_worker_request.root_detached_actor_id_ != worker.GetRootDetachedActorId()) {
    return WorkerUnfitForLeaseReason::ROOT_MISMATCH;
  }

  // Only consider workers that haven't been assigned to a job yet or have been assigned
  // to the requested job.
  const auto worker_job_id = worker.GetAssignedJobId();
  if (!worker_job_id.IsNil() && pop_worker_request.job_id_ != worker_job_id) {
    return WorkerUnfitForLeaseReason::ROOT_MISMATCH;
  }

  // If the request asks for a is_gpu, and the worker is assigned a different is_gpu,
  // then skip it.
  if (!OptionalsMatchOrEitherEmpty(pop_worker_request.is_gpu_, worker.GetIsGpu())) {
    return WorkerUnfitForLeaseReason::OTHERS;
  }
  // If the request asks for a is_actor_worker, and the worker is assigned a different
  // is_actor_worker, then skip it.
  if (!OptionalsMatchOrEitherEmpty(pop_worker_request.is_actor_worker_,
                                   worker.GetIsActorWorker())) {
    return WorkerUnfitForLeaseReason::OTHERS;
  }
  // Skip workers with a mismatched runtime_env.
  // Even if the lease doesn't have a runtime_env specified, we cannot schedule it to a
  // worker with a runtime_env because the lease is expected to run in the base
  // environment.
  if (worker.GetRuntimeEnvHash() != pop_worker_request.runtime_env_hash_) {
    return WorkerUnfitForLeaseReason::RUNTIME_ENV_MISMATCH;
  }
  // Both startup options and limits belong to the same worker process.
  const auto &processes = states_by_lang_.at(worker.GetLanguage()).worker_processes;
  const auto it = processes.find(worker.WorkerId());
  if (it == processes.end()
          ? !pop_worker_request.dynamic_options_.empty()
          : it->second.dynamic_options != pop_worker_request.dynamic_options_) {
    return WorkerUnfitForLeaseReason::DYNAMIC_OPTIONS_MISMATCH;
  }
  if (RayConfig::instance().worker_resource_limits_enabled() &&
      !WorkerResourceLimitsEqual(it == processes.end()
                                     ? rpc::WorkerResourceLimits::default_instance()
                                     : it->second.worker_resource_limits,
                                 pop_worker_request.worker_resource_limits_)) {
    return WorkerUnfitForLeaseReason::RUNTIME_ENV_MISMATCH;
  }
  return WorkerUnfitForLeaseReason::NONE;
}

void WorkerPool::StartNewWorker(
    const std::shared_ptr<PopWorkerRequest> &pop_worker_request) {
  auto start_worker_process_fn = [this](
                                     std::shared_ptr<PopWorkerRequest> request,
                                     const std::string &serialized_runtime_env_context) {
    auto &state = GetStateForLanguage(request->language_);
    const std::string &serialized_runtime_env =
        request->runtime_env_info_.serialized_runtime_env();

    PopWorkerStatus status = PopWorkerStatus::OK;
    auto [proc, worker_id] =
        StartWorkerProcess(request->language_,
                           request->worker_type_,
                           request->job_id_,
                           &status,
                           request->dynamic_options_,
                           request->runtime_env_hash_,
                           serialized_runtime_env_context,
                           request->runtime_env_info_,
                           request->worker_startup_keep_alive_duration_,
                           request->worker_resource_limits_);
    if (status == PopWorkerStatus::OK) {
      RAY_CHECK(proc.IsValid());
      WarnAboutSize();
      state.pending_registration_requests.emplace_back(request);
      MonitorPopWorkerRequestForRegistration(request);
    } else if (status == PopWorkerStatus::TooManyStartingWorkerProcesses) {
      // TODO(jjyao) As an optimization, we don't need to delete the runtime env
      // but reuse it the next time we retry the request.
      DeleteRuntimeEnvIfPossible(
          serialized_runtime_env,
          RuntimeEnvSourceProcess(request->language_, request->dynamic_options_));
      state.pending_start_requests.emplace_back(std::move(request));
    } else {
      DeleteRuntimeEnvIfPossible(
          serialized_runtime_env,
          RuntimeEnvSourceProcess(request->language_, request->dynamic_options_));
      PopWorkerCallbackAsync(std::move(request->callback_), nullptr, status);
    }
  };

  const std::string &serialized_runtime_env =
      pop_worker_request->runtime_env_info_.serialized_runtime_env();

  if (!IsRuntimeEnvEmpty(serialized_runtime_env)) {
    // create runtime env.
    GetOrCreateRuntimeEnv(
        serialized_runtime_env,
        pop_worker_request->runtime_env_info_.runtime_env_config(),
        pop_worker_request->job_id_,
        pop_worker_request->worker_resource_limits_,
        [this, start_worker_process_fn, pop_worker_request](
            bool successful,
            const std::string &serialized_runtime_env_context,
            const std::string &setup_error_message) {
          if (successful) {
            start_worker_process_fn(pop_worker_request, serialized_runtime_env_context);
          } else {
            process_failed_runtime_env_setup_failed_++;
            pop_worker_request->callback_(
                nullptr,
                PopWorkerStatus::RuntimeEnvCreationFailed,
                /*runtime_env_setup_error_message*/ setup_error_message);
          }
        },
        RuntimeEnvSourceProcess(pop_worker_request->language_,
                                pop_worker_request->dynamic_options_));
  } else {
    start_worker_process_fn(pop_worker_request, "");
  }
}

void WorkerPool::PopWorker(const LeaseSpecification &lease_spec,
                           const PopWorkerCallback &callback) {
  PopWorker(lease_spec, rpc::WorkerResourceLimits(), callback);
}

void WorkerPool::PopWorker(const LeaseSpecification &lease_spec,
                           const rpc::WorkerResourceLimits &worker_resource_limits,
                           const PopWorkerCallback &callback) {
  auto pop_worker_request = std::make_shared<PopWorkerRequest>(
      lease_spec.GetLanguage(),
      rpc::WorkerType::WORKER,
      lease_spec.JobId(),
      lease_spec.RootDetachedActorId(),
      /*is_gpu=*/lease_spec.GetRequiredResources().Get(scheduling::ResourceID::GPU()) > 0,
      /*is_actor_worker=*/lease_spec.IsActorCreationTask(),
      lease_spec.RuntimeEnvInfo(),
      lease_spec.GetRuntimeEnvHash(),
      worker_resource_limits,
      lease_spec.DynamicWorkerOptionsOrEmpty(),
      /*worker_startup_keep_alive_duration=*/std::nullopt,
      [this, lease_spec, callback](
          const std::shared_ptr<WorkerInterface> &worker,
          PopWorkerStatus status,
          const std::string &runtime_env_setup_error_message) -> bool {
        // We got a worker suitable for the lease. Now let's check if the lease is still
        // executable.
        if (worker && finished_jobs_.contains(lease_spec.JobId()) &&
            lease_spec.RootDetachedActorId().IsNil()) {
          // When a job finishes, node manager will kill leased workers one time
          // and worker pool will kill idle workers periodically.
          // The current worker is already removed from the idle workers
          // but hasn't been added to the leased workers since the callback is not called
          // yet. We shouldn't add this worker to the leased workers since killing leased
          // workers for this finished job may already happen and won't happen again (this
          // is one time) so it will cause a process leak. Instead we fail the PopWorker
          // and add the worker back to the idle workers so it can be killed later.
          RAY_CHECK(status == PopWorkerStatus::OK);
          callback(nullptr, PopWorkerStatus::JobFinished, "");
          // Not used
          return false;
        }
        return callback(worker, status, runtime_env_setup_error_message);
      });
  PopWorker(std::move(pop_worker_request));
}

std::shared_ptr<WorkerInterface> WorkerPool::FindAndPopIdleWorker(
    const PopWorkerRequest &pop_worker_request) {
  absl::flat_hash_map<WorkerUnfitForLeaseReason, size_t> skip_reason_count;

  auto worker_fit_for_lease_fn = [this, &pop_worker_request, &skip_reason_count](
                                     const IdleWorkerEntry &entry) -> bool {
    WorkerUnfitForLeaseReason reason =
        WorkerFitForLease(*entry.worker, pop_worker_request);
    if (reason == WorkerUnfitForLeaseReason::NONE) {
      return true;
    }
    skip_reason_count[reason]++;
    if (reason == WorkerUnfitForLeaseReason::DYNAMIC_OPTIONS_MISMATCH) {
      worker_pool_metrics_.num_cached_workers_skipped_dynamic_options_mismatch_sum.Record(
          1);
    } else if (reason == WorkerUnfitForLeaseReason::RUNTIME_ENV_MISMATCH) {
      worker_pool_metrics_.num_cached_workers_skipped_runtime_environment_mismatch_sum
          .Record(1);
    } else if (reason == WorkerUnfitForLeaseReason::ROOT_MISMATCH) {
      worker_pool_metrics_.num_cached_workers_skipped_job_mismatch_sum.Record(1);
    }
    return false;
  };
  auto &state = GetStateForLanguage(pop_worker_request.language_);
  auto worker_it = std::find_if(idle_of_all_languages_.rbegin(),
                                idle_of_all_languages_.rend(),
                                worker_fit_for_lease_fn);
  if (worker_it == idle_of_all_languages_.rend()) {
    RAY_LOG(DEBUG) << "No cached worker, cached workers skipped due to "
                   << debug_string(skip_reason_count);
    return nullptr;
  }

  state.idle.erase(worker_it->worker);
  // We can't erase a reverse_iterator.
  auto lit = worker_it.base();
  lit--;
  std::shared_ptr<WorkerInterface> worker = std::move(lit->worker);
  idle_of_all_languages_.erase(lit);

  // Assigned workers should always match the request's job_id
  // *except* if the lease originates from a detached actor.
  RAY_CHECK(worker->GetAssignedJobId().IsNil() ||
            worker->GetAssignedJobId() == pop_worker_request.job_id_ ||
            !pop_worker_request.root_detached_actor_id_.IsNil());
  return worker;
}

void WorkerPool::PopWorker(std::shared_ptr<PopWorkerRequest> pop_worker_request) {
  // If there's an idle worker that fits the lease, use it.
  // Else, start a new worker.
  auto worker = FindAndPopIdleWorker(*pop_worker_request);
  if (worker == nullptr) {
    StartNewWorker(pop_worker_request);
    return;
  }
  RAY_CHECK(worker->GetAssignedJobId().IsNil() ||
            worker->GetAssignedJobId() == pop_worker_request->job_id_);
  worker_pool_metrics_.num_workers_started_from_cache_sum.Record(1);
  PopWorkerCallbackAsync(pop_worker_request->callback_, worker, PopWorkerStatus::OK);
}

void WorkerPool::PrestartWorkers(const LeaseSpecification &lease_spec,
                                 int64_t backlog_size) {
  int64_t num_available_cpus = get_num_cpus_available_();
  if (backlog_size <= 0 || num_available_cpus <= 0) {
    return;
  }
  // Code path of lease that needs a dedicated worker.
  RAY_LOG(DEBUG) << "PrestartWorkers, num_available_cpus " << num_available_cpus
                 << " backlog_size " << backlog_size << " lease spec "
                 << lease_spec.DebugString() << " has runtime env "
                 << lease_spec.HasRuntimeEnv();
  if (lease_spec.IsActorCreationTask() && lease_spec.DynamicWorkerOptionsSize() > 0 &&
      lease_spec.GetLanguage() != ray::Language::PYTHON) {
    return;  // Not handled.
  }

  const auto limits_or = BuildWorkerResourceLimits(lease_spec.SerializedRuntimeEnv(),
                                                   lease_spec.GetRequiredResources());
  if (!limits_or.ok()) {
    // The actual lease will report the error. Don't start speculative workers.
    return;
  }
  const auto &limits = *limits_or;
  const auto &state = GetStateForLanguage(lease_spec.GetLanguage());
  const auto key = PrestartKeyFor(lease_spec, limits);
  int64_t num_usable_workers = 0;
  int64_t num_starting_workers = 0;
  for (const auto &[pending_key, count] : state.pending_prestarts) {
    num_starting_workers += count;
    if (pending_key == key) {
      num_usable_workers += count;
    }
  }
  const bool check_limits = RayConfig::instance().worker_resource_limits_enabled();
  const bool limited = HasWorkerResourceLimits(limits);
  const auto matches = [&](const WorkerProcessInfo &info) {
    return WorkerResourceLimitsEqual(info.worker_resource_limits, limits) &&
           (!limited || info.runtime_env_info.serialized_runtime_env() ==
                            lease_spec.SerializedRuntimeEnv());
  };
  bool has_matching_idle_worker = false;
  if (!check_limits) {
    num_usable_workers += state.idle.size();
  } else {
    for (const auto &worker : state.idle) {
      const auto it = state.worker_processes.find(worker->WorkerId());
      if (it == state.worker_processes.end() ? !limited : matches(it->second)) {
        has_matching_idle_worker = true;
        ++num_usable_workers;
      }
    }
  }
  for (const auto &[_, info] : state.worker_processes) {
    if (!info.is_pending_registration) {
      continue;
    }
    if (info.worker_type == rpc::WorkerType::WORKER) {
      ++num_starting_workers;
    }
    if (!check_limits || matches(info)) {
      ++num_usable_workers;
    }
  }
  // Some existing workers may be holding less than 1 CPU each, so we should
  // start as many workers as needed to fill up the remaining CPUs.
  int64_t num_needed = std::min(num_available_cpus, backlog_size) - num_usable_workers;
  if (check_limits) {
    // Different profiles must share the startup budget even while the agent
    // is preparing their runtime envs and no process has been started yet.
    num_needed =
        std::min(num_needed, maximum_startup_concurrency_ - num_starting_workers);
    // The backlog includes this lease. Without a matching idle worker, PopWorker
    // tries to start one immediately, so reserve a slot for it. PushWorker can
    // still satisfy a pending request when a prestarted worker registers.
    if (limited && !has_matching_idle_worker) {
      --num_needed;
    }
  }
  if (num_needed > 0) {
    RAY_LOG(DEBUG) << "Prestarting " << num_needed << " workers given lease backlog size "
                   << backlog_size << " and available CPUs " << num_available_cpus
                   << " num idle workers " << state.idle.size()
                   << " num registered workers " << state.registered_workers.size();
    PrestartWorkersInternal(lease_spec, num_needed, limits);
  }
}

void WorkerPool::PrestartWorkersInternal(
    const LeaseSpecification &lease_spec,
    int64_t num_needed,
    const rpc::WorkerResourceLimits &worker_resource_limits) {
  RAY_LOG(DEBUG) << "PrestartWorkers " << num_needed;
  const auto key = PrestartKeyFor(lease_spec, worker_resource_limits);
  for (int ii = 0; ii < num_needed; ++ii) {
    // Prestart worker with no runtime env.
    if (IsRuntimeEnvEmpty(lease_spec.SerializedRuntimeEnv())) {
      PopWorkerStatus status;
      StartWorkerProcess(
          lease_spec.GetLanguage(), rpc::WorkerType::WORKER, lease_spec.JobId(), &status);
      continue;
    }

    // Prestart worker with runtime env. Count it until the agent replies, so that
    // PrestartWorkers doesn't prestart it again for the next lease request.
    ++GetStateForLanguage(lease_spec.GetLanguage()).pending_prestarts[key];
    const std::string source_process =
        RuntimeEnvSourceProcess(lease_spec.GetLanguage(), /*dynamic_options=*/{});
    GetOrCreateRuntimeEnv(
        lease_spec.SerializedRuntimeEnv(),
        lease_spec.RuntimeEnvConfig(),
        lease_spec.JobId(),
        worker_resource_limits,
        [this, lease_spec = lease_spec, source_process, worker_resource_limits, key](
            bool successful,
            const std::string &serialized_runtime_env_context,
            const std::string &setup_error_message) {
          auto &pending = GetStateForLanguage(lease_spec.GetLanguage()).pending_prestarts;
          if (--pending.at(key) == 0) {
            pending.erase(key);
          }
          if (!successful) {
            RAY_LOG(ERROR) << "Fails to create or get runtime env "
                           << setup_error_message;
            return;
          }
          PopWorkerStatus status = PopWorkerStatus::OK;
          StartWorkerProcess(lease_spec.GetLanguage(),
                             rpc::WorkerType::WORKER,
                             lease_spec.JobId(),
                             &status,
                             /*dynamic_options=*/{},
                             lease_spec.GetRuntimeEnvHash(),
                             serialized_runtime_env_context,
                             lease_spec.RuntimeEnvInfo(),
                             /*worker_startup_keep_alive_duration=*/std::nullopt,
                             worker_resource_limits);
          if (status != PopWorkerStatus::OK) {
            DeleteRuntimeEnvIfPossible(lease_spec.SerializedRuntimeEnv(), source_process);
          }
        },
        source_process);
  }
}

void WorkerPool::DisconnectWorker(const std::shared_ptr<WorkerInterface> &worker,
                                  rpc::WorkerExitType disconnect_type) {
  MarkPortAsFree(worker->AssignedPort());
  auto &state = GetStateForLanguage(worker->GetLanguage());
  auto it = state.worker_processes.find(worker->WorkerId());
  if (it != state.worker_processes.end()) {
    const auto serialized_runtime_env =
        it->second.runtime_env_info.serialized_runtime_env();
    // Compute before TryPendingStartRequests, which may rehash state.worker_processes.
    const std::string source_process =
        RuntimeEnvSourceProcess(worker->GetLanguage(), it->second.dynamic_options);
    if (it->second.is_pending_registration) {
      // Worker is either starting or started,
      // if it's not started, we should remove it from starting.
      it->second.is_pending_registration = false;
      if (worker->GetWorkerType() == rpc::WorkerType::WORKER) {
        // This may add new workers to state.worker_processes
        // and invalidate the iterator, do not use `it`
        // after this call.
        TryPendingStartRequests(worker->GetLanguage());
      }
    }

    DeleteRuntimeEnvIfPossible(serialized_runtime_env, source_process);
    RemoveWorkerProcess(state, worker->WorkerId());
  }
  RAY_CHECK(RemoveWorker(state.registered_workers, worker));

  if (IsIOWorkerType(worker->GetWorkerType())) {
    auto &io_worker_state =
        GetIOWorkerStateFromWorkerType(worker->GetWorkerType(), state);
    if (!RemoveWorker(io_worker_state.started_io_workers, worker)) {
      // IO worker is either starting or started,
      // if it's not started, we should remove it from starting.
      io_worker_state.num_starting_io_workers--;
    }
    RemoveWorker(io_worker_state.idle_io_workers, worker);
    return;
  }

  for (auto idle_worker_iter = idle_of_all_languages_.begin();
       idle_worker_iter != idle_of_all_languages_.end();
       idle_worker_iter++) {
    if (idle_worker_iter->worker == worker) {
      idle_of_all_languages_.erase(idle_worker_iter);
      break;
    }
  }
  RemoveWorker(state.idle, worker);
}

void WorkerPool::DisconnectDriver(const std::shared_ptr<WorkerInterface> &driver) {
  auto &state = GetStateForLanguage(driver->GetLanguage());
  RAY_CHECK(RemoveWorker(state.registered_drivers, driver));
  MarkPortAsFree(driver->AssignedPort());
}

inline WorkerPool::State &WorkerPool::GetStateForLanguage(const Language &language) {
  auto state = states_by_lang_.find(language);
  RAY_CHECK(state != states_by_lang_.end())
      << "Required Language isn't supported: " << Language_Name(language);
  return state->second;
}

inline bool WorkerPool::IsIOWorkerType(const rpc::WorkerType &worker_type) const {
  return worker_type == rpc::WorkerType::SPILL_WORKER ||
         worker_type == rpc::WorkerType::RESTORE_WORKER;
}

std::vector<std::shared_ptr<WorkerInterface>> WorkerPool::GetAllRegisteredWorkers(
    bool filter_dead_workers, bool filter_io_workers) const {
  std::vector<std::shared_ptr<WorkerInterface>> workers;

  for (const auto &entry : states_by_lang_) {
    for (const auto &worker : entry.second.registered_workers) {
      if (!worker->IsRegistered()) {
        continue;
      }

      if (filter_io_workers && (IsIOWorkerType(worker->GetWorkerType()))) {
        continue;
      }

      if (filter_dead_workers && worker->IsDead()) {
        continue;
      }
      workers.push_back(worker);
    }
  }

  return workers;
}

bool WorkerPool::AllAliveWorkersAreActors() const {
  auto workers = GetAllRegisteredWorkers(/*filter_dead_workers=*/true,
                                         /*filter_io_workers=*/true);
  if (workers.empty()) {
    return false;
  }
  return std::all_of(workers.begin(), workers.end(), [](const auto &worker) {
    return !worker->GetActorId().IsNil();
  });
}

std::vector<std::shared_ptr<WorkerInterface>> WorkerPool::GetAllRegisteredDrivers(
    bool filter_dead_drivers, bool filter_system_drivers) const {
  std::vector<std::shared_ptr<WorkerInterface>> drivers;

  for (const auto &entry : states_by_lang_) {
    for (const auto &driver : entry.second.registered_drivers) {
      if (!driver->IsRegistered()) {
        continue;
      }

      if (filter_dead_drivers && driver->IsDead()) {
        continue;
      }

      if (filter_system_drivers) {
        auto job_config = GetJobConfig(driver->GetAssignedJobId());
        if (job_config.has_value() && IsInternalNamespace(job_config->ray_namespace())) {
          continue;
        }
      }

      drivers.push_back(driver);
    }
  }

  return drivers;
}

void WorkerPool::WarnAboutSize() {
  for (auto &entry : states_by_lang_) {
    auto &state = entry.second;
    int64_t num_workers_started_or_registered =
        static_cast<int64_t>(state.worker_processes.size());
    // Don't count IO workers towards the warning message threshold.
    num_workers_started_or_registered -= RayConfig::instance().max_io_workers() * 2;
    int64_t multiple = num_workers_started_or_registered / state.multiple_for_warning;
    if (multiple >= 4 && multiple > state.last_warning_multiple) {
      // Push an error message to the user if the worker pool tells us that it is
      // getting too big.
      state.last_warning_multiple = multiple;
      std::string warning_message_str = absl::StrFormat(
          "WARNING: %d %s worker processes have been started on node: %s "
          "with address: %s, which is %dx the maximum expected startup "
          "concurrency (%d). This could be a result of using a large number of "
          "actors, tasks blocked in ray.get() calls, or tasks with fractional "
          "CPU requests (e.g., num_cpus=0.1) allowing high concurrency. "
          "See https://github.com/ray-project/ray/issues/3644 for some "
          "discussion of workarounds.",
          num_workers_started_or_registered,
          Language_Name(entry.first),
          node_id_.Hex(),
          node_address_,
          multiple,
          state.multiple_for_warning);
      RAY_LOG(WARNING) << warning_message_str;

      auto error_data = gcs::CreateErrorTableData(
          "worker_pool_large", warning_message_str, clock_.Now());
      gcs_client_.Errors().AsyncReportJobError(std::move(error_data));
    }
  }
}

void WorkerPool::TryStartIOWorkers(const Language &language) {
  TryStartIOWorkers(language, rpc::WorkerType::RESTORE_WORKER);
  TryStartIOWorkers(language, rpc::WorkerType::SPILL_WORKER);
}

void WorkerPool::TryPendingStartRequests(const Language &language) {
  auto &state = GetStateForLanguage(language);
  if (state.pending_start_requests.empty()) {
    return;
  }

  std::deque<std::shared_ptr<PopWorkerRequest>> pending_start_requests;
  state.pending_start_requests.swap(pending_start_requests);
  for (const auto &request : pending_start_requests) {
    StartNewWorker(request);
  }
}

void WorkerPool::TryStartIOWorkers(const Language &language,
                                   const rpc::WorkerType &worker_type) {
  if (language != Language::PYTHON) {
    return;
  }
  auto &state = GetStateForLanguage(language);
  auto &io_worker_state = GetIOWorkerStateFromWorkerType(worker_type, state);

  int available_io_workers_num =
      io_worker_state.num_starting_io_workers + io_worker_state.started_io_workers.size();
  int max_workers_to_start =
      RayConfig::instance().max_io_workers() - available_io_workers_num;
  // Compare first to prevent unsigned underflow.
  if (io_worker_state.pending_io_tasks.size() > io_worker_state.idle_io_workers.size()) {
    int expected_workers_num =
        io_worker_state.pending_io_tasks.size() - io_worker_state.idle_io_workers.size();
    if (expected_workers_num > max_workers_to_start) {
      expected_workers_num = max_workers_to_start;
    }
    for (; expected_workers_num > 0; expected_workers_num--) {
      PopWorkerStatus status;
      auto [proc, worker_id] =
          StartWorkerProcess(ray::Language::PYTHON, worker_type, JobID::Nil(), &status);
      if (!proc.IsValid()) {
        // We may hit the maximum worker start up concurrency limit. Stop.
        return;
      }
    }
  }
}

std::string WorkerPool::DebugString() const {
  std::stringstream result;
  result << "WorkerPool:";
  result << "\n- registered jobs: " << all_jobs_.size() - finished_jobs_.size();
  result << "\n- process_failed_job_config_missing: "
         << process_failed_job_config_missing_;
  result << "\n- process_failed_rate_limited: " << process_failed_rate_limited_;
  result << "\n- process_failed_pending_registration: "
         << process_failed_pending_registration_;
  result << "\n- process_failed_runtime_env_setup_failed: "
         << process_failed_runtime_env_setup_failed_;
  for (const auto &entry : states_by_lang_) {
    result << "\n- num " << Language_Name(entry.first)
           << " workers: " << entry.second.registered_workers.size();
    result << "\n- num " << Language_Name(entry.first)
           << " drivers: " << entry.second.registered_drivers.size();
    result << "\n- num " << Language_Name(entry.first)
           << " pending start requests: " << entry.second.pending_start_requests.size();
    result << "\n- num " << Language_Name(entry.first)
           << " pending registration requests: "
           << entry.second.pending_registration_requests.size();
    result << "\n- num object spill callbacks queued: "
           << entry.second.spill_io_worker_state.pending_io_tasks.size();
    result << "\n- num object restore queued: "
           << entry.second.restore_io_worker_state.pending_io_tasks.size();
    result << "\n- num util functions queued: "
           << entry.second.util_io_worker_state.pending_io_tasks.size();
  }
  result << "\n- num idle workers: " << idle_of_all_languages_.size();
  return result.str();
}

WorkerPool::IOWorkerState &WorkerPool::GetIOWorkerStateFromWorkerType(
    const rpc::WorkerType &worker_type, WorkerPool::State &state) const {
  RAY_CHECK(worker_type != rpc::WorkerType::WORKER)
      << worker_type << " type cannot be used to retrieve io_worker_state";
  switch (worker_type) {
  case rpc::WorkerType::SPILL_WORKER:
    return state.spill_io_worker_state;
  case rpc::WorkerType::RESTORE_WORKER:
    return state.restore_io_worker_state;
  default:
    RAY_LOG(FATAL) << "Unknown worker type: " << worker_type;
  }
  UNREACHABLE;
}

void WorkerPool::GetOrCreateRuntimeEnv(
    const std::string &serialized_runtime_env,
    const rpc::RuntimeEnvConfig &runtime_env_config,
    const JobID &job_id,
    const rpc::WorkerResourceLimits &worker_resource_limits,
    const GetOrCreateRuntimeEnvCallback &callback,
    const std::string &source_process) {
  RAY_LOG(DEBUG) << "GetOrCreateRuntimeEnv for job " << job_id << " with runtime_env "
                 << serialized_runtime_env;
  runtime_env_agent_client_->GetOrCreateRuntimeEnv(
      job_id,
      serialized_runtime_env,
      runtime_env_config,
      worker_resource_limits,
      [job_id, serialized_runtime_env, runtime_env_config, callback](
          bool successful,
          const std::string &serialized_runtime_env_context,
          const std::string &setup_error_message) {
        if (successful) {
          callback(true, serialized_runtime_env_context, "");
        } else {
          RAY_LOG(WARNING) << "Couldn't create a runtime environment for job " << job_id
                           << ".";
          RAY_LOG(DEBUG) << "Runtime env for job " << job_id << ": "
                         << serialized_runtime_env;
          callback(/*successful=*/false,
                   /*serialized_runtime_env_context=*/"",
                   /*setup_error_message=*/setup_error_message);
        }
      },
      source_process);
}

void WorkerPool::DeleteRuntimeEnvIfPossible(const std::string &serialized_runtime_env,
                                            const std::string &source_process) {
  RAY_LOG(DEBUG) << "DeleteRuntimeEnvIfPossible " << serialized_runtime_env;
  if (!IsRuntimeEnvEmpty(serialized_runtime_env)) {
    runtime_env_agent_client_->DeleteRuntimeEnvIfPossible(
        serialized_runtime_env,
        [serialized_runtime_env](bool successful) {
          if (!successful) {
            RAY_LOG(ERROR) << "Delete runtime env failed";
            RAY_LOG(DEBUG) << "Runtime env: " << serialized_runtime_env;
          }
        },
        source_process);
  }
}

const NodeID &WorkerPool::GetNodeID() const { return node_id_; }

}  // namespace raylet

}  // namespace ray
