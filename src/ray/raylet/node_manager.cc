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

#include "ray/raylet/node_manager.h"

#include <algorithm>
#include <boost/bind/bind.hpp>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#ifdef __linux__
#include <unistd.h>
#endif

#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_replace.h"
#include "ray/asio/asio_util.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/buffer.h"
#include "ray/common/cgroup2/cgroup_manager_interface.h"
#include "ray/common/constants.h"
#include "ray/common/flatbuf_utils.h"
#include "ray/common/grpc_util.h"
#include "ray/common/lease/lease.h"
#include "ray/common/monitors/memory_monitor_factory.h"
#include "ray/common/monitors/memory_monitor_interface.h"
#include "ray/common/monitors/memory_monitor_utils.h"
#include "ray/common/protobuf_utils.h"
#include "ray/common/scheduling/scheduling_ids.h"
#include "ray/common/status.h"
#include "ray/common/status_or.h"
#include "ray/core_worker_rpc_client/core_worker_client_pool.h"
#include "ray/flatbuffers/node_manager_generated.h"
#include "ray/raylet/local_object_manager_interface.h"
#include "ray/raylet/throttler.h"
#include "ray/raylet/worker.h"
#include "ray/raylet/worker_killing_policy_factory.h"
#include "ray/raylet/worker_pool.h"
#include "ray/raylet_ipc_client/client_connection.h"
#include "ray/rpc/authentication/authentication_token_loader.h"
#include "ray/util/clock.h"
#include "ray/util/cmd_line_utils.h"
#include "ray/util/event.h"
#include "ray/util/network_util.h"
#include "ray/util/port_persistence.h"
#include "ray/util/process.h"
#include "ray/util/process_utils.h"
#include "ray/util/string_utils.h"

namespace ray::raylet {

namespace {

rpc::ObjectReference FlatbufferToSingleObjectReference(
    const flatbuffers::String &object_id, const protocol::Address &address) {
  rpc::ObjectReference ref;
  ref.set_object_id(object_id.str());
  ref.mutable_owner_address()->set_node_id(address.node_id()->str());
  ref.mutable_owner_address()->set_ip_address(address.ip_address()->str());
  ref.mutable_owner_address()->set_port(address.port());
  ref.mutable_owner_address()->set_worker_id(address.worker_id()->str());
  return ref;
}

std::vector<rpc::ObjectReference> FlatbufferToObjectReferences(
    const flatbuffers::Vector<flatbuffers::Offset<flatbuffers::String>> &object_ids,
    const flatbuffers::Vector<flatbuffers::Offset<protocol::Address>> &owner_addresses) {
  RAY_CHECK(object_ids.size() == owner_addresses.size());
  std::vector<rpc::ObjectReference> refs;
  refs.reserve(object_ids.size());
  for (int64_t i = 0; i < object_ids.size(); i++) {
    refs.push_back(
        FlatbufferToSingleObjectReference(*object_ids.Get(i), *owner_addresses.Get(i)));
  }
  return refs;
}

std::vector<ObjectID> FlatbufferToObjectIds(
    const flatbuffers::Vector<flatbuffers::Offset<flatbuffers::String>> &vector) {
  std::vector<ObjectID> ids;
  ids.reserve(vector.size());
  for (int64_t i = 0; i < vector.size(); i++) {
    ids.push_back(ObjectID::FromBinary(vector.Get(i)->str()));
  }
  return ids;
}

#if !defined(_WIN32)
// Interval between polls for a gracefully-exiting worker process to exit.
constexpr int kGracefulPgCleanupPollMs = 100;

// Send a signal to the worker's saved process group with safety guards and logging.
void CleanupProcessGroupSend(pid_t saved_pgid,
                             const WorkerID &wid,
                             const std::string &ctx,
                             int sig) {
  // Guard against targeting the raylet's own process group if isolation failed.
  pid_t raylet_pgid = getpgid(0);
  if (raylet_pgid == saved_pgid) {
    RAY_LOG(WARNING).WithField(wid)
        << ctx
        << ": skipping PG cleanup: worker pgid equals raylet pgid (isolation failed): "
        << saved_pgid;
    return;
  }
  RAY_LOG(INFO).WithField(wid) << ctx << ": sending "
                               << (sig == SIGKILL ? "SIGKILL" : "SIGTERM")
                               << " to pgid=" << saved_pgid;
  auto err = KillProcessGroup(saved_pgid, sig);
  if (err && *err) {
    RAY_LOG(WARNING).WithField(wid)
        << ctx << ": failed to send " << (sig == SIGKILL ? "SIGKILL" : "SIGTERM")
        << " to process group " << saved_pgid << ": " << err->message()
        << ", errno=" << err->value();
  }
}

// Poll for a gracefully-exiting worker process to exit, then SIGKILL its process
// group to reap any orphaned descendants. Reschedules itself on `timer` until the
// worker exits, so per-worker process-group cleanup does not interrupt the
// worker's own shutdown sequence (atexit / __ray_shutdown__ handlers).
void SchedulePostExitProcessGroupCleanup(
    std::shared_ptr<boost::asio::deadline_timer> timer,
    pid_t worker_pid,
    pid_t pgid,
    WorkerID wid) {
  // If the worker process has exited, sweep its (now leaderless) process group
  // to reap any orphaned descendants it left behind, then stop.
  if (kill(worker_pid, 0) == -1 && errno == ESRCH) {
    auto probe = KillProcessGroup(pgid, 0);
    const bool group_absent = (probe && probe->value() == ESRCH);
    if (!group_absent) {
      CleanupProcessGroupSend(pgid, wid, "SchedulePostExitProcessGroupCleanup", SIGKILL);
    }
    return;
  }

  // The worker is still running its own shutdown. We must not SIGKILL the group
  // while it is alive (that would kill the worker mid-shutdown), so keep polling
  // until it exits on its own. A worker that never exits is itself a bug; the
  // 100ms poll is negligible overhead in that case (and stops when the raylet's
  // io_context shuts down and cancels the timer).
  timer->expires_from_now(boost::posix_time::milliseconds(kGracefulPgCleanupPollMs));
  timer->async_wait([timer, worker_pid, pgid, wid](const boost::system::error_code &ec) {
    if (!ec) {
      SchedulePostExitProcessGroupCleanup(timer, worker_pid, pgid, wid);
    }
  });
}
#endif

std::vector<std::string> GenerateEnumNames(const char *const *enum_names_ptr,
                                           int start_index,
                                           int end_index) {
  std::vector<std::string> enum_names;
  enum_names.reserve(start_index);
  for (int i = 0; i < start_index; ++i) {
    enum_names.emplace_back("EmptyMessageType");
  }
  size_t i = 0;
  while (true) {
    const char *name = enum_names_ptr[i];
    if (name == nullptr) {
      break;
    }
    enum_names.emplace_back(name);
    i++;
  }
  RAY_CHECK(static_cast<size_t>(end_index) == enum_names.size() - 1)
      << "Message Type mismatch!";
  return enum_names;
}

const std::vector<std::string> node_manager_message_enum =
    GenerateEnumNames(ray::protocol::EnumNamesMessageType(),
                      static_cast<int>(ray::protocol::MessageType::MIN),
                      static_cast<int>(ray::protocol::MessageType::MAX));

}  // namespace

NodeManager::NodeManager(
    instrumented_io_context &io_service,
    std::shared_ptr<PeriodicalRunnerInterface> periodical_runner,
    const NodeID &self_node_id,
    std::string self_node_name,
    const NodeManagerConfig &config,
    gcs::GcsClient &gcs_client,
    rpc::ClientCallManager &client_call_manager,
    rpc::CoreWorkerClientPool &worker_rpc_pool,
    rpc::RayletClientPool &raylet_client_pool,
    pubsub::SubscriberInterface &core_worker_subscriber,
    ClusterResourceScheduler &cluster_resource_scheduler,
    LocalLeaseManagerInterface &local_lease_manager,
    ClusterLeaseManagerInterface &cluster_lease_manager,
    IObjectDirectory &object_directory,
    ObjectManagerInterface &object_manager,
    LocalObjectManagerInterface &local_object_manager,
    LeaseDependencyManager &lease_dependency_manager,
    WorkerPoolInterface &worker_pool,
    absl::flat_hash_map<LeaseID, std::shared_ptr<WorkerInterface>> &leased_workers,
    std::shared_ptr<plasma::PlasmaClientInterface> store_client,
    std::unique_ptr<core::experimental::MutableObjectProviderInterface>
        mutable_object_provider,
    std::function<void(const rpc::NodeDeathInfo &)> shutdown_raylet_gracefully,
    AddProcessToCgroupHook add_process_to_system_cgroup_hook,
    std::unique_ptr<CgroupManagerInterface> cgroup_manager,
    std::atomic_bool &shutting_down,
    PlacementGroupResourceManager &placement_group_resource_manager,
    boost::asio::basic_socket_acceptor<local_stream_protocol> acceptor,
    local_stream_socket socket,
    ray::observability::MetricInterface &memory_manager_worker_eviction_total_count,
    ray::observability::MetricInterface
        &node_manager_unexpected_worker_failure_total_count,
    ClockInterface &clock)
    : self_node_id_(self_node_id),
      self_node_name_(std::move(self_node_name)),
      io_service_(io_service),
      gcs_client_(gcs_client),
      shutdown_raylet_gracefully_(std::move(shutdown_raylet_gracefully)),
      worker_pool_(worker_pool),
      client_call_manager_(client_call_manager),
      worker_rpc_pool_(worker_rpc_pool),
      raylet_client_pool_(raylet_client_pool),
      core_worker_subscriber_(core_worker_subscriber),
      object_directory_(object_directory),
      object_manager_(object_manager),
      store_client_(std::move(store_client)),
      mutable_object_provider_(std::move(mutable_object_provider)),
      periodical_runner_(periodical_runner),
      report_resources_period_ms_(config.report_resources_period_ms),
      initial_config_(config),
      lease_dependency_manager_(lease_dependency_manager),
      wait_manager_(/*is_object_local*/
                    [this](const ObjectID &object_id) {
                      return lease_dependency_manager_.CheckObjectLocal(object_id);
                    },
                    /*delay_executor*/
                    [this](std::function<void()> fn, int64_t delay_ms) {
                      RAY_UNUSED(execute_after(io_service_,
                                               std::move(fn),
                                               std::chrono::milliseconds(delay_ms)));
                    }),
      runtime_env_agent_port_(config.runtime_env_agent_port),
      ray_syncer_(io_service_, periodical_runner, self_node_id_.Binary(), 1, 0),
      node_manager_server_("NodeManager",
                           config.node_manager_port,
                           IsLocalhost(config.node_manager_address)),
      local_object_manager_(local_object_manager),
      leased_workers_(leased_workers),
      local_gc_interval_ns_(RayConfig::instance().local_gc_interval_s() * 1e9),
      plasma_store_usage_trigger_gc_threshold_(
          RayConfig::instance().plasma_store_usage_trigger_gc_threshold()),
      local_gc_throttler_(RayConfig::instance().local_gc_min_interval_s() * 1e9, clock),
      global_gc_throttler_(RayConfig::instance().global_gc_min_interval_s() * 1e9, clock),
      memory_manager_worker_eviction_total_count_(
          memory_manager_worker_eviction_total_count),
      node_manager_unexpected_worker_failure_total_count_(
          node_manager_unexpected_worker_failure_total_count),
      cluster_resource_scheduler_(cluster_resource_scheduler),
      local_lease_manager_(local_lease_manager),
      cluster_lease_manager_(cluster_lease_manager),
      record_metrics_period_ms_(config.record_metrics_period_ms),
      placement_group_resource_manager_(placement_group_resource_manager),
      // cgroup_manager_ is declared before all members that reference it, so
      // those members are destroyed first during teardown.
      cgroup_manager_(std::move(cgroup_manager)),
      worker_killing_policy_(WorkerKillingPolicyFactory::Create(
          config.enable_resource_isolation, *cgroup_manager_)),
      add_process_to_system_cgroup_hook_(std::move(add_process_to_system_cgroup_hook)),
      memory_monitors_(MemoryMonitorFactory::Create(CreateKillWorkersCallback(),
                                                    config.enable_resource_isolation,
                                                    *cgroup_manager_)),
      shutting_down_(shutting_down),
      clock_(clock),
      acceptor_(std::move(acceptor)),
      socket_(std::move(socket)) {
  RAY_LOG(INFO).WithField(kLogKeyNodeID, self_node_id_) << "Initializing NodeManager";

  periodical_runner_->RunFnPeriodically(
      [this]() {
        cluster_lease_manager_.ScheduleAndGrantLeases(
            /*try_schedule_infeasible=*/false);
      },
      RayConfig::instance().worker_cap_initial_backoff_delay_ms(),
      "NodeManager.ScheduleAndGrantLeases");

  periodical_runner_->RunFnPeriodically(
      [this]() { CheckForUnexpectedWorkerDisconnects(); },
      RayConfig::instance().raylet_check_for_unexpected_worker_disconnect_interval_ms(),
      "NodeManager.CheckForUnexpectedWorkerDisconnects");

  RAY_CHECK_OK(store_client_->Connect(config.store_socket_name));
  // Run the node manager rpc server.
  node_manager_server_.RegisterService(
      std::make_unique<rpc::NodeManagerGrpcService>(io_service, *this), false);
  // Pass auth token from the RPC server to the syncer service.
  ray_syncer_service_ = std::make_unique<syncer::RaySyncerService>(
      ray_syncer_, ray::rpc::AuthenticationTokenLoader::instance().GetToken());
  node_manager_server_.RegisterService(
      std::make_unique<syncer::RaySyncerGrpcService>(*ray_syncer_service_));
  node_manager_server_.Run();
  // GCS will check the health of the service named with the node id.
  // Fail to setup this will lead to the health check failure.
  node_manager_server_.GetServer().GetHealthCheckService()->SetServingStatus(
      self_node_id_.Hex(), true);
  worker_pool_.SetNodeManagerPort(GetServerPort());

  dashboard_agent_manager_ = CreateDashboardAgentManager(self_node_id, config);
  runtime_env_agent_manager_ = CreateRuntimeEnvAgentManager(self_node_id, config);

  std::tie(metrics_agent_port_, metrics_export_port_, dashboard_agent_listen_port_) =
      WaitForDashboardAgentPorts(self_node_id, config);
  runtime_env_agent_port_ = WaitForRuntimeEnvAgentPort(self_node_id, config);

  auto runtime_env_agent_client = RuntimeEnvAgentClient::Create(
      io_service_,
      config.node_manager_address,
      runtime_env_agent_port_, /*delay_executor=*/
      [this](std::function<void()> task, uint32_t delay_ms) {
        return execute_after(
            io_service_, std::move(task), std::chrono::milliseconds(delay_ms));
      },
      clock_);

  worker_pool_.SetRuntimeEnvAgentClient(std::move(runtime_env_agent_client));
  worker_pool_.Start();
  periodical_runner_->RunFnPeriodically([this]() { GCWorkerFailureReason(); },
                                        RayConfig::instance().task_failure_entry_ttl_ms(),
                                        "NodeManager.GCTaskFailureReason");
  periodical_runner_->RunFnPeriodically(
      [this]() { GCCancelledLeaseTombstones(); },
      RayConfig::instance().cancelled_lease_tombstone_ttl_ms(),
      "NodeManager.GCCancelledLeaseTombstones");
}

void NodeManager::Start(rpc::GcsNodeInfo &&self_node_info) {
  auto register_callback =
      [this,
       object_manager_port = self_node_info.object_manager_port()](const Status &status) {
        RAY_CHECK_OK(status);
        RAY_LOG(INFO) << "Raylet of id, " << self_node_id_
                      << " started. Raylet consists of node_manager and object_manager."
                      << " node_manager address: "
                      << BuildAddress(initial_config_.node_manager_address,
                                      initial_config_.node_manager_port)
                      << " object_manager address: "
                      << BuildAddress(initial_config_.node_manager_address,
                                      object_manager_port)
                      << " hostname: " << boost::asio::ip::host_name();
        this->RegisterGcs();
      };
  gcs_client_.Nodes().RegisterSelf(std::move(self_node_info), register_callback);

  acceptor_.async_accept(
      socket_,
      boost::bind(&NodeManager::HandleAccept, this, boost::asio::placeholders::error));
}

void NodeManager::RegisterGcs() {
  auto on_node_change = [this](const NodeID &node_id,
                               const rpc::GcsNodeAddressAndLiveness &data) {
    if (data.state() == GcsNodeInfo::ALIVE) {
      NodeAdded(data);
    } else {
      RAY_CHECK(data.state() == GcsNodeInfo::DEAD);
      NodeRemoved(node_id);
    }
  };

  // If the node resource message is received first and then the node message is
  // received, ForwardTask will throw exception, because it can't get node info.
  auto on_node_change_subscribe_done = [this](Status status) {
    RAY_CHECK_OK(status);

    // RESOURCE_VIEW is used to synchronize available resources across Raylets.
    //
    // LocalResourceManager::CreateSyncMessage will be called periodically to collect
    // the local Raylet's usage to broadcast to others (via the GCS). The updates are
    // versioned inside of `LocalResourceManager` to avoid unnecessary broadcasts.
    //
    // NodeManager::ConsumeSyncMessages will be called when a sync message containing
    // other Raylets' resource usage is received.
    ray_syncer_.Register(
        /* message_type */ syncer::MessageType::RESOURCE_VIEW,
        /* reporter */ &cluster_resource_scheduler_.GetLocalResourceManager(),
        /* receiver */ this,
        /* pull_from_reporter_interval_ms */
        report_resources_period_ms_);

    // COMMANDS is used only to broadcast a global request to call the Python garbage
    // collector on all Raylets when the cluster is under memory pressure.
    //
    // Periodic collection is disabled, so this command is only broadcasted via
    // `BroadcastMessageIfNewVersion` (which will call NodeManager::CreateSyncMessage).
    //
    // NodeManager::ConsumeSyncMessages is called to execute the GC command from other
    // Raylets.
    ray_syncer_.Register(
        /* message_type */ syncer::MessageType::COMMANDS,
        /* reporter */ this,
        /* receiver */ this,
        /* pull_from_reporter_interval_ms */ 0);

    auto gcs_channel = gcs_client_.GetGcsRpcClient().GetChannel();
    ray_syncer_.Connect(kGCSNodeID.Binary(), gcs_channel);
    periodical_runner_->RunFnPeriodically(
        [this] { TriggerLocalOrGlobalGCIfNeeded(); },
        RayConfig::instance().raylet_check_gc_period_milliseconds(),
        "NodeManager.CheckGC");
  };

  // Register a callback to monitor new nodes and a callback to monitor removed nodes.
  gcs_client_.Nodes().AsyncSubscribeToNodeAddressAndLivenessChange(
      std::move(on_node_change), std::move(on_node_change_subscribe_done));

  // Subscribe to all unexpected failure notifications from the local and
  // remote raylets. Note that this does not include workers that failed due to
  // node failure. These workers can be identified by comparing the node_id
  // in their rpc::Address to the ID of a failed raylet.
  const auto &worker_failure_handler =
      [this](const rpc::WorkerDeltaData &worker_failure_data) {
        HandleUnexpectedWorkerFailure(
            WorkerID::FromBinary(worker_failure_data.worker_id()));
      };
  gcs_client_.Workers().AsyncSubscribeToWorkerFailures(worker_failure_handler, nullptr);

  // Subscribe to job updates.
  const auto job_subscribe_handler = [this](const JobID &job_id,
                                            const JobTableData &job_data) {
    // HandleJobStarted is idempotent so it's ok to call it again when the job
    // finishes. We always need to call `HandleJobStarted` even when a job has
    // finished, because we may have missed the started event (for example,
    // because the node wasn't up when the job started). JobStarted +
    // JobFinished events both need to be processed because we need to persist
    // the job config of dead jobs in order for detached actors to function
    // properly.
    HandleJobStarted(job_id, job_data);
    if (job_data.is_dead()) {
      HandleJobFinished(job_id, job_data);
    }
  };
  gcs_client_.Jobs().AsyncSubscribeAll(job_subscribe_handler, nullptr);

  periodical_runner_->RunFnPeriodically(
      [this] {
        DumpDebugState();
        WarnAndGCStuckActors();
      },
      RayConfig::instance().debug_dump_period_milliseconds(),
      "NodeManager.deadline_timer.debug_state_dump");
  last_metrics_recorded_at_ = clock_.SteadyNow();
  periodical_runner_->RunFnPeriodically([this] { RecordMetrics(); },
                                        record_metrics_period_ms_,
                                        "NodeManager.deadline_timer.record_metrics");
  if (RayConfig::instance().free_objects_period_milliseconds() > 0) {
    periodical_runner_->RunFnPeriodically(
        [this] { local_object_manager_.FlushFreeObjects(); },
        RayConfig::instance().free_objects_period_milliseconds(),
        "NodeManager.deadline_timer.flush_free_objects");
    if (RayConfig::instance().object_spilling_config().empty()) {
      RAY_LOG(INFO) << "Object spilling is disabled because spilling config is "
                    << "unspecified";
    } else {
      periodical_runner_->RunFnPeriodically(
          [this] { SpillIfOverPrimaryObjectsThreshold(); },
          RayConfig::instance().free_objects_period_milliseconds(),
          "NodeManager.deadline_timer.spill_objects_when_over_threshold");
    }
  }
  /// If periodic asio stats print is enabled, it will print it.
  const auto event_stats_print_interval_ms =
      RayConfig::instance().event_stats_print_interval_ms();
  if (event_stats_print_interval_ms != -1 && RayConfig::instance().event_stats()) {
    periodical_runner_->RunFnPeriodically(
        [this] {
          std::stringstream debug_msg;
          debug_msg << DebugString() << "\n\n";
          RAY_LOG(INFO) << PrependToEachLine(debug_msg.str(), "[state-dump] ");
          ReportWorkerOomKillStats();
        },
        event_stats_print_interval_ms,
        "NodeManager.deadline_timer.print_event_loop_stats");
  }
  // Raylet periodically check whether it's alive in GCS.
  // For failure cases, GCS might think this raylet dead, but this
  // raylet still think it's alive. This could happen when the cluster setup is wrong,
  // for example, there is data loss in the DB.
  periodical_runner_->RunFnPeriodically(
      [this] {
        // Flag to see whether a request is running.
        static bool checking = false;
        if (checking) {
          return;
        }
        checking = true;
        gcs_client_.Nodes().AsyncCheckAlive(
            {self_node_id_},
            /* timeout_ms = */ 30000,
            // capture checking ptr here because vs17 fail to compile
            [this, checking_ptr = &checking](const auto &status,
                                             const auto &alive_vec) mutable {
              bool alive = alive_vec[0];
              if ((status.ok() && !alive)) {
                // GCS think this raylet is dead. Fail the node
                RAY_LOG(FATAL)
                    << "GCS consider this node to be dead. This may happen when "
                    << "GCS is not backed by a DB and restarted or there is data loss "
                    << "in the DB.";
              } else if (status.IsUnauthenticated()) {
                RAY_LOG(FATAL)
                    << "GCS returned an authentication error. This may happen when "
                    << "GCS is not backed by a DB and restarted or there is data loss "
                    << "in the DB. Local cluster ID: " << gcs_client_.GetClusterId();
              }
              *checking_ptr = false;
            });
      },
      RayConfig::instance().raylet_liveness_self_check_interval_ms(),
      "NodeManager.GcsCheckAlive");
}

void NodeManager::HandleAccept(const boost::system::error_code &error) {
  if (!error) {
    ConnectionErrorHandler error_handler =
        [this](const std::shared_ptr<ClientConnection> &client,
               const boost::system::error_code &err) {
          this->HandleClientConnectionError(client, err);
        };

    MessageHandler message_handler = [this](
                                         const std::shared_ptr<ClientConnection> &client,
                                         int64_t message_type,
                                         const std::vector<uint8_t> &message) {
      this->ProcessClientMessage(client, message_type, message.data());
    };

    // Accept a new local client and dispatch it to the node manager.
    auto conn = ClientConnection::Create(message_handler,
                                         error_handler,
                                         std::move(socket_),
                                         "worker",
                                         node_manager_message_enum);

    // Begin processing messages. The message handler above is expected to call this to
    // continue processing messages.
    conn->ProcessMessages();
  } else {
    RAY_LOG(ERROR) << "Raylet failed to accept new connection: " << error.message();
    if (error == boost::asio::error::operation_aborted) {
      // The server is being destroyed. Don't continue accepting connections.
      return;
    }
  };

  // We're ready to accept another client.
  acceptor_.async_accept(
      socket_,
      boost::bind(&NodeManager::HandleAccept, this, boost::asio::placeholders::error));
}

void NodeManager::DestroyWorker(std::shared_ptr<WorkerInterface> worker,
                                rpc::WorkerExitType disconnect_type,
                                const std::string &disconnect_detail,
                                bool force,
                                std::optional<int64_t> memory_used_bytes_at_death) {
  // We should disconnect the client first. Otherwise, we'll remove bundle resources
  // before actual resources are returned. Subsequent disconnect request that comes
  // due to worker dead will be ignored.
  DisconnectClient(worker->Connection(),
                   /*graceful=*/false,
                   disconnect_type,
                   disconnect_detail,
                   /*creation_task_exception=*/nullptr,
                   memory_used_bytes_at_death);
  worker->KillAsync(io_service_, force);
  if (disconnect_type == rpc::WorkerExitType::SYSTEM_ERROR) {
    number_workers_killed_++;
  } else if (disconnect_type == rpc::WorkerExitType::NODE_OUT_OF_MEMORY) {
    number_workers_killed_by_oom_++;
  }
}

void NodeManager::HandleJobStarted(const JobID &job_id, const JobTableData &job_data) {
  RAY_LOG(DEBUG).WithField(job_id)
      << "HandleJobStarted Driver pid " << job_data.driver_pid()
      << " is dead: " << job_data.is_dead()
      << " driver address: " << job_data.driver_address().ip_address();
  worker_pool_.HandleJobStarted(job_id, job_data.config());
  // Leases of this job may already arrived but failed to pop a worker because the job
  // config is not local yet. So we trigger granting again here to try to
  // reschedule these leases.
  cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/false);
}

void NodeManager::HandleJobFinished(const JobID &job_id, const JobTableData &job_data) {
  RAY_LOG(DEBUG).WithField(job_id) << "HandleJobFinished";
  RAY_CHECK(job_data.is_dead());
  // Force kill all the worker processes belonging to the finished job
  // so that no worker processes is leaked.
  for (const auto &pair : leased_workers_) {
    auto &worker = pair.second;
    RAY_CHECK(!worker->GetAssignedJobId().IsNil());
    if (worker->GetRootDetachedActorId().IsNil() &&
        (worker->GetAssignedJobId() == job_id)) {
      // Don't kill worker processes belonging to the detached actor
      // since those are expected to outlive the job.
      RAY_LOG(INFO).WithField(worker->WorkerId()).WithField(job_id)
          << "Killing leased worker because its job finished.";
      rpc::ExitRequest request;
      request.set_force_exit(true);
      worker->rpc_client()->Exit(
          request, [this, worker](const ray::Status &status, const rpc::ExitReply &r) {
            if (!status.ok()) {
              RAY_LOG(WARNING).WithField(worker->WorkerId())
                  << "Failed to send exit request to worker "
                  << ": " << status.ToString() << ". Killing it using SIGKILL instead.";
              // Just kill-9 as a last resort.
              worker->KillAsync(io_service_, /* force */ true);
            }
          });
    }
  }
  worker_pool_.HandleJobFinished(job_id);
}

// TODO(edoakes): the connection management and logic to destroy a worker should live
// inside of the WorkerPool. We also need to unify the destruction paths between
// DestroyWorker, and DisconnectWorker.
void NodeManager::CheckForUnexpectedWorkerDisconnects() {
  std::vector<std::shared_ptr<ClientConnection>> all_connections;
  std::vector<std::shared_ptr<WorkerInterface>> all_workers =
      worker_pool_.GetAllRegisteredWorkers();
  all_connections.reserve(all_workers.size());
  for (const auto &worker : all_workers) {
    all_connections.push_back(worker->Connection());
  }
  for (const auto &driver : worker_pool_.GetAllRegisteredDrivers()) {
    all_workers.push_back(driver);
    all_connections.push_back(driver->Connection());
  }

  RAY_CHECK_EQ(all_connections.size(), all_workers.size());

  // Check if there are any unexpected disconnects on the worker socket connections.
  // This will close the connection without processing remaining messages.
  std::vector<bool> disconnects = CheckForClientDisconnects(all_connections);
  for (size_t i = 0; i < disconnects.size(); i++) {
    if (disconnects[i]) {
      std::string msg = "Worker connection closed unexpectedly.";
      RAY_LOG(DEBUG).WithField(all_workers[i]->WorkerId()) << msg;
      DestroyWorker(all_workers[i], rpc::WorkerExitType::SYSTEM_ERROR, msg);
    }
  }
}

void NodeManager::HandleReleaseUnusedBundles(rpc::ReleaseUnusedBundlesRequest request,
                                             rpc::ReleaseUnusedBundlesReply *reply,
                                             rpc::SendReplyCallback send_reply_callback) {
  RAY_LOG(DEBUG) << "Releasing unused bundles.";
  std::unordered_set<BundleID, pair_hash> in_use_bundles;
  for (int index = 0; index < request.bundles_in_use_size(); ++index) {
    const auto &bundle_id = request.bundles_in_use(index).bundle_id();
    in_use_bundles.emplace(PlacementGroupID::FromBinary(bundle_id.placement_group_id()),
                           bundle_id.bundle_index());
    // Add -1 one to the in_use_bundles. It's ok to add it more than one times since
    // it's a set.
    in_use_bundles.emplace(PlacementGroupID::FromBinary(bundle_id.placement_group_id()),
                           -1);
  }

  // Cancel lease requests that are waiting for workers
  // to free the acquired pg bundle resources
  // so that pg bundle can be returned.
  local_lease_manager_.CancelLeases(
      [&](const std::shared_ptr<internal::Work> &work) {
        const auto bundle_id =
            work->lease_.GetLeaseSpecification().PlacementGroupBundleId();
        return !bundle_id.first.IsNil() && (0 == in_use_bundles.count(bundle_id)) &&
               (work->GetState() == internal::WorkStatus::WAITING_FOR_WORKER);
      },
      rpc::RequestWorkerLeaseReply::SCHEDULING_CANCELLED_INTENDED,
      "The lease request is cancelled because it uses placement group bundles that are "
      "not "
      "registered to GCS. It can happen upon GCS restart.");

  // Kill all workers that are currently associated with the unused bundles.
  // NOTE: We can't traverse directly with `leased_workers_`, because `DestroyWorker`
  // will delete the element of `leased_workers_`. So we need to filter out
  // `workers_associated_with_unused_bundles` separately.
  std::vector<std::shared_ptr<WorkerInterface>> workers_associated_with_unused_bundles;
  for (const auto &worker_it : leased_workers_) {
    auto &worker = worker_it.second;
    const auto &bundle_id = worker->GetBundleId();
    // We need to filter out the workers used by placement group.
    if (!bundle_id.first.IsNil() && 0 == in_use_bundles.count(bundle_id)) {
      workers_associated_with_unused_bundles.emplace_back(worker);
    }
  }

  for (const auto &worker : workers_associated_with_unused_bundles) {
    RAY_LOG(DEBUG)
            .WithField(worker->GetBundleId().first)
            .WithField(worker->GetGrantedLeaseId())
            .WithField(worker->GetActorId())
            .WithField(worker->WorkerId())
        << "Destroying worker since its bundle was unused, bundle index: "
        << worker->GetBundleId().second;
    DestroyWorker(worker,
                  rpc::WorkerExitType::INTENDED_SYSTEM_EXIT,
                  "Worker exits because it uses placement group bundles that are not "
                  "registered to GCS. It can happen upon GCS restart.");
  }

  // Return unused bundle resources.
  placement_group_resource_manager_.ReturnUnusedBundle(in_use_bundles);

  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleGetObjectsInfo(rpc::GetObjectsInfoRequest request,
                                       rpc::GetObjectsInfoReply *reply,
                                       rpc::SendReplyCallback send_reply_callback) {
  RAY_LOG(DEBUG) << "Received a HandleGetObjectsInfo request";
  auto total = std::make_shared<int>(0);
  auto count = std::make_shared<int>(0);
  auto limit = request.has_limit() ? request.limit() : -1;

  // Each worker query will have limit as well.
  // At the end there will be limit * num_workers entries returned at max.
  QueryAllWorkerStates(
      /*on_replied*/
      [reply, total, count, limit](const ray::Status &status,
                                   const rpc::GetCoreWorkerStatsReply &r) {
        *total += r.core_worker_stats().objects_total();
        if (limit != -1 && *count >= limit) {
          return;
        }
        // Currently, instead of counting object one by one, we add all object refs
        // returned. This means there can be overflow. TODO(sang): Fix it after
        // refactoring this code path.
        *count += r.core_worker_stats().object_refs_size();
        if (status.ok()) {
          reply->add_core_workers_stats()->MergeFrom(r.core_worker_stats());
        } else {
          RAY_LOG(INFO) << "Failed to query object information from a worker.";
        }
      },
      send_reply_callback,
      /*include_memory_info*/ true,
      /*include_task_info*/ false,
      /*limit*/ limit,
      /*on_all_replied*/ [total, reply]() { reply->set_total(*total); });
}

void NodeManager::HandleGetWorkerFailureCause(
    rpc::GetWorkerFailureCauseRequest request,
    rpc::GetWorkerFailureCauseReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  const LeaseID lease_id = LeaseID::FromBinary(request.lease_id());
  RAY_LOG(DEBUG) << "Received a HandleGetWorkerFailureCause request for lease "
                 << lease_id;

  auto it = worker_failure_reasons_.find(lease_id);
  if (it != worker_failure_reasons_.end()) {
    RAY_LOG(DEBUG) << "lease " << lease_id << " has failure reason "
                   << ray::gcs::RayErrorInfoToString(it->second.ray_error_info_)
                   << ", fail immediately: " << !it->second.should_retry_;
    reply->mutable_failure_cause()->CopyFrom(it->second.ray_error_info_);
    reply->set_fail_task_immediately(!it->second.should_retry_);
  } else {
    RAY_LOG(INFO) << "didn't find failure cause for lease " << lease_id;
  }

  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleRegisterMutableObject(
    rpc::RegisterMutableObjectRequest request,
    rpc::RegisterMutableObjectReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  ObjectID writer_object_id = ObjectID::FromBinary(request.writer_object_id());
  int64_t num_readers = request.num_readers();
  ObjectID reader_object_id = ObjectID::FromBinary(request.reader_object_id());

  mutable_object_provider_->HandleRegisterMutableObject(
      writer_object_id, num_readers, reader_object_id);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandlePushMutableObject(rpc::PushMutableObjectRequest request,
                                          rpc::PushMutableObjectReply *reply,
                                          rpc::SendReplyCallback send_reply_callback) {
  mutable_object_provider_->HandlePushMutableObject(request, reply);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::QueryAllWorkerStates(
    const std::function<void(const ray::Status &, const rpc::GetCoreWorkerStatsReply &)>
        &on_replied,
    rpc::SendReplyCallback &send_reply_callback,
    bool include_memory_info,
    bool include_task_info,
    int64_t limit,
    const std::function<void()> &on_all_replied) {
  auto all_workers = worker_pool_.GetAllRegisteredWorkers(/* filter_dead_workers */ true,
                                                          /*filter_io_workers*/ true);
  for (auto &driver :
       worker_pool_.GetAllRegisteredDrivers(/* filter_dead_driver */ true)) {
    all_workers.push_back(driver);
  }

  if (all_workers.empty()) {
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }

  // Sort workers for the consistent ordering.
  auto sort_func = [](const auto &worker_a, const auto &worker_b) {
    // Prioritize drivers over workers. It is because drivers usually have data users
    // care more. Note the enum values Driver == 1, Worker == 0.
    return (worker_a->GetWorkerType() > worker_b->GetWorkerType())
           // If the worker type is the same, order it based on pid (just for consistent
           // ordering).
           || ((worker_a->GetWorkerType() == worker_b->GetWorkerType()) &&
               (worker_a->GetProcess().GetId() < worker_b->GetProcess().GetId()));
  };
  std::sort(all_workers.begin(), all_workers.end(), sort_func);

  // Query all workers.
  auto rpc_replied = std::make_shared<size_t>(0);
  auto num_workers = all_workers.size();
  bool all_dead = true;
  for (const auto &worker : all_workers) {
    if (worker->IsDead()) {
      *rpc_replied += 1;
      continue;
    }
    all_dead = false;
    rpc::GetCoreWorkerStatsRequest request;
    request.set_intended_worker_id(worker->WorkerId().Binary());
    request.set_include_memory_info(include_memory_info);
    request.set_include_task_info(include_task_info);
    request.set_limit(limit);
    // TODO(sang): Add timeout to the RPC call.
    worker->rpc_client()->GetCoreWorkerStats(
        request,
        [num_workers, rpc_replied, send_reply_callback, on_replied, on_all_replied](
            const ray::Status &status, const rpc::GetCoreWorkerStatsReply &r) {
          *rpc_replied += 1;
          on_replied(status, r);
          if (*rpc_replied == num_workers) {
            if (on_all_replied) {
              on_all_replied();
            }
            send_reply_callback(Status::OK(), nullptr, nullptr);
          }
        });
  }
  if (all_dead) {
    send_reply_callback(Status::OK(), nullptr, nullptr);
  }
}

// This warns users that there could be an actor handle cycle and actors thus can't be
// recycled. Note that this can print false positive messages e.g., there are many
// actors taking up resources for a long time.
void NodeManager::WarnAndGCStuckActors() {
  int pending_actor_creations = 0;
  int pending_leases = 0;

  if (!worker_pool_.AllAliveWorkersAreActors()) {
    resource_deadlock_warned_ = 0;
    return;
  }

  auto exemplar = cluster_lease_manager_.AnyPendingLeasesForResourceAcquisition(
      &pending_actor_creations, &pending_leases);
  // Check if any leases are blocked on resource acquisition.
  if (exemplar == nullptr) {
    // No pending leases, no need to warn.
    resource_deadlock_warned_ = 0;
    return;
  }

  // Push an warning to the driver that a lease is blocked trying to acquire resources.
  // To avoid spurious triggers, only take action starting with the second time.
  // case resource_deadlock_warned_:  0 => first time, don't do anything yet
  // case resource_deadlock_warned_:  1 => second time, print a warning
  // case resource_deadlock_warned_: >1 => global gc but don't print any warnings
  if (resource_deadlock_warned_++ > 0) {
    // Actor references may be caught in cycles, preventing them from being deleted.
    // Set should global gc to hopefully free up resource slots.
    SetShouldGlobalGC();

    // Suppress duplicates warning messages.
    if (resource_deadlock_warned_ > 2) {
      return;
    }

    RAY_LOG(WARNING)
        << "The lease with ID " << exemplar->GetLeaseSpecification().LeaseId()
        << " cannot be scheduled right now. You can ignore this message if this "
        << "Ray cluster is expected to auto-scale or if you specified a "
        << "runtime_env for this actor or lease, which may take time to install.  "
        << "Otherwise, this is likely due to all cluster resources being claimed "
        << "by actors. To resolve the issue, consider creating fewer actors or "
        << "increasing the resources available to this Ray cluster.\n"
        << "Required resources for this lease: "
        << exemplar->GetLeaseSpecification().GetRequiredPlacementResources().DebugString()
        << "\n"
        << "Available resources on this node: "
        << cluster_resource_scheduler_.GetClusterResourceManager()
               .GetNodeResourceViewString(scheduling::NodeID(self_node_id_.Binary()))
        << " In total there are " << pending_leases << " pending leases and "
        << pending_actor_creations << " pending actors on this node.";
    RAY_LOG_EVERY_MS(WARNING, 10 * 1000) << cluster_lease_manager_.DebugStr();
  }
  // Try scheduling leases. Without this, if there's no more leases coming in,
  // deadlocked leases are never be scheduled.
  cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/false);
}

void NodeManager::NodeAdded(const rpc::GcsNodeAddressAndLiveness &node_info) {
  const NodeID node_id = NodeID::FromBinary(node_info.node_id());

  RAY_LOG(DEBUG).WithField(node_id) << "[NodeAdded] Received callback from node id ";
  if (node_id == self_node_id_) {
    return;
  }

  // Store address of the new node manager for rpc requests.
  remote_node_manager_addresses_[node_id] =
      std::make_pair(node_info.node_manager_address(), node_info.node_manager_port());

  // Update the resource view if a new message has been sent.
  if (auto sync_msg = ray_syncer_.GetSyncMessage(node_id.Binary(),
                                                 syncer::MessageType::RESOURCE_VIEW)) {
    ApplyResourceViewSyncMessages({sync_msg}, /*feasibility_changed=*/nullptr);
  }
  // Even if a cached RESOURCE_VIEW was already applied before NodeAdded (so
  // total/labels did not change), IsNodeAlive flipped false -> true and
  // previously infeasible leases may now be feasible.
  if (cluster_resource_scheduler_.GetClusterResourceManager().HasNode(
          scheduling::NodeID(node_id.Binary()))) {
    cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/true);
  }
}

void NodeManager::NodeRemoved(const NodeID &node_id) {
  RAY_LOG(DEBUG).WithField(node_id) << "[NodeRemoved] Received callback from node id ";

  if (node_id == self_node_id_) {
    if (!shutting_down_) {
      std::ostringstream error_message;
      error_message
          << "[Timeout] Exiting because this node manager has mistakenly been marked "
             "as dead by the GCS: GCS failed to check the health of this node for "
          << RayConfig::instance().health_check_failure_threshold() << " times."
          << " This is likely because the machine or raylet has become overloaded.";
      RAY_EVENT(FATAL, "RAYLET_MARKED_DEAD").WithField("node_id", self_node_id_.Hex())
          << error_message.str();
      RAY_LOG(FATAL) << error_message.str();
    } else {
      // No-op since this node is already shutting down, and GCS already knows.
      RAY_LOG(INFO).WithField(node_id)
          << "Node is marked as dead by GCS as it's already shutting down.";
      return;
    }
  }

  failed_nodes_cache_.insert(node_id);

  cluster_lease_manager_.CancelAllLeasesOwnedBy(node_id);

  raylet_client_pool_.Disconnect(node_id);
  worker_rpc_pool_.Disconnect(node_id);

  // Clean up workers that were owned by processes that were on the failed
  // node.
  for (const auto &[_, worker] : leased_workers_) {
    const auto owner_node_id = NodeID::FromBinary(worker->GetOwnerAddress().node_id());
    RAY_CHECK(!owner_node_id.IsNil());
    if (worker->IsDetachedActor() || owner_node_id != node_id) {
      continue;
    }
    // If the leased worker's owner was on the failed node, then kill the leased
    // worker.
    RAY_LOG(INFO).WithField(worker->WorkerId()).WithField(owner_node_id)
        << "Killing leased worker because its owner's node died.";
    worker->KillAsync(io_service_);
  }

  // Below, when we remove node_id from all of these data structures, we could
  // check that it is actually removed, or log a warning otherwise, but that may
  // not be necessary.
  // Remove the node from the resource map.
  if (!cluster_resource_scheduler_.GetClusterResourceManager().RemoveNode(
          scheduling::NodeID(node_id.Binary()))) {
    RAY_LOG(DEBUG).WithField(node_id)
        << "Received NodeRemoved callback for an unknown node.";
  }

  // Remove the node manager address.
  const auto node_entry = remote_node_manager_addresses_.find(node_id);
  if (node_entry != remote_node_manager_addresses_.end()) {
    remote_node_manager_addresses_.erase(node_entry);
  }

  // Notify the object directory that the node has been removed so that it
  // can remove it from any cached locations.
  object_directory_.HandleNodeRemoved(node_id);
  object_manager_.HandleNodeRemoved(node_id);

  // LocalObjectManager has spilled + pinned copies; ObjectManager has
  // secondary + pinned copies. Dedupe the pinned overlap.
  absl::flat_hash_set<ObjectID> ids;
  for (const auto &id : local_object_manager_.GetLocalObjectsOwnedByOwnersOn(node_id)) {
    ids.insert(id);
  }
  for (const auto &id : object_manager_.GetLocalObjectsOwnedByOwnersOn(node_id)) {
    ids.insert(id);
  }
  FreeLocalObjects(std::vector<ObjectID>(ids.begin(), ids.end()));
}

void NodeManager::HandleUnexpectedWorkerFailure(const WorkerID &worker_id) {
  RAY_CHECK(!worker_id.IsNil());
  RAY_LOG(DEBUG).WithField(worker_id) << "Worker failed";
  failed_workers_cache_.insert(worker_id);

  cluster_lease_manager_.CancelAllLeasesOwnedBy(worker_id);

  for (const auto &[_, worker] : leased_workers_) {
    const auto owner_worker_id =
        WorkerID::FromBinary(worker->GetOwnerAddress().worker_id());
    RAY_CHECK(!owner_worker_id.IsNil());
    if (worker->IsDetachedActor() || owner_worker_id != worker_id) {
      continue;
    }
    // If the failed worker was a leased worker's owner, then kill the leased worker.
    RAY_LOG(INFO)
            .WithField(worker->WorkerId())
            .WithField("owner_worker_id", owner_worker_id)
        << "Killing leased worker because its owner died.";
    worker->KillAsync(io_service_);
  }

  // LocalObjectManager has spilled + pinned copies; ObjectManager has
  // secondary + pinned copies. Dedupe the pinned overlap.
  absl::flat_hash_set<ObjectID> ids;
  for (const auto &id : local_object_manager_.GetLocalObjectsOwnedBy(worker_id)) {
    ids.insert(id);
  }
  for (const auto &id : object_manager_.GetLocalObjectsOwnedBy(worker_id)) {
    ids.insert(id);
  }
  RAY_LOG(DEBUG) << "Freeing local objects on worker failure. Objects to be freed: "
                 << debug_string(ids);
  FreeLocalObjects(std::vector<ObjectID>(ids.begin(), ids.end()));
}

bool NodeManager::ResourceCreateUpdated(const NodeID &node_id,
                                        const ResourceRequest &createUpdatedResources) {
  RAY_LOG(DEBUG).WithField(node_id)
      << "[ResourceCreateUpdated] received callback from node with created or updated "
         "resources: "
      << createUpdatedResources.DebugString()
      << ". Updating resource map. skip=" << (node_id == self_node_id_);

  // Skip updating local node since local node always has the latest information.
  // Updating local node could result in a inconsistence view in cluster resource
  // scheduler which could make task hang.
  if (node_id == self_node_id_) {
    return false;
  }

  bool capacity_updated = false;
  for (const auto &resource_id : createUpdatedResources.ResourceIds()) {
    if (cluster_resource_scheduler_.GetClusterResourceManager().UpdateResourceCapacity(
            scheduling::NodeID(node_id.Binary()),
            resource_id,
            createUpdatedResources.Get(resource_id))) {
      capacity_updated = true;
    }
  }
  RAY_LOG(DEBUG) << "[ResourceCreateUpdated] Updated cluster_resource_map, changed="
                 << capacity_updated;
  return capacity_updated;
}

void NodeManager::HandleNotifyGCSRestart(rpc::NotifyGCSRestartRequest request,
                                         rpc::NotifyGCSRestartReply *reply,
                                         rpc::SendReplyCallback send_reply_callback) {
  RAY_LOG(INFO)
      << "The GCS has restarted. Resubscribing to pubsub and notifying local workers.";
  // When GCS restarts, it'll notify raylet to do some initialization work
  // (resubscribing). Raylet will also notify all workers to do this job. Workers are
  // registered to raylet first (blocking call) and then connect to GCS, so there is no
  // race condition here.
  gcs_client_.AsyncResubscribe();
  auto workers = worker_pool_.GetAllRegisteredWorkers(/* filter_dead_workers */ true);
  for (const auto &worker : workers) {
    worker->AsyncNotifyGCSRestart();
  }
  auto drivers = worker_pool_.GetAllRegisteredDrivers(/* filter_dead_drivers */ true);
  for (const auto &driver : drivers) {
    driver->AsyncNotifyGCSRestart();
  }
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

bool NodeManager::UpdateResourceUsage(
    const NodeID &node_id,
    const syncer::ResourceViewSyncMessage &resource_view_sync_message) {
  if (!cluster_resource_scheduler_.GetClusterResourceManager().UpdateNode(
          scheduling::NodeID(node_id.Binary()), resource_view_sync_message)) {
    RAY_LOG(INFO).WithField(node_id)
        << "[UpdateResourceUsage]: received resource usage from unknown node.";
    return false;
  }

  return true;
}

void NodeManager::HandleClientConnectionError(
    const std::shared_ptr<ClientConnection> &client,
    const boost::system::error_code &error) {
  std::string err_msg = absl::StrCat(
      "Worker unexpectedly exits with a connection error code ",
      error.value(),
      ". ",
      error.message(),
      ". Some common causes include: (1) the process was killed by the OOM killer "
      "due to high memory usage, (2) ray stop --force was called, or (3) the worker "
      "crashed unexpectedly due to SIGSEGV or another unexpected error. "
      "If the process was killed by the kernel OOM killer (verifiable by "
      "checking for OOM in dmesg of the OOMing node), ");
  if (initial_config_.enable_resource_isolation) {
    absl::StrAppend(&err_msg,
                    "the system processes may be occupying more memory than what's "
                    "reserved for them. "
                    "Please consider passing a higher system reserved memory value via "
                    "--system-reserved-memory "
                    "in resource isolation mode.");
  } else {
    absl::StrAppend(
        &err_msg,
        "consider enabling resource isolation via --enable-resource-isolation "
        "to prevent node deaths by resource contention and significant loss of "
        "progress by uninformed kernel OOM killing.");
  }

  // Disconnect the client and don't process more messages.
  DisconnectClient(
      client, /*graceful=*/false, ray::rpc::WorkerExitType::SYSTEM_ERROR, err_msg);
}

void NodeManager::ProcessClientMessage(const std::shared_ptr<ClientConnection> &client,
                                       int64_t message_type,
                                       const uint8_t *message_data) {
  auto registered_worker = worker_pool_.GetRegisteredWorker(client);
  auto message_type_value = static_cast<protocol::MessageType>(message_type);
  RAY_LOG(DEBUG) << "[Worker] Message "
                 << protocol::EnumNameMessageType(message_type_value) << "("
                 << message_type << ") from worker with PID "
                 << (registered_worker
                         ? std::to_string(registered_worker->GetProcess().GetId())
                         : "nil");

  if (registered_worker && registered_worker->IsDead()) {
    // For a worker that is marked as dead (because the job has died already),
    // all the messages are ignored except DisconnectClient.
    if (message_type_value != protocol::MessageType::DisconnectClientRequest) {
      // Listen for more messages.
      client->ProcessMessages();
      return;
    }
  }

  switch (message_type_value) {
  case protocol::MessageType::RegisterClientRequest: {
    ProcessRegisterClientRequestMessage(client, message_data);
  } break;
  case ray::protocol::MessageType::AnnounceWorkerPort: {
    ProcessAnnounceWorkerPortMessage(client, message_data);
  } break;
  case protocol::MessageType::ActorCreationTaskDone: {
    if (registered_worker) {
      // Worker may send this message after it was disconnected.
      HandleWorkerAvailable(registered_worker);
    }
  } break;
  case protocol::MessageType::DisconnectClientRequest: {
    ProcessDisconnectClientMessage(client, message_data);
    // We don't need to receive future messages from this client,
    // because it's already disconnected.
    return;
  } break;
  case protocol::MessageType::AsyncGetObjectsRequest: {
    HandleAsyncGetObjectsRequest(client, message_data);
  } break;
  case protocol::MessageType::NotifyWorkerBlocked: {
    HandleNotifyWorkerBlocked(registered_worker);
  } break;
  case protocol::MessageType::NotifyWorkerUnblocked: {
    HandleNotifyWorkerUnblocked(registered_worker);
  } break;
  case protocol::MessageType::CancelGetRequest: {
    CancelGetRequest(client, message_data);
  } break;
  case protocol::MessageType::WaitRequest: {
    ProcessWaitRequestMessage(client, message_data);
  } break;
  case protocol::MessageType::WaitForActorCallArgsRequest: {
    ProcessWaitForActorCallArgsRequestMessage(client, message_data);
  } break;
  case protocol::MessageType::PushErrorRequest: {
    ProcessPushErrorRequestMessage(message_data);
  } break;
  case protocol::MessageType::FreeObjectsInObjectStoreRequest: {
    auto message = flatbuffers::GetRoot<protocol::FreeObjectsRequest>(message_data);
    auto object_ids = FlatbufferToObjectIds(*message->object_ids());
    // Clean up objects from the object store.
    object_manager_.FreeObjects(object_ids);
  } break;
  case protocol::MessageType::SubscribePlasmaReady: {
    ProcessSubscribePlasmaReady(client, message_data);
  } break;
  default:
    RAY_LOG(FATAL) << "Received unexpected message type " << message_type;
  }

  // Listen for more messages.
  client->ProcessMessages();
}

void NodeManager::ProcessRegisterClientRequestMessage(
    const std::shared_ptr<ClientConnection> &client, const uint8_t *message_data) {
  auto *message = flatbuffers::GetRoot<protocol::RegisterClientRequest>(message_data);
  RAY_UNUSED(ProcessRegisterClientRequestMessageImpl(client, message));
}

Status NodeManager::ProcessRegisterClientRequestMessageImpl(
    const std::shared_ptr<ClientConnection> &client,
    const ray::protocol::RegisterClientRequest *message) {
  client->Register();

  Language language = static_cast<Language>(message->language());
  const JobID job_id = JobID::FromBinary(message->job_id()->str());
  const int runtime_env_hash = static_cast<int>(message->runtime_env_hash());
  WorkerID worker_id = WorkerID::FromBinary(message->worker_id()->str());
  pid_t pid = message->worker_pid();
  std::string worker_ip_address = message->ip_address()->str();
  // TODO(suquark): Use `WorkerType` in `common.proto` without type converting.
  rpc::WorkerType worker_type = static_cast<rpc::WorkerType>(message->worker_type());
  if (worker_type == rpc::WorkerType::DRIVER) {
    RAY_CHECK(!job_id.IsNil());
  } else if (worker_type == rpc::WorkerType::SPILL_WORKER ||
             worker_type == rpc::WorkerType::RESTORE_WORKER) {
    RAY_CHECK(job_id.IsNil());
  }

  auto worker = std::static_pointer_cast<WorkerInterface>(
      std::make_shared<Worker>(job_id,
                               runtime_env_hash,
                               worker_id,
                               language,
                               worker_type,
                               worker_ip_address,
                               client,
                               client_call_manager_,
                               clock_));

  std::function<void(Status, int)> send_reply_callback;
  send_reply_callback = [this, client](Status status, int assigned_port) {
    flatbuffers::FlatBufferBuilder fbb;
    auto reply =
        ray::protocol::CreateRegisterClientReply(fbb,
                                                 status.ok(),
                                                 fbb.CreateString(status.ToString()),
                                                 flatbuf::to_flatbuf(fbb, self_node_id_),
                                                 assigned_port);
    fbb.Finish(reply);
    client->WriteMessageAsync(
        static_cast<int64_t>(protocol::MessageType::RegisterClientReply),
        fbb.GetSize(),
        fbb.GetBufferPointer(),
        [this, client](const ray::Status &write_msg_status) {
          if (!write_msg_status.ok()) {
            DisconnectClient(client,
                             /*graceful=*/false,
                             rpc::WorkerExitType::SYSTEM_ERROR,
                             "Worker is failed because the raylet couldn't reply the "
                             "registration request: " +
                                 write_msg_status.ToString());
          }
        });
  };

  if (worker_type == rpc::WorkerType::WORKER ||
      worker_type == rpc::WorkerType::SPILL_WORKER ||
      worker_type == rpc::WorkerType::RESTORE_WORKER) {
    return RegisterForNewWorker(worker, pid, std::move(send_reply_callback));
  }
  return RegisterForNewDriver(
      worker, pid, job_id, message, std::move(send_reply_callback));
}

Status NodeManager::RegisterForNewWorker(
    std::shared_ptr<WorkerInterface> worker,
    pid_t pid,
    std::function<void(Status, int)> send_reply_callback) {
  Status status = worker_pool_.RegisterWorker(worker, pid, send_reply_callback);
  if (!status.ok()) {
    // If the worker failed to register to Raylet, trigger lease granting here to
    // allow new worker processes to be started (if capped by
    // maximum_startup_concurrency).
    cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/false);
  }
  return status;
}

Status NodeManager::RegisterForNewDriver(
    std::shared_ptr<WorkerInterface> worker,
    pid_t pid,
    const JobID &job_id,
    const ray::protocol::RegisterClientRequest *message,
    std::function<void(Status, int)> send_reply_callback) {
  worker->SetProcess(std::make_unique<Process>(pid));
  rpc::JobConfig job_config;
  job_config.ParseFromString(message->serialized_job_config()->str());
  return worker_pool_.RegisterDriver(worker, job_config, send_reply_callback);
}

void NodeManager::ProcessAnnounceWorkerPortMessage(
    const std::shared_ptr<ClientConnection> &client, const uint8_t *message_data) {
  auto *message = flatbuffers::GetRoot<protocol::AnnounceWorkerPort>(message_data);
  ProcessAnnounceWorkerPortMessageImpl(client, message);
}

void NodeManager::ProcessAnnounceWorkerPortMessageImpl(
    const std::shared_ptr<ClientConnection> &client,
    const ray::protocol::AnnounceWorkerPort *message) {
  bool is_worker = true;
  std::shared_ptr<WorkerInterface> worker = worker_pool_.GetRegisteredWorker(client);
  if (worker == nullptr) {
    is_worker = false;
    worker = worker_pool_.GetRegisteredDriver(client);
  }
  RAY_CHECK(worker != nullptr) << "No worker exists for CoreWorker with client: "
                               << client->DebugString();

  int port = message->port();
  worker->Connect(port);
  if (is_worker) {
    worker_pool_.OnWorkerStarted(worker);
    HandleWorkerAvailable(worker);
  } else {
    // Driver is ready. Add the job to GCS.
    JobID job_id = worker->GetAssignedJobId();
    boost::optional<const rpc::JobConfig &> job_config =
        worker_pool_.GetJobConfig(job_id);
    RAY_CHECK(job_config.has_value());

    rpc::Address driver_address;
    // Assume node ID is the same as the node ID.
    driver_address.set_node_id(self_node_id_.Binary());
    driver_address.set_ip_address(worker->IpAddress());
    driver_address.set_port(port);
    driver_address.set_worker_id(worker->WorkerId().Binary());
    auto job_data_ptr = gcs::CreateJobTableData(job_id,
                                                /*is_dead=*/false,
                                                driver_address,
                                                worker->GetProcess().GetId(),
                                                message->entrypoint()->str(),
                                                *job_config);

    gcs_client_.Jobs().AsyncAdd(job_data_ptr, [this, client](Status status) {
      SendPortAnnouncementResponse(client, std::move(status));
    });
  }
}

void NodeManager::SendPortAnnouncementResponse(
    const std::shared_ptr<ClientConnection> &client, Status status) {
  if (!status.ok()) {
    RAY_LOG(ERROR) << "Failed to add job to GCS: " << status.ToString();
  }
  // Write the reply back.
  flatbuffers::FlatBufferBuilder fbb;
  auto message = protocol::CreateAnnounceWorkerPortReply(
      fbb, status.ok(), fbb.CreateString(status.ToString()));
  fbb.Finish(message);

  client->WriteMessageAsync(
      static_cast<int64_t>(protocol::MessageType::AnnounceWorkerPortReply),
      fbb.GetSize(),
      fbb.GetBufferPointer(),
      [this, client](const ray::Status &write_msg_status) {
        if (!write_msg_status.ok()) {
          DisconnectClient(client,
                           /*graceful=*/false,
                           rpc::WorkerExitType::SYSTEM_ERROR,
                           "Failed to send AnnounceWorkerPortReply to client: " +
                               write_msg_status.ToString());
        }
      });
}

void NodeManager::HandleWorkerAvailable(const std::shared_ptr<WorkerInterface> &worker) {
  RAY_CHECK(worker);
  RAY_CHECK_NE(worker->GetWorkerType(), rpc::WorkerType::DRIVER);

  if (worker->GetWorkerType() == rpc::WorkerType::SPILL_WORKER) {
    // Return the worker to the idle pool.
    worker_pool_.PushSpillWorker(worker);
    return;
  }

  if (worker->GetWorkerType() == rpc::WorkerType::RESTORE_WORKER) {
    // Return the worker to the idle pool.
    worker_pool_.PushRestoreWorker(worker);
    return;
  }

  bool worker_idle = true;

  // If the worker was granted a lease, clean up any lease resources and state
  if (!worker->GetGrantedLeaseId().IsNil()) {
    worker_idle = CleanupLease(worker);
  }

  if (worker_idle) {
    // Return the worker to the idle pool.
    worker_pool_.PushWorker(worker);
  }

  cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/false);
}

namespace {
void SendDisconnectClientReply(const WorkerID &worker_id,
                               const std::shared_ptr<ClientConnection> &client) {
  flatbuffers::FlatBufferBuilder fbb;
  auto reply = protocol::CreateDisconnectClientReply(fbb);
  fbb.Finish(reply);

  // NOTE(edoakes): it's important to use sync WriteMessage here to ensure the message
  // is written to the socket before it's closed.
  const auto status = client->WriteMessage(
      static_cast<int64_t>(protocol::MessageType::DisconnectClientReply),
      fbb.GetSize(),
      fbb.GetBufferPointer());
  if (!status.ok()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Failed to send disconnect reply to worker: " << status.ToString();
  }
}

}  // namespace

void NodeManager::DisconnectClient(const std::shared_ptr<ClientConnection> &client,
                                   bool graceful,
                                   rpc::WorkerExitType disconnect_type,
                                   const std::string &disconnect_detail,
                                   const rpc::RayException *creation_task_exception,
                                   std::optional<int64_t> memory_used_bytes_at_death) {
  bool is_worker = false, is_driver = false;
  std::shared_ptr<WorkerInterface> worker;
  if ((worker = worker_pool_.GetRegisteredWorker(client))) {
    is_worker = true;
    RAY_LOG(INFO).WithField(worker->WorkerId()).WithField(worker->GetAssignedJobId())
        << "Disconnecting worker, graceful=" << std::boolalpha << graceful
        << ", disconnect_type=" << disconnect_type
        << ", has_creation_task_exception=" << std::boolalpha
        << (creation_task_exception != nullptr);
  } else if ((worker = worker_pool_.GetRegisteredDriver(client))) {
    is_driver = true;
    RAY_LOG(INFO).WithField(worker->WorkerId()).WithField(worker->GetAssignedJobId())
        << "Disconnecting driver, graceful=" << std::boolalpha << graceful
        << ", disconnect_type=" << disconnect_type;
  } else {
    RAY_LOG(INFO) << "Got disconnect message from an unregistered client, ignoring.";
    return;
  }

  RAY_CHECK(is_worker != is_driver) << "Client must be a registered worker or driver.";

  // Clean up any open ray.get or ray.wait calls that the worker made.
  lease_dependency_manager_.CancelGetRequest(worker->WorkerId());
  lease_dependency_manager_.CancelWaitRequest(worker->WorkerId());
  // A move record normally belongs to a pull, and that pull's cancel erases it.
  // After a failed pin the record is written again with no pull owning it, to be
  // picked up by this worker's own fetch of its args. If the worker dies before
  // that fetch, no pull ever comes and nothing else erases the record. A stale
  // record is harmful: the next plain pull of the object on this node, such as
  // the owner's ray.get, would be treated as a move, pinned here and reported to
  // the owner. So the dead worker's unowned records are erased here.
  object_manager_.EraseMovePullsRequestedBy(worker->WorkerId());

  // Erase any lease metadata.
  if (leased_workers_.contains(worker->GetGrantedLeaseId())) {
    ReleaseWorker(worker->GetGrantedLeaseId());
  }

  if (creation_task_exception != nullptr) {
    RAY_LOG(INFO).WithField(worker->WorkerId())
        << "Formatted creation task exception: "
        << creation_task_exception->formatted_exception_string();
  }
  // Publish the worker failure.
  auto worker_failure_data_ptr =
      gcs::CreateWorkerFailureData(worker->WorkerId(),
                                   self_node_id_,
                                   initial_config_.node_manager_address,
                                   absl::ToUnixSeconds(clock_.Now()),
                                   disconnect_type,
                                   disconnect_detail,
                                   worker->GetProcess().GetId(),
                                   creation_task_exception,
                                   memory_used_bytes_at_death);
  if (!worker->GetAssignedJobId().IsNil()) {
    worker_failure_data_ptr->set_job_id(worker->GetAssignedJobId().Binary());
  }
  gcs_client_.Workers().AsyncReportWorkerFailure(worker_failure_data_ptr, nullptr);

  if (is_worker) {
    const ActorID &actor_id = worker->GetActorId();
    const LeaseID &lease_id = worker->GetGrantedLeaseId();
    // If the worker was granted a lease, clean up the lease and push an
    // error to the driver, unless the worker is already dead.
    if ((!lease_id.IsNil() || !actor_id.IsNil()) && !worker->IsDead()) {
      // If the worker was an actor, it'll be cleaned by GCS.
      if (actor_id.IsNil()) {
        // Return the resources that were being used by this worker.
        local_lease_manager_.CleanupLease(worker);
      }

      if (disconnect_type == rpc::WorkerExitType::SYSTEM_ERROR) {
        // Push the error to driver.
        const JobID &job_id = worker->GetAssignedJobId();
        // TODO(rkn): Define this constant somewhere else.
        std::string type = "worker_died";
        std::ostringstream error_message;
        error_message << "A worker died or was killed while executing a task by an "
                         "unexpected system "
                         "error. To troubleshoot the problem, check the logs for the "
                         "dead worker."
                      << " Lease ID: " << lease_id << " Worker ID: " << worker->WorkerId()
                      << " Node ID: " << self_node_id_
                      << " Worker IP address: " << worker->IpAddress()
                      << " Worker port: " << worker->Port()
                      << " Worker PID: " << worker->GetProcess().GetId()
                      << " Worker exit type: "
                      << rpc::WorkerExitType_Name(disconnect_type)
                      << " Worker exit detail: " << disconnect_detail;
        std::string error_message_str = error_message.str();
        RAY_EVENT(ERROR, "RAY_WORKER_FAILURE")
                .WithField("worker_id", worker->WorkerId().Hex())
                .WithField("node_id", self_node_id_.Hex())
                .WithField("job_id", worker->GetAssignedJobId().Hex())
            << error_message_str;
        auto error_data =
            gcs::CreateErrorTableData(type, error_message_str, clock_.Now(), job_id);
        gcs_client_.Errors().AsyncReportJobError(std::move(error_data));

        const RayLease &ray_lease = worker->GetGrantedLease();
        if (worker->GetActorId().IsNil()) {
          node_manager_unexpected_worker_failure_total_count_.Record(
              1,
              {{"Type", "Raylet.UnexpectedTaskFailure.Total"},
               {"Name", ray_lease.GetLeaseSpecification().GetTaskName()}});
        } else {
          node_manager_unexpected_worker_failure_total_count_.Record(
              1,
              {{"Type", "Raylet.UnexpectedActorFailure.Total"},
               {"Name", ray_lease.GetLeaseSpecification().GetTaskName()}});
        }
      }
    } else if (lease_id.IsNil() && actor_id.IsNil() && !worker->IsDead()) {
      if (disconnect_type == rpc::WorkerExitType::SYSTEM_ERROR) {
        node_manager_unexpected_worker_failure_total_count_.Record(
            1, {{"Type", "Raylet.UnexpectedIdleWorkerFailure.Total"}, {"Name", ""}});
      }
    }

    // Attempt per-worker process-group cleanup before removing the worker. The
    // worker is its own process-group leader, so killpg also targets the worker
    // process itself. The timing therefore differs by disconnect type:
    //   - Non-graceful (e.g. the worker crashed): the worker is already gone, so
    //     signal the group now (SIGTERM, then SIGKILL shortly after) to reap any
    //     orphaned descendants it left behind.
    //   - Graceful: the worker is still running its own shutdown sequence (e.g.
    //     atexit / __ray_shutdown__ handlers). Signaling the group now would kill
    //     it mid-shutdown, so wait until the worker process has exited on its own
    //     and only then SIGKILL the group to reap any orphaned descendants. The
    //     process group outlives the dead leader as long as members remain, so
    //     the pgid stays valid for this post-exit sweep.
#if !defined(_WIN32)
    const bool pg_enabled = RayConfig::instance().process_group_cleanup_enabled();
    const bool subreaper_enabled =
        RayConfig::instance().kill_child_processes_on_worker_exit_with_raylet_subreaper();
    if (pg_enabled && subreaper_enabled) {
      RAY_LOG_EVERY_MS(WARNING, 60000)
          << "Both per-worker process groups and subreaper are enabled; "
          << "using process groups for worker cleanup. "
          << "Subreaper is deprecated and will be removed in a future release.";
    }
    if (pg_enabled) {
      auto saved = worker->GetSavedProcessGroupId();
      if (saved.has_value()) {
        const auto wid = worker->WorkerId();
        const pid_t pgid = *saved;
        if (!graceful) {
          // Send SIGTERM first, then schedule a short async escalation to SIGKILL.
          CleanupProcessGroupSend(pgid, wid, "DisconnectClient", SIGTERM);
          auto timer = std::make_shared<boost::asio::deadline_timer>(
              io_service_, boost::posix_time::milliseconds(200));
          timer->async_wait(
              [timer, wid, pgid](const boost::system::error_code &ec) mutable {
                if (!ec) {
                  // Probe with signal 0; if group plausibly exists, send SIGKILL.
                  auto probe = KillProcessGroup(pgid, 0);
                  const bool group_absent = (probe && probe->value() == ESRCH);
                  if (!group_absent) {
                    CleanupProcessGroupSend(pgid, wid, "DisconnectClient", SIGKILL);
                  }
                }
              });
        } else {
          // Poll for the worker process to exit, then sweep its process group.
          const pid_t worker_pid = worker->GetProcess().GetId();
          auto timer = std::make_shared<boost::asio::deadline_timer>(io_service_);
          SchedulePostExitProcessGroupCleanup(std::move(timer), worker_pid, pgid, wid);
        }
      }
    }
#endif

    // Remove the dead client from the pool and stop listening for messages.
    worker_pool_.DisconnectWorker(worker, disconnect_type);

    // Return the resources that were being used by this worker.
    local_lease_manager_.ReleaseWorkerResources(worker);

    // Since some resources may have been released, we can try to grant more leases.
    cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/false);
  } else if (is_driver) {
    // The client is a driver.
    const auto job_id = worker->GetAssignedJobId();
    RAY_CHECK(!job_id.IsNil());
    gcs_client_.Jobs().AsyncMarkFinished(job_id, nullptr);
    worker_pool_.DisconnectDriver(worker);

    RAY_LOG(INFO).WithField(worker->WorkerId()).WithField(worker->GetAssignedJobId())
        << "Driver (pid=" << worker->GetProcess().GetId() << ") is disconnected.";
    if (disconnect_type == rpc::WorkerExitType::SYSTEM_ERROR) {
      RAY_EVENT(ERROR, "RAY_DRIVER_FAILURE")
              .WithField("node_id", self_node_id_.Hex())
              .WithField("job_id", worker->GetAssignedJobId().Hex())
          << "Driver " << worker->WorkerId()
          << " died. Address: " << BuildAddress(worker->IpAddress(), worker->Port())
          << ", Pid: " << worker->GetProcess().GetId()
          << ", JobId: " << worker->GetAssignedJobId();

      node_manager_unexpected_worker_failure_total_count_.Record(
          1, {{"Type", "Raylet.UnexpectedDriverFailure.Total"}, {"Name", ""}});
    }
  }

  local_lease_manager_.ClearWorkerBacklog(worker->WorkerId());
  cluster_lease_manager_.CancelAllLeasesOwnedBy(worker->WorkerId());

  if (graceful) {
    // Graceful disconnects are initiated by a request from the worker and
    // it blocks waiting for this reply.
    SendDisconnectClientReply(worker->WorkerId(), client);
  }
  client->Close();

  // TODO(rkn): Tell the object manager that this client has disconnected so
  // that it can clean up the wait requests for this client. Currently I think
  // these can be leaked.
}

void NodeManager::ProcessDisconnectClientMessage(
    const std::shared_ptr<ClientConnection> &client, const uint8_t *message_data) {
  auto message = flatbuffers::GetRoot<protocol::DisconnectClientRequest>(message_data);
  auto disconnect_type = static_cast<rpc::WorkerExitType>(message->disconnect_type());
  const auto &disconnect_detail = message->disconnect_detail()->str();
  const flatbuffers::Vector<uint8_t> *exception_pb =
      message->creation_task_exception_pb();

  std::unique_ptr<rpc::RayException> creation_task_exception = nullptr;
  if (exception_pb != nullptr) {
    creation_task_exception = std::make_unique<rpc::RayException>();
    creation_task_exception->ParseFromString(std::string(
        reinterpret_cast<const char *>(exception_pb->data()), exception_pb->size()));
  }
  DisconnectClient(client,
                   /*graceful=*/true,
                   disconnect_type,
                   disconnect_detail,
                   creation_task_exception.get());
}

void NodeManager::HandleAsyncGetObjectsRequest(
    const std::shared_ptr<ClientConnection> &client, const uint8_t *message_data) {
  auto request = flatbuffers::GetRoot<protocol::AsyncGetObjectsRequest>(message_data);
  std::vector<rpc::ObjectReference> refs =
      FlatbufferToObjectReferences(*request->object_ids(), *request->owner_addresses());
  AsyncGet(client, refs, request->get_request_id());
}

void NodeManager::ProcessWaitRequestMessage(
    const std::shared_ptr<ClientConnection> &client, const uint8_t *message_data) {
  // Read the data.
  auto message = flatbuffers::GetRoot<protocol::WaitRequest>(message_data);
  auto object_ids = FlatbufferToObjectIds(*message->object_ids());
  const auto refs =
      FlatbufferToObjectReferences(*message->object_ids(), *message->owner_addresses());

  bool all_objects_local = true;
  for (auto const &object_id : object_ids) {
    if (!lease_dependency_manager_.CheckObjectLocal(object_id)) {
      all_objects_local = false;
    }
  }

  if (!all_objects_local) {
    // Resolve any missing objects. This is a no-op for any objects that are
    // already local. Missing objects will be pulled from remote node managers.
    // If an object's owner dies, an error will be stored as the object's
    // value.
    AsyncWait(client, refs);
  }

  if (message->num_required_objects() == 0) {
    // If we don't need to wait for any, return immediately after making the pull
    // requests through AsyncWait above.
    flatbuffers::FlatBufferBuilder fbb;
    auto wait_reply =
        protocol::CreateWaitReply(fbb,
                                  flatbuf::to_flatbuf(fbb, std::vector<ObjectID>{}),
                                  flatbuf::to_flatbuf(fbb, std::vector<ObjectID>{}));
    fbb.Finish(wait_reply);
    const auto status =
        client->WriteMessage(static_cast<int64_t>(protocol::MessageType::WaitReply),
                             fbb.GetSize(),
                             fbb.GetBufferPointer());
    if (!status.ok()) {
      // We failed to write to the client, so disconnect the client.
      std::ostringstream stream;
      stream << "Failed to write WaitReply to the client. Status " << status;
      DisconnectClient(
          client, /*graceful=*/false, rpc::WorkerExitType::SYSTEM_ERROR, stream.str());
    }
    return;
  }

  wait_manager_.Wait(
      object_ids,
      message->timeout(),
      message->num_required_objects(),
      [this, client](const std::vector<ObjectID> &ready,
                     const std::vector<ObjectID> &remaining) {
        // Write the data.
        flatbuffers::FlatBufferBuilder fbb;
        flatbuffers::Offset<protocol::WaitReply> wait_reply = protocol::CreateWaitReply(
            fbb, flatbuf::to_flatbuf(fbb, ready), flatbuf::to_flatbuf(fbb, remaining));
        fbb.Finish(wait_reply);

        auto status =
            client->WriteMessage(static_cast<int64_t>(protocol::MessageType::WaitReply),
                                 fbb.GetSize(),
                                 fbb.GetBufferPointer());

        // TODO(57923): May need to call lease_dependency_manager_.CancelWaitRequest
        // when ray.wait is made thread-safe.
        if (!status.ok()) {
          // We failed to write to the client, so disconnect the client.
          std::ostringstream stream;
          stream << "Failed to write WaitReply to the client. Status " << status;
          DisconnectClient(client,
                           /*graceful=*/false,
                           rpc::WorkerExitType::SYSTEM_ERROR,
                           stream.str());
        }
      });
}

void NodeManager::ProcessWaitForActorCallArgsRequestMessage(
    const std::shared_ptr<ClientConnection> &client, const uint8_t *message_data) {
  auto message =
      flatbuffers::GetRoot<protocol::WaitForActorCallArgsRequest>(message_data);
  auto object_ids = FlatbufferToObjectIds(*message->object_ids());
  const TaskID task_id = TaskID::FromBinary(message->task_id()->str());
  const int32_t attempt_number = message->attempt_number();
  // Pull any missing objects to the local node.
  const auto refs =
      FlatbufferToObjectReferences(*message->object_ids(), *message->owner_addresses());
  if (message->is_move() != nullptr) {
    std::shared_ptr<WorkerInterface> worker = worker_pool_.GetRegisteredWorker(client);
    if (worker != nullptr) {
      HandleMovedActorCallArgs(
          worker->WorkerId(),
          refs,
          std::vector<bool>(message->is_move()->begin(), message->is_move()->end()));
    }
  }
  AsyncWait(client, refs);
  // De-duplicate the object IDs.
  absl::flat_hash_set<ObjectID> object_id_set(object_ids.begin(), object_ids.end());
  object_ids.assign(object_id_set.begin(), object_id_set.end());
  wait_manager_.Wait(
      object_ids,
      -1,
      object_ids.size(),
      [this, client, task_id, attempt_number](const std::vector<ObjectID> &ready,
                                              const std::vector<ObjectID> &remaining) {
        RAY_CHECK(remaining.empty());
        std::shared_ptr<WorkerInterface> worker =
            worker_pool_.GetRegisteredWorker(client);
        if (!worker) {
          RAY_LOG(ERROR) << "Lost worker for wait request " << client;
        } else {
          worker->ActorCallArgWaitComplete(task_id, attempt_number);
        }
      });
}

void NodeManager::ProcessPushErrorRequestMessage(const uint8_t *message_data) {
  auto message = flatbuffers::GetRoot<protocol::PushErrorRequest>(message_data);

  auto const &type = message->type()->str();
  auto const &error_message = message->error_message()->str();
  double timestamp = message->timestamp();
  JobID job_id = JobID::FromBinary(message->job_id()->str());
  auto error_data = gcs::CreateErrorTableData(
      type, error_message, absl::FromUnixMillis(timestamp), job_id);
  gcs_client_.Errors().AsyncReportJobError(std::move(error_data));
}

void NodeManager::HandleGetResourceLoad(rpc::GetResourceLoadRequest request,
                                        rpc::GetResourceLoadReply *reply,
                                        rpc::SendReplyCallback send_reply_callback) {
  auto resources_data = reply->mutable_resources();
  resources_data->set_node_id(self_node_id_.Binary());
  cluster_lease_manager_.FillResourceUsage(*resources_data);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleCancelLeasesWithResourceShapes(
    rpc::CancelLeasesWithResourceShapesRequest request,
    rpc::CancelLeasesWithResourceShapesReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  const auto &resource_shapes = request.resource_shapes();
  std::vector<ResourceSet> target_resource_shapes;
  for (const auto &resource_shape : resource_shapes) {
    target_resource_shapes.emplace_back(MapFromProtobuf(resource_shape.resource_shape()));
  }

  cluster_lease_manager_.CancelLeasesWithResourceShapes(target_resource_shapes);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleReportWorkerBacklog(rpc::ReportWorkerBacklogRequest request,
                                            rpc::ReportWorkerBacklogReply *reply,
                                            rpc::SendReplyCallback send_reply_callback) {
  HandleReportWorkerBacklog(
      request, reply, send_reply_callback, worker_pool_, local_lease_manager_);
}

void NodeManager::HandleReportWorkerBacklog(
    rpc::ReportWorkerBacklogRequest request,
    rpc::ReportWorkerBacklogReply *reply,
    rpc::SendReplyCallback send_reply_callback,
    WorkerPoolInterface &worker_pool,
    LocalLeaseManagerInterface &local_lease_manager) {
  const WorkerID worker_id = WorkerID::FromBinary(request.worker_id());
  if (worker_pool.GetRegisteredDriver(worker_id) != nullptr ||
      worker_pool.GetRegisteredWorker(worker_id) != nullptr) {
    // Worker is still alive according to the raylet.
    local_lease_manager.SetWorkerBacklog(std::move(request));
  }

  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleRequestWorkerLease(rpc::RequestWorkerLeaseRequest request,
                                           rpc::RequestWorkerLeaseReply *reply,
                                           rpc::SendReplyCallback send_reply_callback) {
  auto lease_id = LeaseID::FromBinary(request.lease_spec().lease_id());
  // If the lease is already granted, this is a retry and forward the address of the
  // already leased worker to use
  if (leased_workers_.contains(lease_id)) {
    const auto &worker = leased_workers_[lease_id];
    RAY_LOG(DEBUG) << "Lease " << lease_id
                   << " is already granted with worker: " << worker->WorkerId();
    reply->set_worker_pid(worker->GetProcess().GetId());
    reply->mutable_worker_address()->set_ip_address(worker->IpAddress());
    reply->mutable_worker_address()->set_port(worker->Port());
    reply->mutable_worker_address()->set_worker_id(worker->WorkerId().Binary());
    reply->mutable_worker_address()->set_node_id(self_node_id_.Binary());
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }
  // Reject leases that were already cancelled (e.g. CancelWorkerLease arrived
  // before this RequestWorkerLease due to message reordering).
  if (cancelled_lease_tombstones_.contains(lease_id)) {
    reply->set_canceled(true);
    reply->set_failure_type(rpc::RequestWorkerLeaseReply::SCHEDULING_CANCELLED_INTENDED);
    reply->set_scheduling_failure_message(
        "Cancelled leasing because the lease was already cancelled.");
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }
  RayLease lease{std::move(*request.mutable_lease_spec())};
  const auto caller_worker =
      WorkerID::FromBinary(lease.GetLeaseSpecification().CallerAddress().worker_id());
  const auto caller_node =
      NodeID::FromBinary(lease.GetLeaseSpecification().CallerAddress().node_id());
  if (!lease.GetLeaseSpecification().IsDetachedActor() &&
      (failed_workers_cache_.contains(caller_worker) ||
       failed_nodes_cache_.contains(caller_node))) {
    RAY_LOG(INFO).WithField(caller_worker).WithField(caller_node)
        << "Caller of RequestWorkerLease is dead. Skip leasing.";
    reply->set_canceled(true);
    reply->set_failure_type(rpc::RequestWorkerLeaseReply::SCHEDULING_CANCELLED_INTENDED);
    reply->set_scheduling_failure_message(
        "Cancelled leasing because the caller worker is dead.");
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  };

  const bool is_actor_creation_task = lease.GetLeaseSpecification().IsActorCreationTask();
  ActorID actor_id = ActorID::Nil();

  if (is_actor_creation_task) {
    actor_id = lease.GetLeaseSpecification().ActorId();
  }

  auto send_reply_callback_wrapper =
      [this, is_actor_creation_task, reply, send_reply_callback](
          Status status, std::function<void()> success, std::function<void()> failure) {
        if (reply->rejected() && is_actor_creation_task) {
          auto resources_data = reply->mutable_resources_data();
          resources_data->set_node_id(self_node_id_.Binary());
        }
        send_reply_callback(status, std::move(success), std::move(failure));
      };

  if (cluster_lease_manager_.IsLeaseQueued(
          lease.GetLeaseSpecification().GetSchedulingClass(), lease_id)) {
    RAY_CHECK(cluster_lease_manager_.AddReplyCallback(
        lease.GetLeaseSpecification().GetSchedulingClass(),
        lease_id,
        std::move(send_reply_callback_wrapper),
        reply));
    return;
  }

  if (local_lease_manager_.IsLeaseQueued(
          lease.GetLeaseSpecification().GetSchedulingClass(), lease_id)) {
    RAY_CHECK(local_lease_manager_.AddReplyCallback(
        lease.GetLeaseSpecification().GetSchedulingClass(),
        lease_id,
        std::move(send_reply_callback_wrapper),
        reply));
    return;
  }

  const auto &lease_spec = lease.GetLeaseSpecification();
  worker_pool_.PrestartWorkers(lease_spec, request.backlog_size());

  cluster_lease_manager_.QueueAndScheduleLease(
      std::move(lease),
      request.grant_or_reject(),
      request.is_selected_based_on_locality(),
      {internal::ReplyCallback(std::move(send_reply_callback_wrapper), reply)});
}

void NodeManager::HandlePrestartWorkers(rpc::PrestartWorkersRequest request,
                                        rpc::PrestartWorkersReply *reply,
                                        rpc::SendReplyCallback send_reply_callback) {
  auto pop_worker_request = std::make_shared<PopWorkerRequest>(
      request.language(),
      rpc::WorkerType::WORKER,
      request.has_job_id() ? JobID::FromBinary(request.job_id()) : JobID::Nil(),
      /*root_detached_actor_id=*/ActorID::Nil(),
      /*gpu=*/std::nullopt,
      /*actor_worker=*/std::nullopt,
      request.runtime_env_info(),
      /*runtime_env_hash=*/
      CalculateRuntimeEnvHash(request.runtime_env_info().serialized_runtime_env()),
      /*options=*/std::vector<std::string>{},
      absl::Seconds(request.keep_alive_duration_secs()),
      /*callback=*/
      [request](const std::shared_ptr<WorkerInterface> &worker,
                PopWorkerStatus status,
                const std::string &runtime_env_setup_error_message) {
        // This callback does not use the worker.
        RAY_LOG(DEBUG).WithField(worker->WorkerId())
            << "Prestart worker started! status " << status
            << ", runtime_env_setup_error_message " << runtime_env_setup_error_message;
        return false;
      });

  for (uint64_t i = 0; i < request.num_workers(); i++) {
    worker_pool_.StartNewWorker(pop_worker_request);
  }
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandlePrepareBundleResources(
    rpc::PrepareBundleResourcesRequest request,
    rpc::PrepareBundleResourcesReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  std::vector<std::shared_ptr<const BundleSpecification>> bundle_specs;
  bundle_specs.reserve(request.bundle_specs_size());
  for (auto &bundle_spec : *request.mutable_bundle_specs()) {
    bundle_specs.push_back(
        std::make_shared<const BundleSpecification>(std::move(bundle_spec)));
  }
  RAY_LOG(DEBUG) << "Request to prepare resources for bundles: "
                 << GetDebugStringForBundles(bundle_specs);
  auto prepared = placement_group_resource_manager_.PrepareBundles(bundle_specs);
  reply->set_success(prepared);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleCommitBundleResources(
    rpc::CommitBundleResourcesRequest request,
    rpc::CommitBundleResourcesReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  std::vector<std::shared_ptr<const BundleSpecification>> bundle_specs;
  for (auto &bundle_spec : *request.mutable_bundle_specs()) {
    bundle_specs.push_back(
        std::make_shared<const BundleSpecification>(std::move(bundle_spec)));
  }
  RAY_LOG(DEBUG) << "Request to commit resources for bundles: "
                 << GetDebugStringForBundles(bundle_specs);
  placement_group_resource_manager_.CommitBundles(bundle_specs);
  send_reply_callback(Status::OK(), nullptr, nullptr);

  cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/true);
}

void NodeManager::HandleRemovePlacementGroupBundles(
    rpc::RemovePlacementGroupBundlesRequest request,
    rpc::RemovePlacementGroupBundlesReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  const auto pg_id = PlacementGroupID::FromBinary(request.placement_group_id());
  RAY_LOG(INFO) << "Got request to remove " << request.bundle_specs_size()
                << " bundle(s) for placement group " << pg_id;

  // Cancel all lease requests for the placement group removal.
  local_lease_manager_.CancelLeases(
      [&](const std::shared_ptr<internal::Work> &work) {
        const auto bundle_id =
            work->lease_.GetLeaseSpecification().PlacementGroupBundleId();
        return bundle_id.first == pg_id;
      },
      rpc::RequestWorkerLeaseReply::SCHEDULING_CANCELLED_PLACEMENT_GROUP_REMOVED,
      absl::StrCat("Required placement group ", pg_id.Hex(), " is removed."));

  // Kill all workers that are currently associated with the placement group.
  // NOTE: We can't traverse directly with `leased_workers_`, because `DestroyWorker`
  // will delete the element of `leased_workers_`. So we need to filter out
  // `workers_associated_with_pg` separately.
  std::vector<std::shared_ptr<WorkerInterface>> workers_associated_with_pg;
  for (const auto &worker_it : leased_workers_) {
    auto &worker = worker_it.second;
    if (worker->GetBundleId().first == pg_id) {
      workers_associated_with_pg.emplace_back(worker);
    }
  }
  for (const auto &worker : workers_associated_with_pg) {
    std::ostringstream stream;
    stream << "Destroying worker since its placement group was removed. Placement "
              "group id: "
           << worker->GetBundleId().first
           << ", bundle index: " << worker->GetBundleId().second
           << ", lease id: " << worker->GetGrantedLeaseId()
           << ", actor id: " << worker->GetActorId()
           << ", worker id: " << worker->WorkerId();
    const auto &message = stream.str();
    RAY_LOG(DEBUG) << message;
    DestroyWorker(worker, rpc::WorkerExitType::INTENDED_SYSTEM_EXIT, message);
  }

  // Return resources for the placement group bundles.
  for (const auto &rpc_bundle_spec : request.bundle_specs()) {
    BundleSpecification bundle_spec(rpc_bundle_spec);
    RAY_CHECK(bundle_spec.PlacementGroupId() == pg_id)
        << "Bundles in RemovePlacementGroupBundles must be all be in the same placement "
           "group.";
    RAY_CHECK_OK(placement_group_resource_manager_.ReturnBundle(bundle_spec));
  }

  cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/true);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleResizeLocalResourceInstances(
    rpc::ResizeLocalResourceInstancesRequest request,
    rpc::ResizeLocalResourceInstancesReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  const auto &target_resource_map = request.resources();

  // Check if any resource is a unit instance resource
  // Unit instance resources (e.g., GPU) cannot be resized with this API
  for (const auto &[resource_name, target_value] : target_resource_map) {
    if (ResourceID(resource_name).IsUnitInstanceResource()) {
      std::string error_msg = absl::StrFormat(
          "Cannot resize unit instance resource '%s'. Unit instance resources "
          "(e.g., GPU) cannot be resized dynamically.",
          resource_name);
      send_reply_callback(Status::InvalidArgument(error_msg), nullptr, nullptr);
      return;
    }
  }

  // Get current local resources and convert to resource maps
  const auto &current_resources =
      cluster_resource_scheduler_.GetLocalResourceManager().GetLocalResources();
  const auto &current_total_map =
      current_resources.GetTotalResourceInstances().ToNodeResourceSet().GetResourceMap();
  const auto &current_available_map = current_resources.GetAvailableResourceInstances()
                                          .ToNodeResourceSet()
                                          .GetResourceMap();

  // Calculate delta resource map (target - current) and clamp to avoid
  // making available resources negative
  absl::flat_hash_map<std::string, double> delta_resource_map;
  for (const auto &[resource_name, target_value] : target_resource_map) {
    double current_total = 0.0;
    double current_available = 0.0;

    if (auto total_it = current_total_map.find(resource_name);
        total_it != current_total_map.end()) {
      current_total = total_it->second;
    }

    if (auto available_it = current_available_map.find(resource_name);
        available_it != current_available_map.end()) {
      current_available = available_it->second;
    }

    double delta_value = target_value - current_total;

    // Clamp so current_available never goes below 0.
    // For example, if delta_value is -4 but the current_available is 2,
    // then clamp delta_value to -2.
    if (delta_value < -current_available) {
      delta_value = -current_available;
    }

    if (delta_value != 0.0) {
      delta_resource_map[resource_name] = delta_value;
    }
  }

  // Convert the delta resource map to NodeResourceInstanceSet and apply
  if (!delta_resource_map.empty()) {
    NodeResourceSet delta_resources(delta_resource_map);
    NodeResourceInstanceSet delta_instances(delta_resources);

    // Apply deltas for each resource
    for (const auto &resource_id : delta_resources.ExplicitResourceIds()) {
      const auto &instances = delta_instances.Get(resource_id);
      cluster_resource_scheduler_.GetLocalResourceManager().AddLocalResourceInstances(
          resource_id, instances);
    }
  }

  // Get updated resource state and populate reply
  const auto &updated_resources =
      cluster_resource_scheduler_.GetLocalResourceManager().GetLocalResources();
  const auto &updated_total_map =
      updated_resources.GetTotalResourceInstances().ToNodeResourceSet().GetResourceMap();
  const auto &updated_available_map = updated_resources.GetAvailableResourceInstances()
                                          .ToNodeResourceSet()
                                          .GetResourceMap();

  if (!delta_resource_map.empty()) {
    // Log the updated resources
    RAY_LOG(INFO) << "Successfully resized local resources. Current total resources: "
                  << debug_string(updated_total_map);
    RAY_LOG(INFO) << "Available resources: " << debug_string(updated_available_map);
    // Trigger scheduling to account for the new resources
    cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/true);
  }

  // Populate the reply with the current resource state
  auto *total_resources = reply->mutable_total_resources();
  total_resources->insert(updated_total_map.begin(), updated_total_map.end());

  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleReturnWorkerLease(rpc::ReturnWorkerLeaseRequest request,
                                          rpc::ReturnWorkerLeaseReply *reply,
                                          rpc::SendReplyCallback send_reply_callback) {
  // Read the resource spec submitted by the client.
  auto lease_id = LeaseID::FromBinary(request.lease_id());

  // Check if this message is a retry
  if (!leased_workers_.contains(lease_id)) {
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }

  std::shared_ptr<WorkerInterface> worker = leased_workers_[lease_id];
  ReleaseWorker(lease_id);

  if (request.disconnect_worker()) {
    // The worker should be destroyed.
    DisconnectClient(
        worker->Connection(),
        /*graceful=*/false,
        rpc::WorkerExitType::SYSTEM_ERROR,
        absl::StrCat("The leased worker has unrecoverable failure. Worker is requested "
                     "to be destroyed when it is returned. ",
                     request.disconnect_worker_error_detail()));
  } else {
    if (worker->IsBlocked()) {
      // Handle the edge case where the worker was returned before we got the
      // unblock RPC by unblocking it immediately (unblock is idempotent).
      HandleNotifyWorkerUnblocked(worker);
    }
    local_lease_manager_.ReleaseWorkerResources(worker);
    RAY_CHECK(!worker->GetGrantedLeaseId().IsNil());
    if (request.worker_exiting()) {
      // The worker will not return to the pool, and one that hangs in shutdown
      // never triggers DisconnectClient, so release the lease (and its pinned
      // args) here instead of deferring.
      CleanupLease(worker);
    } else {
      // Cleans up the lease and returns the worker to the pool.
      HandleWorkerAvailable(worker);
    }
  }

  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleIsLocalWorkerDead(rpc::IsLocalWorkerDeadRequest request,
                                          rpc::IsLocalWorkerDeadReply *reply,
                                          rpc::SendReplyCallback send_reply_callback) {
  const auto worker_id = WorkerID::FromBinary(request.worker_id());
  const bool registered = worker_pool_.GetRegisteredWorker(worker_id) != nullptr ||
                          worker_pool_.GetRegisteredDriver(worker_id) != nullptr;
  reply->set_is_dead(!registered);
  send_reply_callback(Status::OK(), /*success=*/nullptr, /*failure=*/nullptr);
}

void NodeManager::HandleDrainRaylet(rpc::DrainRayletRequest request,
                                    rpc::DrainRayletReply *reply,
                                    rpc::SendReplyCallback send_reply_callback) {
  RAY_LOG(INFO) << "Drain raylet RPC has received. Deadline is "
                << request.deadline_timestamp_ms() << ". Drain reason: "
                << rpc::autoscaler::DrainNodeReason_Name(request.reason())
                << ". Drain reason message: " << request.reason_message();

  if (cluster_resource_scheduler_.GetLocalResourceManager().IsLocalNodeDraining()) {
    reply->set_is_accepted(true);
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }

  if (request.reason() ==
      rpc::autoscaler::DrainNodeReason::DRAIN_NODE_REASON_IDLE_TERMINATION) {
    const bool is_idle =
        cluster_resource_scheduler_.GetLocalResourceManager().IsLocalNodeIdleForDrain();
    if (is_idle) {
      cluster_resource_scheduler_.GetLocalResourceManager().SetLocalNodeDraining(request);
      reply->set_is_accepted(true);
    } else {
      reply->set_is_accepted(false);
      reply->set_rejection_reason_message(
          "The node to be idle terminated is no longer idle.");
    }
  } else {
    // Non-rejectable draining request.
    RAY_CHECK_EQ(request.reason(),
                 rpc::autoscaler::DrainNodeReason::DRAIN_NODE_REASON_PREEMPTION);
    cluster_resource_scheduler_.GetLocalResourceManager().SetLocalNodeDraining(request);
    reply->set_is_accepted(true);
  }

  const bool is_drain_accepted = reply->is_accepted();
  send_reply_callback(Status::OK(), nullptr, nullptr);

  if (is_drain_accepted) {
    // Fail fast on the leases in the local lease manager
    // and add them back to the cluster lease manager so a new node
    // can be selected by the scheduler.
    auto cancelled_works = local_lease_manager_.CancelLeasesWithoutReply(
        [&](const std::shared_ptr<internal::Work> &work) { return true; });
    for (const auto &work : cancelled_works) {
      cluster_lease_manager_.QueueAndScheduleLease(work->lease_,
                                                   work->grant_or_reject_,
                                                   work->is_selected_based_on_locality_,
                                                   work->reply_callbacks_);
    }
  }
}

void NodeManager::HandleShutdownRaylet(rpc::ShutdownRayletRequest request,
                                       rpc::ShutdownRayletReply *reply,
                                       rpc::SendReplyCallback send_reply_callback) {
  RAY_LOG(INFO)
      << "Shutdown RPC has received. Shutdown will happen after the RPC is replied.";
  // Exit right away if it is not graceful.
  if (!request.graceful()) {
    std::_Exit(EXIT_SUCCESS);
  }

  if (shutting_down_) {
    RAY_LOG(INFO)
        << "Node is already shutting down. Ignoring the ShutdownRaylet request.";
    return;
  }

  send_reply_callback(Status::OK(), nullptr, nullptr);

  // Draining the server call executor so that we try to reply to the RPC before the
  // raylet shuts down.
  rpc::DrainServerCallExecutor();
  rpc::NodeDeathInfo node_death_info;
  node_death_info.set_reason(rpc::NodeDeathInfo::EXPECTED_TERMINATION);
  node_death_info.set_reason_message("Terminated by autoscaler.");
  shutdown_raylet_gracefully_(node_death_info);
}

void NodeManager::HandleReleaseUnusedActorWorkers(
    rpc::ReleaseUnusedActorWorkersRequest request,
    rpc::ReleaseUnusedActorWorkersReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  absl::flat_hash_set<WorkerID> in_use_worker_ids;
  in_use_worker_ids.reserve(request.worker_ids_in_use_size());
  for (const auto &worker_id_in_use_binary : request.worker_ids_in_use()) {
    in_use_worker_ids.emplace(WorkerID::FromBinary(worker_id_in_use_binary));
  }

  std::vector<std::shared_ptr<WorkerInterface>> unused_actor_workers;
  for (auto &iter : leased_workers_) {
    // We only kill *actor* workers.
    if (!iter.second->GetActorId().IsNil() &&
        !in_use_worker_ids.contains(iter.second->WorkerId())) {
      unused_actor_workers.push_back(iter.second);
    }
  }

  for (auto &worker : unused_actor_workers) {
    RAY_LOG(DEBUG).WithField(worker->WorkerId())
        << "GCS requested to release unused actor worker.";
    DestroyWorker(worker,
                  rpc::WorkerExitType::INTENDED_SYSTEM_EXIT,
                  "Worker is no longer needed by the GCS.");
  }

  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleCancelWorkerLease(rpc::CancelWorkerLeaseRequest request,
                                          rpc::CancelWorkerLeaseReply *reply,
                                          rpc::SendReplyCallback send_reply_callback) {
  const LeaseID lease_id = LeaseID::FromBinary(request.lease_id());
  // The tombstone makes the cancellation stick even if the lease request has not
  // reached us yet, so the caller never has to retry.
  AddCancelledLeaseTombstone(lease_id);
  cluster_lease_manager_.CancelLease(lease_id);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleNotifyWorkerBlocked(
    const std::shared_ptr<WorkerInterface> &worker) {
  if (!worker || worker->IsBlocked() || worker->GetGrantedLeaseId().IsNil()) {
    return;  // The worker may have died or is no longer processing the task.
  }

  local_lease_manager_.ReleaseCpuResourcesFromBlockedWorker(worker);
  cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/false);
}

void NodeManager::HandleNotifyWorkerUnblocked(
    const std::shared_ptr<WorkerInterface> &worker) {
  if (!worker || worker->GetGrantedLeaseId().IsNil()) {
    return;  // The worker may have died or is no longer processing the task.
  }

  if (worker->IsBlocked()) {
    local_lease_manager_.ReturnCpuResourcesToUnblockedWorker(worker);
    cluster_lease_manager_.ScheduleAndGrantLeases(/*try_schedule_infeasible=*/false);
  }
}

void NodeManager::AsyncGet(const std::shared_ptr<ClientConnection> &client,
                           std::vector<rpc::ObjectReference> &object_refs,
                           int64_t get_request_id) {
  std::shared_ptr<WorkerInterface> worker = worker_pool_.GetRegisteredWorker(client);
  if (!worker) {
    worker = worker_pool_.GetRegisteredDriver(client);
  }
  RAY_CHECK(worker);
  lease_dependency_manager_.StartGetRequest(
      worker->WorkerId(), std::move(object_refs), get_request_id);
}

void NodeManager::AsyncWait(const std::shared_ptr<ClientConnection> &client,
                            const std::vector<rpc::ObjectReference> &object_refs) {
  std::shared_ptr<WorkerInterface> worker = worker_pool_.GetRegisteredWorker(client);
  if (!worker) {
    worker = worker_pool_.GetRegisteredDriver(client);
  } else if (worker->GetGrantedLeaseId().IsNil()) {
    return;  // The worker may have died or is no longer processing the task.
  }
  RAY_CHECK(worker);

  // Start an async request to get or wait for the objects.
  // The objects will be fetched locally unless the get or wait request is canceled.
  lease_dependency_manager_.StartOrUpdateWaitRequest(worker->WorkerId(), object_refs);
}

void NodeManager::HandleMovedActorCallArgs(const WorkerID &worker_id,
                                           const std::vector<rpc::ObjectReference> &refs,
                                           const std::vector<bool> &is_move) {
  RAY_CHECK_EQ(is_move.size(), refs.size());
  for (size_t i = 0; i < refs.size(); i++) {
    if (!is_move[i]) {
      continue;
    }
    const ObjectID object_id = ObjectRefToId(refs[i]);
    // An object created on this node now belongs to the consumer, so its producer's
    // hook runs here instead of when the last copy is deleted. The copy list knows the
    // producer even if its pin hasn't arrived yet, and the pin record knows it after
    // the in-memory copy of a spilled object is evicted.
    WorkerID producer_worker_id =
        object_manager_.GetLocalObjectProducerWorkerId(object_id);
    if (producer_worker_id.IsNil()) {
      producer_worker_id = local_object_manager_.GetProducerWorkerId(object_id);
    }
    if (!producer_worker_id.IsNil() &&
        objects_freed_at_consume_.insert(object_id).second) {
      FireOnObjectFreed(object_id, producer_worker_id);
    }
    if (local_object_manager_.HoldsPrimaryCopy(object_id)) {
      // This node already holds the primary copy, in memory or spilled; there is
      // nothing to move. A plasma lookup alone would miss a spilled primary.
      continue;
    }
    // The store is asked only when the raylet believes a copy is here, so the common
    // cross-node case skips a plasma round trip on the main thread.
    if (lease_dependency_manager_.CheckObjectLocal(object_id)) {
      // The producer's own pin may never arrive if it dies, and deleting a spilled
      // copy clears objects_freed_at_consume_ only when the pin records a producer.
      const MovedObjectPinResult result =
          PinAndReportMovedObject(object_id, refs[i].owner_address(), producer_worker_id);
      if (result == MovedObjectPinResult::kPinned) {
        // A plain copy was already here, for example from the owner's ray.get on
        // this node, and is now the primary copy. No pull is needed.
        continue;
      }
      if (result == MovedObjectPinResult::kNotPinnable) {
        // The owner is dead or the object is being freed, so no copy of it may
        // be pinned here, and a record would only linger until the worker exits.
        continue;
      }
    }
    // The object is not here, so the wait started by the caller pulls it, and
    // the record makes the arriving copy a move.
    //
    // Or the copy was here but the pin missed: the store evicted it a moment
    // ago and its "object deleted" notification is still queued behind us, so
    // the lease dependency manager still believes it is local and starts no
    // pull. The worker's own fetch of its args then finds the object missing
    // and pulls it, and the record makes that pull a move. Until that pull
    // starts the record belongs to no pull; DisconnectClient erases it if the
    // worker dies first.
    //
    // TODO(CORE-4991): a record that no pull owns has two known gaps. If the task
    // never fetches its args (cancelled or failed before it runs), the record stays
    // until the worker exits, and a later plain pull of the object here is pinned
    // as a move. If another pull of the object is cancelled before the object
    // arrives, CancelPull erases the record and the move doesn't happen.
    object_manager_.MarkMovePull(object_id, worker_id);
  }
}

void NodeManager::CancelGetRequest(const std::shared_ptr<ClientConnection> &client,
                                   const uint8_t *message_data) {
  std::shared_ptr<WorkerInterface> worker = worker_pool_.GetRegisteredWorker(client);

  auto message = flatbuffers::GetRoot<protocol::CancelGetRequest>(message_data);

  if (!worker) {
    worker = worker_pool_.GetRegisteredDriver(client);
  }
  RAY_CHECK(worker);

  lease_dependency_manager_.CancelGetRequest(worker->WorkerId(), message->request_id());
}

bool NodeManager::CleanupLease(const std::shared_ptr<WorkerInterface> &worker) {
  LeaseID lease_id = worker->GetGrantedLeaseId();
  RAY_LOG(DEBUG).WithField(lease_id) << "Cleaning up lease ";

  const auto &lease_spec = worker->GetGrantedLease().GetLeaseSpecification();
  if ((lease_spec.IsActorCreationTask())) {
    // If this was an actor or actor creation task, convert the worker to an actor.
    ConvertWorkerToActor(worker, lease_spec);
  } else {
    // If this was a non-actor lease, cancel any ray.wait calls that were
    // made during the lease execution.
    lease_dependency_manager_.CancelWaitRequest(worker->WorkerId());
    // Notify the lease dependency manager that this lease has returned.
    lease_dependency_manager_.CancelGetRequest(worker->WorkerId());
  }

  if (!lease_spec.IsActorCreationTask()) {
    worker->GrantLeaseId(LeaseID::Nil());
    worker->SetOwnerAddress(rpc::Address());
  }
  local_lease_manager_.CleanupLease(worker);
  // Actors will be assigned tasks via the core worker and therefore are not idle.
  return !lease_spec.IsActorCreationTask();
}

void NodeManager::ConvertWorkerToActor(const std::shared_ptr<WorkerInterface> &worker,
                                       const LeaseSpecification &lease_spec) {
  RAY_LOG(DEBUG) << "Converting worker to actor";
  ActorID actor_id = lease_spec.ActorId();

  // This was an actor creation task. Convert the worker to an actor.
  worker->AssignActorId(actor_id);

  if (lease_spec.IsDetachedActor()) {
    auto job_id = lease_spec.JobId();
    auto job_config = worker_pool_.GetJobConfig(job_id);
    RAY_CHECK(job_config);
  }
}

void NodeManager::SpillIfOverPrimaryObjectsThreshold() {
  if (RayConfig::instance().object_spilling_config().empty()) {
    RAY_LOG(INFO) << "Object spilling is disabled because spilling config is unspecified";
    return;
  }
  // Trigger object spilling if current usage is above the specified threshold.
  const float allocated_percentage =
      static_cast<float>(local_object_manager_.GetPrimaryBytes()) /
      object_manager_.GetMemoryCapacity();
  if (allocated_percentage >= RayConfig::instance().object_spilling_threshold()) {
    RAY_LOG(INFO) << "Triggering object spilling because current usage "
                  << allocated_percentage * 100 << "% is above threshold "
                  << RayConfig::instance().object_spilling_threshold() * 100 << "%.";
    local_object_manager_.SpillObjectUptoMaxThroughput();
  }
}

void NodeManager::HandleObjectLocal(const ObjectInfo &object_info) {
  const ObjectID &object_id = object_info.object_id;
  // A moved object is pinned as the new primary copy before the call to the
  // lease dependency manager below. That call cancels the wait pull for the
  // object, and when it is the last pull, the pull manager drops the plasma
  // reference it took in PinNewObjectIfNeeded, so the store may evict the copy,
  // and CancelPull erases the move record. Pinning first uses both while they
  // still exist.
  const std::optional<WorkerID> move_requester =
      object_manager_.GetMovePullRequester(object_id);
  bool pin_missed = false;
  if (move_requester.has_value()) {
    rpc::Address owner_address;
    owner_address.set_node_id(object_info.owner_node_id.Binary());
    owner_address.set_ip_address(object_info.owner_ip_address);
    owner_address.set_port(object_info.owner_port);
    owner_address.set_worker_id(object_info.owner_worker_id.Binary());
    pin_missed = PinAndReportMovedObject(object_id,
                                         owner_address,
                                         /*producer_worker_id=*/WorkerID::Nil()) ==
                 MovedObjectPinResult::kNotInStore;
  }
  // Notify the task dependency manager that this object is local.
  const auto ready_lease_ids = lease_dependency_manager_.HandleObjectLocal(object_id);
  if (pin_missed && worker_pool_.GetRegisteredWorker(*move_requester) != nullptr) {
    // The pin missed because the copy is no longer in the store. This happens
    // when the copy was sealed as a plain copy, so nothing held it in the
    // store, and it was evicted before the pull manager could pin it; the
    // record was written in between, by a request that saw the pull in flight.
    // The record is written back only here, after the call above: that call
    // cancels the wait pull, and with the last pull CancelPull erases the
    // record, so a record written earlier would be lost. The worker's own fetch
    // of its args finds the object missing and pulls it again, and the record
    // makes that pull a move. Until then the record belongs to no pull;
    // DisconnectClient erases it if the worker dies first. No record is written
    // for a worker that is already dead, since it will never pull the object.
    object_manager_.MarkMovePull(object_id, *move_requester);
  }
  RAY_LOG(DEBUG).WithField(object_id).WithField(self_node_id_)
      << "Object local on node, " << ready_lease_ids.size() << " tasks ready";
  local_lease_manager_.LeasesUnblocked(ready_lease_ids);

  // Notify the wait manager that this object is local.
  wait_manager_.HandleObjectLocal(object_id);

  auto waiting_workers = absl::flat_hash_set<std::shared_ptr<WorkerInterface>>();
  {
    absl::MutexLock guard(&plasma_object_notification_lock_);
    auto waiting = this->async_plasma_objects_notification_.extract(object_id);
    if (!waiting.empty()) {
      waiting_workers.swap(waiting.mapped());
    }
  }
  rpc::PlasmaObjectReadyRequest request;
  request.set_object_id(object_id.Binary());

  for (const auto &worker : waiting_workers) {
    worker->rpc_client()->PlasmaObjectReady(
        request, [](Status status, const rpc::PlasmaObjectReadyReply &reply) {
          if (!status.ok()) {
            RAY_LOG(INFO) << "Problem with telling worker that plasma object is ready"
                          << status.ToString();
          }
        });
  }

  // An object was created so we may be over the spill
  // threshold now.
  SpillIfOverPrimaryObjectsThreshold();
}

void NodeManager::HandleObjectMissing(const ObjectID &object_id,
                                      const WorkerID &producer_worker_id) {
  // Notify the lease dependency manager that this object is no longer local.
  const auto waiting_lease_ids = lease_dependency_manager_.HandleObjectMissing(object_id);
  std::stringstream result;
  result << "Object missing " << object_id << ", "
         << " on " << self_node_id_ << ", " << waiting_lease_ids.size()
         << " leases waiting";
  if (waiting_lease_ids.size() > 0) {
    result << ", leases: ";
    for (const auto &lease_id : waiting_lease_ids) {
      result << lease_id << "  ";
    }
  }
  RAY_LOG(DEBUG) << result.str();

  // A restored or received copy records no producer, but its hook may have run when
  // the object was moved.
  if (producer_worker_id.IsNil() && !objects_freed_at_consume_.contains(object_id)) {
    return;
  }
  // If the object is spilled, its disk copy is the last one, and deleting it runs the
  // hook instead.
  if (local_object_manager_.HasDiskCopy(object_id)) {
    return;
  }
  // The hook already ran if an actor task on this node moved the object.
  if (objects_freed_at_consume_.erase(object_id) == 0) {
    FireOnObjectFreed(object_id, producer_worker_id);
  }
}

void NodeManager::HandleSpilledCopyDeleted(const ObjectID &object_id,
                                           const WorkerID &producer_worker_id) {
  // If an in-memory copy remains, deleting it runs the hook instead. That copy may be
  // restored or received, which records no producer, so it gets this one.
  if (object_manager_.SetLocalObjectProducerWorkerId(object_id, producer_worker_id)) {
    return;
  }
  // The hook already ran if an actor task on this node moved the object.
  if (objects_freed_at_consume_.erase(object_id) == 0) {
    FireOnObjectFreed(object_id, producer_worker_id);
  }
}

void NodeManager::FireOnObjectFreed(const ObjectID &object_id,
                                    const WorkerID &producer_worker_id) {
  std::shared_ptr<WorkerInterface> worker =
      worker_pool_.GetRegisteredWorker(producer_worker_id);
  if (worker == nullptr) {
    return;
  }
  rpc::OnObjectFreedRequest request;
  request.set_intended_worker_id(producer_worker_id.Binary());
  request.set_object_id(object_id.Binary());
  worker->rpc_client()->OnObjectFreed(
      request,
      [object_id, producer_worker_id](const Status &status,
                                      const rpc::OnObjectFreedReply &reply) {
        if (!status.ok()) {
          RAY_LOG(DEBUG) << absl::StrFormat(
              "Failed to tell worker %s that object %s was freed: %s",
              producer_worker_id.Hex(),
              object_id.Hex(),
              status.ToString());
        }
      });
}

void NodeManager::ProcessSubscribePlasmaReady(
    const std::shared_ptr<ClientConnection> &client, const uint8_t *message_data) {
  std::shared_ptr<WorkerInterface> associated_worker =
      worker_pool_.GetRegisteredWorker(client);
  if (associated_worker == nullptr) {
    associated_worker = worker_pool_.GetRegisteredDriver(client);
  }
  RAY_CHECK(associated_worker != nullptr)
      << "No worker exists for CoreWorker with client: " << client->DebugString();

  auto message = flatbuffers::GetRoot<protocol::SubscribePlasmaReady>(message_data);
  auto id = ObjectID::FromBinary(message->object_id()->str());

  if (lease_dependency_manager_.CheckObjectLocal(id)) {
    // Object is already local, so we directly fire the callback to tell the core worker
    // that the plasma object is ready.
    rpc::PlasmaObjectReadyRequest request;
    request.set_object_id(id.Binary());

    RAY_LOG(DEBUG).WithField(id) << "Object is already local, firing callback directly.";
    associated_worker->rpc_client()->PlasmaObjectReady(
        request, [](Status status, const rpc::PlasmaObjectReadyReply &reply) {
          if (!status.ok()) {
            RAY_LOG(INFO) << "Problem with telling worker that plasma object is ready"
                          << status.ToString();
          }
        });
  } else {
    // The object is not local, so we are subscribing to pull and wait for the objects.
    std::vector<rpc::ObjectReference> refs = {FlatbufferToSingleObjectReference(
        *message->object_id(), *message->owner_address())};

    // NOTE(simon): This call will issue a pull request to remote workers and make sure
    // the object will be local.
    // 1. We currently do not allow user to cancel this call. The object will be pulled
    //    even if the `await object_ref` is cancelled.
    // 2. We currently do not handle edge cases with object eviction where the object
    //    is local at this time but when the core worker was notified, the object is
    //    is evicted. The core worker should be able to handle evicted object in this
    //    case.
    lease_dependency_manager_.StartOrUpdateWaitRequest(associated_worker->WorkerId(),
                                                       refs);

    // Add this worker to the listeners for the object ID.
    {
      absl::MutexLock guard(&plasma_object_notification_lock_);
      async_plasma_objects_notification_[id].insert(associated_worker);
    }
  }
}

void NodeManager::DumpDebugState() const {
  std::fstream fs;
  fs.open(initial_config_.log_dir + "/debug_state.txt",
          std::fstream::out | std::fstream::trunc);
  fs << DebugString();
  fs.close();
}

const NodeManagerConfig &NodeManager::GetInitialConfig() const { return initial_config_; }

std::string NodeManager::DebugString() const {
  std::stringstream result;
  auto debug_start = clock_.SteadyNow();
  result << "NodeManager:";
  result << "\nNode ID: " << self_node_id_;
  result << "\nNode name: " << self_node_name_;
  result << "\nInitialConfigResources: " << initial_config_.resource_config.DebugString();
  result << "\nClusterLeaseManager:\n";
  result << cluster_lease_manager_.DebugStr();
  result << "\nClusterResources:";
  result << "\n" << local_object_manager_.DebugString();
  result << "\n" << object_manager_.DebugString();
  result << "\n" << gcs_client_.DebugString();
  result << "\n" << worker_pool_.DebugString();
  result << "\n" << lease_dependency_manager_.DebugString();
  result << "\n" << wait_manager_.DebugString();
  result << "\n" << core_worker_subscriber_.DebugString();
  {
    absl::MutexLock guard(&plasma_object_notification_lock_);
    result << "\nnum async plasma notifications: "
           << async_plasma_objects_notification_.size();
  }
  result << "\nnum moved objects pinned: " << num_moved_objects_pinned_;
  result << "\nnum moved objects pin failed: " << num_moved_objects_pin_failed_;

  // Event stats.
  result << "\nEvent stats:" << io_service_.stats()->StatsString();

  result << "\nDebugString() time ms: "
         << std::chrono::duration_cast<std::chrono::milliseconds>(clock_.SteadyNow() -
                                                                  debug_start)
                .count();
  return result.str();
}

bool NodeManager::GetObjectsFromPlasma(const std::vector<ObjectID> &object_ids,
                                       std::vector<std::unique_ptr<RayObject>> *results) {
  // Pin the objects in plasma by getting them and holding a reference to
  // the returned buffer.
  // NOTE: the caller must ensure that the objects already exist in plasma before
  // sending a PinObjectIDs request.
  std::vector<plasma::ObjectBuffer> plasma_results;
  // TODO(swang): This `Get` has a timeout of 0, so the plasma store will not
  // block when serving the request. However, if the plasma store is under
  // heavy load, then this request can still block the NodeManager event loop
  // since we must wait for the plasma store's reply. We should consider using
  // an `AsyncGet` instead.
  if (!store_client_->Get(object_ids, /*timeout_ms=*/0, &plasma_results).ok()) {
    return false;
  }

  for (const auto &plasma_result : plasma_results) {
    if (plasma_result.data == nullptr) {
      results->push_back(nullptr);
    } else {
      results->emplace_back(std::unique_ptr<RayObject>(
          new RayObject(plasma_result.data, plasma_result.metadata, {})));
    }
  }
  return true;
}

void NodeManager::HandlePinObjectIDs(rpc::PinObjectIDsRequest request,
                                     rpc::PinObjectIDsReply *reply,
                                     rpc::SendReplyCallback send_reply_callback) {
  std::vector<ObjectID> object_ids;
  object_ids.reserve(request.object_ids_size());
  for (const auto &object_id_binary : request.object_ids()) {
    object_ids.push_back(ObjectID::FromBinary(object_id_binary));
  }

  // Skip pinning if the owner is already known dead
  const auto owner_worker_id = WorkerID::FromBinary(request.owner_address().worker_id());
  const auto owner_node_id = NodeID::FromBinary(request.owner_address().node_id());
  if (failed_workers_cache_.contains(owner_worker_id) ||
      failed_nodes_cache_.contains(owner_node_id)) {
    for (size_t i = 0; i < object_ids.size(); ++i) {
      reply->add_successes(false);
    }
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }

  std::vector<std::unique_ptr<RayObject>> results;
  if (!GetObjectsFromPlasma(object_ids, &results)) {
    for (size_t i = 0; i < object_ids.size(); ++i) {
      reply->add_successes(false);
    }
  } else {
    RAY_CHECK_EQ(object_ids.size(), results.size());
    auto object_id_it = object_ids.begin();
    auto result_it = results.begin();
    while (object_id_it != object_ids.end()) {
      // Note: It is safe to call ObjectPendingDeletion here because the asynchronous
      // deletion can only happen on the same thread as the call to HandlePinObjectIDs.
      // Therefore, a new object cannot be marked for deletion while this function is
      // executing.
      if (*result_it == nullptr ||
          local_object_manager_.ObjectPendingDeletion(*object_id_it)) {
        RAY_LOG(DEBUG).WithField(*object_id_it)
            << "Failed to get object in the object store. This should only happen when "
               "the owner tries to pin an object and it's already been deleted or is "
               "marked for deletion.";
        object_id_it = object_ids.erase(object_id_it);
        result_it = results.erase(result_it);
        reply->add_successes(false);
      } else {
        ++object_id_it;
        ++result_it;
        reply->add_successes(true);
      }
    }
    // Wait for the object to be freed by the owner, which keeps the ref count.
    ObjectID generator_id = request.has_generator_id()
                                ? ObjectID::FromBinary(request.generator_id())
                                : ObjectID::Nil();
    WorkerID producer_worker_id = request.has_producer_worker_id()
                                      ? WorkerID::FromBinary(request.producer_worker_id())
                                      : WorkerID::Nil();
    local_object_manager_.PinObjectsAndWaitForFree(object_ids,
                                                   std::move(results),
                                                   request.owner_address(),
                                                   generator_id,
                                                   producer_worker_id);
  }
  RAY_CHECK_EQ(request.object_ids_size(), reply->successes_size());
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

NodeManager::MovedObjectPinResult NodeManager::PinAndReportMovedObject(
    const ObjectID &object_id,
    const rpc::Address &owner_address,
    const WorkerID &producer_worker_id) {
  if (local_object_manager_.HoldsPrimaryCopy(object_id)) {
    return MovedObjectPinResult::kPinned;
  }
  // The error object that MarkObjectFailed writes for a failed pull has no owner,
  // so nothing would ever free its pin.
  if (WorkerID::FromBinary(owner_address.worker_id()).IsNil()) {
    RAY_LOG(DEBUG).WithField(object_id) << "Not pinning moved object without an owner";
    num_moved_objects_pin_failed_++;
    return MovedObjectPinResult::kNotPinnable;
  }
  if (failed_workers_cache_.contains(WorkerID::FromBinary(owner_address.worker_id())) ||
      failed_nodes_cache_.contains(NodeID::FromBinary(owner_address.node_id()))) {
    RAY_LOG(DEBUG).WithField(object_id)
        << "Not pinning moved object because its owner is dead";
    num_moved_objects_pin_failed_++;
    return MovedObjectPinResult::kNotPinnable;
  }
  // The copy can be pending deletion when the owner died, or freed the object,
  // while the move was in flight; the raylet is about to delete it, so it must
  // not be pinned, whether or not it is still in the store.
  if (local_object_manager_.ObjectPendingDeletion(object_id)) {
    RAY_LOG(DEBUG).WithField(object_id) << "Not pinning moved object being freed";
    num_moved_objects_pin_failed_++;
    return MovedObjectPinResult::kNotPinnable;
  }
  std::vector<ObjectID> object_ids{object_id};
  std::vector<std::unique_ptr<RayObject>> results;
  // The Get misses when the store evicted the copy before this ran. That is
  // possible only for a copy that was sealed before its move was recorded, for
  // example one pulled by the owner's ray.get on this node, with the move
  // request arriving after the seal: a plain seal releases the store reference
  // at once, whereas the sealing chunk of a recorded move keeps it until after
  // the store's notification is handled. The object is pulled again as a move,
  // so the miss isn't counted as a failure.
  if (!GetObjectsFromPlasma(object_ids, &results) || results[0] == nullptr) {
    RAY_LOG(DEBUG).WithField(object_id) << "Moved object is not in the object store";
    return MovedObjectPinResult::kNotInStore;
  }
  // An error value, such as the one a timed-out fetch of a lost object leaves here,
  // has no data to move.
  if (results[0]->IsException()) {
    RAY_LOG(DEBUG).WithField(object_id) << "Not pinning moved object that holds an error";
    num_moved_objects_pin_failed_++;
    return MovedObjectPinResult::kNotPinnable;
  }
  local_object_manager_.PinObjectsAndWaitForFree(object_ids,
                                                 std::move(results),
                                                 owner_address,
                                                 /*generator_id=*/ObjectID::Nil(),
                                                 producer_worker_id);
  object_directory_.ReportObjectPrimaryMoved(object_id, self_node_id_, owner_address);
  num_moved_objects_pinned_++;
  return MovedObjectPinResult::kPinned;
}

void NodeManager::HandleGetSystemConfig(rpc::GetSystemConfigRequest request,
                                        rpc::GetSystemConfigReply *reply,
                                        rpc::SendReplyCallback send_reply_callback) {
  reply->set_system_config(initial_config_.raylet_config);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::HandleGetNodeStats(rpc::GetNodeStatsRequest node_stats_request,
                                     rpc::GetNodeStatsReply *reply,
                                     rpc::SendReplyCallback send_reply_callback) {
  // Report object spilling stats.
  local_object_manager_.FillObjectStoreStats(reply);
  // Report object store stats.
  object_manager_.FillObjectStoreStats(reply);
  // As a result of the HandleGetNodeStats, we are collecting information from all
  // workers on this node. This is done by calling GetCoreWorkerStats on each worker. In
  // order to send up-to-date information back, we wait until all workers have replied,
  // and return the information from HandleNodesStatsRequest. The caller of
  // HandleGetNodeStats should set a timeout so that the rpc finishes even if not all
  // workers have replied.
  auto all_workers = worker_pool_.GetAllRegisteredWorkers(/* filter_dead_workers */ true);
  absl::flat_hash_set<WorkerID> driver_ids;
  for (const auto &driver :
       worker_pool_.GetAllRegisteredDrivers(/* filter_dead_driver */ true)) {
    all_workers.push_back(driver);
    driver_ids.insert(driver->WorkerId());
  }
  if (all_workers.empty()) {
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }
  for (const auto &worker : all_workers) {
    if (worker->IsDead()) {
      continue;
    }
    rpc::GetCoreWorkerStatsRequest request;
    request.set_intended_worker_id(worker->WorkerId().Binary());
    request.set_include_memory_info(node_stats_request.include_memory_info());
    worker->rpc_client()->GetCoreWorkerStats(
        request,
        [reply, worker, all_workers, driver_ids, send_reply_callback](
            const ray::Status &status, const rpc::GetCoreWorkerStatsReply &r) {
          reply->add_core_workers_stats()->MergeFrom(r.core_worker_stats());
          reply->set_num_workers(reply->num_workers() + 1);
          if (reply->num_workers() == all_workers.size()) {
            send_reply_callback(Status::OK(), nullptr, nullptr);
          }
        });
  }
}

namespace {
rpc::ObjectStoreStats AccumulateStoreStats(
    const std::vector<rpc::GetNodeStatsReply> &node_stats) {
  rpc::ObjectStoreStats store_stats;
  for (const auto &reply : node_stats) {
    const auto &cur_store = reply.store_stats();
    // Use max aggregation for time, since the nodes are spilling concurrently.
    store_stats.set_spill_time_total_s(
        std::max(store_stats.spill_time_total_s(), cur_store.spill_time_total_s()));
    store_stats.set_restore_time_total_s(
        std::max(store_stats.restore_time_total_s(), cur_store.restore_time_total_s()));
    // Use sum aggregation for the rest of the metrics.
    store_stats.set_spilled_bytes_total(store_stats.spilled_bytes_total() +
                                        cur_store.spilled_bytes_total());
    store_stats.set_spilled_objects_total(store_stats.spilled_objects_total() +
                                          cur_store.spilled_objects_total());
    store_stats.set_restored_bytes_total(store_stats.restored_bytes_total() +
                                         cur_store.restored_bytes_total());
    store_stats.set_restored_objects_total(store_stats.restored_objects_total() +
                                           cur_store.restored_objects_total());
    store_stats.set_object_store_bytes_used(store_stats.object_store_bytes_used() +
                                            cur_store.object_store_bytes_used());
    store_stats.set_object_store_bytes_avail(store_stats.object_store_bytes_avail() +
                                             cur_store.object_store_bytes_avail());
    store_stats.set_object_store_bytes_primary_copy(
        store_stats.object_store_bytes_primary_copy() +
        cur_store.object_store_bytes_primary_copy());
    store_stats.set_object_store_bytes_fallback(
        store_stats.object_store_bytes_fallback() +
        cur_store.object_store_bytes_fallback());
    store_stats.set_num_local_objects(store_stats.num_local_objects() +
                                      cur_store.num_local_objects());
    if (cur_store.object_pulls_queued()) {
      store_stats.set_object_pulls_queued(true);
    }
    store_stats.set_cumulative_created_objects(store_stats.cumulative_created_objects() +
                                               cur_store.cumulative_created_objects());
    store_stats.set_cumulative_created_bytes(store_stats.cumulative_created_bytes() +
                                             cur_store.cumulative_created_bytes());
  }
  return store_stats;
}

std::string FormatMemoryInfo(const std::vector<rpc::GetNodeStatsReply> &node_stats) {
  // First pass to compute object sizes.
  absl::flat_hash_map<ObjectID, int64_t> object_sizes;
  for (const auto &reply : node_stats) {
    for (const auto &core_worker_stats : reply.core_workers_stats()) {
      for (const auto &object_ref : core_worker_stats.object_refs()) {
        auto obj_id = ObjectID::FromBinary(object_ref.object_id());
        if (object_ref.object_size() > 0) {
          object_sizes[obj_id] = object_ref.object_size();
        }
      }
    }
  }

  std::ostringstream builder;
  builder
      << "----------------------------------------------------------------------------"
         "-----------------------------------------\n";
  builder
      << " Object ID                                                Reference Type    "
         "   Object Size  "
         " Reference Creation Site\n";
  builder
      << "============================================================================"
         "=========================================\n";

  // Second pass builds the summary string for each node.
  for (const auto &reply : node_stats) {
    for (const auto &core_worker_stats : reply.core_workers_stats()) {
      bool pid_printed = false;
      for (const auto &object_ref : core_worker_stats.object_refs()) {
        auto obj_id = ObjectID::FromBinary(object_ref.object_id());
        if (!object_ref.pinned_in_memory() && object_ref.local_ref_count() == 0 &&
            object_ref.submitted_task_ref_count() == 0 &&
            object_ref.contained_in_owned_size() == 0) {
          continue;
        }
        if (obj_id.IsNil()) {
          continue;
        }
        if (!pid_printed) {
          if (core_worker_stats.worker_type() == rpc::WorkerType::DRIVER) {
            builder << "; driver pid=" << core_worker_stats.pid() << "\n";
          } else {
            builder << "; worker pid=" << core_worker_stats.pid() << "\n";
          }
          pid_printed = true;
        }
        builder << obj_id.Hex() << "  ";
        // TODO(ekl) we could convey more information about the reference status.
        if (object_ref.pinned_in_memory()) {
          builder << "PINNED_IN_MEMORY     ";
        } else if (object_ref.submitted_task_ref_count() > 0) {
          builder << "USED_BY_PENDING_TASK ";
        } else if (object_ref.local_ref_count() > 0) {
          builder << "LOCAL_REFERENCE      ";
        } else if (object_ref.contained_in_owned_size() > 0) {
          builder << "CAPTURED_IN_OBJECT   ";
        } else {
          builder << "UNKNOWN_STATUS       ";
        }
        builder << std::right << std::setfill(' ') << std::setw(11);
        if (object_sizes.contains(obj_id)) {
          builder << object_sizes[obj_id];
        } else {
          builder << "          ?";
        }
        builder << "   " << object_ref.call_site();
        builder << "\n";
      }
    }
  }
  builder
      << "----------------------------------------------------------------------------"
         "-----------------------------------------\n";

  return builder.str();
}

}  // namespace

void NodeManager::HandleFormatGlobalMemoryInfo(
    rpc::FormatGlobalMemoryInfoRequest request,
    rpc::FormatGlobalMemoryInfoReply *reply,
    rpc::SendReplyCallback send_reply_callback) {
  auto replies = std::make_shared<std::vector<rpc::GetNodeStatsReply>>();
  auto local_request = std::make_shared<rpc::GetNodeStatsRequest>();
  auto local_reply = std::make_shared<rpc::GetNodeStatsReply>();
  bool include_memory_info = request.include_memory_info();
  local_request->set_include_memory_info(include_memory_info);

  unsigned int num_nodes = remote_node_manager_addresses_.size() + 1;
  rpc::GetNodeStatsRequest stats_req;
  stats_req.set_include_memory_info(include_memory_info);

  auto store_reply =
      [replies, reply, num_nodes, send_reply_callback, include_memory_info](
          rpc::GetNodeStatsReply &&get_node_status_local_reply) {
        replies->push_back(std::move(get_node_status_local_reply));
        if (replies->size() >= num_nodes) {
          if (include_memory_info) {
            reply->set_memory_summary(FormatMemoryInfo(*replies));
          }
          reply->mutable_store_stats()->CopyFrom(AccumulateStoreStats(*replies));
          send_reply_callback(Status::OK(), nullptr, nullptr);
        }
      };

  // Fetch from remote nodes.
  for (const auto &[node_id, address] : remote_node_manager_addresses_) {
    auto addr = rpc::RayletClientPool::GenerateRayletAddress(
        node_id, address.first, address.second);
    auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(addr);
    raylet_client->GetNodeStats(
        stats_req,
        [replies, store_reply](const ray::Status &status, rpc::GetNodeStatsReply &&r) {
          if (!status.ok()) {
            RAY_LOG(ERROR) << "Failed to get remote node stats: " << status.ToString();
          }
          store_reply(std::move(r));
        });
  }

  // Fetch from the local node.
  HandleGetNodeStats(
      stats_req,
      local_reply.get(),
      [local_reply, store_reply](const auto &, const auto &, const auto &) mutable {
        store_reply(std::move(*local_reply));
      });
}

void NodeManager::HandleGlobalGC(rpc::GlobalGCRequest request,
                                 rpc::GlobalGCReply *reply,
                                 rpc::SendReplyCallback send_reply_callback) {
  SetShouldGlobalGC();
}

void NodeManager::TriggerLocalOrGlobalGCIfNeeded() {
  // If plasma store is under high pressure, we should try to schedule a global gc.
  const bool plasma_high_pressure = object_manager_.GetUsedMemoryPercentage() >
                                    plasma_store_usage_trigger_gc_threshold_;
  if (plasma_high_pressure && global_gc_throttler_.CheckAndUpdateIfPossible()) {
    SetShouldGlobalGC();
  }

  if (should_global_gc_) {
    // Always increment the sync message version number so it's always triggered once per
    // call.
    gc_command_sync_version_++;
    ray_syncer_.BroadcastMessageIfNewVersion(syncer::MessageType::COMMANDS);
    should_global_gc_ = false;
  }

  // Trigger local GC if needed.
  const bool local_gc_trigger = clock_.SteadyNow() - local_gc_throttler_.LastRunTime() >
                                std::chrono::nanoseconds(local_gc_interval_ns_);
  if ((local_gc_triggered_by_global_gc_ || local_gc_trigger) &&
      local_gc_throttler_.CheckAndUpdateIfPossible()) {
    auto all_workers = worker_pool_.GetAllRegisteredWorkers();
    for (auto &driver : worker_pool_.GetAllRegisteredDrivers()) {
      all_workers.push_back(std::move(driver));
    }
    RAY_LOG(INFO) << "Sending Python GC request to " << all_workers.size()
                  << " local workers to clean up Python cyclic references.";
    for (const auto &worker : all_workers) {
      worker->rpc_client()->LocalGC(
          rpc::LocalGCRequest{}, [](const ray::Status &, const rpc::LocalGCReply &) {});
    }
    local_gc_triggered_by_global_gc_ = false;
  }
}

void NodeManager::SetShouldGlobalGC() {
  should_global_gc_ = true;
  // We won't see our own request, so trigger local GC in the next heartbeat.
  local_gc_triggered_by_global_gc_ = true;
}

void NodeManager::HandleGetWorkerPIDs(rpc::GetWorkerPIDsRequest request,
                                      rpc::GetWorkerPIDsReply *reply,
                                      rpc::SendReplyCallback send_reply_callback) {
  auto all_workers = worker_pool_.GetAllRegisteredWorkers(/* filter_dead_workers */ true,
                                                          /* filter_io_workers */ true);
  auto drivers = worker_pool_.GetAllRegisteredDrivers(/* filter_dead_drivers */ true,
                                                      /* filter_system_drivers */ true);
  all_workers.insert(all_workers.end(),
                     std::make_move_iterator(drivers.begin()),
                     std::make_move_iterator(drivers.end()));
  for (const auto &worker : all_workers) {
    reply->add_pids(worker->GetProcess().GetId());
  }
  send_reply_callback(Status::OK(), /* success */ nullptr, /* failure */ nullptr);
}

void NodeManager::HandleGetAgentPIDs(rpc::GetAgentPIDsRequest request,
                                     rpc::GetAgentPIDsReply *reply,
                                     rpc::SendReplyCallback send_reply_callback) {
  if (dashboard_agent_manager_) {
    reply->set_dashboard_agent_pid(dashboard_agent_manager_->GetPid());
  }
  if (runtime_env_agent_manager_) {
    reply->set_runtime_env_agent_pid(runtime_env_agent_manager_->GetPid());
  }
  send_reply_callback(Status::OK(), /* success */ nullptr, /* failure */ nullptr);
}

#ifdef __linux__
namespace {

// Scan a cgroup.procs file and return PIDs whose command line references fork_server.py.
//
// \param procs_path Path to the target cgroup's `cgroup.procs` file.
// \return PIDs of matching processes, or an empty vector if the file cannot be read.
std::vector<pid_t> FindForkServerPidsInCgroup(const std::string &procs_path) {
  std::ifstream procs_file(procs_path);
  if (!procs_file.is_open()) {
    return {};
  }
  std::vector<pid_t> fs_pids;
  pid_t cgroup_pid = 0;
  while (procs_file >> cgroup_pid) {
    if (cgroup_pid <= 0) {
      continue;
    }
    std::ifstream cmd_file(absl::StrCat("/proc/", cgroup_pid, "/cmdline"),
                           std::ios::binary);
    if (!cmd_file.is_open()) {
      continue;
    }
    std::string cmdline((std::istreambuf_iterator<char>(cmd_file)),
                        std::istreambuf_iterator<char>());
    if (cmdline.find("fork_server.py") != std::string::npos) {
      fs_pids.push_back(cgroup_pid);
    }
  }
  return fs_pids;
}

// Wait briefly for fork_server.py processes in the workers cgroup to observe lifeline
// EOF and exit so cgroup teardown never races with a shutting-down fork server, sending
// SIGKILL after 200 ms if any remain.
//
// \param workers_cgroup_path Path to the node's workers cgroup directory; no-op if empty.
void DrainForkServersInCgroup(const std::string &workers_cgroup_path) {
  if (workers_cgroup_path.empty()) {
    return;
  }
  const std::string procs_path = absl::StrCat(workers_cgroup_path, "/cgroup.procs");
  const auto grace_deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
  bool sent_sigkill = false;
  auto kill_deadline = grace_deadline;
  while (true) {
    const std::vector<pid_t> fs_pids = FindForkServerPidsInCgroup(procs_path);
    if (fs_pids.empty()) {
      return;
    }
    const auto now = std::chrono::steady_clock::now();
    if (!sent_sigkill && now >= grace_deadline) {
      for (pid_t fs_pid : fs_pids) {
        if (getpgid(fs_pid) == fs_pid) {
          kill(-fs_pid, SIGKILL);
        } else {
          kill(fs_pid, SIGKILL);
        }
      }
      sent_sigkill = true;
      kill_deadline = now + std::chrono::milliseconds(50);
    } else if (sent_sigkill && now >= kill_deadline) {
      return;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
}

}  // namespace
#endif

void NodeManager::Stop() {
  store_client_->Disconnect();
#if !defined(_WIN32)
  // Best-effort process-group cleanup for any remaining workers before shutdown.
  if (RayConfig::instance().process_group_cleanup_enabled()) {
    auto workers = worker_pool_.GetAllRegisteredWorkers(/* filter_dead_workers=*/true,
                                                        /* filter_io_workers=*/false);
    for (const auto &w : workers) {
      auto saved = w->GetSavedProcessGroupId();
      if (saved.has_value()) {
        // During shutdown, escalate immediately to avoid relying on timers.
        CleanupProcessGroupSend(*saved, w->WorkerId(), "Stop", SIGTERM);
        auto probe = KillProcessGroup(*saved, 0);
        const bool group_absent = (probe && probe->value() == ESRCH);
        if (!group_absent) {
          CleanupProcessGroupSend(*saved, w->WorkerId(), "Stop", SIGKILL);
        }
      }
    }
  }
#endif
  object_manager_.Stop();
  dashboard_agent_manager_.reset();
  runtime_env_agent_manager_.reset();
#ifdef __linux__
  if (RayConfig::instance().enable_worker_fork_server() && cgroup_manager_ != nullptr) {
    DrainForkServersInCgroup(cgroup_manager_->GetWorkersCgroupPath());
  }
#endif
  acceptor_.close();
}

void NodeManager::RecordMetrics() {
  recorded_metrics_ = true;
  if (stats::StatsConfig::instance().IsStatsDisabled()) {
    return;
  }

  cluster_lease_manager_.RecordMetrics();
  object_manager_.RecordMetrics();
  local_object_manager_.RecordMetrics();

  auto now = clock_.SteadyNow();
  uint64_t duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             now - last_metrics_recorded_at_)
                             .count();
  last_metrics_recorded_at_ = now;
  object_directory_.RecordMetrics(duration_ms);
  lease_dependency_manager_.RecordMetrics();
}

bool NodeManager::ApplyResourceViewSyncMessages(
    const std::vector<std::shared_ptr<const syncer::RaySyncMessage>> &messages,
    bool *feasibility_changed) {
  bool resource_view_updated = false;
  auto &cluster_resource_manager =
      cluster_resource_scheduler_.GetClusterResourceManager();
  for (const auto &message : messages) {
    const NodeID node_id = NodeID::FromBinary(message->node_id());
    // Resource sync and node liveness notifications can arrive out of order.
    // SetNodeLabels/ResourceCreateUpdated below can recreate a removed node, so
    // reject late resource views before mutating any resource-manager state.
    // Do not require IsNodeAlive(): a new node's resource view may arrive before
    // its ALIVE notification. Only an explicitly observed DEAD is terminal.
    if (failed_nodes_cache_.contains(node_id)) {
      RAY_LOG(DEBUG).WithField(node_id)
          << "Ignoring resource view from a node already marked dead.";
      continue;
    }
    syncer::ResourceViewSyncMessage resource_view_sync_message;
    resource_view_sync_message.ParseFromString(message->sync_message());
    const auto scheduling_node_id = scheduling::NodeID(node_id.Binary());
    const bool was_draining = cluster_resource_manager.HasNode(scheduling_node_id) &&
                              cluster_resource_manager.IsNodeDraining(scheduling_node_id);
    // Set node labels when node added.
    absl::flat_hash_map<std::string, std::string> node_labels =
        MapFromProtobuf(resource_view_sync_message.labels());
    const bool labels_updated = cluster_resource_manager.SetNodeLabels(
        scheduling_node_id, std::move(node_labels));
    ResourceRequest resources;
    for (auto &resource_entry : resource_view_sync_message.resources_total()) {
      resources.Set(scheduling::ResourceID(resource_entry.first),
                    FixedPoint(resource_entry.second));
    }
    const bool capacity_updated = ResourceCreateUpdated(node_id, resources);
    const bool usage_update = UpdateResourceUsage(node_id, resource_view_sync_message);
    const bool draining_cleared =
        was_draining && cluster_resource_manager.HasNode(scheduling_node_id) &&
        !cluster_resource_manager.IsNodeDraining(scheduling_node_id);
    if (feasibility_changed != nullptr) {
      *feasibility_changed |= labels_updated || capacity_updated || draining_cleared;
    }
    resource_view_updated |=
        labels_updated || capacity_updated || draining_cleared || usage_update;
  }
  return resource_view_updated;
}

void NodeManager::ConsumeSyncMessages(
    syncer::MessageType message_type,
    std::vector<std::shared_ptr<const syncer::RaySyncMessage>> messages) {
  if (message_type == syncer::MessageType::RESOURCE_VIEW) {
    bool feasibility_changed = false;
    const bool resource_view_updated =
        ApplyResourceViewSyncMessages(messages, &feasibility_changed);
    // One scheduling pass for the whole batch.
    if (resource_view_updated) {
      cluster_lease_manager_.ScheduleAndGrantLeases(
          /*try_schedule_infeasible=*/feasibility_changed);
    }
  } else if (message_type == syncer::MessageType::COMMANDS) {
    for (const auto &message : messages) {
      syncer::CommandsSyncMessage commands_sync_message;
      commands_sync_message.ParseFromString(message->sync_message());
      if (commands_sync_message.should_global_gc()) {
        local_gc_triggered_by_global_gc_ = true;
      }
    }
  }
}

std::optional<syncer::RaySyncMessage> NodeManager::CreateSyncMessage(
    int64_t after_version, syncer::MessageType message_type) const {
  // This method is only called for the COMMANDS channel, as the RESOURCE_VIEW
  // channel goes through the LocalResourceManager.
  RAY_CHECK_EQ(message_type, syncer::MessageType::COMMANDS);

  // Serialize the COMMANDS message to a byte string to be nested inside the sync message.
  std::string serialized_commands_sync_msg;
  syncer::CommandsSyncMessage commands_sync_message;
  commands_sync_message.set_should_global_gc(true);
  RAY_CHECK(commands_sync_message.SerializeToString(&serialized_commands_sync_msg));

  // Populate the sync message.
  syncer::RaySyncMessage msg;
  msg.set_version(gc_command_sync_version_);
  msg.set_node_id(self_node_id_.Binary());
  msg.set_message_type(syncer::MessageType::COMMANDS);
  msg.set_sync_message(std::move(serialized_commands_sync_msg));

  return std::make_optional(std::move(msg));
}

bool NodeManager::MarkKillWorkerInProgress() {
  absl::MutexLock lock(&worker_killing_in_progress_mutex_);
  if (worker_killing_in_progress_) {
    return false;
  }
  worker_killing_in_progress_ = true;
  for (auto &monitor : memory_monitors_) {
    monitor->Disable();
  }
  return true;
}

void NodeManager::ReleaseKillWorkerInProgress() {
  absl::MutexLock lock(&worker_killing_in_progress_mutex_);
  worker_killing_in_progress_ = false;
  for (auto &monitor : memory_monitors_) {
    monitor->Enable();
  }
}

// Picks the workers and kills the process if the memory usage is above the threshold.
KillWorkersCallback NodeManager::CreateKillWorkersCallback() {
  return [this](std::string trigger_reason) {
    if (!MarkKillWorkerInProgress()) {
      return;
    }
    io_service_.post(
        [this, trigger_reason = std::move(trigger_reason)]() {
          std::vector<std::shared_ptr<WorkerInterface>> workers =
              worker_pool_.GetAllRegisteredWorkers(/* filter_dead_workers */ true,
                                                   /* filter_io_workers */ true);
          if (workers.empty()) {
            RAY_LOG_EVERY_MS(WARNING, 5000)
                << "Memory usage above threshold but no workers are available for "
                   "killing. This could be due to a worker memory leak, or idle "
                   "workers occupying most of the memory.";
            ReleaseKillWorkerInProgress();
            return;
          }
          ProcessesMemorySnapshot process_memory_snapshot =
              MemoryMonitorUtils::TakePerProcessMemorySnapshot();
          MemoryUsageSnapshot memory_usage_snapshot;
          if (initial_config_.enable_resource_isolation) {
            StatusSetOr<std::pair<MemoryUsageSnapshot, MemoryUsageSnapshot>,
                        StatusT::NotFound>
                user_and_system_slice_memory_snapshot_or =
                    MemoryMonitorUtils::TakeUserAndSystemSliceMemoryUsageSnapshot(
                        cgroup_manager_->GetUserCgroupPath(),
                        cgroup_manager_->GetSystemCgroupPath());
            if (!user_and_system_slice_memory_snapshot_or.has_value()) {
              RAY_LOG_EVERY_MS(ERROR, MemoryMonitorInterface::kErrorLogIntervalMs)
                  << absl::StrFormat(
                         "Failed to take user and system slice memory snapshot due to: "
                         "%s. "
                         "Skipping this resource-isolation worker killing decision.",
                         user_and_system_slice_memory_snapshot_or.message());
              ReleaseKillWorkerInProgress();
              return;
            }
            memory_usage_snapshot =
                user_and_system_slice_memory_snapshot_or.value().first;
          } else {
            // Same snapshot ThresholdMemoryMonitor fires on (RAM + swap when
            // count_swap_in_memory_monitor is on); the policy recomputes its
            // threshold from it.
            memory_usage_snapshot =
                MemoryMonitorUtils::TakeMonitoredSystemMemoryUsageSnapshot(
                    MemoryMonitorInterface::kDefaultCgroupPath);
          }

          std::vector<std::pair<std::shared_ptr<WorkerInterface>, bool>>
              workers_to_kill_and_should_retry =
                  worker_killing_policy_->SelectWorkersToKill(
                      workers, process_memory_snapshot, memory_usage_snapshot);
          if (workers_to_kill_and_should_retry.empty()) {
            ReleaseKillWorkerInProgress();
            return;
          }

          std::string oom_kill_details = CreateOomKillMessageDetails(
              workers_to_kill_and_should_retry,
              workers,
              self_node_id_,
              memory_usage_snapshot,
              store_client_->GetMemoryUsage().value_or("Not available"),
              process_memory_snapshot,
              trigger_reason);
          std::string oom_kill_suggestions =
              CreateOomKillMessageSuggestions(workers_to_kill_and_should_retry);

          RAY_LOG(INFO) << absl::StrFormat(
              "Killing %d worker(s), kill details: %s\n suggestions: %s",
              workers_to_kill_and_should_retry.size(),
              oom_kill_details,
              oom_kill_suggestions);

          std::string worker_exit_message = absl::StrFormat(
              "%d worker(s) were killed due to the node running low on memory. %s\n%s",
              workers_to_kill_and_should_retry.size(),
              oom_kill_details,
              oom_kill_suggestions);

          // Report the event to the dashboard.
          RAY_EVENT_EVERY_MS(ERROR, "Out of Memory", 10 * 1000) << worker_exit_message;

          for (const auto &[worker_to_kill, should_retry] :
               workers_to_kill_and_should_retry) {
            // Mark the worker as failure and raise an exception from a caller.
            rpc::RayErrorInfo worker_failure_reason;
            worker_failure_reason.set_error_message(worker_exit_message);
            worker_failure_reason.set_error_type(rpc::ErrorType::OUT_OF_MEMORY);

            if (!worker_to_kill->GetGrantedLeaseId().IsNil()) {
              SetWorkerFailureReason(worker_to_kill->GetGrantedLeaseId(),
                                     worker_failure_reason,
                                     should_retry);
            }

            std::optional<int64_t> memory_used_bytes_at_death;
            auto memory_used_or = MemoryMonitorUtils::GetProcessUsedMemoryBytes(
                process_memory_snapshot, worker_to_kill->GetProcess().GetId());
            if (memory_used_or.has_value()) {
              memory_used_bytes_at_death = memory_used_or.value();
            }

            DestroyWorker(worker_to_kill,
                          rpc::WorkerExitType::NODE_OUT_OF_MEMORY,
                          worker_exit_message,
                          true /* force */,
                          memory_used_bytes_at_death);

            if (worker_to_kill->GetWorkerType() == rpc::WorkerType::DRIVER) {
              // TODO(sang): Add the job entrypoint to the name.
              memory_manager_worker_eviction_total_count_.Record(
                  1,
                  {{"Type", "MemoryManager.DriverEviction.Total"}, {"Name", "Driver"}});
            } else if (worker_to_kill->GetGrantedLeaseId().IsNil()) {
              memory_manager_worker_eviction_total_count_.Record(
                  1,
                  {{"Type", "MemoryManager.IdleWorkerEviction.Total"},
                   {"Name", "Idle Worker"}});
            } else if (worker_to_kill->GetActorId().IsNil()) {
              const RayLease &ray_lease = worker_to_kill->GetGrantedLease();
              memory_manager_worker_eviction_total_count_.Record(
                  1,
                  {{"Type", "MemoryManager.TaskEviction.Total"},
                   {"Name", ray_lease.GetLeaseSpecification().GetTaskName()}});
            } else {
              const RayLease &ray_lease = worker_to_kill->GetGrantedLease();
              memory_manager_worker_eviction_total_count_.Record(
                  1,
                  {{"Type", "MemoryManager.ActorEviction.Total"},
                   {"Name", ray_lease.GetLeaseSpecification().GetTaskName()}});
            }
          }
          ReleaseKillWorkerInProgress();
        },
        "NodeManager.KillWorkersCallback");
  };
}

std::string NodeManager::CreateWorkerMemoryUsageDetails(
    const ProcessesMemorySnapshot &process_memory_snapshot,
    const std::shared_ptr<WorkerInterface> &worker) const {
  pid_t pid = worker->GetProcess().GetId();
  StatusSetOr<int64_t, StatusT::NotFound> used_bytes_or =
      MemoryMonitorUtils::GetProcessUsedMemoryBytes(process_memory_snapshot, pid);
  std::string process_used_bytes_gb = "Not Found";
  if (used_bytes_or.has_value()) {
    int64_t used_bytes = used_bytes_or.value();
    process_used_bytes_gb =
        absl::StrFormat("%.2f", static_cast<float>(used_bytes) / 1024 / 1024 / 1024);
  } else {
    RAY_LOG_EVERY_MS(WARNING, 60000) << used_bytes_or.message();
  }

  std::string worker_type_str = "";
  std::string lease_str = "";
  if (worker->GetGrantedLeaseId().IsNil()) {
    worker_type_str = "(Worker with no lease granted: ";
  } else {
    if (worker->GetActorId().IsNil()) {
      worker_type_str = "(Task: ";
    } else {
      worker_type_str = absl::StrFormat("(Actor(%s): ", worker->GetActorId().Hex());
    }
    lease_str =
        absl::StrFormat("job ID=%s, lease ID=%s, task name=%s, required resources=%s, ",
                        worker->GetGrantedLease().GetLeaseSpecification().JobId().Hex(),
                        worker->GetGrantedLeaseId().Hex(),
                        worker->GetGrantedLease().GetLeaseSpecification().GetTaskName(),
                        worker->GetGrantedLease()
                            .GetLeaseSpecification()
                            .GetRequiredResources()
                            .DebugString());
  }
  return absl::StrFormat(
      "%s"
      "%s"
      "pid=%d, actual memory used=%sGB, worker ID=%s)",
      worker_type_str,
      lease_str,
      pid,
      process_used_bytes_gb,
      worker->WorkerId().Hex());
}

std::string NodeManager::CreateOomKillMessageDetails(
    const std::vector<std::pair<std::shared_ptr<WorkerInterface>, bool>> &workers_to_kill,
    const std::vector<std::shared_ptr<WorkerInterface>> &all_workers,
    const NodeID &node_id,
    const MemoryUsageSnapshot &memory_usage_snapshot,
    const std::string &object_store_memory_usage,
    const ProcessesMemorySnapshot &process_memory_snapshot,
    const std::string &trigger_reason) const {
  if (workers_to_kill.empty()) {
    return "";
  }

  float usage_fraction = static_cast<float>(memory_usage_snapshot.used_bytes) /
                         memory_usage_snapshot.total_bytes;
  std::string used_bytes_gb = absl::StrFormat(
      "%.2f", static_cast<float>(memory_usage_snapshot.used_bytes) / 1024 / 1024 / 1024);
  std::string total_bytes_gb = absl::StrFormat(
      "%.2f", static_cast<float>(memory_usage_snapshot.total_bytes) / 1024 / 1024 / 1024);

  const auto &first_worker = workers_to_kill.front().first;
  std::string node_ip = first_worker->IpAddress();

  std::vector<std::string> worker_details;
  absl::flat_hash_set<pid_t> workers_to_kill_pids;
  int64_t total_non_selected_idle_workers = 0;
  int64_t total_non_selected_idle_workers_uss_bytes = 0;
  for (const auto &[worker, should_retry] : workers_to_kill) {
    workers_to_kill_pids.insert(worker->GetProcess().GetId());
    worker_details.push_back(
        absl::StrFormat("Selected to kill: %s",
                        CreateWorkerMemoryUsageDetails(process_memory_snapshot, worker)));
  }
  for (const std::shared_ptr<WorkerInterface> &worker : all_workers) {
    if (!workers_to_kill_pids.contains(worker->GetProcess().GetId())) {
      if (worker->GetGrantedLeaseId().IsNil()) {
        total_non_selected_idle_workers++;
        StatusSetOr<int64_t, StatusT::NotFound> used_bytes_or =
            MemoryMonitorUtils::GetProcessUsedMemoryBytes(process_memory_snapshot,
                                                          worker->GetProcess().GetId());
        if (used_bytes_or.has_value()) {
          total_non_selected_idle_workers_uss_bytes += used_bytes_or.value();
        } else {
          RAY_LOG_EVERY_MS(WARNING, 60000) << used_bytes_or.message();
        }
      } else {
        worker_details.push_back(
            CreateWorkerMemoryUsageDetails(process_memory_snapshot, worker));
      }
    }
  }

  // Note: with count_swap_in_memory_monitor=true the second figure is the
  // memory limit the OOM killer enforces (RAM + cgroup swap.max), not
  // physical RAM. With the flag off it equals physical RAM.
  return absl::StrFormat(
      "Memory on the node (IP: %s, ID: %s) was %sGB used / %sGB limit (%f)\n"
      "OOM kill reason: %s\n"
      "Object store memory usage: [%s]\n"
      "Ray killed %d worker(s) based on the killing policy\n"
      "Considered workers: [\n%s\n]\n"
      "Total non-selected idle workers: %d\n"
      "Total non-selected idle workers USS bytes: %sGB\n"
      "To see more information about memory usage on this node, "
      "use `ray logs raylet.out -ip %s`\n"
      "Top 10 memory users: %s",
      node_ip,
      node_id.Hex(),
      used_bytes_gb,
      total_bytes_gb,
      usage_fraction,
      trigger_reason,
      object_store_memory_usage,
      workers_to_kill.size(),
      absl::StrJoin(worker_details, "\n"),
      total_non_selected_idle_workers,
      absl::StrFormat("%.2f",
                      static_cast<float>(total_non_selected_idle_workers_uss_bytes) /
                          1024 / 1024 / 1024),
      node_ip,
      MemoryMonitorUtils::TopNMemoryDebugString(10, process_memory_snapshot));
}

std::string NodeManager::CreateOomKillMessageSuggestions(
    const std::vector<std::pair<std::shared_ptr<WorkerInterface>, bool>> &workers_to_kill)
    const {
  std::stringstream not_retriable_recommendation_ss;
  bool has_non_retriable_task = false;
  bool has_non_retriable_actor = false;

  for (const auto &[worker, should_retry] : workers_to_kill) {
    if (worker->GetGrantedLeaseId().IsNil()) {
      // Workers with no lease granted doesn't count as non-retriable tasks or actors.
      continue;
    }
    if (!worker->GetGrantedLease().GetLeaseSpecification().IsRetriable()) {
      if (worker->GetGrantedLease().GetLeaseSpecification().IsNormalTask()) {
        has_non_retriable_task = true;
      } else {
        has_non_retriable_actor = true;
      }
    }
  }

  if (has_non_retriable_task || has_non_retriable_actor) {
    not_retriable_recommendation_ss << "Set ";
    std::vector<std::string> not_retriable_recommendations;
    if (has_non_retriable_task) {
      not_retriable_recommendations.push_back("max_retries");
    }
    if (has_non_retriable_actor) {
      not_retriable_recommendations.push_back("max_restarts and max_task_retries");
    }
    not_retriable_recommendation_ss << absl::StrJoin(not_retriable_recommendations, ", ");
    not_retriable_recommendation_ss
        << " to enable retry when the task crashes due to OOM. ";
  }

  return absl::StrFormat(
      "Refer to the documentation on how to address the out of memory issue: "
      "https://docs.ray.io/en/latest/ray-observability/user-guides/debug-apps/"
      "debug-memory.html. "
      "Consider provisioning more memory on this node or reducing task "
      "parallelism by requesting more CPUs per task. %s"
      "To adjust the kill "
      "threshold, set the environment variable "
      "`RAY_memory_usage_threshold` when starting Ray. "
      "To disable worker killing, set the environment variable "
      "`RAY_memory_monitor_refresh_ms` to zero. "
      "Since 2.56, Ray updated the oom killing policy to enabling killing "
      "multiple workers and selecting workers based on the time since "
      "the task start executing. To revert to the legacy policy of "
      "determining worker to oom kill based on owner group size or only "
      "selecting a single worker to kill at a time, set the environment "
      "variable `RAY_worker_killing_policy_by_group` to true before "
      "starting Ray. If the idle workers have a non-trivial memory footprint "
      "at the time of OOM (check OOM log for non-selected idle workers), "
      "consider setting the environment variable "
      "`RAY_idle_worker_killing_memory_threshold_bytes` to a lower value "
      "to consider idle workers with lower memory footprint for killing.",
      not_retriable_recommendation_ss.str());
}

void NodeManager::SetWorkerFailureReason(const LeaseID &lease_id,
                                         const rpc::RayErrorInfo &failure_reason,
                                         bool should_retry) {
  RAY_LOG(DEBUG).WithField(lease_id) << "set failure reason for lease ";
  ray::TaskFailureEntry entry(failure_reason, should_retry, clock_);
  auto result = worker_failure_reasons_.emplace(lease_id, std::move(entry));
  if (!result.second) {
    RAY_LOG(WARNING).WithField(lease_id)
        << "Trying to insert failure reason more than once for the same "
           "worker, the previous failure will be removed.";
  }
}

void NodeManager::GCWorkerFailureReason() {
  for (const auto &entry : worker_failure_reasons_) {
    auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           clock_.SteadyNow() - entry.second.creation_time_)
                           .count();
    if (duration_ms >
        static_cast<int64_t>(RayConfig::instance().task_failure_entry_ttl_ms())) {
      RAY_LOG(INFO).WithField(entry.first)
          << "Removing worker failure reason since it expired";
      worker_failure_reasons_.erase(entry.first);
    }
  }
}

void NodeManager::AddCancelledLeaseTombstone(const LeaseID &lease_id) {
  if (!cancelled_lease_tombstones_.insert(lease_id).second) {
    return;
  }
  cancelled_lease_tombstone_queue_.emplace_back(lease_id, clock_.SteadyNow());
  const auto max_tombstones = RayConfig::instance().max_cancelled_lease_tombstones();
  if (cancelled_lease_tombstones_.size() > max_tombstones) {
    const auto &oldest = cancelled_lease_tombstone_queue_.front();
    cancelled_lease_tombstones_.erase(oldest.first);
    cancelled_lease_tombstone_queue_.pop_front();
  }
}

void NodeManager::GCCancelledLeaseTombstones() {
  const auto ttl_ms =
      static_cast<int64_t>(RayConfig::instance().cancelled_lease_tombstone_ttl_ms());
  const auto now = clock_.SteadyNow();
  while (!cancelled_lease_tombstone_queue_.empty()) {
    const auto &oldest = cancelled_lease_tombstone_queue_.front();
    auto age_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(now - oldest.second)
            .count();
    if (age_ms <= ttl_ms) {
      break;
    }
    cancelled_lease_tombstones_.erase(oldest.first);
    cancelled_lease_tombstone_queue_.pop_front();
  }
}

void NodeManager::ReportWorkerOomKillStats() {
  if (number_workers_killed_by_oom_ > 0) {
    RAY_LOG(ERROR) << number_workers_killed_by_oom_
                   << " Workers (tasks / actors) killed due to memory pressure (OOM), "
                   << number_workers_killed_
                   << " Workers crashed due to other reasons at node (ID: "
                   << self_node_id_ << ", IP: " << initial_config_.node_manager_address
                   << ") over the last time period. "
                   << "To see more information about the Workers killed on this node, "
                   << "use `ray logs raylet.out -ip "
                   << initial_config_.node_manager_address << "`\n\n"
                   << CreateOomKillMessageSuggestions({});
  }
  number_workers_killed_by_oom_ = 0;
  number_workers_killed_ = 0;
}

std::unique_ptr<AgentManager> NodeManager::CreateDashboardAgentManager(
    const NodeID &self_node_id, const NodeManagerConfig &config) {
  auto agent_command_line = ParseCommandLine(config.dashboard_agent_command);

  if (agent_command_line.empty()) {
    return nullptr;
  }

  for (auto &arg : agent_command_line) {
    auto node_manager_port_position = arg.find(kNodeManagerPortPlaceholder);
    if (node_manager_port_position != std::string::npos) {
      arg.replace(node_manager_port_position,
                  strlen(kNodeManagerPortPlaceholder),
                  std::to_string(GetServerPort()));
    }
  }
  // Disable metrics report if needed.
  if (!RayConfig::instance().enable_metrics_collection()) {
    agent_command_line.emplace_back("--disable-metrics-collection");
  }

  std::string agent_name = "dashboard_agent";
  // TODO(ryw): after thorough testing, we can disable the fate_shares flag and let a
  // dashboard agent crash no longer lead to a raylet crash.
  auto options = AgentManager::Options({self_node_id,
                                        agent_name,
                                        agent_command_line,
                                        /*fate_shares=*/true});
  return std::make_unique<AgentManager>(
      std::move(options),
      /*delay_executor=*/
      [this](std::function<void()> task, uint32_t delay_ms) {
        return execute_after(
            io_service_, std::move(task), std::chrono::milliseconds(delay_ms));
      },
      this->shutdown_raylet_gracefully_,
      true,
      add_process_to_system_cgroup_hook_);
}

std::tuple<int, int, int> NodeManager::WaitForDashboardAgentPorts(
    const NodeID &self_node_id, const NodeManagerConfig &config) {
  int metrics_agent_port = config.metrics_agent_port;
  if (metrics_agent_port == 0) {
    RAY_ASSIGN_OR_CHECK_SET(
        metrics_agent_port,
        WaitForPersistedPort(config.session_dir, self_node_id, kMetricsAgentPortName));
  }
  int metrics_export_port = config.metrics_export_port;
  if (metrics_export_port == 0) {
    RAY_ASSIGN_OR_CHECK_SET(
        metrics_export_port,
        WaitForPersistedPort(config.session_dir, self_node_id, kMetricsExportPortName));
  }
  int dashboard_agent_listen_port = config.dashboard_agent_listen_port;
  if (dashboard_agent_listen_port == 0) {
    RAY_ASSIGN_OR_CHECK_SET(
        dashboard_agent_listen_port,
        WaitForPersistedPort(
            config.session_dir, self_node_id, kDashboardAgentListenPortName));
  }
  return {metrics_agent_port, metrics_export_port, dashboard_agent_listen_port};
}

std::unique_ptr<AgentManager> NodeManager::CreateRuntimeEnvAgentManager(
    const NodeID &self_node_id, const NodeManagerConfig &config) {
  auto agent_command_line = ParseCommandLine(config.runtime_env_agent_command);

  if (agent_command_line.empty()) {
    return nullptr;
  }

  for (auto &arg : agent_command_line) {
    auto node_manager_port_position = arg.find(kNodeManagerPortPlaceholder);
    if (node_manager_port_position != std::string::npos) {
      arg.replace(node_manager_port_position,
                  strlen(kNodeManagerPortPlaceholder),
                  std::to_string(GetServerPort()));
    }
  }

  if (config.enable_resource_isolation && cgroup_manager_ != nullptr) {
    const std::string workers_cgroup_path = cgroup_manager_->GetWorkersCgroupPath();
    if (!workers_cgroup_path.empty()) {
      agent_command_line.push_back(
          absl::StrCat("--workers-cgroup-path=", workers_cgroup_path));
    }
  }

  auto py_cmd_it = config.worker_commands.find(Language::PYTHON);
  if (py_cmd_it != config.worker_commands.end()) {
    for (const std::string &arg : py_cmd_it->second) {
      if (arg == "default_worker.py" || absl::EndsWith(arg, "/default_worker.py")) {
        break;
      }
      if (arg == "-s" || arg == "-S") {
        agent_command_line.push_back("--disable-worker-fork-server");
        break;
      }
    }
  }

  std::string agent_name = "runtime_env_agent";

  auto options = AgentManager::Options({self_node_id,
                                        agent_name,
                                        agent_command_line,
                                        /*fate_shares=*/true});
  return std::make_unique<AgentManager>(
      std::move(options),
      /*delay_executor=*/
      [this](std::function<void()> task, uint32_t delay_ms) {
        return execute_after(
            io_service_, std::move(task), std::chrono::milliseconds(delay_ms));
      },
      this->shutdown_raylet_gracefully_,
      true,
      add_process_to_system_cgroup_hook_);
}

int NodeManager::WaitForRuntimeEnvAgentPort(const NodeID &self_node_id,
                                            const NodeManagerConfig &config) {
  if (config.runtime_env_agent_port != 0) {
    return config.runtime_env_agent_port;
  }
  RAY_ASSIGN_OR_CHECK_SET(
      int port,
      WaitForPersistedPort(config.session_dir, self_node_id, kRuntimeEnvAgentPortName));
  return port;
}

void NodeManager::HandleKillLocalActor(rpc::KillLocalActorRequest request,
                                       rpc::KillLocalActorReply *reply,
                                       rpc::SendReplyCallback send_reply_callback) {
  const auto worker_id = WorkerID::FromBinary(request.worker_id());
  const auto actor_id = ActorID::FromBinary(request.intended_actor_id());
  RAY_LOG(INFO).WithField(worker_id).WithField(actor_id) << "Received KillLocalActor RPC";

  auto worker = worker_pool_.GetRegisteredWorker(worker_id);
  // If the worker is not registered, then it must have already been killed
  if (!worker || worker->IsDead()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "HandleKillLocalActor: worker not registered or already dead, "
           "returning OK without dispatching kill";
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }

  rpc::KillActorRequest kill_actor_request;
  kill_actor_request.set_intended_actor_id(request.intended_actor_id());
  kill_actor_request.set_force_kill(request.force_kill());
  kill_actor_request.mutable_death_cause()->CopyFrom(request.death_cause());
  std::shared_ptr<bool> replied = std::make_shared<bool>(false);

  auto timer = execute_after(
      io_service_,
      [this, send_reply_callback, worker_id, replied]() {
        if (*replied) {
          return;
        }
        auto current_worker = worker_pool_.GetRegisteredWorker(worker_id);
        if (current_worker) {
          // If the worker is still alive, force kill it
          RAY_LOG(INFO) << "Worker with PID=" << current_worker->GetProcess().GetId()
                        << " did not exit after "
                        << RayConfig::instance().kill_worker_timeout_milliseconds()
                        << "ms, force killing with SIGKILL.";
          DestroyWorker(current_worker,
                        rpc::WorkerExitType::INTENDED_SYSTEM_EXIT,
                        "Actor killed by GCS",
                        /*force=*/true);
        }

        *replied = true;
        send_reply_callback(Status::OK(), nullptr, nullptr);
      },
      std::chrono::milliseconds(
          RayConfig::instance().kill_worker_timeout_milliseconds()));

  worker->rpc_client()->KillActor(
      kill_actor_request,
      [actor_id, timer, send_reply_callback, replied](const ray::Status &status,
                                                      const rpc::KillActorReply &) {
        if (*replied) {
          return;
        }
        if (!status.ok()) {
          std::ostringstream stream;
          stream << "KillActor RPC failed for actor " << actor_id << ": "
                 << status.ToString();
          const auto &msg = stream.str();
          RAY_LOG(DEBUG) << msg;
          *replied = true;
          timer->cancel();
          send_reply_callback(Status::Invalid(msg), nullptr, nullptr);
        }
        // NOTE: on a successful kill, we don't expect a reply back from the dead actor.
        // The only case where we receive a reply is if the mismatched actor ID check is
        // triggered.
      });
}

void NodeManager::HandleCancelLocalTask(rpc::CancelLocalTaskRequest request,
                                        rpc::CancelLocalTaskReply *reply,
                                        rpc::SendReplyCallback send_reply_callback) {
  auto executor_worker_id = WorkerID::FromBinary(request.executor_worker_id());

  auto worker = worker_pool_.GetRegisteredWorker(executor_worker_id);
  // If the worker is not registered, then it must have already been killed
  if (!worker || worker->IsDead()) {
    reply->set_attempt_succeeded(true);
    reply->set_requested_task_running(false);
    send_reply_callback(Status::OK(), nullptr, nullptr);
    return;
  }

  WorkerID worker_id = worker->WorkerId();

  rpc::CancelTaskRequest cancel_task_request;
  cancel_task_request.set_intended_task_id(request.intended_task_id());
  cancel_task_request.set_force_kill(request.force_kill());
  cancel_task_request.set_recursive(request.recursive());
  cancel_task_request.set_caller_worker_id(request.caller_worker_id());

  // The timer and RPC response can come back in any order since they can be queued on the
  // io service before either is executed.
  std::shared_ptr<bool> replied = std::make_shared<bool>(false);
  std::shared_ptr<boost::asio::deadline_timer> timer;

  if (request.force_kill()) {
    timer = execute_after(
        io_service_,
        [this, reply, send_reply_callback, worker_id, replied]() {
          if (*replied) {
            return;
          }
          auto current_worker = worker_pool_.GetRegisteredWorker(worker_id);
          if (current_worker) {
            // If the worker is still alive, force kill it
            RAY_LOG(INFO) << "Worker with PID=" << current_worker->GetProcess().GetId()
                          << " did not exit after "
                          << RayConfig::instance().kill_worker_timeout_milliseconds()
                          << "ms, force killing with SIGKILL.";
            DestroyWorker(current_worker,
                          rpc::WorkerExitType::INTENDED_SYSTEM_EXIT,
                          "Force-killed by ray.cancel(force=True)",
                          /*force=*/true);
          }
          *replied = true;
          reply->set_attempt_succeeded(true);
          reply->set_requested_task_running(false);
          send_reply_callback(Status::OK(), nullptr, nullptr);
        },
        std::chrono::milliseconds(
            RayConfig::instance().kill_worker_timeout_milliseconds()));
  }

  worker->rpc_client()->CancelTask(
      cancel_task_request,
      [task_id = request.intended_task_id(),
       executor_worker_id,
       timer,
       reply,
       send_reply_callback,
       replied](const ray::Status &status,
                const rpc::CancelTaskReply &cancel_task_reply) {
        // Check if timer already fired (only relevant for force_kill case)
        if (*replied) {
          return;
        }
        if (!status.ok()) {
          RAY_LOG(WARNING) << "CancelTask RPC failed for task "
                           << TaskID::FromBinary(task_id) << ": " << status.ToString()
                           << "with Worker ID: " << executor_worker_id;
          if (timer) {
            RAY_LOG(INFO) << "Escalating graceful shutdown to SIGKILL instead.";
            return;
          }
        }
        *replied = true;
        reply->set_attempt_succeeded(cancel_task_reply.attempt_succeeded());
        reply->set_requested_task_running(cancel_task_reply.requested_task_running());
        send_reply_callback(status, nullptr, nullptr);
        if (timer) {
          timer->cancel();
        }
      });
}

// Idempotent because ObjectIDs are never reused: re-freeing an id is a no-op.
void NodeManager::HandleFreeLocalObjects(rpc::FreeLocalObjectsRequest request,
                                         rpc::FreeLocalObjectsReply *reply,
                                         rpc::SendReplyCallback send_reply_callback) {
  std::vector<ObjectID> object_ids;
  object_ids.reserve(request.object_ids_size());
  for (const auto &object_id_str : request.object_ids()) {
    object_ids.push_back(ObjectID::FromBinary(object_id_str));
  }
  FreeLocalObjects(object_ids);
  send_reply_callback(Status::OK(), nullptr, nullptr);
}

void NodeManager::FreeLocalObjects(const std::vector<ObjectID> &object_ids) {
  for (const auto &object_id : object_ids) {
    local_object_manager_.ReleaseFreedLocalObject(object_id);
  }
}

}  // namespace ray::raylet
