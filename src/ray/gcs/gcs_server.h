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

#pragma once

#include <functional>
#include <memory>
#include <string>

#include "ray/asio/asio_util.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/asio/io_context_monitor.h"
#include "ray/asio/periodical_runner.h"
#include "ray/common/runtime_env_manager.h"
#include "ray/core_worker_rpc_client/core_worker_client_pool.h"
#include "ray/gcs/gcs_function_manager.h"
#include "ray/gcs/gcs_health_check_manager.h"
#include "ray/gcs/gcs_init_data.h"
#include "ray/gcs/gcs_kv_manager.h"
#include "ray/gcs/gcs_leader_gated_handlers.h"
#include "ray/gcs/gcs_resource_manager.h"
#include "ray/gcs/gcs_server_io_context_policy.h"
#include "ray/gcs/gcs_table_storage.h"
#include "ray/gcs/gcs_task_manager.h"
#include "ray/gcs/leader_election/leader_elector.h"
#include "ray/gcs/metrics.h"
#include "ray/gcs/postable/postable.h"
#include "ray/gcs/pubsub_handler.h"
#include "ray/gcs/runtime_env_handler.h"
#include "ray/gcs/usage_stats_client.h"
#include "ray/observability/metric_interface.h"
#include "ray/observability/ray_event_recorder.h"
#include "ray/pubsub/gcs_publisher.h"
#include "ray/ray_syncer/ray_syncer.h"
#include "ray/raylet/scheduling/cluster_resource_scheduler.h"
#include "ray/raylet_rpc_client/raylet_client_pool.h"
#include "ray/rpc/grpc_server.h"
#include "ray/rpc/metrics_agent_client.h"
#include "ray/util/clock.h"

namespace ray {

namespace rpc {
class ClientCallManager;
}

namespace gcs {

struct GcsServerConfig {
  std::string grpc_server_name = "GcsServer";
  uint16_t grpc_server_port = 0;
  uint16_t grpc_server_thread_num = 1;
  uint16_t metrics_agent_port = 0;
  std::string redis_username;
  std::string redis_password;
  std::string redis_address;
  uint16_t redis_port = 6379;
  bool enable_redis_ssl = false;
  bool retry_redis = true;
  bool enable_sharding_conn = false;
  std::string node_ip_address;
  std::string node_id;
  std::string log_dir;
  // This includes the config list of raylet.
  std::string raylet_config_list;
  std::string session_name;
  // Whether GCS active-passive leader election is enabled. When true, the GCS
  // server boots as passive and its mutating RPCs are gated until it is promoted
  // to the active leader. Defaults to false (single active GCS, legacy behavior).
  bool enable_gcs_leader_election = false;
  // Set only in tests, so the GCS competes for a fake lease instead of the Kubernetes
  // one.
  std::shared_ptr<LeaderLeaseClientInterface> lease_client;
};

class GcsNodeManager;
class GcsActorManager;
class GcsJobManager;
class GcsWorkerManager;
class GcsPlacementGroupScheduler;
class GcsPlacementGroupManager;
class GcsTaskManager;
class RedisStoreClient;
class GcsAutoscalerStateManager;
struct RedisClientOptions;

/// The GcsServer will take over all requests from GcsClient and transparent
/// transmit the command to the backend reliable storage for the time being.
/// In the future, GCS server's main responsibility is to manage meta data
/// and the management of actor creation.
/// For more details, please see the design document.
/// https://docs.google.com/document/d/1d-9qBlsh2UQHo-AWMWR0GptI_Ajwu4SKx0Q0LHKPpeI/edit#heading=h.csi0gaglj2pv
///
/// Notes on lifecycle:
/// 1. Gcs server contains a lot of data member, gcs server outlives all of them.
/// 2. Gcs table storage and all gcs managers share a lifetime, that starts from a
/// `DoStart` call to `Stop`.
class GcsServer {
 public:
  GcsServer(const GcsServerConfig &config,
            const ray::gcs::GcsServerMetrics &metrics,
            instrumented_io_context &main_service);
  virtual ~GcsServer();

  /// Start gcs server.
  void Start();

  /// Stop gcs server.
  void Stop();

  /// Get the port of this gcs server.
  int GetPort() const { return rpc_server_.GetPort(); }

  /// Set a callback invoked once the RPC server has bound to a port.
  void SetPortReadyCallback(std::function<void(int)> cb) {
    port_ready_callback_ = std::move(cb);
  }

  /// Check if gcs server is started.
  bool IsStarted() const { return is_started_; }

  /// Check if gcs server is stopped.
  bool IsStopped() const { return is_stopped_; }

  /// Check if this GCS server instance is currently the active leader.
  /// Stays false once the lease is lost, whatever later sets is_leader_.
  bool IsLeader() const { return is_leader_.load() && !lease_lost_.load(); }

  /// Promote this GCS from passive to active.
  ///
  /// Before it loads the GCS tables or writes anything, it records `epoch` in Redis
  /// as the leader epoch, and from then on Redis rejects the writes of every other
  /// GCS with the same or a lower one; see EnableRedisFencing().
  ///
  /// Must be called on the default io context, which is single threaded and therefore
  /// serializes this against every other control-plane task.
  ///
  /// \param epoch The epoch of the leader lease this GCS acquired, larger than that
  /// of every earlier leader; see LeaderLeaseClientInterface::TryAcquire.
  void PromoteToLeader(int64_t epoch);

  /// Retrieve cluster ID
  const ClusterID &GetClusterId() const { return rpc_server_.GetClusterId(); }

  // TODO(vitsai): string <=> enum generator macro
  enum class StorageType {
    UNKNOWN = 0,
    IN_MEMORY = 1,
    REDIS_PERSIST = 2,
    ROCKSDB_PERSIST = 3,
  };

  static constexpr char kInMemoryStorage[] = "memory";
  static constexpr char kRedisStorage[] = "redis";
  static constexpr char kRocksDbStorage[] = "rocksdb";

  void UpdateGcsResourceManagerInTest(
      const NodeID &node_id,
      const syncer::ResourceViewSyncMessage &resource_view_sync_message) {
    RAY_CHECK(gcs_resource_manager_ != nullptr);
    gcs_resource_manager_->UpdateFromResourceView(node_id, resource_view_sync_message);
  }

 protected:
  // Returns the handler to register for a GrpcService. When leader election is
  // disabled the real handler is used directly (no wrapper, no per-RPC leader
  // check), so non-HA clusters behave exactly as before with zero overhead.
  // When enabled, the real handler is wrapped in a `GatedT` proxy (stored in `slot`
  // to outlive the GrpcService, which holds it by reference) that rejects the
  // service's mutating RPCs while passive. Any `extra` args are forwarded to
  // the proxy constructor.
  template <typename GatedT, typename RealHandlerT, typename... ExtraArgs>
  typename GatedT::HandlerType &MaybeGate(std::unique_ptr<GatedT> &slot,
                                          RealHandlerT &real_handler,
                                          ExtraArgs &&...extra) {
    if (!config_.enable_gcs_leader_election) {
      return real_handler;
    }
    slot = std::make_unique<GatedT>(
        real_handler, [this]() { return IsLeader(); }, std::forward<ExtraArgs>(extra)...);
    return *slot;
  }

  void DoStart(const GcsInitData &gcs_init_data);

  /// Hydrate the managers from GCS tables that were not loaded at DoStart time.
  /// Promotion path only; on the normal boot path each InitXxx() below hydrates its
  /// own manager.
  void HydrateManagers(const GcsInitData &gcs_init_data);

  /// Perform the shared-storage writes a passive GCS skipped during init. Only for
  /// the paths that turn a leader-election-enabled GCS active; with leader election
  /// disabled the InitXxx() methods still write these inline.
  void WriteActiveOnlyKeys();

  /// Start the periodic RecordMetrics() and, when the agent port is already known, the
  /// metrics exporter. Active GCS only; see the definition for why.
  void StartMetricsReporting();

  /// Start the periodic deletion of finished jobs beyond
  /// `maximum_gcs_finished_job_cached_count`. Active GCS only: it writes to the job
  /// table.
  void StartFinishedJobEviction();

  /// Register all GCS gRPC services on rpc_server_ in one place, so each service's
  /// gated-vs-exempt status is explicit and a new service must be added here.
  void RegisterRpcServices();

  /// Initialize gcs node manager.
  void InitGcsNodeManager(const GcsInitData &gcs_init_data);

  /// Initialize gcs health check manager.
  void InitGcsHealthCheckManager(const GcsInitData &gcs_init_data);

  /// Start health checking every alive node in the loaded tables.
  void HydrateHealthCheckManager(const GcsInitData &gcs_init_data);

  /// Start the IOContextMonitor that probes the GCS io_contexts and determines the gRPC
  /// health check status.
  void InitIOContextMonitor();

  /// Initialize gcs resource manager.
  void InitGcsResourceManager(const GcsInitData &gcs_init_data);

  /// Initialize synchronization service
  void InitRaySyncer(const GcsInitData &gcs_init_data);

  /// Initialize cluster resource scheduler.
  void InitClusterResourceScheduler();

  /// Initialize gcs job manager.
  void InitGcsJobManager(
      const GcsInitData &gcs_init_data,
      ray::observability::MetricInterface &running_job_gauge,
      ray::observability::MetricInterface &finished_job_counter,
      ray::observability::MetricInterface &job_duration_in_seconds_gauge);

  /// Initialize gcs actor manager.
  void InitGcsActorManager(const GcsInitData &gcs_init_data,
                           ray::observability::MetricInterface &actor_by_state_gauge,
                           ray::observability::MetricInterface &gcs_actor_by_state_gauge);

  /// Initialize gcs placement group manager.
  void InitGcsPlacementGroupManager(
      const GcsInitData &gcs_init_data,
      ray::observability::MetricInterface &placement_group_gauge,
      ray::observability::MetricInterface
          &placement_group_creation_latency_in_ms_histogram,
      ray::observability::MetricInterface
          &placement_group_scheduling_latency_in_ms_histogram,
      ray::observability::MetricInterface &placement_group_count_gauge);

  /**
   * @brief Initialize the GCS worker manager and rebuild its dead-worker queue from the
   * startup snapshot.
   *
   * @param gcs_init_data Metadata loaded from the store at startup.
   */
  void InitGcsWorkerManager(const GcsInitData &gcs_init_data);

  /// Initialize gcs task manager.
  void InitGcsTaskManager(ray::observability::MetricInterface &task_events_reported_gauge,
                          ray::observability::MetricInterface &task_events_dropped_gauge,
                          ray::observability::MetricInterface &task_events_stored_gauge);

  /// Initialize gcs autoscaling manager.
  void InitGcsAutoscalerStateManager(const GcsInitData &gcs_init_data);

  /// Start the periodic resource load pull.
  void InitGcsResourceLoadPuller();

  /// Initialize usage stats client.
  void InitUsageStatsClient();

  /// Initialize KV manager.
  void InitKVManager();

  /// Persist this GCS server's pid to shared storage (used for GCS process metrics).
  /// Active GCS only; a passive GCS defers this until promotion.
  void WriteGcsPid();

  /// Persist the autoscaler-v2 feature flag to shared storage.
  /// Active GCS only; a passive GCS defers this until promotion.
  void WriteAutoscalerV2Flag();

  /// Initialize KV service.
  void InitKVService();

  /// Initialize function manager.
  void InitFunctionManager();

  /// Initialize PubSub handler.
  void InitPubSubHandler();

  // Init RuntimeENv manager
  void InitRuntimeEnvManager();

  /// Initialize metrics exporter with the given port.
  void InitMetricsExporter(int metrics_agent_port);

  /// Install event listeners.
  void InstallEventListeners();

 private:
  /// Gets the type of KV storage to use from config.
  StorageType GetStorageType() const;

  /// Print debug info periodically.
  void PrintDebugState() const;

  /// Collect stats from each module.
  void RecordMetrics() const;

  /// Get cluster id if persisted, otherwise generate
  /// a new one and persist as necessary.
  /// Expected to be idempotent while server is up.
  /// Makes several InternalKV calls, all in continuation.io_context().
  void GetOrGenerateClusterId(Postable<void(ClusterID cluster_id)> continuation);

  RedisClientOptions GetRedisClientOptions();

  /// Have both Redis store clients check after a reconnect that Redis kept
  /// their acknowledged writes; see RedisContext::EnableWriteWatermark. Called
  /// once this GCS writes to Redis: at startup, or on promotion to leader when
  /// leader election is enabled.
  void EnableRedisWriteWatermarks();

  /// Have both Redis store clients write with the leader epoch `epoch` as the
  /// holder of the leader lease, so that Redis rejects their writes once another
  /// GCS with the same or a higher epoch has written; see
  /// RedisStoreClient::EnableFencing. A GCS whose write is rejected has been
  /// replaced as the leader without noticing, and exits. Only called with leader
  /// election enabled, on promotion.
  void EnableRedisFencing(int64_t epoch);

  /// The rest of PromoteToLeader(), once Redis has recorded this GCS's leader epoch.
  void ContinuePromotion();

  const ray::gcs::GcsServerMetrics &metrics_;

  /// NOTE: the declaration order for data members must follow the dependency structure
  /// between them.
  Clock clock_;
  IOContextProvider<GcsServerIOContextPolicy> io_context_provider_;
  const GcsServerConfig config_;
  const StorageType storage_type_;
  rpc::GrpcServer rpc_server_;
  /// Shared across all Raylet & Core Worker clients.
  rpc::ClientCallManager client_call_manager_;
  rpc::RayletClientPool raylet_client_pool_;
  rpc::CoreWorkerClientPool worker_client_pool_;
  rpc::ClientCallManager resource_load_pull_client_call_manager_;
  rpc::RayletClientPool resource_load_pull_raylet_client_pool_;
  std::shared_ptr<ClusterResourceScheduler> cluster_resource_scheduler_;
  std::unique_ptr<gcs::GcsTableStorage> gcs_table_storage_;
  /// gcs_resource_manager_ depends on cluster_lease_manager_.
  std::unique_ptr<GcsResourceManager> gcs_resource_manager_;
  std::unique_ptr<GcsAutoscalerStateManager> gcs_autoscaler_state_manager_;
  std::unique_ptr<GcsResourceLoadPuller> resource_load_puller_;
  /// A publisher for publishing gcs messages (control-plane pubsub channels).
  std::unique_ptr<pubsub::GcsPublisher> gcs_publisher_;
  /// Publisher for observability pubsub (logs, errors, dashboard resource JSON).
  std::unique_ptr<pubsub::ObservabilityPublisher> observability_publisher_;
  /// The gcs node manager.
  std::unique_ptr<GcsNodeManager> gcs_node_manager_;
  std::shared_ptr<GcsHealthCheckManager> gcs_healthcheck_manager_;
  std::unique_ptr<GcsPlacementGroupManager> gcs_placement_group_manager_;
  std::shared_ptr<GcsActorManager> gcs_actor_manager_;
  /// gcs_placement_group_scheduler_ depends on raylet_client_pool_.
  std::unique_ptr<GcsPlacementGroupScheduler> gcs_placement_group_scheduler_;
  std::unique_ptr<GCSFunctionManager> function_manager_;
  /// Stores references to URIs stored by the GCS for runtime envs.
  std::unique_ptr<ray::RuntimeEnvManager> runtime_env_manager_;
  std::unique_ptr<GcsInternalKVManager> kv_manager_;
  std::unique_ptr<GcsJobManager> gcs_job_manager_;
  rpc::ClientCallManager event_aggregator_client_call_manager_;
  std::unique_ptr<rpc::EventAggregatorClient> event_aggregator_client_;
  std::unique_ptr<observability::RayEventRecorder> ray_event_recorder_;

  // Leader-gated proxy handlers. Each wraps the real service handler and, on a
  // passive GCS, rejects that service's mutating RPCs.
  std::unique_ptr<LeaderGatedNodeInfoHandler> gated_node_info_handler_;
  std::unique_ptr<LeaderGatedActorInfoHandler> gated_actor_info_handler_;
  std::unique_ptr<LeaderGatedJobInfoHandler> gated_job_info_handler_;
  std::unique_ptr<LeaderGatedPlacementGroupInfoHandler>
      gated_placement_group_info_handler_;
  std::unique_ptr<LeaderGatedAutoscalerStateHandler> gated_autoscaler_state_handler_;
  std::unique_ptr<LeaderGatedInternalKVHandler> gated_internal_kv_handler_;
  std::unique_ptr<LeaderGatedNodeResourceInfoHandler> gated_node_resource_info_handler_;
  std::unique_ptr<LeaderGatedWorkerInfoHandler> gated_worker_info_handler_;
  std::unique_ptr<LeaderGatedTaskInfoHandler> gated_task_info_handler_;
  std::unique_ptr<LeaderGatedRuntimeEnvHandler> gated_runtime_env_handler_;
  std::unique_ptr<LeaderGatedControlPlanePubSubHandler>
      gated_control_plane_pubsub_handler_;
  std::unique_ptr<LeaderGatedObservabilityPubSubHandler>
      gated_observability_pubsub_handler_;
  std::unique_ptr<LeaderGatedRayEventExportHandler> gated_ray_event_export_handler_;
  std::unique_ptr<LeaderGatedRaySyncerHandler> gated_ray_syncer_handler_;

  /// Ray Syncer related fields.
  std::unique_ptr<syncer::RaySyncer> ray_syncer_;
  std::unique_ptr<syncer::RaySyncerService> ray_syncer_service_;

  /// The local node ID where the GCS is running.
  const NodeID gcs_node_id_;

  std::unique_ptr<UsageStatsClient> usage_stats_client_;
  std::unique_ptr<GcsWorkerManager> gcs_worker_manager_;
  std::unique_ptr<RuntimeEnvHandler> runtime_env_handler_;
  /// GCS PubSub handler (control-plane).
  std::unique_ptr<ControlPlanePubSubHandler> pubsub_handler_;
  /// Observability pubsub handler.
  std::unique_ptr<ObservabilityPubSubHandler> observability_pubsub_handler_;
  /// GCS Task info manager for managing task states change events.
  std::unique_ptr<GcsTaskManager> gcs_task_manager_;
  /// gRPC based pubsub's periodical runner.
  std::shared_ptr<PeriodicalRunner> pubsub_periodical_runner_;
  std::shared_ptr<PeriodicalRunner> observability_pubsub_periodical_runner_;
  /// The resource load pull's periodical runner.
  std::shared_ptr<PeriodicalRunner> resource_load_pull_periodical_runner_;
  /// The runner to run function periodically.
  std::shared_ptr<PeriodicalRunner> periodical_runner_;
  /// GCS service state flag, which is used for unit tests.
  std::atomic<bool> is_started_;
  std::atomic<bool> is_stopped_;
  /// Whether this GCS is currently the active leader. Initialized from
  /// config_.enable_gcs_leader_election: leader election disabled => always leader
  /// (legacy behavior); enabled => starts passive until promoted.
  std::atomic<bool> is_leader_;
  /// Whether PromoteToLeader() has begun claiming the leader epoch, after which it
  /// loads the GCS tables. Closes the window where is_leader_ is still false but a
  /// promotion is already in flight. Unlike the
  /// flags above it is touched only by PromoteToLeader(), which is pinned to the default
  /// io context, so a plain bool is correct; making it atomic would imply the rest of
  /// that function is safe to call from another thread, and it is not.
  bool promotion_started_ = false;
  bool active_only_keys_written_ = false;
  /// The Redis store clients, for EnableRedisWriteWatermarks() and
  /// EnableRedisFencing(). Null unless
  /// storage is Redis; owned by the table storage and the KV manager.
  RedisStoreClient *redis_tables_client_ = nullptr;
  RedisStoreClient *redis_kv_client_ = nullptr;
  /// Set from the elector's thread when the leader lease is lost, and from a Redis
  /// client's io context when Redis rejects a write as fenced.
  std::atomic<bool> lease_lost_ = false;
  /// Flag to ensure InitMetricsExporter is only called once.
  std::atomic<bool> metrics_exporter_initialized_ = false;
  // Invoked when the RPC server has bound to a port.
  std::function<void(int)> port_ready_callback_;
  /// Client to call a metrics agent gRPC server.
  std::unique_ptr<rpc::MetricsAgentClient> metrics_agent_client_;
  /// Competes for the leader lease and promotes this GCS when it wins. Null when leader
  /// election is disabled.
  /// Declared after everything its callbacks touch, so it is destroyed before them.
  std::unique_ptr<LeaderElector> leader_elector_;
  /// Monitors the GCS io_contexts on a dedicated thread. The health_callback
  /// passed into it is used to set the gRPC health check as SERVING/NOT_SERVING.
  /// Declared last so it is stopped/destroyed before the io_contexts
  /// (owned by io_context_provider_) and metrics it references.
  std::unique_ptr<IOContextMonitorThread> io_context_monitor_thread_;
};

}  // namespace gcs
}  // namespace ray
