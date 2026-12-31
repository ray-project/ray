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

#include "ray/gcs/gcs_server.h"

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/time/time.h"
#include "boost/asio/ip/host_name.hpp"
#include "ray/asio/asio_util.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/ray_config.h"
#include "ray/core_worker_rpc_client/core_worker_client.h"
#include "ray/core_worker_rpc_client/core_worker_client_pool.h"
#include "ray/gcs/actor/gcs_actor_manager.h"
#include "ray/gcs/gcs_autoscaler_state_manager.h"
#include "ray/gcs/gcs_job_manager.h"
#include "ray/gcs/gcs_placement_group_manager.h"
#include "ray/gcs/gcs_resource_manager.h"
#include "ray/gcs/gcs_worker_manager.h"
#include "ray/gcs/grpc_services.h"
#include "ray/gcs/leader_election/leader_election_client_factory.h"
#include "ray/gcs/store_client/in_memory_store_client.h"
#include "ray/gcs/store_client/observable_store_client.h"
#include "ray/gcs/store_client/redis_store_client.h"
#if defined(__linux__)
#include "ray/gcs/store_client/rocksdb_store_client.h"
#endif
#include "ray/gcs/store_client/store_client.h"
#include "ray/gcs/store_client_kv.h"
#include "ray/observability/metric_constants.h"
#include "ray/pubsub/publisher.h"
#include "ray/raylet_rpc_client/raylet_client.h"
#include "ray/rpc/authentication/authentication_token_loader.h"
#include "ray/stats/stats.h"
#include "ray/util/network_util.h"

namespace ray {
namespace gcs {

namespace {

// The subset of GcsServerMetrics the Redis store client records into. Returned
// by value: RedisMetrics holds references, and the referents are owned by the
// GcsServerMetrics the server was constructed with, which outlives it.
RedisMetrics MakeRedisMetrics(const GcsServerMetrics &metrics) {
  return RedisMetrics{metrics.redis_request_payload_bytes_sum,
                      metrics.redis_response_payload_bytes_sum,
                      metrics.redis_command_count_counter};
}

LeaderElectionConfig MakeLeaderElectionConfig(
    const GcsServerConfig &config,
    std::function<void(int64_t)> on_started_leading,
    std::function<void()> on_stopped_leading) {
  RAY_CHECK(!config.node_id.empty()) << "GCS leader election requires a node ID.";
  auto &ray_config = RayConfig::instance();
  LeaderElectionConfig election_config;
  election_config.lease_client =
      config.lease_client != nullptr
          ? config.lease_client
          : LeaderLeaseClientFactory::Create(
                ray_config.gcs_leader_election_lease_namespace(),
                ray_config.gcs_leader_election_lease_name());
  // Unique per GCS process, so a restarted pod never mistakes the old lease for its own.
  election_config.holder_id = boost::asio::ip::host_name() + "_" + config.node_id;
  election_config.lease_duration_seconds =
      ray_config.gcs_leader_election_lease_duration_s();
  election_config.renew_deadline_seconds =
      ray_config.gcs_leader_election_renew_deadline_s();
  election_config.retry_period_seconds = ray_config.gcs_leader_election_retry_period_s();
  election_config.on_started_leading = std::move(on_started_leading);
  election_config.on_stopped_leading = std::move(on_stopped_leading);
  election_config.on_new_leader = [](const std::string &leader) {
    RAY_LOG(INFO) << "Observed GCS leader: " << leader;
  };
  return election_config;
}

}  // namespace

inline std::ostream &operator<<(std::ostream &str, GcsServer::StorageType val) {
  switch (val) {
  case GcsServer::StorageType::IN_MEMORY:
    return str << "StorageType::IN_MEMORY";
  case GcsServer::StorageType::REDIS_PERSIST:
    return str << "StorageType::REDIS_PERSIST";
  case GcsServer::StorageType::ROCKSDB_PERSIST:
    return str << "StorageType::ROCKSDB_PERSIST";
  case GcsServer::StorageType::UNKNOWN:
    return str << "StorageType::UNKNOWN";
  default:
    UNREACHABLE;
  }
}

GcsServer::GcsServer(const ray::gcs::GcsServerConfig &config,
                     const ray::gcs::GcsServerMetrics &metrics,
                     instrumented_io_context &main_service)
    : metrics_(metrics),
      io_context_provider_(main_service),
      config_(config),
      storage_type_(GetStorageType()),
      rpc_server_(config.grpc_server_name,
                  config.grpc_server_port,
                  IsLocalhost(config.node_ip_address),
                  config.grpc_server_thread_num,
                  /*keepalive_time_ms=*/RayConfig::instance().grpc_keepalive_time_ms()),
      client_call_manager_(main_service,
                           /*record_stats=*/true,
                           config.node_ip_address,
                           ClusterID::Nil(),
                           RayConfig::instance().gcs_server_rpc_client_thread_num(),
                           /*call_timeout_ms=*/-1,
                           /*record_network_latency=*/true),
      raylet_client_pool_([this](const rpc::Address &addr) {
        return std::make_shared<ray::rpc::RayletClient>(
            addr,
            this->client_call_manager_,
            /*raylet_unavailable_timeout_callback=*/
            [this, addr]() {
              const NodeID node_id = NodeID::FromBinary(addr.node_id());
              auto alive_node = this->gcs_node_manager_->GetAliveNode(node_id);
              if (!alive_node.has_value()) {
                this->raylet_client_pool_.Disconnect(node_id);
              }
            });
      }),
      worker_client_pool_([this](const rpc::Address &addr) {
        return std::make_shared<rpc::CoreWorkerClient>(
            addr,
            this->client_call_manager_,
            /*core_worker_unavailable_timeout_callback*/ [this, addr]() {
              const NodeID node_id = NodeID::FromBinary(addr.node_id());
              const WorkerID worker_id = WorkerID::FromBinary(addr.worker_id());
              auto alive_node = this->gcs_node_manager_->GetAliveNode(node_id);
              if (!alive_node.has_value()) {
                this->worker_client_pool_.Disconnect(worker_id);
                return;
              }
              auto &node_info = alive_node.value();
              auto remote_address = rpc::RayletClientPool::GenerateRayletAddress(
                  node_id,
                  node_info->node_manager_address(),
                  node_info->node_manager_port());
              auto raylet_client =
                  this->raylet_client_pool_.GetOrConnectByAddress(remote_address);
              // Worker could still be dead even if node is alive.
              raylet_client->IsLocalWorkerDead(
                  worker_id,
                  [this, worker_id, node_id](const Status &status, const auto &reply) {
                    if (!status.ok()) {
                      RAY_LOG(INFO).WithField(worker_id).WithField(node_id)
                          << "Failed to check if worker is dead on request to raylet";
                      return;
                    }
                    if (reply.is_dead()) {
                      RAY_LOG(INFO).WithField(worker_id)
                          << "Disconnect core worker client since it is dead";
                      this->worker_client_pool_.Disconnect(worker_id);
                    }
                  });
            });
      }),
      resource_load_pull_client_call_manager_(
          io_context_provider_.GetIOContext<GcsResourceLoadPuller>(),
          /*record_stats=*/true,
          config.node_ip_address,
          ClusterID::Nil(),
          /*num_threads=*/1,
          /*call_timeout_ms=*/-1,
          /*record_network_latency=*/true),
      resource_load_pull_raylet_client_pool_([this](const rpc::Address &addr) {
        // GetResourceLoad is not retryable, so the unavailable-timeout callback
        // can never fire; the puller's snapshot diff evicts instead.
        return std::make_shared<ray::rpc::RayletClient>(
            addr,
            this->resource_load_pull_client_call_manager_,
            /*raylet_unavailable_timeout_callback=*/[]() {});
      }),
      event_aggregator_client_call_manager_(
          io_context_provider_.GetIOContext<observability::RayEventRecorder>(),
          /*record_stats=*/true,
          config.node_ip_address,
          ClusterID::Nil(),
          RayConfig::instance().gcs_server_rpc_client_thread_num()),
      // Use deferred connection - will connect when actual port is known.
      event_aggregator_client_(std::make_unique<rpc::EventAggregatorClientImpl>(
          event_aggregator_client_call_manager_)),
      ray_event_recorder_(std::make_unique<observability::RayEventRecorder>(
          *event_aggregator_client_,
          PeriodicalRunner::Create(
              io_context_provider_.GetIOContext<observability::RayEventRecorder>()),
          RayConfig::instance().ray_event_recorder_max_queued_events(),
          observability::kMetricSourceGCS,
          metrics_.event_recorder_dropped_events_counter,
          config.node_id.empty() ? NodeID::Nil() : NodeID::FromHex(config.node_id))),
      gcs_node_id_(config.node_id.empty() ? NodeID::Nil()
                                          : NodeID::FromHex(config.node_id)),
      pubsub_periodical_runner_(PeriodicalRunner::Create(
          io_context_provider_.GetIOContext<pubsub::GcsPublisher>())),
      observability_pubsub_periodical_runner_(PeriodicalRunner::Create(
          io_context_provider_.GetIOContext<pubsub::ObservabilityPublisher>())),
      resource_load_pull_periodical_runner_(PeriodicalRunner::Create(
          io_context_provider_.GetIOContext<GcsResourceLoadPuller>())),
      periodical_runner_(
          PeriodicalRunner::Create(io_context_provider_.GetDefaultIOContext())),
      is_started_(false),
      is_stopped_(false),
      // Leader election disabled => always the leader (legacy single-GCS behavior).
      // Enabled => start passive until the leader elector promotes this GCS.
      is_leader_(!config.enable_gcs_leader_election) {
  // Init GCS table storage. Note this is on the default io context, not the one with
  // GcsInternalKVManager, to avoid congestion on the latter.
  RAY_LOG(INFO) << "GCS storage type is " << storage_type_;
  RAY_LOG(INFO).WithField(gcs_node_id_) << "GCS node ID initialized from config";

  auto &io_context = io_context_provider_.GetDefaultIOContext();
  std::shared_ptr<StoreClient> store_client;
  switch (storage_type_) {
  case StorageType::IN_MEMORY:
    store_client = std::make_shared<ObservableStoreClient>(
        std::make_unique<InMemoryStoreClient>(),
        metrics_.storage_operation_latency_in_ms_histogram,
        metrics_.storage_operation_count_counter,
        clock_);
    break;
  case StorageType::REDIS_PERSIST: {
    auto redis_store_client = std::make_shared<RedisStoreClient>(
        io_context, GetRedisClientOptions(), clock_, MakeRedisMetrics(metrics_));
    redis_tables_client_ = redis_store_client.get();
    // Health check Redis periodically and crash if it becomes unavailable.
    // NOTE: periodical_runner_ must run on the same IO context as the Redis client.
    periodical_runner_->RunFnPeriodically(
        [redis_store_client, &io_context] {
          redis_store_client->AsyncCheckHealth(
              {[](const Status &status) {
                 RAY_CHECK_OK(status) << "Redis connection failed unexpectedly.";
               },
               io_context});
        },
        RayConfig::instance().gcs_redis_heartbeat_interval_milliseconds(),
        "GCSServer.redis_health_check");

    // The health check above keeps its own pointer, so its PINGs are not
    // counted as storage operations.
    store_client = MaybeObserve(std::move(redis_store_client),
                                RayConfig::instance().gcs_redis_storage_metrics_enabled(),
                                metrics_.storage_operation_latency_in_ms_histogram,
                                metrics_.storage_operation_count_counter,
                                clock_);
    break;
  }
#if defined(__linux__)
  case StorageType::ROCKSDB_PERSIST:
    // Empty expected_cluster_id: at the moment InitKVManager runs (before
    // GetOrGenerateClusterId), the rpc server's cluster_id is still Nil()
    // and GetClusterId() would RAY_CHECK-fail. RocksDbStoreClient skips
    // the marker check when cluster_id is empty. PVC-mismatch fail-fast
    // (REP §"Stale data protection") requires an external authoritative
    // cluster_id source (e.g. K8s downward API) and is deferred to a
    // follow-on PR.
    //
    // Use a "tables" subdirectory so the KV client (InitKVManager) can
    // open its own separate RocksDB instance at "kv/" without triggering
    // RocksDB's in-process double-open guard (locked_files static map →
    // ENOLCK).
    store_client = std::make_shared<ObservableStoreClient>(
        std::make_unique<RocksDbStoreClient>(
            io_context,
            RayConfig::instance().gcs_storage_path() + "/tables",
            /*expected_cluster_id=*/"",
            RayConfig::instance().gcs_rocksdb_io_pool_size(),
            RayConfig::instance().gcs_rocksdb_strand_buckets()),
        metrics_.storage_operation_latency_in_ms_histogram,
        metrics_.storage_operation_count_counter,
        clock_);
    break;
#endif
  default:
    RAY_LOG(FATAL) << "Unexpected storage type: " << storage_type_;
  }

  gcs_table_storage_ = std::make_unique<GcsTableStorage>(std::move(store_client));

  auto inner_publisher = std::make_unique<pubsub::Publisher>(
      /*channels=*/
      std::vector<rpc::ChannelType>{
          rpc::ChannelType::GCS_ACTOR_CHANNEL,
          rpc::ChannelType::GCS_JOB_CHANNEL,
          rpc::ChannelType::GCS_NODE_INFO_CHANNEL,
          rpc::ChannelType::GCS_WORKER_DELTA_CHANNEL,
          rpc::ChannelType::GCS_NODE_ADDRESS_AND_LIVENESS_CHANNEL},
      /*periodical_runner=*/*pubsub_periodical_runner_,
      /*clock=*/clock_,
      /*subscriber_timeout_ms=*/RayConfig::instance().subscriber_timeout_ms(),
      /*publish_batch_size_=*/RayConfig::instance().publish_batch_size(),
      /*publisher_id=*/NodeID::FromRandom());

  gcs_publisher_ = std::make_unique<pubsub::GcsPublisher>(std::move(inner_publisher));

  auto observability_inner_publisher = std::make_unique<pubsub::Publisher>(
      /*channels=*/
      std::vector<rpc::ChannelType>{rpc::ChannelType::RAY_ERROR_INFO_CHANNEL,
                                    rpc::ChannelType::RAY_LOG_CHANNEL,
                                    rpc::ChannelType::RAY_NODE_RESOURCE_USAGE_CHANNEL},
      /*periodical_runner=*/*observability_pubsub_periodical_runner_,
      /*clock=*/clock_,
      /*subscriber_timeout_ms=*/RayConfig::instance().subscriber_timeout_ms(),
      /*publish_batch_size_=*/RayConfig::instance().publish_batch_size(),
      /*publisher_id=*/NodeID::FromRandom());

  observability_publisher_ = std::make_unique<pubsub::ObservabilityPublisher>(
      std::move(observability_inner_publisher));

  if (config_.enable_gcs_leader_election) {
    RAY_CHECK(storage_type_ == StorageType::REDIS_PERSIST)
        << "GCS leader election requires Redis storage "
           "(StorageType::REDIS_PERSIST).";
    // RedisStoreClient::EnableFencing() checks this too, but only on promotion.
    // Checking here makes a misconfigured standby fail when it starts, not in the
    // middle of a failover.
    RAY_CHECK_LE(RayConfig::instance().maximum_gcs_storage_operation_batch_size(),
                 static_cast<uint32_t>(RedisAsyncContext::kMaxFencedWriteArguments))
        << "With GCS leader election enabled, "
           "maximum_gcs_storage_operation_batch_size must not exceed "
        << RedisAsyncContext::kMaxFencedWriteArguments << ".";
    // Runs on the elector's thread, but promotion must run on the default io context.
    auto on_started_leading = [this](int64_t epoch) {
      io_context_provider_.GetDefaultIOContext().post(
          [this, epoch]() { PromoteToLeader(epoch); }, "GcsServer.PromoteToLeader");
    };
    // Another head may already be writing as the leader, so serving even one more request
    // risks split-brain writes to storage. Close the leader gate before the exit, which
    // takes time to flush the log.
    auto on_stopped_leading = [this]() {
      lease_lost_ = true;
      is_leader_ = false;
      RAY_LOG(FATAL) << "GCS lost the leader lease. Exiting to avoid split-brain.";
    };
    leader_elector_ = std::make_unique<LeaderElector>(MakeLeaderElectionConfig(
        config_, std::move(on_started_leading), std::move(on_stopped_leading)));
  }
}

GcsServer::~GcsServer() { Stop(); }

void GcsServer::Start() {
  // Init KV Manager. This needs to be initialized first here so that
  // it can be used to retrieve the cluster ID.
  InitKVManager();

  if (!config_.enable_gcs_leader_election) {
    EnableRedisWriteWatermarks();
    // Load gcs tables data asynchronously.
    auto gcs_init_data = std::make_shared<GcsInitData>(*gcs_table_storage_);
    gcs_init_data->AsyncLoad({[this, gcs_init_data] {
                                GetOrGenerateClusterId(
                                    {[this, gcs_init_data](ClusterID cluster_id) {
                                       rpc_server_.SetClusterId(cluster_id);
                                       DoStart(*gcs_init_data);
                                     },
                                     io_context_provider_.GetDefaultIOContext()});
                              },
                              io_context_provider_.GetDefaultIOContext()});
    return;
  }

  // Passive boot: do not load GCS tables and do not write to shared storage. Only
  // resolve the cluster ID (waiting for the active leader to write it) and start the
  // RPC server, so gated/allowed RPCs and health checks work. Table loading is
  // deferred to promotion.
  RAY_LOG(INFO) << "GCS leader election is enabled. Starting in passive mode.";
  GetOrGenerateClusterId(
      {[this](ClusterID cluster_id) {
         if (is_stopped_ || lease_lost_) {
           return;
         }
         rpc_server_.SetClusterId(cluster_id);
         if (!IsLeader()) {
           GcsInitData empty_init_data(*gcs_table_storage_);
           DoStart(empty_init_data);
           return;
         }
         // Won the election while resolving the cluster ID, so there is no passive
         // state to promote out of: boot active with the tables loaded, exactly like
         // the leader-election-disabled path above.
         RAY_LOG(INFO) << "GCS was promoted during startup. Starting as the leader.";
         auto gcs_init_data = std::make_shared<GcsInitData>(*gcs_table_storage_);
         gcs_init_data->AsyncLoad({[this, gcs_init_data] {
                                     // The lease may have been lost during the load.
                                     if (lease_lost_ || is_stopped_) {
                                       return;
                                     }
                                     // Init skips these while passive. Written before
                                     // DoStart() opens the port the head waits on.
                                     WriteActiveOnlyKeys();
                                     DoStart(*gcs_init_data);
                                   },
                                   io_context_provider_.GetDefaultIOContext()});
       },
       io_context_provider_.GetDefaultIOContext()});
  RAY_CHECK(leader_elector_ != nullptr)
      << "Leader election is enabled but no leader elector was created.";
  leader_elector_->Run();
}

void GcsServer::GetOrGenerateClusterId(
    Postable<void(ClusterID cluster_id)> continuation) {
  // Also covers the retry timer and the compare-and-set retry, which re-enter here.
  if (is_stopped_ || lease_lost_) {
    return;
  }
  instrumented_io_context &io_context = continuation.io_context();
  static std::string const kClusterIdNamespace = "cluster";
  kv_manager_->GetInstance().Get(
      kClusterIdNamespace,
      kClusterIdKey,
      {[this, continuation = std::move(continuation)](
           std::optional<std::string> provided_cluster_id) mutable {
         if (is_stopped_ || lease_lost_) {
           return;
         }
         // 1. Existing cluster ID found in storage: use it.
         if (provided_cluster_id.has_value()) {
           ClusterID cluster_id = ClusterID::FromBinary(provided_cluster_id.value());
           RAY_LOG(INFO).WithField(cluster_id)
               << "Using existing cluster ID from external storage.";
           std::move(continuation)
               .Dispatch("GcsServer.GetOrGenerateClusterId.continuation", cluster_id);
           return;
         }

         // 2. No Cluster ID yet and this GCS is passive: wait
         // for the active leader to write it. Retry every second.
         if (config_.enable_gcs_leader_election && !IsLeader()) {
           // A passive GCS must not write the cluster ID; wait for the active leader
           // to write it. Rate-limit the log since this retries every second.
           RAY_LOG_EVERY_MS(INFO, 30000)
               << "Cluster ID not found in storage. Waiting for the active GCS leader "
                  "to write it...";
           instrumented_io_context &io_ctx = continuation.io_context();
           execute_after(
               io_ctx,
               [this, continuation = std::move(continuation)]() mutable {
                 GetOrGenerateClusterId(std::move(continuation));
               },
               std::chrono::seconds(1));
           return;
         }

         // 3. No Cluster ID yet and this GCS is active: generate and persist it.
         instrumented_io_context &io_ctx = continuation.io_context();
         ClusterID cluster_id = ClusterID::FromRandom();
         RAY_LOG(INFO).WithField(cluster_id) << "Generated new cluster ID.";
         // A standby's head reads the v2 flag once it sees the cluster ID. Internal KV
         // writes share one connection, so writing the flag first keeps that order.
         if (config_.enable_gcs_leader_election) {
           WriteActiveOnlyKeys();
         }
         kv_manager_->GetInstance().Put(
             kClusterIdNamespace,
             kClusterIdKey,
             cluster_id.Binary(),
             false,
             {[this, cluster_id, continuation = std::move(continuation)](
                  bool added_entry) mutable {
                if (is_stopped_ || lease_lost_) {
                  return;
                }
                // overwrite=false makes this a compare-and-set, so losing it means
                // another head persisted an ID between our Get and this Put. Any ID
                // will do as long as the cluster agrees on one, so adopt the winner's
                // rather than treating the race as fatal.
                if (!added_entry) {
                  RAY_LOG(INFO).WithField(cluster_id)
                      << "Another GCS persisted a cluster ID first. Discarding the one "
                         "generated here and adopting theirs.";
                  GetOrGenerateClusterId(std::move(continuation));
                  return;
                }
                std::move(continuation)
                    .Dispatch("GcsServer.GetOrGenerateClusterId.continuation",
                              cluster_id);
              },
              io_ctx});
       },
       io_context});
}

void GcsServer::DoStart(const GcsInitData &gcs_init_data) {
  InitClusterResourceScheduler();
  InitGcsNodeManager(gcs_init_data);
  InitGcsResourceManager(gcs_init_data);
  InitGcsHealthCheckManager(gcs_init_data);
  InitRaySyncer(gcs_init_data);
  InitKVService();
  InitFunctionManager();
  InitPubSubHandler();
  InitRuntimeEnvManager();
  InitGcsJobManager(gcs_init_data,
                    metrics_.running_job_gauge,
                    metrics_.finished_job_counter,
                    metrics_.job_duration_in_seconds_gauge);
  InitGcsPlacementGroupManager(
      gcs_init_data,
      metrics_.placement_group_gauge,
      metrics_.placement_group_creation_latency_in_ms_histogram,
      metrics_.placement_group_scheduling_latency_in_ms_histogram,
      metrics_.placement_group_count_gauge);
  InitGcsActorManager(
      gcs_init_data, metrics_.actor_by_state_gauge, metrics_.gcs_actor_by_state_gauge);
  InitGcsWorkerManager(gcs_init_data);
  InitGcsTaskManager(metrics_.task_events_reported_gauge,
                     metrics_.task_events_dropped_gauge,
                     metrics_.task_events_stored_gauge);
  InstallEventListeners();
  InitGcsAutoscalerStateManager(gcs_init_data);
  InitGcsResourceLoadPuller();
  InitUsageStatsClient();

  // Register all gRPC services centrally, after every manager/handler is built.
  RegisterRpcServices();

  // Start RPC server when all tables have finished loading initial
  // data.
  rpc_server_.Run();
  if (port_ready_callback_) {
    port_ready_callback_(rpc_server_.GetPort());
  }

  // Start monitoring the io_contexts. The monitor drives the serving status of
  // the gRPC health check service, so it must be started after the RPC server is
  // running (GetHealthCheckService() is only valid once the server is built).
  InitIOContextMonitor();

  periodical_runner_->RunFnPeriodically(
      [this] { PrintDebugState(); },
      /*ms*/ RayConfig::instance().event_stats_print_interval_ms(),
      "GCSServer.deadline_timer.debug_state_event_stats_print");

  // With leader election disabled IsLeader() is always true.
  if (IsLeader()) {
    StartMetricsReporting();
    StartFinishedJobEviction();
  }

  is_started_ = true;
}

void GcsServer::WriteActiveOnlyKeys() {
  if (active_only_keys_written_) {
    return;
  }
  active_only_keys_written_ = true;
  WriteAutoscalerV2Flag();
  WriteGcsPid();
}

void GcsServer::StartMetricsReporting() {
  // Active only because RecordMetrics() writes the actor and placement group usage
  // counters to shared storage. A passive GCS has empty tables, so it would overwrite
  // the active leader's counts with zeroes, and being GCS-initiated the write is not
  // something the RPC gating can catch.
  periodical_runner_->RunFnPeriodically(
      [this] { RecordMetrics(); },
      /*ms*/ RayConfig::instance().metrics_report_interval_ms() / 2,
      "GCSServer.deadline_timer.metrics_report");

  // If the metrics agent port is already known (not dynamically assigned),
  // initialize the metrics exporter now. Otherwise, it will be initialized
  // when the raylet registers and reports the actual port.
  if (config_.metrics_agent_port > 0) {
    InitMetricsExporter(config_.metrics_agent_port);
  }
}

void GcsServer::StartFinishedJobEviction() {
  periodical_runner_->RunFnPeriodically(
      [this] {
        gcs_job_manager_->EvictFinishedJobs([this] {
          auto jobs_in_use = gcs_actor_manager_->GetJobsWithLiveActors();
          auto pg_jobs = gcs_placement_group_manager_->GetJobsWithLivePlacementGroups();
          jobs_in_use.insert(pg_jobs.begin(), pg_jobs.end());
          return jobs_in_use;
        });
      },
      RayConfig::instance().gcs_finished_job_eviction_interval_ms(),
      "GCSServer.deadline_timer.evict_finished_jobs");
}

void GcsServer::HydrateManagers(const GcsInitData &gcs_init_data) {
  // Same order as DoStart: the placement group and actor managers schedule as part of
  // Initialize() and need the resource view already populated. GcsNodeManager does not
  // fan out to the node-added listeners, which here -- unlike in DoStart -- are already
  // installed, so every manager below is hydrated exactly once.
  gcs_node_manager_->Initialize(gcs_init_data);
  gcs_resource_manager_->Initialize(gcs_init_data);
  HydrateHealthCheckManager(gcs_init_data);
  gcs_job_manager_->Initialize(gcs_init_data);
  gcs_placement_group_manager_->Initialize(gcs_init_data);
  gcs_actor_manager_->Initialize(gcs_init_data);
  gcs_worker_manager_->RestoreDeadWorkerIdsQueue(gcs_init_data);
  gcs_autoscaler_state_manager_->Initialize(gcs_init_data);
}

void GcsServer::PromoteToLeader(int64_t epoch) {
  // The leader election callbacks fire on the elector's own threads, so the caller must
  // post to default io context.
  RAY_CHECK(
      io_context_provider_.GetDefaultIOContext().get_executor().running_in_this_thread())
      << "PromoteToLeader() must run on the default io context.";

  // The lease is released in Stop(), so promoting afterwards could overlap the next
  // leader.
  if (is_stopped_ || lease_lost_) {
    RAY_LOG(INFO) << "Ignoring GCS promotion because the server is stopped or has lost "
                     "the leader lease.";
    return;
  }

  // Both conditions are needed. IsLeader() alone leaves a window: it only becomes true
  // once the epoch claim and the table load below complete, so a second call arriving
  // in that window would start a second load. promotion_started_ alone misses the GCS
  // that is already active without having run this path -- leader election disabled.
  // Either way a second load hydrates twice, and hydration is not idempotent
  // everywhere: GcsJobManager bumps a per-job function reference count that would then
  // never drop back to zero.
  if (IsLeader() || promotion_started_) {
    return;
  }
  promotion_started_ = true;

  // Fence the previous leader out before reading or writing anything. It may still
  // believe it holds the lease (a long pause, a partition from the lease store) and
  // keep writing; were it to write while the tables load below, this GCS would start
  // from state that Redis no longer has. Once Redis has recorded this epoch it rejects
  // every write of another GCS with the same or a lower one, and should it already
  // hold a higher one, or the same one for another GCS, this GCS is the stale one and
  // exits instead of becoming the leader.
  RAY_LOG(INFO) << "GCS promoting to leader with epoch " << epoch
                << ". Claiming the epoch in Redis.";
  EnableRedisFencing(epoch);
  redis_tables_client_->AsyncClaimFencingEpoch(
      {[this] { ContinuePromotion(); }, io_context_provider_.GetDefaultIOContext()});
}

void GcsServer::ContinuePromotion() {
  // The lease may have been lost while claiming the epoch.
  if (is_stopped_ || lease_lost_) {
    RAY_LOG(WARNING) << "GCS was stopped or lost the leader lease while claiming the "
                        "leader epoch. Not promoting.";
    return;
  }
  if (!is_started_) {
    // A passive GCS writes nothing to Redis, the watermark included, and it shares
    // the watermark's fields with the leader; it takes them over from here.
    EnableRedisWriteWatermarks();
    // Start() is still resolving the cluster ID. Becoming the leader here also
    // releases that wait (a leader generates the cluster ID instead of waiting for
    // one), and its continuation then boots active with the tables loaded.
    RAY_LOG(INFO) << "GCS promoted to leader before startup finished.";
    is_leader_ = true;
    return;
  }

  RAY_LOG(INFO) << "GCS promoting to leader. Loading GCS tables.";
  auto gcs_init_data = std::make_shared<GcsInitData>(*gcs_table_storage_);
  gcs_init_data->AsyncLoad({[this, gcs_init_data] {
                              // The lease may have been lost during the table load.
                              if (lease_lost_ || is_stopped_) {
                                RAY_LOG(WARNING) << "GCS lost the leader lease while "
                                                    "loading tables. Not promoting.";
                                return;
                              }
                              EnableRedisWriteWatermarks();
                              // Hydrate before opening the gate, so no mutating RPC is
                              // served against half-loaded state, and before promoting
                              // the node manager, so the head node registration retires
                              // the stale head that hydration just loaded.
                              HydrateManagers(*gcs_init_data);
                              // Set is_leader_ before promoting the node manager.
                              is_leader_ = true;
                              gcs_node_manager_->PromoteNodeManager();
                              WriteActiveOnlyKeys();
                              StartMetricsReporting();
                              StartFinishedJobEviction();
                              RAY_LOG(INFO) << "GCS is now the active leader.";
                            },
                            io_context_provider_.GetDefaultIOContext()});
}

void GcsServer::RegisterRpcServices() {
  const int64_t max_rpcs = RayConfig::instance().gcs_max_active_rpcs_per_handler();

  // Leader-gated services: MaybeGate() wraps each handler when leader election is
  // enabled, so a passive GCS rejects mutating RPCs with Status::GcsPassive()
  // while forwarding bootstrap/read RPCs. When leader election is off, MaybeGate()
  // returns the real handler directly with zero overhead. Per-RPC gated/allowed
  // status lives in gcs_leader_gated_handlers.h.
  rpc_server_.RegisterService(std::make_unique<rpc::NodeInfoGrpcService>(
      io_context_provider_.GetIOContext<GcsNodeManager>(),
      MaybeGate(gated_node_info_handler_,
                *gcs_node_manager_,
                std::function<bool(const rpc::GcsNodeInfo &)>(
                    [this](const rpc::GcsNodeInfo &node_info) {
                      return gcs_node_manager_->TryHandlePassiveHeadRegistration(
                          node_info);
                    })),
      max_rpcs));

  rpc_server_.RegisterService(std::make_unique<rpc::NodeResourceInfoGrpcService>(
      io_context_provider_.GetDefaultIOContext(),
      MaybeGate(gated_node_resource_info_handler_, *gcs_resource_manager_),
      max_rpcs));

  rpc_server_.RegisterService(std::make_unique<rpc::JobInfoGrpcService>(
      io_context_provider_.GetDefaultIOContext(),
      MaybeGate(gated_job_info_handler_, *gcs_job_manager_),
      max_rpcs));

  rpc_server_.RegisterService(std::make_unique<rpc::ActorInfoGrpcService>(
      io_context_provider_.GetDefaultIOContext(),
      MaybeGate(gated_actor_info_handler_, *gcs_actor_manager_),
      max_rpcs));

  rpc_server_.RegisterService(std::make_unique<rpc::PlacementGroupInfoGrpcService>(
      io_context_provider_.GetDefaultIOContext(),
      MaybeGate(gated_placement_group_info_handler_, *gcs_placement_group_manager_),
      max_rpcs));

  rpc_server_.RegisterService(
      std::make_unique<rpc::InternalKVGrpcService>(
          io_context_provider_.GetIOContext<GcsInternalKVManager>(),
          MaybeGate(gated_internal_kv_handler_, *kv_manager_),
          /*max_active_rpcs_per_handler_=*/-1),
      false /* token_auth */);

  // Long-poll pubsub services: no active-RPC limit.
  rpc_server_.RegisterService(std::make_unique<rpc::ControlPlanePubSubGrpcService>(
      io_context_provider_.GetIOContext<pubsub::GcsPublisher>(),
      MaybeGate(gated_control_plane_pubsub_handler_, *pubsub_handler_),
      /*max_active_rpcs_per_handler_=*/-1));
  rpc_server_.RegisterService(std::make_unique<rpc::ObservabilityPubSubGrpcService>(
      io_context_provider_.GetIOContext<pubsub::ObservabilityPublisher>(),
      MaybeGate(gated_observability_pubsub_handler_, *observability_pubsub_handler_),
      /*max_active_rpcs_per_handler_=*/-1));

  rpc_server_.RegisterService(std::make_unique<rpc::RuntimeEnvGrpcService>(
      io_context_provider_.GetDefaultIOContext(),
      MaybeGate(gated_runtime_env_handler_, *runtime_env_handler_),
      /*max_active_rpcs_per_handler=*/-1));

  rpc_server_.RegisterService(std::make_unique<rpc::WorkerInfoGrpcService>(
      io_context_provider_.GetDefaultIOContext(),
      MaybeGate(gated_worker_info_handler_, *gcs_worker_manager_),
      max_rpcs));

  rpc_server_.RegisterService(
      std::make_unique<rpc::autoscaler::AutoscalerStateGrpcService>(
          io_context_provider_.GetDefaultIOContext(),
          MaybeGate(gated_autoscaler_state_handler_, *gcs_autoscaler_state_manager_),
          max_rpcs));

  {
    auto &task_io = io_context_provider_.GetIOContext<GcsTaskManager>();
    rpc_server_.RegisterService(std::make_unique<rpc::TaskInfoGrpcService>(
        task_io, MaybeGate(gated_task_info_handler_, *gcs_task_manager_), max_rpcs));
    rpc_server_.RegisterService(std::make_unique<rpc::events::RayEventExportGrpcService>(
        task_io,
        MaybeGate(gated_ray_event_export_handler_, *gcs_task_manager_),
        max_rpcs));
  }

  rpc_server_.RegisterService(std::make_unique<syncer::RaySyncerGrpcService>(
      MaybeGate(gated_ray_syncer_handler_, *ray_syncer_service_)));
}

void GcsServer::Stop() {
  if (!is_stopped_) {
    RAY_LOG(INFO) << "Stopping GCS server.";
    is_stopped_ = true;
    is_leader_ = false;

    // Stop the io_context monitor before tearing down the io_contexts it probes.
    if (io_context_monitor_thread_) {
      io_context_monitor_thread_->Stop();
      // The monitor is the only thing that drives the gRPC health serving
      // status. With it stopped, the last reported status (typically SERVING)
      // would stay cached and be returned to clients on the gRPC threads for
      // the rest of teardown. Explicitly mark the server NOT_SERVING so health
      // checks reflect that GCS is shutting down. This must come after the
      // monitor is stopped so it cannot overwrite the status back to SERVING,
      // and before the RPC server is shut down below (the health check service
      // is only valid while the server is running).
      rpc_server_.GetServer().GetHealthCheckService()->SetServingStatus(
          /*service_name=*/"", false);
    }

    // Flush any remaining events before stopping.
    if (ray_event_recorder_) {
      ray_event_recorder_->StopExportingEvents();
    }

    // Shutdown() destroys the gRPC server, so handlers on the other dedicated contexts
    // must stop first. The RaySyncer one keeps running so open streams can finish.
    constexpr int syncer_idx =
        GcsServerIOContextPolicy::GetDedicatedIOContextIndex<syncer::RaySyncer>();
    const auto &dedicated_contexts = io_context_provider_.GetAllDedicatedIOContexts();
    for (size_t i = 0; i < dedicated_contexts.size(); ++i) {
      if (static_cast<int>(i) != syncer_idx) {
        dedicated_contexts[i]->Stop();
      }
    }
    rpc_server_.Shutdown();
    io_context_provider_.StopAllDedicatedIOContexts();
    ray_syncer_.reset();
    observability_pubsub_handler_.reset();
    pubsub_handler_.reset();
    kv_manager_.reset();

    // Released only after this GCS stops serving, so the next leader never overlaps it.
    if (leader_elector_) {
      leader_elector_->Stop();
    }

    RAY_LOG(INFO) << "GCS server stopped.";
  }
}

void GcsServer::InitGcsNodeManager(const GcsInitData &gcs_init_data) {
  RAY_CHECK(gcs_table_storage_ && gcs_publisher_ && observability_publisher_);
  gcs_node_manager_ = std::make_unique<GcsNodeManager>(
      gcs_publisher_.get(),
      gcs_table_storage_.get(),
      io_context_provider_.GetIOContext<GcsNodeManager>(),
      &raylet_client_pool_,
      rpc_server_.GetClusterId(),
      *ray_event_recorder_,
      config_.session_name,
      observability_publisher_.get(),
      clock_,
      [this]() { return IsLeader(); });
  // Initialize by gcs tables data.
  gcs_node_manager_->Initialize(gcs_init_data);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitGcsHealthCheckManager(const GcsInitData &gcs_init_data) {
  RAY_CHECK(gcs_node_manager_);
  auto node_death_callback = [this](const NodeID &node_id) {
    this->io_context_provider_.GetDefaultIOContext().post(
        [this, node_id] { return gcs_node_manager_->OnNodeFailure(node_id, nullptr); },
        "GcsServer.NodeDeathCallback");
  };

  gcs_healthcheck_manager_ =
      GcsHealthCheckManager::Create(io_context_provider_.GetDefaultIOContext(),
                                    node_death_callback,
                                    metrics_.health_check_rpc_latency_ms_histogram,
                                    clock_);
  HydrateHealthCheckManager(gcs_init_data);
}

void GcsServer::HydrateHealthCheckManager(const GcsInitData &gcs_init_data) {
  for (const auto &item : gcs_init_data.Nodes()) {
    if (item.second.state() == rpc::GcsNodeInfo::ALIVE) {
      auto remote_address =
          rpc::RayletClientPool::GenerateRayletAddress(item.first,
                                                       item.second.node_manager_address(),
                                                       item.second.node_manager_port());
      auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(remote_address);
      gcs_healthcheck_manager_->AddNode(item.first, raylet_client->GetChannel());
    }
  }
}

void GcsServer::InitIOContextMonitor() {
  std::vector<MonitoredIOContext> monitored_io_contexts;
  // The main io_context always contributes to the health check.
  monitored_io_contexts.push_back({"gcs_server_main_io_context",
                                   &io_context_provider_.GetDefaultIOContext(),
                                   /*include_in_health_check=*/true});
  const auto &dedicated_io_contexts = io_context_provider_.GetAllDedicatedIOContexts();
  for (const auto &dedicated_io_context : dedicated_io_contexts) {
    monitored_io_contexts.push_back({dedicated_io_context->GetName(),
                                     &dedicated_io_context->GetIoService(),
                                     dedicated_io_context->UsedForHealthCheck()});
  }

  auto monitor = std::make_unique<IOContextMonitor>(
      std::move(monitored_io_contexts),
      metrics_.io_context_monitor_latency_ms_gauge,
      metrics_.io_context_monitor_unhealthy_counter,
      absl::Milliseconds(RayConfig::instance().io_context_monitor_healthy_deadline_ms()));
  io_context_monitor_thread_ = std::make_unique<IOContextMonitorThread>(
      std::move(monitor),
      absl::Milliseconds(RayConfig::instance().io_context_monitor_probe_interval_ms()),
      [this](bool healthy) {
        // Drive the gRPC default health check service's serving status. Called
        // from the monitor thread; SetServingStatus is thread-safe. The empty
        // service name is the conventional overall-server health that clients
        // (e.g. the GCS client) query.
        rpc_server_.GetServer().GetHealthCheckService()->SetServingStatus(
            /*service_name=*/"", healthy);
      });
  io_context_monitor_thread_->Start();
}

void GcsServer::InitGcsResourceManager(const GcsInitData &gcs_init_data) {
  gcs_resource_manager_ = std::make_unique<GcsResourceManager>(
      io_context_provider_.GetDefaultIOContext(),
      cluster_resource_scheduler_->GetClusterResourceManager(),
      *gcs_node_manager_,
      kGCSNodeID);

  // Initialize by gcs tables data.
  gcs_resource_manager_->Initialize(gcs_init_data);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitGcsResourceLoadPuller() {
  RAY_CHECK(gcs_node_manager_ && gcs_resource_manager_ && gcs_autoscaler_state_manager_);
  resource_load_puller_ = std::make_unique<GcsResourceLoadPuller>(
      io_context_provider_.GetIOContext<GcsResourceLoadPuller>(),
      io_context_provider_.GetDefaultIOContext(),
      resource_load_pull_raylet_client_pool_,
      /*apply_on_main=*/
      [this](rpc::ResourcesData resources) {
        // TODO(vitsai): Remove duplicate reporting to GcsResourceManager
        // after verifying that non-autoscaler paths are taken care of.
        // Currently, GcsResourceManager aggregates reporting from different
        // sources at different intervals, leading to an obviously inconsistent
        // view.
        //
        // Once autoscaler is completely moved to the new mode of consistent
        // per-node reporting, remove this if it is not needed anymore.
        gcs_resource_manager_->UpdateResourceLoads(resources);
        gcs_autoscaler_state_manager_->UpdateResourceLoadAndUsage(std::move(resources));
      });
  resource_load_pull_periodical_runner_->RunFnPeriodically(
      [this] {
        const auto alive_nodes = gcs_node_manager_->GetAllAliveNodes();
        std::vector<rpc::Address> raylet_addresses;
        raylet_addresses.reserve(alive_nodes.size());
        for (const auto &alive_node : alive_nodes) {
          raylet_addresses.push_back(rpc::RayletClientPool::GenerateRayletAddress(
              alive_node.first,
              alive_node.second->node_manager_address(),
              alive_node.second->node_manager_port()));
        }
        resource_load_puller_->Pull(std::move(raylet_addresses));
      },
      RayConfig::instance().gcs_pull_resource_loads_period_milliseconds(),
      "RayletLoadPulled");
}

void GcsServer::InitClusterResourceScheduler() {
  cluster_resource_scheduler_ = std::make_shared<ClusterResourceScheduler>(
      // See https://github.com/ray-project/ray/pull/65271 for why the GCS
      // resource view does not need the periodic reset that raylets run.
      /*periodical_runner=*/nullptr,
      scheduling::NodeID(kGCSNodeID.Binary()),
      NodeResources(),
      /*is_node_available_fn=*/
      [](auto) { return true; },
      /*resource_usage_gauge=*/metrics_.resource_usage_gauge,
      /*clock=*/clock_,
      /*is_local_node_with_raylet=*/false);
}

void GcsServer::InitGcsJobManager(
    const GcsInitData &gcs_init_data,
    ray::observability::MetricInterface &running_job_gauge,
    ray::observability::MetricInterface &finished_job_counter,
    ray::observability::MetricInterface &job_duration_in_seconds_gauge) {
  RAY_CHECK(gcs_table_storage_ && gcs_publisher_);
  gcs_job_manager_ =
      std::make_unique<GcsJobManager>(*gcs_table_storage_,
                                      *gcs_publisher_,
                                      *runtime_env_manager_,
                                      *function_manager_,
                                      kv_manager_->GetInstance(),
                                      io_context_provider_.GetDefaultIOContext(),
                                      worker_client_pool_,
                                      *ray_event_recorder_,
                                      config_.session_name,
                                      running_job_gauge,
                                      finished_job_counter,
                                      job_duration_in_seconds_gauge,
                                      clock_);
  gcs_job_manager_->Initialize(gcs_init_data);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitGcsActorManager(
    const GcsInitData &gcs_init_data,
    ray::observability::MetricInterface &actor_by_state_gauge,
    ray::observability::MetricInterface &gcs_actor_by_state_gauge) {
  RAY_CHECK(gcs_table_storage_ && gcs_publisher_ && observability_publisher_ &&
            gcs_node_manager_);
  std::unique_ptr<GcsActorSchedulerInterface> scheduler;
  auto schedule_failure_handler =
      [this](std::shared_ptr<GcsActor> actor,
             const rpc::RequestWorkerLeaseReply::SchedulingFailureType failure_type,
             const std::string &scheduling_failure_message) {
        // When there are no available nodes to schedule the actor the
        // gcs_actor_scheduler will treat it as failed and invoke this handler. In
        // this case, the actor manager should schedule the actor once an
        // eligible node is registered.
        gcs_actor_manager_->OnActorSchedulingFailed(
            std::move(actor), failure_type, scheduling_failure_message);
      };
  auto schedule_success_handler = [this](const std::shared_ptr<GcsActor> &actor,
                                         const rpc::PushTaskReply &reply) {
    gcs_actor_manager_->OnActorCreationSuccess(actor, reply);
  };

  scheduler =
      std::make_unique<GcsActorScheduler>(io_context_provider_.GetDefaultIOContext(),
                                          gcs_table_storage_->ActorTable(),
                                          *gcs_node_manager_,
                                          schedule_failure_handler,
                                          schedule_success_handler,
                                          raylet_client_pool_,
                                          worker_client_pool_,
                                          metrics_.scheduler_placement_time_ms_histogram,
                                          clock_);
  gcs_actor_manager_ = std::make_shared<GcsActorManager>(
      std::move(scheduler),
      gcs_table_storage_.get(),
      io_context_provider_.GetDefaultIOContext(),
      gcs_publisher_.get(),
      *runtime_env_manager_,
      *function_manager_,
      [this](const ActorID &actor_id) {
        gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenActorDead(actor_id);
      },
      [this](const PlacementGroupID &placement_group_id) {
        return gcs_placement_group_manager_->IsPlacementGroupRegistered(
            placement_group_id);
      },
      [this](const JobID &job_id) {
        return gcs_job_manager_->GetJobConfig(job_id) != nullptr;
      },
      raylet_client_pool_,
      worker_client_pool_,
      *ray_event_recorder_,
      config_.session_name,
      actor_by_state_gauge,
      gcs_actor_by_state_gauge,
      observability_publisher_.get(),
      clock_);

  gcs_actor_manager_->Initialize(gcs_init_data);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitGcsPlacementGroupManager(
    const GcsInitData &gcs_init_data,
    ray::observability::MetricInterface &placement_group_gauge,
    ray::observability::MetricInterface &placement_group_creation_latency_in_ms_histogram,
    ray::observability::MetricInterface
        &placement_group_scheduling_latency_in_ms_histogram,
    ray::observability::MetricInterface &placement_group_count_gauge) {
  RAY_CHECK(gcs_table_storage_ && gcs_node_manager_);
  gcs_placement_group_scheduler_ = std::make_unique<GcsPlacementGroupScheduler>(
      io_context_provider_.GetDefaultIOContext(),
      *gcs_table_storage_,
      *gcs_node_manager_,
      *cluster_resource_scheduler_,
      raylet_client_pool_);

  gcs_placement_group_manager_ = std::make_unique<GcsPlacementGroupManager>(
      io_context_provider_.GetDefaultIOContext(),
      gcs_placement_group_scheduler_.get(),
      gcs_table_storage_.get(),
      *gcs_resource_manager_,
      [this](const JobID &job_id) -> std::optional<std::string> {
        auto job_config = gcs_job_manager_->GetJobConfig(job_id);
        if (job_config == nullptr) {
          return std::nullopt;
        }
        return job_config->ray_namespace();
      },
      placement_group_gauge,
      placement_group_creation_latency_in_ms_histogram,
      placement_group_scheduling_latency_in_ms_histogram,
      placement_group_count_gauge,
      clock_);

  gcs_placement_group_manager_->Initialize(gcs_init_data);
  // Service registration is centralized in RegisterRpcServices().
}

GcsServer::StorageType GcsServer::GetStorageType() const {
  if (RayConfig::instance().gcs_storage() == kInMemoryStorage) {
    if (!config_.redis_address.empty()) {
      RAY_LOG(INFO) << "Using external Redis for KV storage: "
                    << BuildAddress(config_.redis_address, config_.redis_port);
      return StorageType::REDIS_PERSIST;
    }
    return StorageType::IN_MEMORY;
  }
  if (RayConfig::instance().gcs_storage() == kRedisStorage) {
    RAY_CHECK(!config_.redis_address.empty());
    return StorageType::REDIS_PERSIST;
  }
  if (RayConfig::instance().gcs_storage() == kRocksDbStorage) {
#if defined(__linux__)
    RAY_CHECK(!RayConfig::instance().gcs_storage_path().empty())
        << "RAY_gcs_storage=rocksdb requires RAY_gcs_storage_path to be set to "
           "a directory on a persistent volume.";
    return StorageType::ROCKSDB_PERSIST;
#else
    RAY_LOG(FATAL) << "RAY_gcs_storage=rocksdb is only supported on Linux. Set "
                      "RAY_gcs_storage to 'memory' or 'redis' on this platform.";
#endif
  }
  RAY_LOG(FATAL) << "Unsupported GCS storage type: "
                 << RayConfig::instance().gcs_storage();
  return StorageType::UNKNOWN;
}

void GcsServer::InitRaySyncer(const GcsInitData &gcs_init_data) {
  if (RayConfig::instance().gcs_resource_broadcast_max_batch_delay_ms() > 0 &&
      RayConfig::instance().gcs_resource_broadcast_max_batch_size() == 1) {
    RAY_LOG(WARNING) << "Configuration inconsistency detected: "
                        "gcs_resource_broadcast_max_batch_delay_ms > 0 "
                     << "but gcs_resource_broadcast_max_batch_size = 1. The delay "
                        "setting will have no effect "
                     << "since only one message can be batched at a time. Consider "
                        "increasing batch_size or "
                     << "setting delay_ms to 0.";
  }

  ray_syncer_ = std::make_unique<syncer::RaySyncer>(
      io_context_provider_.GetIOContext<syncer::RaySyncer>(),
      PeriodicalRunner::Create(io_context_provider_.GetIOContext<syncer::RaySyncer>()),
      kGCSNodeID.Binary(),
      /* batch_size */ RayConfig::instance().gcs_resource_broadcast_max_batch_size(),
      /* batch_delay_ms */
      RayConfig::instance().gcs_resource_broadcast_max_batch_delay_ms(),
      [this](const NodeID &node_id) {
        gcs_healthcheck_manager_->MarkNodeHealthy(node_id);
      });
  ray_syncer_->Register(
      syncer::MessageType::RESOURCE_VIEW, nullptr, gcs_resource_manager_.get());
  ray_syncer_->Register(
      syncer::MessageType::COMMANDS, nullptr, gcs_resource_manager_.get());
  // Create the stream handler here alongside the syncer; RegisterRpcServices()
  // only wraps it in the leader-gating proxy and registers it.
  ray_syncer_service_ = std::make_unique<syncer::RaySyncerService>(
      *ray_syncer_, ray::rpc::AuthenticationTokenLoader::instance().GetToken());
}

void GcsServer::InitFunctionManager() {
  function_manager_ = std::make_unique<GCSFunctionManager>(
      kv_manager_->GetInstance(), io_context_provider_.GetDefaultIOContext());
}

void GcsServer::InitUsageStatsClient() {
  usage_stats_client_ = std::make_unique<UsageStatsClient>(
      kv_manager_->GetInstance(), io_context_provider_.GetDefaultIOContext());

  gcs_worker_manager_->SetUsageStatsClient(usage_stats_client_.get());
  gcs_actor_manager_->SetUsageStatsClient(usage_stats_client_.get());
  gcs_placement_group_manager_->SetUsageStatsClient(usage_stats_client_.get());
  gcs_task_manager_->SetUsageStatsClient(usage_stats_client_.get());
}

void GcsServer::InitKVManager() {
  auto &io_context = io_context_provider_.GetIOContext<GcsInternalKVManager>();
  std::unique_ptr<StoreClient> store_client;
  switch (storage_type_) {
  case (StorageType::REDIS_PERSIST): {
    auto redis_store_client = std::make_unique<RedisStoreClient>(
        io_context, GetRedisClientOptions(), clock_, MakeRedisMetrics(metrics_));
    redis_kv_client_ = redis_store_client.get();
    if (RayConfig::instance().gcs_redis_storage_metrics_enabled()) {
      store_client = std::make_unique<ObservableStoreClient>(
          std::move(redis_store_client),
          metrics_.storage_operation_latency_in_ms_histogram,
          metrics_.storage_operation_count_counter,
          clock_);
    } else {
      store_client = std::move(redis_store_client);
    }
    break;
  }
  case (StorageType::IN_MEMORY):
    store_client = std::make_unique<ObservableStoreClient>(
        std::make_unique<InMemoryStoreClient>(),
        metrics_.storage_operation_latency_in_ms_histogram,
        metrics_.storage_operation_count_counter,
        clock_);
    break;
#if defined(__linux__)
  case (StorageType::ROCKSDB_PERSIST):
    // See ROCKSDB_PERSIST case in InitClusterStorageBackend for the
    // cluster_id deferral rationale. Use a "kv" subdirectory so this
    // client and the tables client do not share a RocksDB directory,
    // avoiding the in-process double-open ENOLCK failure.
    store_client = std::make_unique<ObservableStoreClient>(
        std::make_unique<RocksDbStoreClient>(
            io_context,
            RayConfig::instance().gcs_storage_path() + "/kv",
            /*expected_cluster_id=*/"",
            RayConfig::instance().gcs_rocksdb_io_pool_size(),
            RayConfig::instance().gcs_rocksdb_strand_buckets()),
        metrics_.storage_operation_latency_in_ms_histogram,
        metrics_.storage_operation_count_counter,
        clock_);
    break;
#endif
  default:
    RAY_LOG(FATAL) << "Unexpected storage type! " << storage_type_;
  }

  kv_manager_ = std::make_unique<GcsInternalKVManager>(
      std::make_unique<StoreClientInternalKV>(std::move(store_client)),
      config_.raylet_config_list,
      io_context);

  // A passive GCS must not write to shared storage; it defers this to promotion.
  if (!config_.enable_gcs_leader_election) {
    WriteGcsPid();
  }
}

void GcsServer::WriteGcsPid() {
  kv_manager_->GetInstance().Put(
      "",
      kGcsPidKey,
      std::to_string(getpid()),
      /*overwrite=*/true,
      {[](bool added) {
         if (!added) {
           RAY_LOG(WARNING)
               << "Failed to put the GCS pid in the kv store. GCS process metrics "
                  "will not be emitted.";
         }
       },
       io_context_provider_.GetDefaultIOContext()});
}

void GcsServer::InitKVService() {
  RAY_CHECK(kv_manager_);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitPubSubHandler() {
  auto &io_context = io_context_provider_.GetIOContext<pubsub::GcsPublisher>();
  pubsub_handler_ =
      std::make_unique<ControlPlanePubSubHandler>(io_context, *gcs_publisher_);

  auto &obs_io = io_context_provider_.GetIOContext<pubsub::ObservabilityPublisher>();
  observability_pubsub_handler_ =
      std::make_unique<ObservabilityPubSubHandler>(obs_io, *observability_publisher_);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitRuntimeEnvManager() {
  runtime_env_manager_ = std::make_unique<RuntimeEnvManager>(
      /*deleter=*/[this](const std::string &plugin_uri,
                         std::function<void(bool)> callback) {
        // A valid runtime env URI is of the form "protocol://hash".
        static constexpr std::string_view protocol_sep = "://";
        const std::string_view plugin_uri_view = plugin_uri;
        auto protocol_end_pos = plugin_uri_view.find(protocol_sep);
        if (protocol_end_pos == std::string::npos) {
          RAY_LOG(ERROR) << "Plugin URI must be of form "
                         << "<protocol>://<hash>, got " << plugin_uri_view;
          callback(/*successful=*/false);
        } else {
          const std::string_view protocol = plugin_uri_view.substr(0, protocol_end_pos);
          if (protocol != "gcs") {
            // Some URIs do not correspond to files in the GCS.  Skip deletion for
            // these.
            callback(/*successful=*/true);
          } else {
            this->kv_manager_->GetInstance().Del(
                "" /* namespace */,
                plugin_uri /* key */,
                false /* del_by_prefix*/,
                {[callback = std::move(callback)](int64_t) {
                   callback(/*successful=*/false);
                 },
                 io_context_provider_.GetDefaultIOContext()});
          }
        }
      });
  runtime_env_handler_ = std::make_unique<RuntimeEnvHandler>(
      io_context_provider_.GetDefaultIOContext(),
      *runtime_env_manager_, /*delay_executor=*/
      [this](std::function<void()> task, uint32_t delay_ms) {
        return execute_after(io_context_provider_.GetDefaultIOContext(),
                             std::move(task),
                             std::chrono::milliseconds(delay_ms));
      });
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitGcsWorkerManager(const GcsInitData &gcs_init_data) {
  gcs_worker_manager_ =
      std::make_unique<GcsWorkerManager>(*gcs_table_storage_,
                                         io_context_provider_.GetDefaultIOContext(),
                                         *gcs_publisher_,
                                         *ray_event_recorder_,
                                         config_.session_name);
  // Service registration is centralized in RegisterRpcServices().
  // No-op unless dead worker entries survived a GCS restart (Redis FT).
  gcs_worker_manager_->RestoreDeadWorkerIdsQueue(gcs_init_data);
}

void GcsServer::WriteAutoscalerV2Flag() {
  RAY_CHECK(kv_manager_) << "kv_manager_ is not initialized.";
  auto v2_enabled =
      std::to_string(static_cast<int>(RayConfig::instance().enable_autoscaler_v2()));
  RAY_LOG(INFO) << "Autoscaler V2 enabled: " << v2_enabled;

  kv_manager_->GetInstance().Put(
      kGcsAutoscalerStateNamespace,
      kGcsAutoscalerV2EnabledKey,
      v2_enabled,
      /*overwrite=*/true,
      {[this, v2_enabled](bool new_value_put) {
         if (!new_value_put) {
           // NOTE(rickyx): We cannot know if an overwrite Put succeeds or fails (e.g.
           // when GCS re-started), so we just try to get the value to check if it's
           // correct.
           // TODO(rickyx): We could probably load some system configs from internal kv
           // when we initialize GCS from restart to avoid this.
           kv_manager_->GetInstance().Get(
               kGcsAutoscalerStateNamespace,
               kGcsAutoscalerV2EnabledKey,
               {[v2_enabled](std::optional<std::string> value) {
                  RAY_CHECK(value.has_value())
                      << "Autoscaler v2 feature flag wasn't found "
                         "in GCS, this is unexpected.";
                  RAY_CHECK(*value == v2_enabled) << "Autoscaler v2 feature flag in GCS "
                                                     "doesn't match the one we put.";
                },
                this->io_context_provider_.GetDefaultIOContext()});
         }
       },
       io_context_provider_.GetDefaultIOContext()});
}

void GcsServer::InitGcsAutoscalerStateManager(const GcsInitData &gcs_init_data) {
  RAY_CHECK(kv_manager_) << "kv_manager_ is not initialized.";

  // A passive GCS must not write to shared storage; it defers this to promotion.
  if (!config_.enable_gcs_leader_election) {
    WriteAutoscalerV2Flag();
  }

  gcs_autoscaler_state_manager_ = std::make_unique<GcsAutoscalerStateManager>(
      config_.session_name,
      *gcs_node_manager_,
      *gcs_actor_manager_,
      *gcs_placement_group_manager_,
      raylet_client_pool_,
      kv_manager_->GetInstance(),
      io_context_provider_.GetDefaultIOContext(),
      gcs_publisher_.get(),
      observability_publisher_.get(),
      clock_);
  gcs_autoscaler_state_manager_->Initialize(gcs_init_data);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InitGcsTaskManager(
    ray::observability::MetricInterface &task_events_reported_gauge,
    ray::observability::MetricInterface &task_events_dropped_gauge,
    ray::observability::MetricInterface &task_events_stored_gauge) {
  auto &io_context = io_context_provider_.GetIOContext<GcsTaskManager>();
  gcs_task_manager_ =
      std::make_unique<GcsTaskManager>(io_context,
                                       PeriodicalRunner::Create(io_context),
                                       task_events_reported_gauge,
                                       task_events_dropped_gauge,
                                       task_events_stored_gauge);
  // Service registration is centralized in RegisterRpcServices().
}

void GcsServer::InstallEventListeners() {
  // Install node event listeners.
  gcs_node_manager_->AddNodeAddedListener(
      [this](const std::shared_ptr<const rpc::GcsNodeInfo> &node) {
        // Because a new node has been added, we need to try to schedule the pending
        // placement groups and the pending actors.
        auto node_id = NodeID::FromBinary(node->node_id());
        gcs_resource_manager_->OnNodeAdd(*node);
        gcs_placement_group_manager_->OnNodeAdd(node_id);
        gcs_actor_manager_->SchedulePendingActors();
        gcs_autoscaler_state_manager_->OnNodeAdd(*node);

        // Initialize the metrics exporter when the head node registers,
        // but only if we haven't already initialized it (i.e., when using
        // dynamic port assignment where config_.metrics_agent_port was 0).
        if (node->is_head_node() && !metrics_exporter_initialized_.load()) {
          int actual_port = node->metrics_agent_port();
          if (actual_port > 0) {
            InitMetricsExporter(actual_port);
          } else {
            RAY_LOG(INFO) << "Metrics agent not available. To enable metrics, install "
                             "Ray with dashboard support: `pip install 'ray[default]'`.";
          }
        }
        auto remote_address = rpc::RayletClientPool::GenerateRayletAddress(
            node_id, node->node_manager_address(), node->node_manager_port());

        auto raylet_client = raylet_client_pool_.GetOrConnectByAddress(remote_address);

        if (gcs_healthcheck_manager_) {
          RAY_CHECK(raylet_client != nullptr);
          auto channel = raylet_client->GetChannel();
          RAY_CHECK(channel != nullptr);
          gcs_healthcheck_manager_->AddNode(node_id, channel);
        }
      },
      io_context_provider_.GetDefaultIOContext());
  gcs_node_manager_->AddNodeRemovedListener(
      [this](const std::shared_ptr<const rpc::GcsNodeInfo> &node) {
        auto node_id = NodeID::FromBinary(node->node_id());
        const auto node_ip_address = node->node_manager_address();
        // All of the related placement groups and actors should be reconstructed when a
        // node is removed from the GCS.
        gcs_resource_manager_->OnNodeDead(node_id);
        gcs_placement_group_manager_->OnNodeDead(node_id);
        gcs_actor_manager_->OnNodeDead(node, node_ip_address);
        gcs_job_manager_->OnNodeDead(node_id);
        raylet_client_pool_.Disconnect(node_id);
        worker_client_pool_.Disconnect(node_id);
        gcs_healthcheck_manager_->RemoveNode(node_id);
        pubsub_handler_->AsyncRemoveSubscriberFrom(node_id.Binary());
        observability_pubsub_handler_->AsyncRemoveSubscriberFrom(node_id.Binary());
        gcs_autoscaler_state_manager_->OnNodeDead(node_id);
      },
      io_context_provider_.GetDefaultIOContext());
  gcs_node_manager_->AddNodeDrainingListener(
      [this](const NodeID &node_id, bool is_draining, int64_t deadline_timestamp_ms) {
        gcs_resource_manager_->SetNodeDraining(
            node_id, is_draining, deadline_timestamp_ms);
      });

  // Install worker event listener.
  gcs_worker_manager_->AddWorkerDeadListener(
      [this](const std::shared_ptr<rpc::WorkerTableData> &worker_failure_data) {
        auto &worker_address = worker_failure_data->worker_address();
        auto worker_id = WorkerID::FromBinary(worker_address.worker_id());
        worker_client_pool_.Disconnect(worker_id);
        auto node_id = NodeID::FromBinary(worker_address.node_id());
        auto worker_ip = worker_address.ip_address();
        const rpc::RayException *creation_task_exception = nullptr;
        if (worker_failure_data->has_creation_task_exception()) {
          creation_task_exception = &worker_failure_data->creation_task_exception();
        }
        gcs_actor_manager_->OnWorkerDead(node_id,
                                         worker_id,
                                         worker_ip,
                                         worker_failure_data->exit_type(),
                                         worker_failure_data->exit_detail(),
                                         creation_task_exception);
        pubsub_handler_->AsyncRemoveSubscriberFrom(worker_id.Binary());
        observability_pubsub_handler_->AsyncRemoveSubscriberFrom(worker_id.Binary());
        gcs_task_manager_->OnWorkerDead(worker_id, worker_failure_data);
      });

  // Install job event listeners.
  gcs_job_manager_->AddJobFinishedListener([this](const rpc::JobTableData &job_data) {
    const auto job_id = JobID::FromBinary(job_data.job_id());
    gcs_task_manager_->OnJobFinished(job_id, job_data.end_time());
    gcs_placement_group_manager_->CleanPlacementGroupIfNeededWhenJobDead(job_id);
  });

  // Install placement group event listeners.
  gcs_placement_group_manager_->AddPlacementGroupRemovedListener(
      [this](const PlacementGroupID &placement_group_id) {
        gcs_actor_manager_->OnPlacementGroupRemoved(placement_group_id);
      });
}

void GcsServer::RecordMetrics() const {
  gcs_actor_manager_->RecordMetrics();
  gcs_placement_group_manager_->RecordMetrics();
  gcs_task_manager_->RecordMetrics();
  gcs_job_manager_->RecordMetrics();
}

void GcsServer::PrintDebugState() const {
  RAY_LOG(INFO) << "Gcs Debug state:\n\n"
                << gcs_node_manager_->DebugString() << "\n\n"
                << gcs_actor_manager_->DebugString() << "\n\n"
                << gcs_resource_manager_->DebugString() << "\n\n"
                << gcs_placement_group_manager_->DebugString() << "\n\n"
                << gcs_publisher_->DebugString() << "\n\n"
                << observability_publisher_->DebugString() << "\n\n"
                << runtime_env_manager_->DebugString() << "\n\n"
                << gcs_task_manager_->DebugString() << "\n\n"
                << gcs_autoscaler_state_manager_->DebugString() << "\n\n";

  /// If periodic asio stats print is enabled, it will print it.
  const auto event_stats_print_interval_ms =
      RayConfig::instance().event_stats_print_interval_ms();
  if (event_stats_print_interval_ms != -1 && RayConfig::instance().event_stats()) {
    RAY_LOG(INFO) << "Main service Event stats:\n\n"
                  << io_context_provider_.GetDefaultIOContext().stats()->StatsString()
                  << "\n\n";
    for (const auto &io_context : io_context_provider_.GetAllDedicatedIOContexts()) {
      RAY_LOG(INFO) << io_context->GetName() << " Event stats:\n\n"
                    << io_context->GetIoService().stats()->StatsString() << "\n\n";
    }
  }
}

RedisClientOptions GcsServer::GetRedisClientOptions() {
  return RedisClientOptions{config_.redis_address,
                            config_.redis_port,
                            config_.redis_username,
                            config_.redis_password,
                            config_.enable_redis_ssl};
}

void GcsServer::EnableRedisWriteWatermarks() {
  // Field names are fixed per client, so the watermark hash stays at two fields
  // across restarts.
  if (redis_tables_client_ != nullptr) {
    redis_tables_client_->EnableWriteWatermark("gcs_tables");
  }
  if (redis_kv_client_ != nullptr) {
    redis_kv_client_->EnableWriteWatermark("gcs_internal_kv");
  }
}

void GcsServer::EnableRedisFencing(int64_t epoch) {
  // Leader election requires Redis storage; see the constructor.
  RAY_CHECK(redis_tables_client_ != nullptr && redis_kv_client_ != nullptr);
  RAY_CHECK(leader_elector_ != nullptr);
  // The epoch belongs to whoever holds the lease, so the lease holder ID is the owner
  // Redis records with it: the same for both clients, and different for every other
  // GCS, whose epoch can be the same after the lease was deleted and created again.
  const std::string &owner = leader_elector_->HolderId();
  // Runs on the io context of the client whose write was rejected. As with a lost
  // lease, close the leader gate before the exit, which takes time to flush the log.
  auto on_fenced = [this, epoch, owner](const std::string &error) {
    lease_lost_ = true;
    is_leader_ = false;
    RAY_LOG(FATAL)
        << "GCS Redis write fenced: this GCS writes with leader epoch " << epoch
        << " as lease holder " << owner
        << ", and Redis records a leader with a higher epoch, or with the same epoch "
           "and another lease holder, so this GCS is not the leader. Exiting to "
           "avoid split-brain. A new leader lease takes the current time as its "
           "epoch, so if the lease was deleted and created again and this keeps "
           "happening, check that the clocks of the head nodes agree. To recover by "
           "hand once the last leader has stopped, delete the epoch key named below, "
           "or clean up the storage namespace. Redis replied: "
        << error;
  };
  redis_tables_client_->EnableFencing(epoch, owner, on_fenced);
  redis_kv_client_->EnableFencing(epoch, owner, on_fenced);
}

void GcsServer::InitMetricsExporter(int metrics_agent_port) {
  if (metrics_exporter_initialized_.exchange(true, std::memory_order_acquire)) {
    // Exit early as exporter has been initialized
    return;
  }
  event_aggregator_client_->Connect(metrics_agent_port);

  metrics_agent_client_ = std::make_unique<rpc::MetricsAgentClientImpl>(
      GetLocalhostIP(),
      metrics_agent_port,
      io_context_provider_.GetDefaultIOContext(),
      client_call_manager_);

  metrics_agent_client_->WaitForServerReady([this, metrics_agent_port](
                                                const Status &server_status) {
    if (server_status.ok()) {
      stats::ConnectOpenCensusExporter(metrics_agent_port);
      stats::InitOpenTelemetryExporter(metrics_agent_port);
      ray_event_recorder_->StartExportingEvents();
      RAY_LOG(INFO) << "Metrics exporter initialized with port " << metrics_agent_port;
    } else {
      RAY_LOG(ERROR)
          << "Failed to establish connection to the event+metrics exporter agent. "
             "Events and metrics will not be exported. "
          << "Exporter agent status: " << server_status.ToString();
    }
  });
}

}  // namespace gcs
}  // namespace ray
