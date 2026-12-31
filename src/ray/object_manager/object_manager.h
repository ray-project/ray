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

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/synchronization/mutex.h"
#include "ray/asio/instrumented_io_context.h"
#include "ray/common/id.h"
#include "ray/common/status.h"
#include "ray/object_manager/chunk_object_reader.h"
#include "ray/object_manager/common.h"
#include "ray/object_manager/object_buffer_pool.h"
#include "ray/object_manager/object_directory.h"
#include "ray/object_manager/object_manager_interface.h"
#include "ray/object_manager/pull_manager.h"
#include "ray/object_manager/push_manager.h"
#include "ray/object_manager_rpc_client/object_manager_client_interface.h"
#include "ray/rpc/object_manager_server.h"
#include "ray/stats/metric.h"
#include "ray/util/compression.h"
#include "src/ray/protobuf/common.pb.h"
#include "src/ray/protobuf/node_manager.pb.h"

namespace ray {

enum class CompressionAlgorithm : int {
  none = 0,
  zstd = 1,
};

namespace rpc {
class ClientCallManager;
}

struct ObjectManagerConfig {
  /// The IP address this object manager is running on.
  std::string object_manager_address;
  /// The port that the object manager should use to listen for connections
  /// from other object managers. If this is 0, the object manager will choose
  /// its own port.
  int object_manager_port;
  /// The object manager's global timer frequency.
  unsigned int timer_freq_ms;
  /// The time in milliseconds to wait before retrying a pull
  /// that failed.
  unsigned int pull_timeout_ms;
  /// Object chunk size, in bytes
  uint64_t object_chunk_size;
  /// Max object push bytes in flight.
  uint64_t max_bytes_in_flight;
  /// The store socket name.
  std::string store_socket_name;
  /// The time in milliseconds to wait until a Push request
  /// fails due to unsatisfied local object. Special value:
  /// Negative: waiting infinitely.
  /// 0: giving up retrying immediately.
  int push_timeout_ms;
  /// Number of threads of rpc service
  /// Send and receive request in these threads
  int rpc_service_threads_number;
  /// Initial memory allocation for store.
  int64_t object_store_memory = -1;
  /// The directory for shared memory files.
  std::string plasma_directory;
  /// The directory for fallback allocation files.
  std::string fallback_directory;
  /// Enable huge pages.
  bool huge_pages;
  /// Compression algorithm for push payload.
  /// 0: no compression
  /// 1: zstd
  CompressionAlgorithm push_payload_compression_algorithm;
  /// Helper function to get the compression algorithm.
  static CompressionAlgorithm GetCompressionAlgorithm(int algorithm) {
    switch (algorithm) {
    case 0:
      return CompressionAlgorithm::none;
    case 1:
      return CompressionAlgorithm::zstd;
    default:
      RAY_LOG(FATAL) << "Unknown compression algorithm " << algorithm;
    }
    return CompressionAlgorithm::none;
  }
};

struct LocalObjectInfo {
  /// Information from the object store about the object.
  ObjectInfo object_info;
};

class ObjectStoreRunner {
 public:
  ObjectStoreRunner(const ObjectManagerConfig &config,
                    SpillObjectsCallback spill_objects_callback,
                    std::function<void()> object_store_full_callback,
                    AddObjectCallback add_object_callback,
                    DeleteObjectCallback delete_object_callback);
  ~ObjectStoreRunner();

 private:
  std::thread store_thread_;
};

// TODO(hme): Add success/failure callbacks for push and pull.
class ObjectManager : public ObjectManagerInterface,
                      public rpc::ObjectManagerServiceHandler {
 public:
  /// Implementation of object manager service

  /// Handle push request from remote object manager
  ///
  /// Push request will contain the object which is specified by pull request
  /// the object will be transfered by a sequence of chunks.
  ///
  /// \param request Push request including the object chunk data
  /// \param reply Reply to the sender
  /// \param send_reply_callback Callback of the request
  void HandlePush(rpc::PushRequest request,
                  rpc::PushReply *reply,
                  rpc::SendReplyCallback send_reply_callback) override;

  /// Handle pull request from remote object manager
  ///
  /// \param request Pull request
  /// \param reply Reply
  /// \param send_reply_callback Callback of request
  void HandlePull(rpc::PullRequest request,
                  rpc::PullReply *reply,
                  rpc::SendReplyCallback send_reply_callback) override;

  /// Get the port of the object manager rpc server.
  int GetServerPort() const override { return object_manager_server_.GetPort(); }

  bool PullRequestActiveOrWaitingForMetadata(uint64_t pull_request_id) const override {
    return pull_manager_->PullRequestActiveOrWaitingForMetadata(pull_request_id);
  }

  int64_t PullManagerNumInactivePullsByTaskName(
      const TaskMetricsKey &task_key) const override {
    return pull_manager_->NumInactivePulls(task_key);
  }

  /// Takes user-defined IObjectDirectory implementation.
  /// When this constructor is used, the ObjectManager assumes ownership of
  /// the given ObjectDirectory instance.
  ///
  /// \param main_service The main asio io_service.
  /// \param config ObjectManager configuration.
  /// \param object_directory An object implementing the object directory interface.
  explicit ObjectManager(
      instrumented_io_context &main_service,
      const NodeID &self_node_id,
      const ObjectManagerConfig &config,
      gcs::GcsClient &gcs_client,
      IObjectDirectory *object_directory,
      RestoreSpilledObjectCallback restore_spilled_object,
      std::function<std::string(const ObjectID &)> get_spilled_object_url,
      std::function<std::unique_ptr<RayObject>(const ObjectID &object_id)> pin_object,
      const std::shared_ptr<plasma::PlasmaClientInterface> &buffer_pool_store_client,
      std::unique_ptr<ObjectStoreRunner> object_store_internal,
      std::function<std::shared_ptr<rpc::ObjectManagerClientInterface>(
          const std::string &address,
          const int port,
          rpc::ClientCallManager &client_call_manager)> object_manager_client_factory,
      instrumented_io_context &rpc_service);

  ~ObjectManager() override;

  /// Stop the Plasma Store eventloop. Currently it is only used to handle
  /// signals from Raylet.
  void Stop() override;

  /// This methods call the plasma store which runs in a separate thread.
  /// Check if the given object id is evictable by directly calling plasma store.
  /// Plasma store will return true if the object is spillable, meaning it is only
  /// pinned by the raylet, so we can comfotable evict after spilling the object from
  /// local object manager. False otherwise.
  bool IsPlasmaObjectSpillable(const ObjectID &object_id) override;

  /// Consider pushing an object to a remote object manager. This object manager
  /// may choose to ignore the Push call (e.g., if Push is called twice in a row
  /// on the same object, the second one might be ignored).
  ///
  /// \param object_id The object's object id.
  /// \param node_id The remote node's id.
  void Push(const ObjectID &object_id, const NodeID &node_id);

  /// Pull a bundle of objects. This will attempt to make all objects in the
  /// bundle local until the request is canceled with the returned ID.
  ///
  /// \param object_refs The bundle of objects that must be made local.
  /// \param prio The bundle priority.
  /// \return A request ID that can be used to cancel the request.
  uint64_t Pull(const std::vector<rpc::ObjectReference> &object_refs,
                BundlePriority prio,
                const TaskMetricsKey &task_key) override;

  /// Cancels the pull request with the given ID. This cancels any fetches for
  /// objects that were passed to the original pull request, if no other pull
  /// request requires them.
  ///
  /// \param pull_request_id The request to cancel.
  void CancelPull(uint64_t pull_request_id) override;

  /// Record that a pull of `object_id` to this node moves the object (the
  /// requesting actor task's TaskArg.is_move is set), asked for by `worker_id`, the
  /// worker that will run the task. An object is moved by one task, so a later call
  /// for the same object replaces the worker. The record is erased when the last pull
  /// that needs the object is cancelled, or by EraseMovePullsRequestedBy. Called on
  /// the main service.
  ///
  /// \param object_id The object to pull as a move.
  /// \param worker_id The worker whose task moves it.
  void MarkMovePull(const ObjectID &object_id, const WorkerID &worker_id) override
      ABSL_LOCKS_EXCLUDED(move_pull_mutex_);

  /// Whether a pull of `object_id` moves the object. Safe to call from any
  /// thread; ReceiveObjectChunk reads it on the rpc service.
  ///
  /// \param object_id The object to look up.
  /// \return True if a move record exists for the object.
  bool IsMovePull(const ObjectID &object_id) const override
      ABSL_LOCKS_EXCLUDED(move_pull_mutex_);

  /// The worker that asked for `object_id` to be pulled as a move. Called on the
  /// main service.
  ///
  /// \param object_id The object to look up.
  /// \return The worker from the move record, or nullopt if there is no record.
  std::optional<WorkerID> GetMovePullRequester(const ObjectID &object_id) const override
      ABSL_LOCKS_EXCLUDED(move_pull_mutex_);

  /// Erase the move records `worker_id` asked for that no pull needs. Called on
  /// the main service when the worker disconnects.
  ///
  /// A record that a pull needs is left alone: that pull's cancel erases it, and
  /// until then the copy must still arrive as a move. A record written after a
  /// failed pin has no pull; only the worker's own fetch of its args would pick
  /// it up. Once the worker is gone, that fetch never comes, and the record would
  /// make the next plain pull of the object on this node a move.
  ///
  /// \param worker_id The worker that disconnected.
  void EraseMovePullsRequestedBy(const WorkerID &worker_id) override
      ABSL_LOCKS_EXCLUDED(move_pull_mutex_);

  void MarkObjectFailed(const ObjectID &object_id, rpc::ErrorType error_type) override;

  /// Free a list of objects from the local object store.
  ///
  /// \param object_ids the The list of ObjectIDs to be deleted.
  void FreeObjects(const std::vector<ObjectID> &object_ids) override;

  /// Cancel all pushes that have not yet been sent to the removed node and erases the
  /// associated client if it exists.
  ///
  /// \param node_id The ID of the node that was removed.
  void HandleNodeRemoved(const NodeID &node_id) override;

  /// Return IDs of local plasma-resident objects whose owner matches the given
  /// worker or node. Includes both primary copies (also tracked by
  /// LocalObjectManager) and secondary copies pulled from other nodes.
  std::vector<ObjectID> GetLocalObjectsOwnedBy(const WorkerID &worker_id) const override;
  std::vector<ObjectID> GetLocalObjectsOwnedByOwnersOn(
      const NodeID &node_id) const override;

  /**
   * @brief The producer worker recorded for the object's copy in local plasma.
   *
   * @param object_id The object to look up.
   * @return The producer's ID, or Nil if the object isn't in local plasma or was created
   * without one.
   */
  WorkerID GetLocalObjectProducerWorkerId(const ObjectID &object_id) const override;

  /**
   * @brief Records the producer on the object's copy in local plasma.
   *
   * @param object_id The object to update.
   * @param producer_worker_id The producer to record.
   * @return False if the object isn't in local plasma.
   */
  bool SetLocalObjectProducerWorkerId(const ObjectID &object_id,
                                      const WorkerID &producer_worker_id) override;

  /// Returns debug string for class.
  ///
  /// \return string.
  std::string DebugString() const override;

  /// Record the internal stats.
  void RecordMetrics() override;

  /// Populate object store stats.
  ///
  /// \param Output parameter.
  void FillObjectStoreStats(rpc::GetNodeStatsReply *reply) const override;

  void Tick(const boost::system::error_code &e);

  /// Get the current object store memory usage.
  int64_t GetUsedMemory() const override { return used_memory_; }

  int64_t GetMemoryCapacity() const override { return config_.object_store_memory; }

  double GetUsedMemoryPercentage() const override {
    return static_cast<double>(used_memory_) / config_.object_store_memory;
  }

  bool PullManagerHasPullsQueued() const override {
    return pull_manager_->HasPullsQueued();
  }

 private:
  friend class ObjectManagerTest;

  /// Try to push an object to a remote object manager from this node's in-memory
  /// object store.
  ///
  /// \param object_id The object's object id.
  /// \param node_id The remote node's id.
  /// \return true if the object was resident and the push was started; false if the
  ///         store read failed (stale mirror from ObjectManager's local_plasma_objects_),
  ///         so the caller should fall back to the spilled copy.
  bool PushFromPlasma(const ObjectID &object_id, const NodeID &node_id);

  /// Pushing a known spilled object to a remote object manager.
  /// \param object_id The object's object id.
  /// \param node_id The remote node's id.
  /// \param spilled_url The url of the spilled object.
  void PushFromFilesystem(const ObjectID &object_id,
                          const NodeID &node_id,
                          const std::string &spilled_url);

  /// The internal implementation of pushing an object.
  ///
  /// \param object_id The object's id.
  /// \param node_id The remote node's id.
  /// \param chunk_reader Chunk reader used to read a chunk of the object
  /// \param from_disk Whether chunk is being read from disk or plasma. This is
  /// used only for metrics.
  /// Status::OK() if the read succeeded.
  void PushObjectInternal(const ObjectID &object_id,
                          const NodeID &node_id,
                          std::shared_ptr<ChunkObjectReader> chunk_reader,
                          bool from_disk);

  /// Send one chunk of the object to remote object manager
  ///
  /// Object will be transfered as a sequence of chunks, small object(defined in config)
  /// contains only one chunk
  /// \param push_id Unique push id to indicate this push request
  /// \param object_id Object id
  /// \param node_id The id of the receiver.
  /// \param chunk_index Chunk index of this object chunk, start with 0
  /// \param rpc_client Rpc client used to send message to remote object manager
  /// \param on_complete Callback when the chunk is sent
  /// \param chunk_reader Chunk reader used to read a chunk of the object
  /// \param from_disk Whether chunk is being read from disk or plasma. This is
  /// used only for metrics.
  void SendObjectChunk(const UniqueID &push_id,
                       const ObjectID &object_id,
                       const NodeID &node_id,
                       uint64_t chunk_index,
                       std::shared_ptr<rpc::ObjectManagerClientInterface> rpc_client,
                       std::function<void(const Status &)> on_complete,
                       std::shared_ptr<ChunkObjectReader> chunk_reader,
                       bool from_disk);

  /// Handle starting, running, and stopping asio rpc_service.
  void StartRpcService();
  void RunRpcService(int index);
  void StopRpcService();

  /// Handle an object being added to this node. This adds the object to the
  /// directory, pushes the object to other nodes if necessary, and cancels any
  /// outstanding Pull requests for the object.
  void HandleObjectAdded(const ObjectInfo &object_info) override;

  /// Handle an object being deleted from this node. This registers object remove
  /// with directory. This also asks the pull manager to fetch this object again
  /// as soon as possible.
  void HandleObjectDeleted(const ObjectID &object_id) override;

  /// This is used to notify the main thread that the sending of a chunk has
  /// completed.
  ///
  /// \param object_id The ID of the object that was sent.
  /// \param node_id The ID of the node that the chunk was sent to.
  /// \param chunk_index The index of the chunk.
  /// \param start_time_us The time when the object manager began sending the
  /// chunk.
  /// \param end_time_us The time when the object manager finished sending the
  /// chunk.
  /// \param status The status of the send (e.g., did it succeed or fail).
  void HandleSendFinished(const ObjectID &object_id,
                          const NodeID &node_id,
                          uint64_t chunk_index,
                          double start_time_us,
                          double end_time_us,
                          ray::Status status);

  /// Handle Push task timeout.
  void HandlePushTaskTimeout(const ObjectID &object_id, const NodeID &node_id);

  /// Receive an object chunk from a remote object manager. Small object may
  /// fit in one chunk.
  ///
  /// If this is the last remaining chunk for an object, then the object will
  /// be sealed. Else, we will keep the plasma buffer open until the remaining
  /// chunks are received.
  ///
  /// If the object is no longer being actively pulled, the object will not be
  /// created.
  ///
  /// \param node_id Node id of remote object manager which sends this chunk
  /// \param object_id Object id
  /// \param owner_address The address of the object's owner
  /// \param data_size Data size
  /// \param metadata_size Metadata size
  /// \param chunk_index Chunk index
  /// \param data Chunk data
  /// \return Whether the chunk was successfully written into the local object
  /// store. This can fail if the chunk was already received in the past, or if
  /// the object is no longer being actively pulled.
  bool ReceiveObjectChunk(const NodeID &node_id,
                          const ObjectID &object_id,
                          const rpc::Address &owner_address,
                          uint64_t data_size,
                          uint64_t metadata_size,
                          uint64_t chunk_index,
                          const std::string &data);

  /**
   * Send pull request for a batch of objects to a single remote node.
   *
   * \param object_ids Objects to pull from the same remote node. Must be
   *     non-empty.
   * \param client_id Remote server client id.
   */
  void SendPullRequest(const std::vector<ObjectID> &object_ids, const NodeID &client_id);

  /// Get the rpc client according to the node ID
  ///
  /// \param node_id Remote node id, will send rpc request to it
  std::shared_ptr<rpc::ObjectManagerClientInterface> GetRpcClient(const NodeID &node_id);

  /// Compress the input data.
  ///
  /// \param data The data to be compressed
  /// \return The compressed data
  std::string CompressData(const std::string &data) const;

  /// Decompress the input data.
  ///
  /// \param data The data to be decompressed
  /// \return The decompressed data
  std::string DecompressData(const std::string &data) const;

  /// Weak reference to main service. We ensure this object is destroyed before
  /// main_service_ is stopped.
  instrumented_io_context *main_service_;

  NodeID self_node_id_;
  const ObjectManagerConfig config_;

  /// The GCS Client shared by everything on the raylet
  gcs::GcsClient &gcs_client_;

  /// The object directory interface to access object information.
  IObjectDirectory *object_directory_;

  /// Object store runner.
  std::unique_ptr<ObjectStoreRunner> object_store_internal_;

  /// Used by the buffer pool to read and write objects in the local store
  /// during object transfers.
  std::shared_ptr<plasma::PlasmaClientInterface> buffer_pool_store_client_;

  /// Manages accesses to local objects for object transfers.
  ObjectBufferPool buffer_pool_;

  /// Multi-thread asio service, deal with all outgoing and incoming RPC request.
  instrumented_io_context &rpc_service_;

  /// Potentially lagging mirror of objects this ObjectManager believes are resident in
  /// the local plasma store (metadata used for pushes/pulls). Updated from plasma
  /// add/delete notifications, so an entry may briefly remain after the object
  /// has already left plasma (eviction or spill).
  absl::flat_hash_map<ObjectID, LocalObjectInfo> local_plasma_objects_;

  /// Objects whose pull moves the object (the requesting actor task's
  /// TaskArg.is_move), each with the worker that asked for it. Written on the main
  /// service (MarkMovePull, CancelPull, EraseMovePullsRequestedBy), read on the rpc
  /// service through IsMovePull from ReceiveObjectChunk, once per received chunk.
  mutable absl::Mutex move_pull_mutex_;
  absl::flat_hash_map<ObjectID, WorkerID> move_pulls_ ABSL_GUARDED_BY(move_pull_mutex_);

  /// This is used as the callback identifier in Pull for
  /// SubscribeObjectLocations. We only need one identifier because we never need to
  /// subscribe multiple times to the same object during Pull.
  UniqueID object_directory_pull_callback_id_ = UniqueID::FromRandom();

  /// Maintains a map of push requests that have not been fulfilled due to an object not
  /// being local. Objects are removed from this map after push_timeout_ms have elapsed.
  absl::flat_hash_map<
      ObjectID,
      absl::flat_hash_map<NodeID, std::unique_ptr<boost::asio::deadline_timer>>>
      unfulfilled_push_requests_;

  /// The gPRC server.
  rpc::GrpcServer object_manager_server_;

  /// The client call manager used to deal with reply.
  rpc::ClientCallManager client_call_manager_;

  /// Client id - object manager gRPC client.
  absl::flat_hash_map<NodeID, std::shared_ptr<rpc::ObjectManagerClientInterface>>
      remote_object_manager_clients_;

  /// Callback to trigger direct restoration of an object.
  const RestoreSpilledObjectCallback restore_spilled_object_;

  /// Callback to get the URL of a locally spilled object.
  /// This returns the empty string if the object was not spilled locally.
  std::function<std::string(const ObjectID &)> get_spilled_object_url_;

  /// Pull manager retry timer .
  boost::asio::deadline_timer pull_retry_timer_;

  /// Object push manager.
  std::unique_ptr<PushManager> push_manager_;

  /// Object pull manager.
  std::unique_ptr<PullManager> pull_manager_;

  /// Factory function to create object manager client.
  std::function<std::shared_ptr<rpc::ObjectManagerClientInterface>(
      const std::string &address,
      const int port,
      rpc::ClientCallManager &client_call_manager)>
      object_manager_client_factory_;

  /// Running sum of the amount of memory used in the object store.
  int64_t used_memory_ = 0;

  /// Metrics for bytes pushed and received.
  size_t num_bytes_received_total_ = 0;
  size_t num_bytes_pushed_from_disk_ = 0;
  size_t num_bytes_pushed_from_plasma_ = 0;

  /// Running total of received chunks.
  size_t num_chunks_received_total_ = 0;

  /// Running total of received chunks that failed. A finer-grained breakdown
  /// is recorded below.
  size_t num_chunks_received_total_failed_ = 0;

  /// The total number of chunks that we failed to receive because they were
  /// no longer needed by any worker or task on this node.
  size_t num_chunks_received_cancelled_ = 0;

  /// The total number of chunks that we failed to receive because we could not
  /// create the object in plasma. This is usually due to out-of-memory in
  /// plasma.
  size_t num_chunks_received_failed_due_to_plasma_ = 0;

  ray::stats::Gauge object_store_available_memory_gauge_{
      GetObjectStoreAvailableMemoryGaugeMetric()};
  ray::stats::Gauge object_store_used_memory_gauge_{
      ray::GetObjectStoreUsedMemoryGaugeMetric()};
  ray::stats::Gauge object_store_fallback_memory_gauge_{
      ray::GetObjectStoreFallbackMemoryGaugeMetric()};
  ray::stats::Gauge object_store_local_objects_gauge_{
      ray::GetObjectStoreLocalObjectsGaugeMetric()};
  ray::stats::Gauge object_manager_pull_requests_gauge_{
      ray::GetObjectManagerPullRequestsGaugeMetric()};
  ray::stats::Gauge object_manager_bytes_gauge_{ray::GetObjectManagerBytesGaugeMetric()};
  ray::stats::Gauge object_manager_received_chunks_gauge_{
      ray::GetObjectManagerReceivedChunksGaugeMetric()};
};

}  // namespace ray
