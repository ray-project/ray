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

#include <atomic>
#include <boost/asio.hpp>
#include <boost/bind/bind.hpp>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ray/asio/instrumented_io_context.h"
#include "ray/common/status.h"
#include "ray/common/status_or.h"
#include "ray/gcs/store_client/redis_async_context.h"
#include "ray/gcs/store_client/redis_auth.h"
#include "ray/observability/metric_interface.h"
#include "ray/stats/metric.h"
#include "ray/stats/tag_defs.h"
#include "ray/util/clock.h"
#include "ray/util/exponential_backoff.h"

extern "C" {
#include "hiredis/hiredis.h"
}

struct redisContext;
struct redisAsyncContext;
struct redisSSLContext;

namespace ray::gcs {

/// A simple reply wrapper for redis reply.
class CallbackReply {
 public:
  explicit CallbackReply(const redisReply &redis_reply);

  /// Whether this reply is `nil` type reply.
  bool IsNil() const;

  /// Whether an error happened;
  bool IsError() const;

  /// Read this reply data as an integer.
  int64_t ReadAsInteger() const;

  /// Read this reply data as a status.
  Status ReadAsStatus() const;

  /// Read the message of an error reply.
  const std::string &ReadAsError() const;

  /// Read this reply data as a string.
  ///
  /// Note that this will return an empty string if
  /// the type of this reply is `nil` or `status`.
  const std::string &ReadAsString() const;

  /// Read this reply data as a string array.
  const std::vector<std::optional<std::string>> &ReadAsStringArray() const;

  /// Read this reply data as a scan array.
  ///
  /// \param array The result array of scan.
  /// \return size_t The next cursor for scan.
  size_t ReadAsScanArray(std::vector<std::string> *array) const;

 private:
  /// Parse redis reply as string array or scan array.
  void ParseAsStringArrayOrScanArray(const redisReply &redis_reply);

  /// Parse redis reply as string array.
  void ParseAsStringArray(const redisReply &redis_reply);

  /// Flag indicating the type of reply this represents.
  int reply_type_;

  /// Reply data if reply_type_ is REDIS_REPLY_INTEGER.
  int64_t int_reply_;

  /// Reply data if reply_type_ is REDIS_REPLY_STATUS.
  Status status_reply_;

  /// Reply data if reply_type_ is REDIS_REPLY_STRING.
  std::string string_reply_;

  /// Reply data if reply_type_ is REDIS_REPLY_ERROR.
  std::string error_reply_;

  /// Reply data if reply_type_ is REDIS_REPLY_ARRAY.
  /// Represent the reply of StringArray or ScanArray.
  std::vector<std::optional<std::string>> string_array_reply_;

  /// Represent the reply of SCanArray, means the next scan cursor for scan request.
  size_t next_scan_cursor_reply_{0};
};

/// Every callback should take in a vector of the results from the Redis
/// operation.
using RedisCallback = std::function<void(std::shared_ptr<CallbackReply>)>;

/// Payload bytes of a Redis reply, recursing into aggregate replies. String and
/// double nodes contribute their decoded length, integers contribute their
/// decimal text length, booleans contribute 1, and nil nodes contribute 0. RESP
/// framing is never included.
///
/// Error nodes are measured like any other string, but that only matters for an
/// error nested inside an aggregate reply. A *top-level* error never reaches
/// this function: RedisRequestContext::RedisResponseFn routes it into the retry
/// path before recording, which is why
/// gcs_redis_response_payload_bytes documents error replies as contributing
/// nothing.
///
/// Callers must invoke this while hiredis still owns the reply. Measuring the
/// raw reply rather than the `CallbackReply` built from it keeps the
/// measurement independent of what that copy chooses to keep, and works for
/// reply shapes `CallbackReply` does not parse.
///
/// \param reply The reply to measure. Must be a live hiredis reply.
/// \return The payload bytes it carries, 0 for replies that carry none.
size_t ResponsePayloadBytes(const redisReply &reply);

/// Uses the first 16 bytes of a Redis verb, normalized to uppercase ASCII.
/// This bounds label length, not cardinality; production verbs must remain
/// code-controlled. New commands do not require updating a metrics allowlist.
///
/// \param verb The Redis command verb to normalize.
/// \return An owned, normalized label value.
std::string NormalizeRedisCommandLabel(std::string_view verb);

/// A TableName label value for commands that address no single GCS table.
/// Explicit sentinels rather than "": a blank label value is indistinguishable
/// from a dropped label in Grafana, and the two cases below mean different
/// things.
///
/// kNoTable: the command has no table at all (PING).
/// kAllTables: the command spans the whole storage namespace (SCAN/DEL/UNLINK
/// in the cleanup path).
inline constexpr std::string_view kNoTable = "NONE";
inline constexpr std::string_view kAllTables = "ALL";

/// How long to wait for an async Redis connect to finish before applying TCP
/// keepalive. Only used on Windows.
inline constexpr int64_t kRedisConnectWaitTimeoutSeconds = 5;

/// Metrics for async Redis commands accepted by hiredis. Held by reference:
/// the referents must outlive the RedisContext and pending submission calls,
/// whose request metric recording can finish after the reply callback has run.
struct RedisMetrics {
  ray::observability::MetricInterface &request_payload_bytes_sum;
  ray::observability::MetricInterface &response_payload_bytes_sum;
  ray::observability::MetricInterface &command_count_counter;
};

class RedisContext;
struct RedisRequestContext {
  /// \param metrics Payload metrics to record into, or nullptr to record
  /// nothing. Null both when the payload metrics are disabled by config and in
  /// the standalone namespace-cleanup process, which has no metrics exporter.
  /// \param table_label The GCS table label copied into this request when
  /// metrics are enabled. Values become metric labels and must come from a
  /// fixed set rather than user-controlled data.
  RedisRequestContext(instrumented_io_context &io_service,
                      RedisCallback callback,
                      RedisAsyncContext *context,
                      std::vector<std::string> args,
                      ClockInterface &clock,
                      RedisMetrics *metrics,
                      std::string_view table_label);

  static void RedisResponseFn(redisAsyncContext *async_context,
                              void *raw_reply,
                              void *privdata);

  /// Submit one attempt directly from the calling thread. Request metrics are
  /// captured under the submission lock, then recorded outside it using a local
  /// snapshot that remains valid even if a reply has already deleted this context.
  void Run();

 private:
  /// Shared failure path for a reply that never came (connection gone), an
  /// error reply, and a submission hiredis refused. A command that got no
  /// answer from Redis gets its retry back while the current outage's shared
  /// deadline has not passed; see RedisAsyncContext::OutageDeadline.
  ///
  /// \param request_cxt The failed request. Deleted here if its context is gone.
  /// \param reached_redis Whether Redis answered the command with an error. False
  /// when no reply came, which leaves open whether Redis ran it, and for replies
  /// that are not about the command (-NOAUTH).
  /// \param error_msg What went wrong, for the log line.
  static void HandleFailure(RedisRequestContext *request_cxt,
                            bool reached_redis,
                            std::string_view error_msg);

  /// Whether `reply` answers an HSETNX that may have been applied by an earlier
  /// attempt of this request: an attempt lost its reply, and this one found the
  /// field already set.
  ///
  /// \param reply A successful reply to this request's current attempt.
  /// \return True if the field must be read back before reporting the result.
  bool MayHaveSetFieldEarlier(const redisReply &reply) const;

  /// Switch this request to an HGET of the HSETNX's field, and submit it.
  ///
  /// \param request_cxt The request whose HSETNX got 0 after a lost reply.
  /// Deleted later, once the HGET completes or its context is gone.
  static void CheckEarlierSet(RedisRequestContext *request_cxt);

  /// Hand `reply` to the callback on the io_service and delete the request.
  ///
  /// \param request_cxt The finished request. Deleted here.
  /// \param reply The reply to pass to the request's callback.
  static void Complete(RedisRequestContext *request_cxt,
                       std::shared_ptr<CallbackReply> reply);

  ExponentialBackoff exp_back_off_;
  instrumented_io_context &io_service_;
  RedisAsyncContext *redis_context_;
  /// Whether the command can change data, so that it gets a write watermark
  /// marker. See RedisAsyncContext::EnableWriteWatermark.
  bool is_write_;
  /// The watermark number of the attempt in flight, 0 if it has none. Written
  /// under the submission lock, read by the reply callback.
  uint64_t write_number_ = 0;
  /// Expires when `redis_context_` is destroyed. Its teardown flushes this
  /// request's callback while the event loop may be going away with it, so
  /// the retry path must not schedule anything once this is gone.
  std::weak_ptr<bool> context_alive_;
  size_t pending_retries_;
  /// When this request first got a retry back; see HandleFailure().
  std::optional<absl::Time> first_refund_;
  RedisCallback callback_;
  absl::Time start_time_;

  std::vector<std::string> redis_cmds_;
  std::vector<const char *> argv_;
  std::vector<size_t> argc_;
  ClockInterface &clock_;

  /// Set once an attempt loses its reply to a closed connection. Redis may
  /// have run that attempt, so a retried HSETNX that returns 0 may be looking
  /// at this request's own write.
  bool lost_reply_ = false;
  /// Set while the HGET that settles such an HSETNX is in flight. Run() then
  /// sends `check_argv_` instead of `argv_`.
  bool checking_earlier_set_ = false;
  std::vector<const char *> check_argv_;
  std::vector<size_t> check_argc_;

  // Nullable; see the constructor docs.
  RedisMetrics *metrics_;
  // Populated only when metrics_ is non-null. The reply is delivered long after
  // the caller's command and table label are gone, so the labels are owned.
  std::string command_label_;
  std::string table_label_;
  size_t request_payload_bytes_{0};
  // Claimed under the submission lock, before recording outside it. Retries
  // must not record again even if the first submission is still recording.
  bool request_metrics_claimed_{false};

  // Ray metrics
  ray::stats::Histogram ray_metric_gcs_latency_{
      "gcs_latency",
      "The latency of a GCS (by default Redis) operation.",
      "us",
      {100, 200, 300, 400, 500, 600, 700, 800, 900, 1000},
      {"CustomKey"}};
};

class RedisAuthRenewal;

class RedisContext {
 public:
  /// \param metrics Payload metrics for commands accepted through this context,
  /// or nullopt to record nothing.
  ///
  /// Held **by value** rather than by pointer on purpose. A RedisContext is
  /// shared: RedisStoreClient::RedisScanner copies the shared_ptr and keeps
  /// itself alive for the duration of a scan, so the context routinely outlives
  /// the RedisStoreClient that created it. Borrowing the metrics from the store
  /// client would leave RedisRequestContext dereferencing freed storage on the
  /// next HSCAN reply. Owning them here ties their lifetime to the object that
  /// RedisRequestContext already depends on outliving it (it holds a raw
  /// RedisAsyncContext * into this one).
  explicit RedisContext(instrumented_io_context &io_service,
                        ClockInterface &clock,
                        std::optional<RedisMetrics> metrics = std::nullopt);

  ~RedisContext();

  Status Connect(const std::string &address,
                 int port,
                 const std::string &username,
                 const std::string &password,
                 bool enable_ssl = false);

  /// Acquires current credentials for each socket, including topology redirects.
  /// Like the static overload, this is synchronous bootstrap and async AUTH
  /// submission, not a notification of async connection readiness.
  /// The provider is borrowed only for the duration of this call.
  Status Connect(const std::string &address,
                 int port,
                 RedisAuthProvider &auth_provider,
                 bool enable_ssl = false);

  /// Disconnect on the owning event loop, or after that loop has stopped.
  void Disconnect();

  /// Called inside Connect() right after the async connection is handed to the
  /// io_service, before Connect() returns.
  void SetAsyncConnectedHookForTesting(std::function<void(RedisAsyncContext &)> hook) {
    async_connected_hook_for_testing_ = std::move(hook);
  }

  /// Cancel and join renewal before destroying the borrowed clock, even if other
  /// shared owners retain this context. Same threading requirements as Disconnect.
  void StopAuthRenewal();

  /// Run an arbitrary Redis command.
  ///
  /// \param args The vector of command args to pass to Redis.
  /// \param redis_callback The Redis callback function.
  /// \param table_label The GCS table label for this command. Deliberately not
  /// defaulted: a new command site must decide how it is attributed. The
  /// command label is derived from args[0].
  void RunArgvAsync(std::vector<std::string> args,
                    RedisCallback redis_callback,
                    std::string_view table_label);

  redisContext *sync_context() {
    RAY_CHECK(context_);
    return context_.get();
  }

  RedisAsyncContext &async_context() {
    RAY_CHECK(redis_async_context_);
    return *redis_async_context_;
  }

  instrumented_io_context &io_service() { return io_service_; }

  /// From now on, check after every reconnect that Redis still has every write
  /// it replied to on this connection, and exit the process if it does not:
  /// the state GCS holds in memory would then be ahead of storage, and a
  /// restarted GCS reloads what storage has. Each write is followed by a marker
  /// in hash `key`, field `field` (see RedisAsyncContext::EnableWriteWatermark).
  /// The first marker is queued ahead of any later write, so once Redis replies
  /// to it, a Redis that comes back without the data that was there at this
  /// call is caught too. It goes over the async connection, the only one a
  /// reconnect re-establishes, so this works long after Connect(), as on a GCS
  /// promoted to leader. Does not block. Does nothing when
  /// redis_reconnect_verify_writes is off.
  ///
  /// \param key The Redis hash holding the markers.
  /// \param field This connection's field in it. Must not be shared with
  /// another connection in use at the same time.
  void EnableWriteWatermark(std::string key, std::string field);

  /// Replace the process exit on a failed reconnect check. The handler gets the
  /// reason; commands stay paused afterwards.
  void SetWritesLostHandlerForTesting(std::function<void(const std::string &)> handler) {
    writes_lost_handler_for_testing_ = std::move(handler);
  }

 private:
  Status FinishConnect(Status status);

  /// Called when hiredis reports the async connection was lost. Runs from
  /// inside hiredis' teardown, so it only schedules work.
  void OnAsyncDisconnected();

  /// hiredis reply callback for the AUTH that ConnectToResolvedAddress sends.
  /// Unlike startup, a reconnect has no synchronous probe that already proved
  /// the credentials, so a rejection here fails the attempt.
  static void ReconnectAuthCallback(redisAsyncContext *async_context,
                                    void *raw_reply,
                                    void *privdata);

  /// hiredis reply callback for the check that ConnectToResolvedAddress sends
  /// after AUTH: a read of the write watermark once a write has been
  /// acknowledged, a PING before that. Its reply, not the TCP connect, ends a
  /// reconnect: a proxy in front of a Redis that is down accepts the
  /// connection and closes it, and a Redis still loading its data answers
  /// -LOADING.
  static void ReconnectCheckCallback(redisAsyncContext *async_context,
                                     void *raw_reply,
                                     void *privdata);

  /// The reconnect check passed: end the episode and let commands through.
  void OnReconnectConfirmed();

  /// The reconnect check found writes missing. Exits the process.
  ///
  /// \param reason What the check found, for the log.
  void OnWritesLost(const std::string &reason);

  /// Try once to re-establish the async connection, rescheduling itself with
  /// exponential backoff on failure. Runs on the io_service thread and never
  /// blocks it on DNS: a name is resolved asynchronously first.
  void AttemptReconnect();

  void ResolveReconnectAddress();

  /// Second half of an attempt, once the target address is known: connect,
  /// or schedule the next attempt if `address_status` or the connect failed.
  void ContinueReconnect(Status address_status);

  /// Queue the next reconnect attempt on the backoff schedule.
  void ScheduleReconnectRetry();

  /// Open, authenticate and adopt a fresh async connection to resolved_ip_,
  /// keeping the existing RedisAsyncContext object so in-flight requests stay
  /// valid. Never blocks: the connect itself is non-blocking.
  Status ConnectToResolvedAddress();

  /// Point address_/port_ at whichever node Sentinel currently calls the
  /// primary; the address may be a host name. Synchronous, bounded by
  /// redis_reconnect_sentinel_timeout_ms.
  ///
  /// \param sentinel_ip The Sentinel's address, already resolved so that no
  /// DNS lookup happens inside this synchronous call.
  /// \return OK with address_/port_ updated, or why the query failed.
  Status RefreshPrimaryFromSentinel(const std::string &sentinel_ip);

  /// Resolve address_ into resolved_ip_ without blocking, then connect.
  void ResolvePrimaryThenConnect();

  /// Resolve `host` without blocking the io_service and hand the first
  /// address to `done`; a literal IP is handed over immediately. `done` does
  /// not run if the lookup is cancelled, this context is destroyed, or the
  /// reconnect episode ends first.
  ///
  /// \param host The name or literal IP to resolve.
  /// \param port The port, used for the lookup and the error message.
  /// \param done Receives the resolved IP, or the lookup failure.
  void ResolveAsync(const std::string &host,
                    int port,
                    std::function<void(StatusOr<std::string>)> done);

  Status ConnectWithRenewal(const std::string &address,
                            int port,
                            std::unique_ptr<RedisAuthProvider> auth_provider,
                            bool enable_ssl);

  Status ConnectInternal(const std::string &address,
                         int port,
                         RedisAuthProvider &auth_provider,
                         bool enable_ssl,
                         RedisCredentials &async_credentials);

  void AuthenticateAsync(const RedisCredentials &credentials);

  /// Run an arbitrary Redis command synchronously.
  ///
  /// \param args The vector of command args to pass to Redis.
  /// \return CallbackReply(The reply from redis).
  std::unique_ptr<CallbackReply> RunArgvSync(const std::vector<std::string> &args);

  Status ValidateRedisDB();

  StatusOr<bool> IsRedisSentinel();

  Status ConnectRedisCluster(RedisAuthProvider &auth_provider,
                             bool enable_ssl,
                             const std::string &redis_address,
                             RedisCredentials &async_credentials);

  Status ConnectRedisSentinel(RedisAuthProvider &auth_provider,
                              bool enable_ssl,
                              RedisCredentials &async_credentials);

  instrumented_io_context &io_service_;
  ClockInterface &clock_;
  // Owned; see the constructor docs. Never reassigned after construction, so
  // the pointer handed to each RedisRequestContext stays valid for this
  // context's lifetime.
  std::optional<RedisMetrics> metrics_;

  /// The synchronous context is only used while Connect() runs (validation,
  /// Sentinel discovery). A reconnect deliberately does not re-establish it,
  /// so after a failover it may still hold a socket to the old primary.
  std::unique_ptr<redisContext, RedisContextDeleter> context_;
  redisSSLContext *ssl_context_;
  std::unique_ptr<RedisAsyncContext> redis_async_context_;
  int64_t redis_db_probe_timeout_milliseconds_;
  std::shared_ptr<char> auth_lifetime_;

  /// Connection parameters retained from the last successful Connect() so the
  /// async connection can be re-established without a caller.
  std::string address_;
  int port_ = 0;
  RedisCredentials reconnect_credentials_;
  bool enable_ssl_ = false;
  /// The resolved address actually connected to. Reused on reconnect.
  std::string resolved_ip_;
  /// The address Connect() was originally called with. For a Sentinel setup
  /// this is the Sentinel itself, which is the only address that stays valid
  /// across a failover.
  std::string origin_address_;
  int origin_port_ = 0;
  /// Whether the primary behind this context was discovered through Sentinel.
  bool via_sentinel_ = false;

  /// Threading contract for the reconnect state below: it is read and written
  /// on the io_service thread. The exceptions are Connect() and Disconnect()
  /// (including from ~RedisContext). Disconnect() must run on that thread or
  /// once the io_service is no longer running (GcsServer is destroyed after its
  /// io_context's run() returns; tests destroy the store client while
  /// ~io_context discards unrun handlers); the alive_ sentinel, expired first
  /// thing in ~RedisContext, turns away work queued before that. Connect() may
  /// also run on another thread while the io_service is running (GcsServer
  /// connects the KV store client from the main thread): the async callbacks
  /// then see connect_depth_ > 0 and leave the reconnect state alone.
  ///
  /// Set by Disconnect() and cleared by Connect(). While set, a disconnect
  /// callback must not schedule a reconnect: the teardown may be running from
  /// ~RedisContext, where the io_service is already gone.
  std::atomic<bool> disconnect_requested_ = false;
  /// Connect() calls on the stack, including synchronous topology discovery.
  std::atomic<int> connect_depth_ = 0;
  /// The async connection dropped while connect_depth_ > 0. The outermost
  /// Connect() hands the drop to the io_service once it has recorded what a
  /// reconnect needs.
  std::atomic<bool> dropped_while_connecting_ = false;
  std::function<void(RedisAsyncContext &)> async_connected_hook_for_testing_;
  std::function<void(const std::string &)> writes_lost_handler_for_testing_;
  /// Guards against overlapping reconnect attempts.
  bool reconnecting_ = false;
  /// A reconnect attempt is acquiring credentials, resolving DNS, or connecting.
  bool reconnect_pending_ = false;
  int64_t reconnect_attempts_left_ = 0;
  /// Bumped when a reconnect episode ends in success, so retry timers armed
  /// during that episode die instead of joining the next one.
  uint64_t reconnect_epoch_ = 0;
  ExponentialBackoff reconnect_backoff_;
  /// Sentinel letting a posted/delayed reconnect callback detect that this
  /// RedisContext was destroyed before the callback ran.
  std::shared_ptr<bool> alive_ = std::make_shared<bool>(true);
  /// Resolves the address asynchronously on reconnect. Disconnect() cancels a
  /// pending resolve; its handler then returns without touching this object.
  boost::asio::ip::tcp::resolver resolver_;
  std::shared_ptr<RedisAuthRenewal> auth_renewal_;

  friend class RedisAuthRenewalTest;
};

}  // namespace ray::gcs
