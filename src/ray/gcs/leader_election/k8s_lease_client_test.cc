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

#include "ray/gcs/leader_election/k8s_lease_client.h"

#include "absl/time/clock.h"
#include "absl/time/time.h"
#include "gtest/gtest.h"

namespace ray {
namespace gcs {

class K8sLeaseClientTest : public ::testing::Test {
 protected:
  std::string lease_namespace_ = "ray-cluster";
  std::string lease_key_ = "gcs-lease";
  std::string my_id_ = "node-1";
};

TEST_F(K8sLeaseClientTest, InitialAcquireSuccess) {
  auto get_api = [](const std::string &, nlohmann::json &) {
    return Status::NotFound("Not found");  // Lease does not exist initially
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::OK();  // Creation succeeds
  };

  auto put_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  EXPECT_TRUE(client.TryAcquire(my_id_, 10000, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
}

TEST_F(K8sLeaseClientTest, AcquireFailsWhenHeldActive) {
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    // Held by another ID, not expired
    resp["spec"]["holderIdentity"] = "node-2";
    resp["spec"]["leaseDurationSeconds"] = 10;
    absl::Time future = absl::Now() + absl::Seconds(100);
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", future, absl::UTCTimeZone());
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  EXPECT_TRUE(client.TryAcquire(my_id_, 10000, leader, epoch).ok());
  EXPECT_EQ(leader, "node-2");
}

TEST_F(K8sLeaseClientTest, AcquireSuccessWhenExpired) {
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    // Held by another ID, but expired
    resp["spec"]["holderIdentity"] = "node-2";
    resp["spec"]["leaseDurationSeconds"] = 1;
    absl::Time past = absl::Now() - absl::Seconds(100);
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", past, absl::UTCTimeZone());
    // Real Kubernetes always assigns a resourceVersion; it is required for the
    // optimistic-concurrency-guarded takeover PUT.
    resp["metadata"]["resourceVersion"] = "v1";
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::OK();  // Takeover PUT succeeds
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  EXPECT_TRUE(client.TryAcquire(my_id_, 10000, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
}

TEST_F(K8sLeaseClientTest, AcquireSuccessWhenExpiredByLocalObservedTime) {
  // Leader's clock is fast, writing renewTime in the future.
  // Standby node should still preempt the lease exactly 1 second (lease duration)
  // after the first observation, even though renewTime is in the future.
  absl::Time static_future = absl::Now() + absl::Seconds(100);
  auto get_api = [=](const std::string &, nlohmann::json &resp) {
    resp["spec"]["holderIdentity"] = "node-2";
    resp["spec"]["leaseDurationSeconds"] = 1;
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", static_future, absl::UTCTimeZone());
    // Real Kubernetes always assigns a resourceVersion; it is required for the
    // optimistic-concurrency-guarded takeover PUT.
    resp["metadata"]["resourceVersion"] = "v1";
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::OK();  // Takeover PUT succeeds
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;

  // First attempt: absolute check is false, local observed time is initialized to now.
  // No takeover should happen.
  EXPECT_TRUE(client.TryAcquire(my_id_, 1, leader, epoch).ok());
  EXPECT_EQ(leader, "node-2");

  // Wait for 2 seconds to elapse locally (exceeding the 1-second lease duration).
  absl::SleepFor(absl::Seconds(2));

  // Second attempt: absolute check is still false (future renewTime), but local
  // observed duration check (Condition 2) is now true! Takeover should succeed.
  EXPECT_TRUE(client.TryAcquire(my_id_, 1, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
}

TEST_F(K8sLeaseClientTest, AcquireGetErrorPropagated) {
  auto get_api = [](const std::string &, nlohmann::json &) {
    return Status::IOError("Connection refused");  // GET fails with network error
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::OK();
  };

  auto put_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::OK();
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  Status status = client.TryAcquire(my_id_, 10000, leader, epoch);
  EXPECT_FALSE(status.ok());
  EXPECT_TRUE(status.IsIOError());
  EXPECT_EQ(status.message(), "Connection refused");
  EXPECT_EQ(leader, "");
}

TEST_F(K8sLeaseClientTest, AcquirePostErrorPropagated) {
  auto get_api = [](const std::string &, nlohmann::json &) {
    return Status::NotFound("Missing lease object");  // GET returns NotFound
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("K8s API Limit exceeded");  // POST fails
  };

  auto put_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::OK();
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  Status status = client.TryAcquire(my_id_, 10000, leader, epoch);
  EXPECT_FALSE(status.ok());
  EXPECT_TRUE(status.IsIOError());
  EXPECT_EQ(status.message(), "K8s API Limit exceeded");
  EXPECT_EQ(leader, "");
}

TEST_F(K8sLeaseClientTest, RenewSuccess) {
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    // Currently held by us
    resp["spec"]["holderIdentity"] = my_id_;
    resp["spec"]["leaseDurationSeconds"] = 10;
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", absl::Now(), absl::UTCTimeZone());
    // Real Kubernetes always assigns a resourceVersion; every PUT requires one.
    resp["metadata"]["resourceVersion"] = "v1";
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::OK();  // Renewal PUT succeeds
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  EXPECT_TRUE(client.Renew(my_id_, 10000, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
}

TEST_F(K8sLeaseClientTest, RenewFallbackPutThenGetThenPut) {
  std::atomic<int> put_calls{0};
  std::atomic<int> get_calls{0};

  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    get_calls++;
    resp["spec"]["holderIdentity"] = my_id_;
    resp["spec"]["leaseDurationSeconds"] = 10;
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", absl::Now(), absl::UTCTimeZone());
    if (get_calls == 1) {
      resp["metadata"]["resourceVersion"] = "version-after-first-get";
    } else {
      resp["metadata"]["resourceVersion"] = "version-after-fallback-get";
    }
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api =
      [&](const std::string &, const nlohmann::json &body, nlohmann::json &resp) {
        put_calls++;
        if (put_calls == 1) {
          // First PUT call (TryAcquire setup) succeeds
          EXPECT_EQ(body["metadata"]["resourceVersion"].get<std::string>(),
                    "version-after-first-get");
          // Like the API server, answer with the Lease as written.
          resp = body;
          resp["metadata"]["resourceVersion"] = "cached-version-1";
          return Status::OK();
        } else if (put_calls == 2) {
          // Second PUT call (Renew direct-PUT fast-path) fails (mismatch/conflict)
          EXPECT_EQ(body["metadata"]["resourceVersion"].get<std::string>(),
                    "cached-version-1");
          return Status::IOError("Conflict / Stale resourceVersion");
        } else {
          // Third PUT call (fallback path after GET) succeeds
          EXPECT_EQ(body["metadata"]["resourceVersion"].get<std::string>(),
                    "version-after-fallback-get");
          resp = body;
          resp["metadata"]["resourceVersion"] = "cached-version-2";
          return Status::OK();
        }
      };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;

  // 1. Initial acquire to populate the cached resource version
  EXPECT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(get_calls.load(), 1);
  EXPECT_EQ(put_calls.load(), 1);

  // 2. Renewal call. This triggers:
  //    a. Direct PUT with 'cached-version-1' -> Fails.
  //    b. GET -> returns 'version-after-fallback-get'.
  //    c. PUT with 'version-after-fallback-get' -> Succeeds.
  EXPECT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(get_calls.load(), 2);
  EXPECT_EQ(put_calls.load(), 3);
}

TEST_F(K8sLeaseClientTest, RenewFallbackWritesAFreshRenewTime) {
  // A direct PUT that fails slowly, as on a request timeout, must not leave the
  // fallback PUT writing the time from before it: the lease would look older than
  // it is, and a standby could take it from a live leader early.
  const absl::Duration slow_put = absl::Milliseconds(200);
  std::atomic<int> put_calls{0};
  absl::Time failed_put_start;
  absl::Time fallback_renew_time;

  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    resp["spec"]["holderIdentity"] = my_id_;
    resp["spec"]["leaseDurationSeconds"] = 10;
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", absl::Now(), absl::UTCTimeZone());
    resp["metadata"]["resourceVersion"] = "version-from-get";
    return Status::OK();
  };
  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };
  auto put_api =
      [&](const std::string &, const nlohmann::json &body, nlohmann::json &resp) {
        put_calls++;
        if (put_calls == 2) {
          // The direct PUT of Renew().
          failed_put_start = absl::Now();
          absl::SleepFor(slow_put);
          return Status::IOError("Request timed out");
        }
        if (put_calls == 3) {
          std::string error;
          EXPECT_TRUE(absl::ParseTime("%Y-%m-%dT%H:%M:%E6SZ",
                                      body["spec"]["renewTime"].get<std::string>(),
                                      absl::UTCTimeZone(),
                                      &fallback_renew_time,
                                      &error))
              << error;
        }
        resp = body;
        resp["metadata"]["resourceVersion"] = "version-from-put";
        return Status::OK();
      };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  ASSERT_EQ(put_calls.load(), 3);
  EXPECT_EQ(leader, my_id_);
  // Taken after the slow PUT, not before it.
  EXPECT_GT(fallback_renew_time, failed_put_start + slow_put / 2);
}

TEST_F(K8sLeaseClientTest, ReleaseSuccess) {
  std::atomic<bool> put_called{false};
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    // Currently held by us
    resp["spec"]["holderIdentity"] = my_id_;
    resp["spec"]["leaseDurationSeconds"] = 10;
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", absl::Now(), absl::UTCTimeZone());
    resp["metadata"]["resourceVersion"] = "12345";
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api = [&](const std::string &, const nlohmann::json &body, nlohmann::json &) {
    put_called = true;
    // Assert that holderIdentity is cleared to empty string, and resourceVersion is
    // passed correctly
    EXPECT_EQ(body["spec"]["holderIdentity"].get<std::string>(), "");
    EXPECT_EQ(body["metadata"]["resourceVersion"].get<std::string>(), "12345");
    // renewTime is a MicroTime: the API server rejects a value without the six
    // fractional digits, and the release would then not go through.
    const std::string renew_time = body["spec"]["renewTime"].get<std::string>();
    EXPECT_EQ(renew_time, "1970-01-01T00:00:00.000000Z");
    // It reads back as the Unix epoch, so a candidate sees the lease as expired.
    absl::Time parsed;
    std::string parse_err;
    EXPECT_TRUE(absl::ParseTime(absl::RFC3339_full, renew_time, &parsed, &parse_err))
        << parse_err;
    EXPECT_EQ(parsed, absl::UnixEpoch());
    return Status::OK();
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  client.Release(my_id_);
  EXPECT_TRUE(put_called.load());
}

TEST_F(K8sLeaseClientTest, AcquireDoesNotInstantPreemptWhenRenewTimeMissing) {
  // A lease is held by another node but the record has no renewTime field (e.g. a
  // freshly-created lease, a partial patch, or a foreign writer). renew_time defaults
  // to absl::InfiniteFuture(), so the absolute-expiration path must NOT fire; the
  // standby must fall back to the local observed countdown and wait instead of
  // instantly preempting a possibly-live leader (split-brain guard).
  std::atomic<bool> put_called{false};
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    resp["spec"]["holderIdentity"] = "node-2";
    resp["spec"]["leaseDurationSeconds"] = 100;
    // Intentionally omit "renewTime".
    resp["metadata"]["resourceVersion"] = "v1";
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api = [&](const std::string &, const nlohmann::json &, nlohmann::json &) {
    put_called = true;
    return Status::OK();
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  // Should observe the current holder and NOT take over.
  EXPECT_TRUE(client.TryAcquire(my_id_, 100, leader, epoch).ok());
  EXPECT_EQ(leader, "node-2");
  EXPECT_FALSE(put_called.load());
}

TEST_F(K8sLeaseClientTest, AcquireRefusedOnTakeoverWithoutResourceVersion) {
  // A different node holds an expired lease, but the record carries no resourceVersion,
  // so an acquiring PUT could not be guarded by optimistic concurrency control. To
  // avoid an unconditional overwrite that could cause split-brain, the takeover must be
  // refused with Status::Invalid and no PUT should be issued.
  std::atomic<bool> put_called{false};
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    resp["spec"]["holderIdentity"] = "node-2";
    resp["spec"]["leaseDurationSeconds"] = 1;
    absl::Time past = absl::Now() - absl::Seconds(100);
    resp["spec"]["renewTime"] =
        absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", past, absl::UTCTimeZone());
    // Intentionally omit "resourceVersion".
    return Status::OK();
  };

  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };

  auto put_api = [&](const std::string &, const nlohmann::json &, nlohmann::json &) {
    put_called = true;
    return Status::OK();
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  Status status = client.TryAcquire(my_id_, 10000, leader, epoch);
  EXPECT_FALSE(status.ok());
  EXPECT_TRUE(status.IsInvalid());
  EXPECT_FALSE(put_called.load());
}
// An API server holding one Lease: it stores what is written, assigns a new
// resourceVersion on every write, and refuses a PUT that names another one. Like the
// real one, it does not touch spec.leaseTransitions itself.
class FakeLeaseApi {
 public:
  Status Get(const std::string &, nlohmann::json &resp) {
    if (lease_.is_null()) {
      return Status::NotFound("no lease");
    }
    resp = lease_;
    return Status::OK();
  }

  Status Post(const std::string &, const nlohmann::json &body, nlohmann::json &resp) {
    if (!lease_.is_null()) {
      return Status::IOError("AlreadyExists");
    }
    return Store(body, resp);
  }

  Status Put(const std::string &, const nlohmann::json &body, nlohmann::json &resp) {
    ++put_calls_;
    if (lease_.is_null()) {
      return Status::NotFound("no lease");
    }
    if (body.contains("metadata") && body["metadata"].contains("resourceVersion") &&
        body["metadata"]["resourceVersion"] != lease_["metadata"]["resourceVersion"]) {
      return Status::IOError("Conflict");
    }
    return Store(body, resp);
  }

  K8sLeaseClient MakeClient() {
    return K8sLeaseClient(
        "default",
        "ray-gcs-leader",
        [this](const std::string &path, nlohmann::json &resp) { return Get(path, resp); },
        [this](const std::string &path,
               const nlohmann::json &body,
               nlohmann::json &resp) { return Post(path, body, resp); },
        [this](const std::string &path,
               const nlohmann::json &body,
               nlohmann::json &resp) { return Put(path, body, resp); });
  }

  nlohmann::json lease_;
  // Successful writes.
  int writes_ = 0;
  // PUTs attempted, whether or not they were accepted.
  int put_calls_ = 0;

 private:
  Status Store(const nlohmann::json &body, nlohmann::json &resp) {
    lease_ = body;
    lease_["metadata"]["resourceVersion"] = std::to_string(++writes_);
    resp = lease_;
    return Status::OK();
  }
};

TEST_F(K8sLeaseClientTest, CreatedLeaseStartsAtTheCurrentUnixTime) {
  FakeLeaseApi api;
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  const int64_t before = absl::ToUnixSeconds(absl::Now());
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  const int64_t after = absl::ToUnixSeconds(absl::Now());
  EXPECT_EQ(leader, my_id_);
  EXPECT_GE(epoch, before);
  EXPECT_LE(epoch, after);
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), epoch);
}

// A Lease that is deleted and created again must outrank the deleted one, however
// often that one changed hands: Redis still records its epoch, and a lower one would
// get every new holder fenced.
TEST_F(K8sLeaseClientTest, RecreatedLeaseOutranksTheDeletedOne) {
  FakeLeaseApi api;
  K8sLeaseClient first = api.MakeClient();
  K8sLeaseClient second = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(first.TryAcquire("node-1", 10, leader, epoch).ok());
  // A Lease created well in the past that has changed hands many times since.
  const int64_t old_epoch = epoch - 3600 + 20;
  api.lease_ = nlohmann::json();

  int64_t new_epoch = 0;
  ASSERT_TRUE(second.TryAcquire("node-2", 10, leader, new_epoch).ok());
  EXPECT_EQ(leader, "node-2");
  EXPECT_GT(new_epoch, old_epoch);
}

TEST_F(K8sLeaseClientTest, RenewPreservesLeaseTransitions) {
  FakeLeaseApi api;
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  const int64_t created = epoch;
  ASSERT_GT(created, 0);

  // The direct PUT with the cached resourceVersion.
  epoch = 0;
  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(epoch, created);
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), created);
  EXPECT_EQ(api.writes_, 2);

  // Someone else writes the Lease (say, a label), so the cached resourceVersion is
  // stale: the direct PUT fails and the renewal falls back to GET and PUT.
  api.lease_["metadata"]["resourceVersion"] = "changed-elsewhere";
  epoch = 0;
  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(epoch, created);
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), created);

  // The same holder acquiring again is a renewal too.
  epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(epoch, created);
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), created);
}

TEST_F(K8sLeaseClientTest, TakeoverOfExpiredLeaseIncrementsLeaseTransitions) {
  FakeLeaseApi api;
  absl::Time past = absl::Now() - absl::Seconds(100);
  api.lease_ = {{"metadata", {{"resourceVersion", "v7"}}},
                {"spec",
                 {{"holderIdentity", "node-2"},
                  {"leaseDurationSeconds", 1},
                  {"renewTime",
                   absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", past, absl::UTCTimeZone())},
                  {"leaseTransitions", 41}}}};
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(epoch, 42);
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), 42);
}

TEST_F(K8sLeaseClientTest, AcquireAfterReleaseIncrementsLeaseTransitions) {
  FakeLeaseApi api;
  K8sLeaseClient first = api.MakeClient();
  K8sLeaseClient second = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(first.TryAcquire("node-1", 10, leader, epoch).ok());
  const int64_t created = epoch;
  ASSERT_GT(created, 0);
  first.Release("node-1");
  // The release itself is not a transition.
  EXPECT_EQ(api.lease_["spec"]["holderIdentity"].get<std::string>(), "");
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), created);

  ASSERT_TRUE(second.TryAcquire("node-2", 10, leader, epoch).ok());
  EXPECT_EQ(leader, "node-2");
  EXPECT_EQ(epoch, created + 1);
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), created + 1);

  // Each later holder gets a larger number, the first one included when it returns.
  second.Release("node-2");
  ASSERT_TRUE(first.TryAcquire("node-1", 10, leader, epoch).ok());
  EXPECT_EQ(leader, "node-1");
  EXPECT_EQ(epoch, created + 2);
}

TEST_F(K8sLeaseClientTest, LeaseWithoutLeaseTransitionsCountsFromZero) {
  // A Lease written by something that does not maintain the field.
  FakeLeaseApi api;
  api.lease_ = {{"metadata", {{"resourceVersion", "v1"}}},
                {"spec", {{"holderIdentity", ""}, {"leaseDurationSeconds", 10}}}};
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(epoch, 1);
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), 1);
}

TEST_F(K8sLeaseClientTest, ConcurrentAcquirersCannotShareATransition) {
  // Two candidates read the same released Lease. Only one increment may land: the
  // resourceVersion makes the second PUT fail instead of handing out the same epoch.
  FakeLeaseApi api;
  api.lease_ = {
      {"metadata", {{"resourceVersion", "v1"}}},
      {"spec",
       {{"holderIdentity", ""}, {"leaseDurationSeconds", 10}, {"leaseTransitions", 5}}}};
  const nlohmann::json stale_read = api.lease_;
  bool serve_stale_read = true;
  K8sLeaseClient winner = api.MakeClient();
  K8sLeaseClient loser(
      "default",
      "ray-gcs-leader",
      [&](const std::string &path, nlohmann::json &resp) {
        if (serve_stale_read) {
          resp = stale_read;
          return Status::OK();
        }
        return api.Get(path, resp);
      },
      [&](const std::string &path, const nlohmann::json &body, nlohmann::json &resp) {
        return api.Post(path, body, resp);
      },
      [&](const std::string &path, const nlohmann::json &body, nlohmann::json &resp) {
        return api.Put(path, body, resp);
      });

  std::string leader;
  int64_t winner_epoch = 0;
  ASSERT_TRUE(winner.TryAcquire("node-1", 10, leader, winner_epoch).ok());
  EXPECT_EQ(winner_epoch, 6);

  int64_t loser_epoch = 0;
  EXPECT_FALSE(loser.TryAcquire("node-2", 10, leader, loser_epoch).ok());
  EXPECT_EQ(loser_epoch, 0);
  EXPECT_EQ(api.lease_["spec"]["holderIdentity"].get<std::string>(), "node-1");
  EXPECT_EQ(api.lease_["spec"]["leaseTransitions"].get<int64_t>(), 6);

  // With a fresh read the loser sees the winner and leaves the Lease alone.
  serve_stale_read = false;
  ASSERT_TRUE(loser.TryAcquire("node-2", 10, leader, loser_epoch).ok());
  EXPECT_EQ(leader, "node-1");
  EXPECT_EQ(loser_epoch, 0);
}

TEST_F(K8sLeaseClientTest, AcquireRefusedAfterReleaseWithoutResourceVersion) {
  // Picking up a released lease changes the holder and increments leaseTransitions,
  // so it needs the optimistic concurrency guard as much as a takeover does.
  std::atomic<bool> put_called{false};
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    resp["spec"]["holderIdentity"] = "";
    resp["spec"]["leaseDurationSeconds"] = 10;
    // Intentionally omit "resourceVersion".
    return Status::OK();
  };
  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };
  auto put_api = [&](const std::string &, const nlohmann::json &, nlohmann::json &) {
    put_called = true;
    return Status::OK();
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  Status status = client.TryAcquire(my_id_, 10000, leader, epoch);
  EXPECT_TRUE(status.IsInvalid());
  EXPECT_FALSE(put_called.load());
}

// A renewal must only ever renew. Its slow path used to be TryAcquire(), which let a
// leader that had already lost the lease take it again right before stepping down.
TEST_F(K8sLeaseClientTest, RenewDoesNotPickUpAReleasedLease) {
  FakeLeaseApi api;
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  ASSERT_GT(epoch, 0);

  // Another head took the lease over and released it again.
  api.lease_["spec"]["holderIdentity"] = "";
  api.lease_["spec"]["leaseTransitions"] = epoch + 1;
  api.lease_["metadata"]["resourceVersion"] = "after-successor";
  const nlohmann::json before = api.lease_;
  const int writes_before = api.writes_;

  epoch = 0;
  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, "");
  EXPECT_EQ(epoch, 0);
  EXPECT_EQ(api.writes_, writes_before);
  EXPECT_EQ(api.lease_, before);
}

TEST_F(K8sLeaseClientTest, RenewDoesNotTakeOverAnExpiredLease) {
  FakeLeaseApi api;
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());

  // Another head holds the lease, and by this client's clock it has expired: as when
  // this clock runs ahead of the holder's. TryAcquire() would take it over.
  absl::Time past = absl::Now() - absl::Seconds(100);
  api.lease_["spec"]["holderIdentity"] = "node-2";
  api.lease_["spec"]["leaseDurationSeconds"] = 1;
  api.lease_["spec"]["renewTime"] =
      absl::FormatTime("%Y-%m-%dT%H:%M:%E6SZ", past, absl::UTCTimeZone());
  api.lease_["spec"]["leaseTransitions"] = epoch + 1;
  api.lease_["metadata"]["resourceVersion"] = "after-successor";
  const nlohmann::json before = api.lease_;
  const int writes_before = api.writes_;

  epoch = 0;
  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, "node-2");
  EXPECT_EQ(epoch, 0);
  EXPECT_EQ(api.writes_, writes_before);
  EXPECT_EQ(api.lease_, before);
}

TEST_F(K8sLeaseClientTest, RenewDoesNotRecreateADeletedLease) {
  FakeLeaseApi api;
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  ASSERT_GT(epoch, 0);

  // The Lease is deleted. A renewal must not create it again: this holder has lost
  // the lease, and a standby may be about to create it.
  api.lease_ = nlohmann::json();
  const int writes_before = api.writes_;

  epoch = 0;
  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, "");
  EXPECT_EQ(epoch, 0);
  EXPECT_EQ(api.writes_, writes_before);
  EXPECT_TRUE(api.lease_.is_null());
}

// Release() forgets the cached record, so a later renewal reads the Lease instead of
// writing the released holder back with the direct PUT.
TEST_F(K8sLeaseClientTest, RenewAfterOwnReleaseDoesNotReacquire) {
  FakeLeaseApi api;
  K8sLeaseClient client = api.MakeClient();
  std::string leader;
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  client.Release(my_id_);
  ASSERT_EQ(api.lease_["spec"]["holderIdentity"].get<std::string>(), "");
  const int writes_before = api.writes_;
  const int put_calls_before = api.put_calls_;

  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, "");
  // Not even an attempt: with the record still cached, the renewal would send the
  // direct PUT, and only its stale resourceVersion would stop it.
  EXPECT_EQ(api.put_calls_, put_calls_before);
  EXPECT_EQ(api.writes_, writes_before);
  EXPECT_EQ(api.lease_["spec"]["holderIdentity"].get<std::string>(), "");
}

TEST_F(K8sLeaseClientTest, RenewRefusedWithoutResourceVersion) {
  // The holder renews, but the record carries no resourceVersion. An unconditional
  // PUT could overwrite a head that took the lease over since the GET, and write the
  // old leaseTransitions back, so the renewal is refused and no PUT is issued.
  std::atomic<bool> put_called{false};
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    resp["spec"]["holderIdentity"] = my_id_;
    resp["spec"]["leaseDurationSeconds"] = 10;
    resp["spec"]["leaseTransitions"] = 4;
    // Intentionally omit "resourceVersion".
    return Status::OK();
  };
  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };
  auto put_api = [&](const std::string &, const nlohmann::json &, nlohmann::json &) {
    put_called = true;
    return Status::OK();
  };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  EXPECT_TRUE(client.Renew(my_id_, 10, leader, epoch).IsInvalid());
  EXPECT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).IsInvalid());
  EXPECT_FALSE(put_called.load());
}

TEST_F(K8sLeaseClientTest, RenewSkipsTheDirectPutWithoutACachedResourceVersion) {
  // The response to the acquiring PUT carries no resourceVersion, so there is
  // nothing to condition a direct PUT on: the renewal reads the Lease first.
  std::atomic<int> get_calls{0};
  std::atomic<int> put_calls{0};
  auto get_api = [&](const std::string &, nlohmann::json &resp) {
    get_calls++;
    resp["spec"]["holderIdentity"] = get_calls == 1 ? "" : my_id_;
    resp["spec"]["leaseDurationSeconds"] = 10;
    resp["spec"]["leaseTransitions"] = get_calls == 1 ? 6 : 7;
    resp["metadata"]["resourceVersion"] = "version-" + std::to_string(get_calls.load());
    return Status::OK();
  };
  auto post_api = [](const std::string &, const nlohmann::json &, nlohmann::json &) {
    return Status::IOError("Failure");
  };
  auto put_api =
      [&](const std::string &, const nlohmann::json &body, nlohmann::json &resp) {
        put_calls++;
        EXPECT_EQ(body["metadata"]["resourceVersion"].get<std::string>(),
                  "version-" + std::to_string(get_calls.load()));
        resp = body;
        resp["metadata"].erase("resourceVersion");
        return Status::OK();
      };

  K8sLeaseClient client(lease_namespace_, lease_key_, get_api, post_api, put_api);
  std::string leader = "";
  int64_t epoch = 0;
  ASSERT_TRUE(client.TryAcquire(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(epoch, 7);
  EXPECT_EQ(get_calls.load(), 1);
  EXPECT_EQ(put_calls.load(), 1);

  epoch = 0;
  ASSERT_TRUE(client.Renew(my_id_, 10, leader, epoch).ok());
  EXPECT_EQ(leader, my_id_);
  EXPECT_EQ(epoch, 7);
  EXPECT_EQ(get_calls.load(), 2);
  EXPECT_EQ(put_calls.load(), 2);
}

}  // namespace gcs
}  // namespace ray
