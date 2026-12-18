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

#include "ray/gcs/store_client/redis_store_client.h"

#include <atomic>
#include <boost/optional/optional_io.hpp>
#include <chrono>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "gtest/gtest.h"
#include "hiredis/hiredis.h"
#include "ray/common/test_utils.h"
#include "ray/gcs/store_client/tests/store_client_test_base.h"
#include "ray/observability/fake_metric.h"
#include "ray/util/clock.h"
#include "ray/util/network_util.h"
#include "ray/util/path_utils.h"
#include "ray/util/raii.h"

using namespace std::chrono_literals;  // NOLINT
namespace ray {

namespace gcs {

namespace {

class BlockingCounter : public observability::FakeCounter {
 public:
  BlockingCounter()
      : record_started_future_(record_started_promise_.get_future()),
        release_future_(release_promise_.get_future().share()) {}

  void Record(double value, stats::TagsType tags) override {
    std::call_once(record_started_once_,
                   [this]() { record_started_promise_.set_value(); });
    release_future_.wait();
    observability::FakeCounter::Record(value, std::move(tags));
  }

  bool WaitUntilRecordStarts(std::chrono::milliseconds timeout) {
    return record_started_future_.wait_for(timeout) == std::future_status::ready;
  }

  void Release() {
    std::call_once(release_once_, [this]() { release_promise_.set_value(); });
  }

 private:
  std::promise<void> record_started_promise_;
  std::future<void> record_started_future_;
  std::once_flag record_started_once_;
  std::promise<void> release_promise_;
  std::shared_future<void> release_future_;
  std::once_flag release_once_;
};

int64_t RedisCommandStat(int port, std::string_view command, std::string_view statistic) {
  std::unique_ptr<redisContext, RedisContextDeleter> context(
      redisConnect("127.0.0.1", port), RedisContextDeleter());
  RAY_CHECK(context != nullptr && context->err == 0);
  std::unique_ptr<redisReply, decltype(&freeReplyObject)> reply(
      reinterpret_cast<redisReply *>(redisCommand(context.get(), "INFO commandstats")),
      freeReplyObject);
  RAY_CHECK(reply != nullptr && reply->type == REDIS_REPLY_STRING);

  const std::string info(reply->str, reply->len);
  const std::string command_prefix = absl::StrCat("cmdstat_", command, ":");
  const auto command_pos = info.find(command_prefix);
  if (command_pos == std::string::npos) {
    return 0;
  }
  const auto line_end = info.find('\n', command_pos);
  const std::string statistic_prefix = absl::StrCat(statistic, "=");
  const auto statistic_pos = info.find(statistic_prefix, command_pos);
  if (statistic_pos == std::string::npos ||
      (line_end != std::string::npos && statistic_pos >= line_end)) {
    return 0;
  }
  return std::stoll(info.substr(statistic_pos + statistic_prefix.size()));
}

}  // namespace

class RedisStoreClientTest : public StoreClientTestBase {
 public:
  RedisStoreClientTest() {
    if (std::getenv("REDIS_CHAOS") != nullptr) {
      ::RayConfig::instance().num_redis_request_retries() = 1000;
      ::RayConfig::instance().redis_retry_base_ms() = 10;
      ::RayConfig::instance().redis_retry_max_ms() = 100;
    }
  }

  virtual ~RedisStoreClientTest() {}

  static void SetUpTestCase() { TestSetupUtil::StartUpRedisServers(std::vector<int>()); }

  static void TearDownTestCase() { TestSetupUtil::ShutDownRedisServers(); }

  void SetUp() override {
    auto port = TEST_REDIS_SERVER_PORTS.front();
    TestSetupUtil::FlushRedisServer(port);
    StoreClientTestBase::SetUp();
    if (std::getenv("REDIS_CHAOS") != nullptr) {
      t_ = std::make_unique<std::thread>([this, port]() {
        while (!stopped_) {
          TestSetupUtil::ExecuteRedisCmd(port, {"REPLICAOF", "localhost", "1234"});
          std::this_thread::sleep_for(50ms);
          TestSetupUtil::ExecuteRedisCmd(port, {"REPLICAOF", "NO", "ONE"});
          std::this_thread::sleep_for(200ms);
        }
      });
    }
  }

  void TearDown() override {
    stopped_ = true;
    if (t_) {
      t_->join();
    }
    StoreClientTestBase::TearDown();
  }

  void InitStoreClient() override {
    auto &io_context = *io_service_pool_->Get();
    RedisClientOptions options{"127.0.0.1", TEST_REDIS_SERVER_PORTS.front()};
    store_client_ = std::make_shared<RedisStoreClient>(io_context, options, clock_);
  }

 protected:
  ray::Clock clock_;
  std::unique_ptr<std::thread> t_;
  std::atomic<bool> stopped_ = false;
};

TEST_F(RedisStoreClientTest, AsyncPutAndAsyncGetTest) { TestAsyncPutAndAsyncGet(); }

TEST_F(RedisStoreClientTest, AsyncGetAllAndBatchDeleteTest) {
  TestAsyncGetAllAndBatchDelete();
}

TEST_F(RedisStoreClientTest, BasicSimple) {
  // Send 100 times write and then read
  auto cnt = std::make_shared<std::atomic<size_t>>(0);
  for (size_t i = 0; i < 100; ++i) {
    for (size_t j = 0; j < 20; ++j) {
      ++*cnt;
      store_client_->AsyncPut("T",
                              absl::StrCat("A", std::to_string(j)),
                              std::to_string(i),
                              true,
                              {[i, cnt](auto r) {
                                 --*cnt;
                                 ASSERT_TRUE((i == 0 && r) || (i != 0 && !r));
                               },
                               *io_service_pool_->Get()});
    }
  }
  for (size_t j = 0; j < 20; ++j) {
    ++*cnt;
    store_client_->AsyncGet("T",
                            absl::StrCat("A", std::to_string(j)),
                            {[cnt](auto s, auto r) {
                               --*cnt;
                               ASSERT_TRUE(r.has_value());
                               ASSERT_EQ(*r, "99");
                             },
                             *io_service_pool_->Get()});
  }
  ASSERT_TRUE(WaitForCondition([cnt]() { return *cnt == 0; }, 5000));
}

TEST_F(RedisStoreClientTest, AsyncMultiGetWithDuplicateKeysCompletes) {
  // A key listed twice in one request must not stall that request or the later
  // requests on the same key. The put is issued first, so the request usually
  // takes the queued path.
  std::atomic<int> callbacks{0};
  store_client_->AsyncPut("T",
                          "dup",
                          "v",
                          true,
                          {[&callbacks](auto r) {
                             ASSERT_TRUE(r);
                             callbacks++;
                           },
                           *io_service_pool_->Get()});
  store_client_->AsyncMultiGet(
      "T",
      {"dup", "dup"},
      {[&callbacks](absl::flat_hash_map<std::string, std::string> m) {
         ASSERT_EQ(m.size(), 1);
         ASSERT_EQ(m["dup"], "v");
         callbacks++;
       },
       *io_service_pool_->Get()});
  store_client_->AsyncGet("T",
                          "dup",
                          {[&callbacks](auto s, auto r) {
                             ASSERT_TRUE(r.has_value());
                             ASSERT_EQ(*r, "v");
                             callbacks++;
                           },
                           *io_service_pool_->Get()});
  ASSERT_TRUE(WaitForCondition([&callbacks]() { return callbacks == 3; }, 5000));
}

TEST_F(RedisStoreClientTest, AsyncMultiGetWithDuplicateIdleKeysCompletes) {
  // No request is in flight for the key, so this covers the immediate-send path.
  std::atomic<int> callbacks{0};
  store_client_->AsyncMultiGet(
      "T",
      {"idle", "idle"},
      {[&callbacks](absl::flat_hash_map<std::string, std::string> m) {
         ASSERT_TRUE(m.empty());
         callbacks++;
       },
       *io_service_pool_->Get()});
  ASSERT_TRUE(WaitForCondition([&callbacks]() { return callbacks == 1; }, 5000));
}

TEST_F(RedisStoreClientTest, Complicated) {
  int window = 10;
  std::atomic<size_t> finished{0};
  std::atomic<size_t> sent{0};

  for (int i = 0; i < 1000; i += window) {
    std::vector<std::string> keys;
    for (int j = i; j < i + window; ++j) {
      ++sent;
      RAY_LOG(INFO) << "S AsyncPut: " << ("P_" + std::to_string(j));
      store_client_->AsyncPut("N",
                              "P_" + std::to_string(j),
                              std::to_string(j),
                              true,
                              {[&finished, j](auto r) mutable {
                                 RAY_LOG(INFO)
                                     << "F AsyncPut: " << ("P_" + std::to_string(j));
                                 ++finished;
                                 ASSERT_TRUE(r);
                               },
                               *io_service_pool_->Get()});
      keys.push_back(std::to_string(j));
    }

    std::vector<std::string> p_keys;
    for (auto &key : keys) {
      p_keys.push_back("P_" + key);
    }

    std::vector<std::string> n_keys;
    for (auto &key : keys) {
      n_keys.push_back("N_" + key);
    }

    ++sent;
    RAY_LOG(INFO) << "S AsyncMultiGet: " << absl::StrJoin(p_keys, ",");
    store_client_->AsyncMultiGet(
        "N",
        p_keys,
        {[&finished, i, keys, window, &sent, p_keys, n_keys, this](
             absl::flat_hash_map<std::string, std::string> m) mutable -> void {
           RAY_LOG(INFO) << "F SendAsyncMultiGet: " << absl::StrJoin(p_keys, ",");
           ++finished;
           ASSERT_EQ(keys.size(), m.size());
           for (auto &key : keys) {
             ASSERT_EQ(m["P_" + key], key);
           }

           if ((i / window) % 2 == 0) {
             // Delete non exist keys
             for (size_t jj = 0; jj < keys.size(); ++jj) {
               ++sent;
               RAY_LOG(INFO) << "S AsyncDelete: " << n_keys[jj];
               store_client_->AsyncDelete("N",
                                          n_keys[jj],
                                          {[&finished, n_keys, jj](auto b) mutable {
                                             RAY_LOG(INFO)
                                                 << "F AsyncDelete: " << n_keys[jj];
                                             ++finished;
                                             ASSERT_FALSE(b);
                                           },
                                           *this->io_service_pool_->Get()});

               ++sent;
               RAY_LOG(INFO) << "S AsyncExists: " << p_keys[jj];
               store_client_->AsyncExists("N",
                                          p_keys[jj],
                                          {[&finished, p_keys, jj](auto b) mutable {
                                             RAY_LOG(INFO)
                                                 << "F AsyncExists: " << p_keys[jj];
                                             ++finished;
                                             ASSERT_TRUE(b);
                                           },
                                           *this->io_service_pool_->Get()});
             }
           } else {
             ++sent;
             RAY_LOG(INFO) << "S AsyncBatchDelete: " << absl::StrJoin(p_keys, ",");
             store_client_->AsyncBatchDelete(
                 "N",
                 p_keys,
                 {[&finished, p_keys, keys](auto n) mutable {
                    RAY_LOG(INFO) << "F AsyncBatchDelete: " << absl::StrJoin(p_keys, ",");
                    ++finished;
                    ASSERT_EQ(n, keys.size());
                  },
                  *this->io_service_pool_->Get()});

             for (auto p_key : p_keys) {
               ++sent;
               RAY_LOG(INFO) << "S AsyncExists: " << p_key;
               store_client_->AsyncExists("N",
                                          p_key,
                                          {[&finished, p_key](auto b) mutable {
                                             RAY_LOG(INFO) << "F AsyncExists: " << p_key;
                                             ++finished;
                                             ASSERT_FALSE(false);
                                           },
                                           *this->io_service_pool_->Get()});
             }
           }
         },
         *io_service_pool_->Get()});
  }
  ASSERT_TRUE(WaitForCondition(
      [&finished, &sent]() {
        RAY_LOG(INFO) << finished << "/" << sent;
        return finished == sent;
      },
      5000));
}

TEST_F(RedisStoreClientTest, Random) {
  std::map<std::string, std::string> dict;
  auto counter = std::make_shared<std::atomic<size_t>>(0);
  auto m_gen_keys = []() {
    auto num_keys = static_cast<size_t>(std::rand() % 10);
    std::unordered_set<std::string> keys;
    while (keys.size() < num_keys) {
      auto k = std::to_string(std::rand() % 1000);
      keys.insert(k);
    }
    return std::vector<std::string>(keys.begin(), keys.end());
  };

  auto m_multi_get = [&, counter, this](size_t idx) {
    auto keys = m_gen_keys();
    absl::flat_hash_map<std::string, std::string> result;
    for (auto key : keys) {
      auto iter = dict.find(key);
      if (iter != dict.end()) {
        result[key] = iter->second;
      }
    }
    RAY_LOG(INFO) << "m_multi_get Sending: " << idx;
    *counter += 1;
    store_client_->AsyncMultiGet("N",
                                 keys,
                                 {[result, idx, counter](auto m) mutable {
                                    RAY_LOG(INFO) << "m_multi_get Finished: " << idx
                                                  << " " << m.size();
                                    *counter -= 1;
                                    ASSERT_TRUE(m == result);
                                  },
                                  *io_service_pool_->Get()});
  };

  auto m_batch_delete = [&, counter, this](size_t idx) mutable {
    auto keys = m_gen_keys();
    size_t deleted_num = 0;
    for (auto key : keys) {
      deleted_num += dict.erase(key);
    }
    RAY_LOG(INFO) << "m_batch_delete Sending: " << idx;
    *counter += 1;
    store_client_->AsyncBatchDelete("N",
                                    keys,
                                    {[&counter, deleted_num, idx](auto v) mutable {
                                       RAY_LOG(INFO) << "m_batch_delete Finished: " << idx
                                                     << " " << v;
                                       *counter -= 1;
                                       ASSERT_EQ(v, deleted_num);
                                     },
                                     *io_service_pool_->Get()});
  };

  auto m_delete = [&, this](size_t idx) mutable {
    auto k = std::to_string(std::rand() % 1000);
    bool deleted = dict.erase(k) > 0;
    RAY_LOG(INFO) << "m_delete Sending: " << idx << " " << k;
    *counter += 1;
    store_client_->AsyncDelete("N",
                               k,
                               {[counter, k, idx, deleted](auto r) {
                                  RAY_LOG(INFO) << "m_delete Finished: " << idx << " "
                                                << k << " " << deleted;
                                  *counter -= 1;
                                  ASSERT_EQ(deleted, r);
                                },
                                *io_service_pool_->Get()});
  };

  auto m_get = [&, counter, this](size_t idx) {
    auto k = std::to_string(std::rand() % 1000);
    std::optional<std::string> v;
    if (dict.count(k)) {
      v = dict[k];
    }
    RAY_LOG(INFO) << "m_get Sending: " << idx;
    *counter += 1;
    store_client_->AsyncGet("N",
                            k,
                            {[counter, idx, v](auto, auto r) {
                               RAY_LOG(INFO) << "m_get Finished: " << idx << " "
                                             << (r ? *r : std::string("-"));
                               *counter -= 1;
                               ASSERT_EQ(v, r);
                             },
                             *io_service_pool_->Get()});
  };

  auto m_exists = [&, counter, this](size_t idx) {
    auto k = std::to_string(std::rand() % 1000);
    bool existed = dict.count(k);
    RAY_LOG(INFO) << "m_exists Sending: " << idx;
    *counter += 1;
    store_client_->AsyncExists("N",
                               k,
                               {[k, existed, counter, idx](auto r) mutable {
                                  RAY_LOG(INFO) << "m_exists Finished: " << idx << " "
                                                << k << " " << r;
                                  *counter -= 1;
                                  ASSERT_EQ(existed, r) << " exists check " << k;
                                },
                                *io_service_pool_->Get()});
  };

  auto m_puts = [&, counter, this](size_t idx) mutable {
    auto k = std::to_string(std::rand() % 1000);
    auto v = std::to_string(std::rand() % 1000);
    bool added = false;
    if (!dict.count(k)) {
      added = true;
    }
    dict[k] = v;
    RAY_LOG(INFO) << "m_put Sending: " << idx << " " << k << " " << v;
    *counter += 1;
    store_client_->AsyncPut("N",
                            k,
                            v,
                            true,
                            {[idx, added, k, counter](bool r) mutable {
                               RAY_LOG(INFO)
                                   << "m_put Finished: " << idx << " " << k << " " << r;
                               *counter -= 1;
                               ASSERT_EQ(r, added);
                             },
                             *io_service_pool_->Get()});
  };

  std::vector<std::function<void(size_t idx)>> ops{
      m_batch_delete, m_delete, m_get, m_exists, m_multi_get, m_puts};

  for (size_t i = 0; i < 10000; ++i) {
    auto idx = std::rand() % ops.size();
    ops[idx](i);
  }
  EXPECT_TRUE(WaitForCondition([&counter]() { return *counter == 0; }, 10000));
  auto redis_store_client_raw_ptr =
      reinterpret_cast<RedisStoreClient *>(store_client_.get());
  absl::MutexLock lock(&redis_store_client_raw_ptr->mu_);
  ASSERT_TRUE(redis_store_client_raw_ptr->pending_redis_request_by_key_.empty());
}

// Tests for the Redis payload byte metrics. These assert exact deltas against
// the definition published with the metrics, so a change here is a change to
// what operators' dashboards mean -- see
// GetGcsRedisRequestPayloadBytesSumMetric in src/ray/gcs/metrics.h.
//
// The fixture drives a real RedisStoreClient with FakeCounters injected, rather
// than inspecting the recording sites, because the contract under test is the
// exported label/value pair and not the code path that produces it.
class RedisStoreClientMetricsTest : public ::testing::Test {
 public:
  static void SetUpTestCase() { TestSetupUtil::StartUpRedisServers(std::vector<int>()); }

  static void TearDownTestCase() { TestSetupUtil::ShutDownRedisServers(); }

  void SetUp() override {
    if (std::getenv("REDIS_CHAOS") != nullptr) {
      GTEST_SKIP() << "Exact byte assertions are incompatible with REPLICAOF flapping.";
    }
    port_ = TEST_REDIS_SERVER_PORTS.front();
    TestSetupUtil::FlushRedisServer(port_);
    // The kill switch is read once in the RedisStoreClient constructor, so it
    // has to be set before the client is built -- which is also why it is a
    // fixture-level knob and not something a test flips mid-run. Rebuilding the
    // client while the io thread is polling would destroy a RedisAsyncContext
    // out from under a pending socket wait.
    RayConfig::instance().gcs_redis_payload_metrics_enabled() = PayloadMetricsEnabled();
    io_service_ = std::make_unique<instrumented_io_context>(
        /*enable_lag_probe=*/false, /*running_on_single_thread=*/true);
    MakeStoreClient();
    thread_ = std::make_unique<std::thread>([this]() {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_->get_executor());
      io_service_->run();
    });
  }

  void TearDown() override {
    if (io_service_ != nullptr) {
      io_service_->stop();
      thread_->join();
      store_client_.reset();
      io_service_.reset();
    }
    RayConfig::instance().gcs_redis_payload_metrics_enabled() = true;
  }

 protected:
  // Whether the client under test is built with the payload metrics enabled.
  // Overridden by RedisStoreClientMetricsDisabledTest below.
  virtual bool PayloadMetricsEnabled() const { return true; }

  virtual RedisMetrics MetricsForClient() {
    return RedisMetrics{request_bytes_, response_bytes_, command_count_};
  }

  void MakeStoreClient() {
    RedisClientOptions options{"127.0.0.1", port_};
    store_client_ = std::make_unique<RedisStoreClient>(
        *io_service_, options, clock_, MetricsForClient());
  }

  static double ValueFor(const observability::FakeCounter &metric,
                         const std::string &command,
                         const std::string &table) {
    const absl::flat_hash_map<std::string, std::string> tags{{"Command", command},
                                                             {"TableName", table}};
    auto all = metric.GetTagToValue();
    auto it = all.find(tags);
    return it == all.end() ? 0.0 : it->second;
  }

  double RequestBytes(const std::string &command, const std::string &table) const {
    return ValueFor(request_bytes_, command, table);
  }
  double ResponseBytes(const std::string &command, const std::string &table) const {
    return ValueFor(response_bytes_, command, table);
  }
  double CommandCount(const std::string &command, const std::string &table) const {
    return ValueFor(command_count_, command, table);
  }

  // The Redis "key" a GCS table maps to, whose bytes are part of every request.
  static std::string RedisKeyFor(const std::string &table) {
    return RedisKey{RayConfig::instance().external_storage_namespace(), table}.ToString();
  }

  void PutSync(const std::string &table, const std::string &key, std::string value) {
    std::promise<bool> promise;
    store_client_->AsyncPut(
        table,
        key,
        std::move(value),
        /*overwrite=*/true,
        {[&promise](bool added) { promise.set_value(added); }, *io_service_});
    (void)promise.get_future().get();
  }

  std::optional<std::string> GetSync(const std::string &table, const std::string &key) {
    std::promise<std::optional<std::string>> promise;
    store_client_->AsyncGet(
        table,
        key,
        {[&promise](const Status &status, std::optional<std::string> result) {
           RAY_CHECK_OK(status);
           promise.set_value(std::move(result));
         },
         *io_service_});
    return promise.get_future().get();
  }

  absl::flat_hash_map<std::string, std::string> MultiGetSync(
      const std::string &table, const std::vector<std::string> &keys) {
    std::promise<absl::flat_hash_map<std::string, std::string>> promise;
    store_client_->AsyncMultiGet(
        table,
        keys,
        {[&promise](absl::flat_hash_map<std::string, std::string> result) {
           promise.set_value(std::move(result));
         },
         *io_service_});
    return promise.get_future().get();
  }

  absl::flat_hash_map<std::string, std::string> GetAllSync(const std::string &table) {
    std::promise<absl::flat_hash_map<std::string, std::string>> promise;
    store_client_->AsyncGetAll(
        table,
        {[&promise](absl::flat_hash_map<std::string, std::string> result) {
           promise.set_value(std::move(result));
         },
         *io_service_});
    return promise.get_future().get();
  }

  int64_t BatchDeleteSync(const std::string &table,
                          const std::vector<std::string> &keys) {
    std::promise<int64_t> promise;
    store_client_->AsyncBatchDelete(
        table, keys, {[&promise](int64_t n) { promise.set_value(n); }, *io_service_});
    return promise.get_future().get();
  }

  bool ExistsSync(const std::string &table, const std::string &key) {
    std::promise<bool> promise;
    store_client_->AsyncExists(
        table, key, {[&promise](bool e) { promise.set_value(e); }, *io_service_});
    return promise.get_future().get();
  }

  int port_ = 0;
  ray::Clock clock_;
  std::unique_ptr<instrumented_io_context> io_service_;
  std::unique_ptr<std::thread> thread_;
  std::unique_ptr<RedisStoreClient> store_client_;
  observability::FakeCounter request_bytes_;
  observability::FakeCounter response_bytes_;
  observability::FakeCounter command_count_;
};

// The published definition, pinned exactly: request bytes are the sum of the
// RESP argument lengths -- verb, Redis key, field name and value -- while the
// HSET integer reply contributes its decimal text length.
TEST_F(RedisStoreClientMetricsTest, PutMatchesDocumentedDefinition) {
  const std::string table = "NODE";
  const std::string key = "node-id-0123456789";
  const std::string value(4096, 'v');

  PutSync(table, key, value);

  const double expected =
      std::string("HSET").size() + RedisKeyFor(table).size() + key.size() + value.size();
  EXPECT_EQ(RequestBytes("HSET", table), expected);
  EXPECT_EQ(ResponseBytes("HSET", table), 1.0);
  EXPECT_EQ(CommandCount("HSET", table), 1.0);
}

// The issue's size ladder. Each step must move the request counter by exactly
// the value delta, and 8 MiB is far below the 2^53 bound where a double stops
// representing byte counts exactly.
TEST_F(RedisStoreClientMetricsTest, RequestBytesTrackValueSize) {
  const std::string table = "ACTOR";
  const std::string key = "k";
  const size_t overhead =
      std::string("HSET").size() + RedisKeyFor(table).size() + key.size();

  double previous = 0;
  for (size_t size : {size_t{1} << 10, size_t{1} << 20, size_t{8} << 20}) {
    PutSync(table, key, std::string(size, 'x'));
    const double now = RequestBytes("HSET", table);
    EXPECT_EQ(now - previous, static_cast<double>(overhead + size)) << "size " << size;
    previous = now;
  }
}

TEST_F(RedisStoreClientMetricsTest, GetCountsReturnedValueOnly) {
  const std::string table = "WORKERS";
  const std::string key = "worker-0";
  const std::string value(2048, 'w');
  PutSync(table, key, value);

  ASSERT_TRUE(GetSync(table, key).has_value());
  EXPECT_EQ(ResponseBytes("HGET", table), static_cast<double>(value.size()));
  EXPECT_EQ(RequestBytes("HGET", table),
            static_cast<double>(std::string("HGET").size() + RedisKeyFor(table).size() +
                                key.size()));
  EXPECT_EQ(CommandCount("HGET", table), 1.0);

  // A miss still costs a round trip and still sends the key, but returns
  // nothing: the counter measures data returned, not data requested.
  ASSERT_FALSE(GetSync(table, "absent").has_value());
  EXPECT_EQ(ResponseBytes("HGET", table), static_cast<double>(value.size()));
  EXPECT_EQ(CommandCount("HGET", table), 2.0);
}

// The "bytes sent" half of the issue. An HMGET's field-name vector is the
// payload that grows with a large read, and a values-only definition would
// report zero here.
TEST_F(RedisStoreClientMetricsTest, MultiGetCountsRequestFieldNames) {
  const std::string table = "KV";
  std::vector<std::string> keys;
  size_t key_bytes = 0;
  for (int i = 0; i < 50; ++i) {
    keys.push_back(absl::StrCat("a-fairly-long-internal-kv-field-name-", i));
    key_bytes += keys.back().size();
  }

  // Nothing was written, so every field misses and the reply is all nils.
  ASSERT_TRUE(MultiGetSync(table, keys).empty());

  EXPECT_EQ(RequestBytes("HMGET", table),
            static_cast<double>(std::string("HMGET").size() + RedisKeyFor(table).size() +
                                key_bytes));
  EXPECT_EQ(ResponseBytes("HMGET", table), 0.0);
  EXPECT_EQ(CommandCount("HMGET", table), 1.0);
}

// The issue's explicit expectation: HSCAN must report non-zero response bytes.
// This is also the regression test for reading a length off a string that has
// already been moved into the result map -- that mistake reports ~0 here.
TEST_F(RedisStoreClientMetricsTest, GetAllReportsScanResponseBytes) {
  const std::string table = "PLACEMENT_GROUP";
  const size_t num_entries = 200;
  size_t field_and_value_bytes = 0;
  for (size_t i = 0; i < num_entries; ++i) {
    std::string key = absl::StrCat("placement-group-", i);
    std::string value(512, 'p');
    field_and_value_bytes += key.size() + value.size();
    PutSync(table, key, value);
  }

  ASSERT_EQ(GetAllSync(table).size(), num_entries);

  // Strictly greater than the fields and values, because every HSCAN round also
  // returns a cursor bulk string. Any zero, or any values-only accounting,
  // fails here.
  EXPECT_GT(ResponseBytes("HSCAN", table), static_cast<double>(field_and_value_bytes));
  EXPECT_GE(CommandCount("HSCAN", table), 1.0);
  EXPECT_GT(RequestBytes("HSCAN", table), 0.0);
}

// Batched operations create one logical Redis command per chunk rather than one
// per StoreClient call. Pin that, and pin that the byte totals aggregate across
// chunks.
TEST_F(RedisStoreClientMetricsTest, BatchedCommandsCountPerChunk) {
  const std::string table = "JOB";
  const size_t batch = 4;
  RayConfig::instance().maximum_gcs_storage_operation_batch_size() = batch;
  auto restore = absl::MakeCleanup(
      []() { RayConfig::instance().maximum_gcs_storage_operation_batch_size() = 1000; });

  std::vector<std::string> keys;
  size_t key_bytes = 0;
  for (size_t i = 0; i < 10; ++i) {
    keys.push_back(absl::StrCat("job-", i));
    key_bytes += keys.back().size();
  }

  MultiGetSync(table, keys);
  const double expected_chunks = 3;  // ceil(10 / 4)
  EXPECT_EQ(CommandCount("HMGET", table), expected_chunks);
  EXPECT_EQ(RequestBytes("HMGET", table),
            static_cast<double>(expected_chunks * (std::string("HMGET").size() +
                                                   RedisKeyFor(table).size()) +
                                key_bytes));

  BatchDeleteSync(table, keys);
  EXPECT_EQ(CommandCount("HDEL", table), expected_chunks);
}

// Every public method should use the actual Redis verb and the logical table,
// never a rendered Redis key containing the per-cluster namespace.
TEST_F(RedisStoreClientMetricsTest, LabelsMatchCommandsAndTables) {
  const std::string table = "ACTOR_TASK_SPEC";
  PutSync(table, "k1", "v1");
  {
    std::promise<bool> promise;
    store_client_->AsyncPut(
        table,
        "k2",
        "v2",
        /*overwrite=*/false,
        {[&promise](bool added) { promise.set_value(added); }, *io_service_});
    EXPECT_TRUE(promise.get_future().get());
  }
  GetSync(table, "k1");
  MultiGetSync(table, {"k1", "k2"});
  GetAllSync(table);
  ExistsSync(table, "k1");
  BatchDeleteSync(table, {"k1"});
  {
    std::promise<int> promise;
    store_client_->AsyncGetNextJobID(
        {[&promise](int id) { promise.set_value(id); }, *io_service_});
    (void)promise.get_future().get();
  }
  {
    std::promise<Status> promise;
    store_client_->AsyncCheckHealth(
        {[&promise](Status s) { promise.set_value(s); }, *io_service_});
    ASSERT_TRUE(promise.get_future().get().ok());
  }

  const absl::flat_hash_set<std::string> allowed_commands{"HSET",
                                                          "HSETNX",
                                                          "HGET",
                                                          "HMGET",
                                                          "HDEL",
                                                          "HEXISTS",
                                                          "HSCAN",
                                                          "INCRBY",
                                                          "PING",
                                                          "SCAN",
                                                          "DEL",
                                                          "UNLINK",
                                                          "INFO"};
  const absl::flat_hash_set<std::string> allowed_tables{
      table, "JobCounter", std::string(kNoTable), std::string(kAllTables)};

  size_t observed = 0;
  for (const auto *metric : {&request_bytes_, &response_bytes_, &command_count_}) {
    for (const auto &[tags, _] : metric->GetTagToValue()) {
      ASSERT_EQ(tags.size(), 2u);
      const std::string &command = tags.at("Command");
      const std::string &table_name = tags.at("TableName");
      EXPECT_TRUE(allowed_commands.contains(command)) << "unexpected Command " << command;
      EXPECT_TRUE(allowed_tables.contains(table_name))
          << "unexpected TableName " << table_name;
      // The rendered Redis key carries the storage namespace, which is a
      // per-cluster identifier. If it ever leaks into a label the cardinality
      // bound is gone.
      EXPECT_EQ(table_name.find(RayConfig::instance().external_storage_namespace()),
                std::string::npos);
      ++observed;
    }
  }
  EXPECT_GT(observed, 0u);
  EXPECT_EQ(CommandCount("HSETNX", table), 1.0);
}

class RedisStoreClientBlockingMetricsTest : public RedisStoreClientMetricsTest {
 protected:
  RedisMetrics MetricsForClient() override {
    return RedisMetrics{blocking_request_bytes_, response_bytes_, command_count_};
  }

  BlockingCounter blocking_request_bytes_;
};

TEST_F(RedisStoreClientBlockingMetricsTest, RequestMetricsDoNotBlockReply) {
  const std::string table = "TABLE_WITH_A_LONG_METRIC_LABEL";
  auto reply_promise = std::make_shared<std::promise<bool>>();
  auto reply_future = reply_promise->get_future();
  std::thread submitter([this, reply_promise, table]() {
    store_client_->AsyncPut(
        table,
        "key",
        "value",
        /*overwrite=*/true,
        {[reply_promise](bool added) { reply_promise->set_value(added); }, *io_service_});
  });
  auto cleanup = absl::MakeCleanup([&]() {
    blocking_request_bytes_.Release();
    if (submitter.joinable()) {
      submitter.join();
    }
  });

  ASSERT_TRUE(blocking_request_bytes_.WaitUntilRecordStarts(5s));
  // The reply callback runs on the same IO thread after RedisResponseFn has
  // deleted the request. Recording must finish safely using only its snapshot.
  ASSERT_EQ(reply_future.wait_for(5s), std::future_status::ready);
  EXPECT_TRUE(reply_future.get());
  EXPECT_TRUE(blocking_request_bytes_.GetTagToValue().empty());
  EXPECT_EQ(CommandCount("HSET", table), 0.0);
  EXPECT_EQ(ResponseBytes("HSET", table), 1.0);

  blocking_request_bytes_.Release();
  submitter.join();
  std::move(cleanup).Cancel();
  const double expected_request_bytes =
      std::string("HSET").size() + RedisKeyFor(table).size() + std::string("key").size() +
      std::string("value").size();
  EXPECT_EQ(ValueFor(blocking_request_bytes_, "HSET", table), expected_request_bytes);
  EXPECT_EQ(CommandCount("HSET", table), 1.0);
}

TEST_F(RedisStoreClientMetricsTest, RetryDoesNotRecountAcceptedCommand) {
#ifdef _WIN32
  // The redis build available on Windows lacks the rejected_calls field.
  GTEST_SKIP() << "Redis on Windows does not report rejected_calls.";
#endif

  const auto original_retry_base_ms = RayConfig::instance().redis_retry_base_ms();
  const auto original_retry_multiplier = RayConfig::instance().redis_retry_multiplier();
  const auto original_retry_max_ms = RayConfig::instance().redis_retry_max_ms();
  auto restore_retry_config = absl::MakeCleanup([=]() {
    RayConfig::instance().redis_retry_base_ms() = original_retry_base_ms;
    RayConfig::instance().redis_retry_multiplier() = original_retry_multiplier;
    RayConfig::instance().redis_retry_max_ms() = original_retry_max_ms;
  });
  RayConfig::instance().redis_retry_base_ms() = 500;
  RayConfig::instance().redis_retry_multiplier() = 1;
  RayConfig::instance().redis_retry_max_ms() = 500;

  TestSetupUtil::ExecuteRedisCmd(port_, {"CONFIG", "RESETSTAT"});
  TestSetupUtil::ExecuteRedisCmd(port_, {"REPLICAOF", "localhost", "1"});
  auto restore_primary = absl::MakeCleanup([port = port_]() {
    TestSetupUtil::ExecuteRedisCmd(port, {"REPLICAOF", "NO", "ONE"});
  });

  const std::string table = "NODE";
  const std::string key = "retry-key";
  const std::string value = "retry-value";
  auto reply_promise = std::make_shared<std::promise<bool>>();
  auto reply_future = reply_promise->get_future();
  store_client_->AsyncPut(
      table,
      key,
      value,
      /*overwrite=*/true,
      {[reply_promise](bool added) { reply_promise->set_value(added); }, *io_service_});

  ASSERT_TRUE(WaitForCondition(
      [this]() { return RedisCommandStat(port_, "hset", "rejected_calls") >= 1; }, 5000));
  EXPECT_EQ(CommandCount("HSET", table), 1.0);
  TestSetupUtil::ExecuteRedisCmd(port_, {"REPLICAOF", "NO", "ONE"});

  ASSERT_EQ(reply_future.wait_for(5s), std::future_status::ready);
  EXPECT_TRUE(reply_future.get());
  const double expected_request_bytes =
      std::string("HSET").size() + RedisKeyFor(table).size() + key.size() + value.size();
  EXPECT_EQ(RequestBytes("HSET", table), expected_request_bytes);
  EXPECT_EQ(CommandCount("HSET", table), 1.0);
  EXPECT_EQ(ResponseBytes("HSET", table), 1.0);
}

// Same fixture, but the client is constructed with the kill switch already off,
// so nothing has to be torn down mid-test to observe the disabled behavior.
class RedisStoreClientMetricsDisabledTest : public RedisStoreClientMetricsTest {
 protected:
  bool PayloadMetricsEnabled() const override { return false; }
};

// Health checks issued while a PING is outstanding share it instead of each
// sending their own, and every caller still gets an answer. Issuing them from
// the io_service thread keeps the first PING's reply from being processed in
// between, so all of them land on that one PING.
TEST_F(RedisStoreClientMetricsTest, ConcurrentHealthChecksShareOnePing) {
  auto ping_count = [this]() {
    double total = 0;
    for (const auto &[tags, value] : command_count_.GetTagToValue()) {
      if (tags.at("Command") == "PING") {
        total += value;
      }
    }
    return total;
  };
  const double pings_before = ping_count();

  constexpr int kChecks = 20;
  std::atomic<int> ok{0};
  std::promise<void> all_done;
  std::atomic<int> remaining{kChecks};
  io_service_->post(
      [&]() {
        for (int i = 0; i < kChecks; ++i) {
          store_client_->AsyncCheckHealth({[&](Status s) {
                                             if (s.ok()) {
                                               ++ok;
                                             }
                                             if (--remaining == 0) {
                                               all_done.set_value();
                                             }
                                           },
                                           *io_service_});
        }
      },
      "ConcurrentHealthChecksShareOnePing");
  ASSERT_EQ(all_done.get_future().wait_for(std::chrono::seconds(10)),
            std::future_status::ready);
  EXPECT_EQ(ok.load(), kChecks);
  EXPECT_EQ(ping_count() - pings_before, 1);
}

TEST_F(RedisStoreClientMetricsDisabledTest, KillSwitchStopsRecording) {
  const std::string table = "NODE";
  PutSync(table, "k", std::string(1024, 'v'));
  ASSERT_TRUE(GetSync(table, "k").has_value());

  EXPECT_TRUE(request_bytes_.GetTagToValue().empty());
  EXPECT_TRUE(response_bytes_.GetTagToValue().empty());
  EXPECT_TRUE(command_count_.GetTagToValue().empty());
}

// Fencing of a store client's writes by leader epoch, as a GCS enables it on
// promotion when leader election is on. Each client here stands for the Redis
// store client of one GCS; `on_fenced` replaces the process exit.
class RedisStoreClientFencingTest : public ::testing::Test {
 public:
  static void SetUpTestCase() { TestSetupUtil::StartUpRedisServers(std::vector<int>()); }

  static void TearDownTestCase() { TestSetupUtil::ShutDownRedisServers(); }

  void SetUp() override {
    if (std::getenv("REDIS_CHAOS") != nullptr) {
      GTEST_SKIP() << "Exact command counts are incompatible with REPLICAOF flapping.";
    }
    port_ = TEST_REDIS_SERVER_PORTS.front();
    TestSetupUtil::FlushRedisServer(port_);
    io_service_ = std::make_unique<instrumented_io_context>(
        /*enable_lag_probe=*/false, /*running_on_single_thread=*/true);
    thread_ = std::make_unique<std::thread>([this]() {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_->get_executor());
      io_service_->run();
    });
  }

  void TearDown() override {
    if (io_service_ != nullptr) {
      io_service_->stop();
      thread_->join();
      clients_.clear();
      io_service_.reset();
    }
  }

 protected:
  // A store client and what its fencing handler saw.
  struct Client {
    std::unique_ptr<RedisStoreClient> store;
    std::promise<std::string> fenced_promise;
    std::future<std::string> fenced = fenced_promise.get_future();
    std::atomic<int> times_fenced = 0;

    bool WaitUntilFenced(std::chrono::milliseconds timeout = 10s) {
      return fenced.wait_for(timeout) == std::future_status::ready;
    }
  };

  // A client without fencing, as when leader election is off.
  Client &MakeClient() {
    auto client = std::make_unique<Client>();
    RedisClientOptions options{"127.0.0.1", port_};
    client->store = std::make_unique<RedisStoreClient>(
        *io_service_,
        options,
        clock_,
        RedisMetrics{request_bytes_, response_bytes_, command_count_});
    clients_.push_back(std::move(client));
    return *clients_.back();
  }

  // The client of a GCS that leads with `epoch`. `owner` stands for the GCS: its
  // lease holder ID.
  Client &MakeLeader(int64_t epoch, const std::string &owner = "head") {
    Client &client = MakeClient();
    client.store->EnableFencing(epoch, owner, [&client](const std::string &error) {
      if (client.times_fenced++ == 0) {
        client.fenced_promise.set_value(error);
      }
    });
    return client;
  }

  // Whether `on_claimed` ran within `timeout`.
  bool Claim(Client &client, std::chrono::milliseconds timeout = 10s) {
    auto claimed = std::make_shared<std::promise<void>>();
    auto future = claimed->get_future();
    client.store->AsyncClaimFencingEpoch(
        {[claimed] { claimed->set_value(); }, *io_service_});
    return future.wait_for(timeout) == std::future_status::ready;
  }

  // The result of a put, or nullopt if its callback did not run within `timeout`.
  std::optional<bool> Put(Client &client,
                          const std::string &key,
                          const std::string &value,
                          bool overwrite,
                          std::chrono::milliseconds timeout = 10s) {
    auto added = std::make_shared<std::promise<bool>>();
    auto future = added->get_future();
    client.store->AsyncPut(kTable,
                           key,
                           value,
                           overwrite,
                           {[added](bool a) { added->set_value(a); }, *io_service_});
    if (future.wait_for(timeout) != std::future_status::ready) {
      return std::nullopt;
    }
    return future.get();
  }

  std::optional<std::string> Get(Client &client, const std::string &key) {
    std::promise<std::optional<std::string>> promise;
    client.store->AsyncGet(
        kTable,
        key,
        {[&promise](const Status &status, std::optional<std::string> r) {
           RAY_CHECK_OK(status);
           promise.set_value(std::move(r));
         },
         *io_service_});
    return promise.get_future().get();
  }

  std::optional<int> NextJobId(Client &client, std::chrono::milliseconds timeout = 10s) {
    auto id = std::make_shared<std::promise<int>>();
    auto future = id->get_future();
    client.store->AsyncGetNextJobID({[id](int i) { id->set_value(i); }, *io_service_});
    if (future.wait_for(timeout) != std::future_status::ready) {
      return std::nullopt;
    }
    return future.get();
  }

  // Run a command on a connection of its own and return the reply's text, its
  // integer as text, or "(nil)".
  std::string Redis(const std::vector<std::string> &args) {
    std::unique_ptr<redisContext, RedisContextDeleter> context(
        redisConnect("127.0.0.1", port_), RedisContextDeleter());
    RAY_CHECK(context != nullptr && context->err == 0);
    std::vector<const char *> argv;
    std::vector<size_t> argvlen;
    for (const auto &arg : args) {
      argv.push_back(arg.data());
      argvlen.push_back(arg.size());
    }
    std::unique_ptr<redisReply, decltype(&freeReplyObject)> reply(
        reinterpret_cast<redisReply *>(
            redisCommandArgv(context.get(), argv.size(), argv.data(), argvlen.data())),
        freeReplyObject);
    RAY_CHECK(reply != nullptr);
    if (reply->type == REDIS_REPLY_INTEGER) {
      return std::to_string(reply->integer);
    }
    if (reply->type == REDIS_REPLY_NIL) {
      return "(nil)";
    }
    return std::string(reply->str, reply->len);
  }

  static std::string RedisKeyFor(const std::string &table) {
    return RedisKey{RayConfig::instance().external_storage_namespace(), table}.ToString();
  }

  std::string StoredEpoch() { return Redis({"GET", RedisKeyFor("GCS_LEADER_EPOCH")}); }

  std::string StoredValue(const std::string &key) {
    return Redis({"HGET", RedisKeyFor(kTable), key});
  }

  int64_t EvalCalls() { return RedisCommandStat(port_, "eval", "calls"); }

  static constexpr char kTable[] = "ACTOR";

  int port_ = 0;
  ray::Clock clock_;
  std::unique_ptr<instrumented_io_context> io_service_;
  std::unique_ptr<std::thread> thread_;
  std::vector<std::unique_ptr<Client>> clients_;
  observability::FakeCounter request_bytes_;
  observability::FakeCounter response_bytes_;
  observability::FakeCounter command_count_;
};

// Leader election off: commands go out as they always did, and nothing about
// leader epochs reaches Redis.
TEST_F(RedisStoreClientFencingTest, DisabledByDefault) {
  Client &client = MakeClient();
  client.store->EnableWriteWatermark("gcs_tables");
  const int64_t evals_before = EvalCalls();

  EXPECT_EQ(Put(client, "k", "v", /*overwrite=*/true), std::optional<bool>(true));
  EXPECT_EQ(Put(client, "k2", "v", /*overwrite=*/false), std::optional<bool>(true));
  EXPECT_EQ(NextJobId(client), std::optional<int>(1));
  std::promise<int64_t> deleted;
  client.store->AsyncBatchDelete(
      kTable,
      {"k", "k2"},
      {[&deleted](int64_t n) { deleted.set_value(n); }, *io_service_});
  EXPECT_EQ(deleted.get_future().get(), 2);

  EXPECT_EQ(EvalCalls(), evals_before);
  EXPECT_EQ(StoredEpoch(), "(nil)");
  EXPECT_EQ(Redis({"EXISTS", RedisKeyFor("WriteWatermark")}), "1");
}

// A leader's writes do what they did without fencing, record its epoch under the
// storage namespace, and are still reported under their own command.
TEST_F(RedisStoreClientFencingTest, LeaderWritesRunAndRecordTheEpoch) {
  Client &leader = MakeLeader(3);
  const int64_t evals_before = EvalCalls();
  EXPECT_EQ(StoredEpoch(), "(nil)");

  const std::string value(4096, 'v');
  EXPECT_EQ(Put(leader, "k", value, /*overwrite=*/true), std::optional<bool>(true));
  EXPECT_EQ(StoredEpoch(), "3:head");
  EXPECT_EQ(Put(leader, "k", "v2", /*overwrite=*/true), std::optional<bool>(false));
  EXPECT_EQ(Put(leader, "k", "v3", /*overwrite=*/false), std::optional<bool>(false));
  EXPECT_EQ(Put(leader, "k2", "v", /*overwrite=*/false), std::optional<bool>(true));
  EXPECT_EQ(Get(leader, "k"), std::optional<std::string>("v2"));
  EXPECT_EQ(NextJobId(leader), std::optional<int>(1));
  EXPECT_EQ(NextJobId(leader), std::optional<int>(2));
  {
    std::promise<bool> deleted;
    leader.store->AsyncDelete(
        kTable, "k2", {[&deleted](bool d) { deleted.set_value(d); }, *io_service_});
    EXPECT_TRUE(deleted.get_future().get());
  }
  {
    std::promise<int64_t> deleted;
    leader.store->AsyncBatchDelete(
        kTable,
        {"k", "missing"},
        {[&deleted](int64_t n) { deleted.set_value(n); }, *io_service_});
    EXPECT_EQ(deleted.get_future().get(), 1);
  }
  EXPECT_EQ(Redis({"HLEN", RedisKeyFor(kTable)}), "0");
  // Eight writes, each one script; the read went out as it is.
  EXPECT_EQ(EvalCalls() - evals_before, 8);
  EXPECT_EQ(StoredEpoch(), "3:head");
  EXPECT_EQ(leader.times_fenced, 0);

  // The metrics describe the command GCS issued, not the script around it.
  absl::flat_hash_set<std::string> commands;
  for (const auto &[tags, _] : command_count_.GetTagToValue()) {
    commands.insert(tags.at("Command"));
  }
  EXPECT_EQ(
      commands,
      (absl::flat_hash_set<std::string>{"HSET", "HSETNX", "HGET", "HDEL", "INCRBY"}));
  const absl::flat_hash_map<std::string, std::string> hset{{"Command", "HSET"},
                                                           {"TableName", kTable}};
  EXPECT_EQ(request_bytes_.GetTagToValue().at(hset),
            2 * (std::string("HSET").size() + RedisKeyFor(kTable).size() + 1) +
                value.size() + 2);
  EXPECT_EQ(command_count_.GetTagToValue().at(hset), 2);
}

// Claiming records the epoch and its owner without writing anything else, and a
// second GCS with a lower epoch finds itself fenced when it claims.
TEST_F(RedisStoreClientFencingTest, ClaimRecordsTheEpochAndRejectsALowerOne) {
  Client &leader = MakeLeader(5);
  ASSERT_TRUE(Claim(leader));
  EXPECT_EQ(StoredEpoch(), "5:head");
  EXPECT_EQ(Redis({"DBSIZE"}), "1");
  // Claiming again, or as the other client of the same GCS, is fine.
  ASSERT_TRUE(Claim(leader));
  ASSERT_TRUE(Claim(MakeLeader(5)));
  EXPECT_EQ(StoredEpoch(), "5:head");

  // A holder with a lower epoch than the one Redis remembers must not become the
  // leader. That is a head that won the lease before the recorded leader did, or
  // a lease created again after a deletion by a head whose clock is far behind.
  Client &stale = MakeLeader(1);
  EXPECT_FALSE(Claim(stale, 1s));
  ASSERT_TRUE(stale.WaitUntilFenced());
  const std::string error = stale.fenced.get();
  EXPECT_TRUE(absl::StartsWith(error, kFencedErrorPrefix)) << error;
  EXPECT_TRUE(absl::StrContains(error, RedisKeyFor("GCS_LEADER_EPOCH"))) << error;
  EXPECT_TRUE(absl::StrContains(error, "epoch 1")) << error;
  EXPECT_TRUE(absl::StrContains(error, "5:head")) << error;
  EXPECT_EQ(StoredEpoch(), "5:head");
  EXPECT_EQ(Redis({"DBSIZE"}), "1");
  EXPECT_EQ(leader.times_fenced, 0);
}

// The split-brain case: a GCS that lost the lease without noticing keeps writing
// after its successor claimed a higher epoch. Redis refuses each kind of write
// without changing anything; the write is not retried and its callback never
// runs.
TEST_F(RedisStoreClientFencingTest, StaleLeaderWritesAreRejectedWithoutMutation) {
  Client &old_leader = MakeLeader(1);
  ASSERT_TRUE(Claim(old_leader));
  ASSERT_EQ(Put(old_leader, "k", "old", /*overwrite=*/true), std::optional<bool>(true));
  ASSERT_EQ(NextJobId(old_leader), std::optional<int>(1));

  Client &new_leader = MakeLeader(2);
  ASSERT_TRUE(Claim(new_leader));
  ASSERT_EQ(Put(new_leader, "k", "new", /*overwrite=*/true), std::optional<bool>(false));

  // Reads are not fenced.
  EXPECT_EQ(Get(old_leader, "k"), std::optional<std::string>("new"));

  const std::vector<std::pair<std::string, std::function<bool(Client &)>>> writes = {
      {"overwriting put (HSET)",
       [&](Client &c) { return Put(c, "k", "stale", true, 1s).has_value(); }},
      {"put of a new key (HSET)",
       [&](Client &c) { return Put(c, "added", "stale", true, 1s).has_value(); }},
      {"put if absent (HSETNX)",
       [&](Client &c) { return Put(c, "added", "stale", false, 1s).has_value(); }},
      {"delete (HDEL)",
       [&](Client &c) {
         auto done = std::make_shared<std::promise<bool>>();
         auto future = done->get_future();
         c.store->AsyncDelete(
             kTable, "k", {[done](bool d) { done->set_value(d); }, *io_service_});
         return future.wait_for(1s) == std::future_status::ready;
       }},
      {"batch delete (HDEL)",
       [&](Client &c) {
         auto done = std::make_shared<std::promise<int64_t>>();
         auto future = done->get_future();
         c.store->AsyncBatchDelete(
             kTable,
             {"k", "other"},
             {[done](int64_t n) { done->set_value(n); }, *io_service_});
         return future.wait_for(1s) == std::future_status::ready;
       }},
      {"next job id (INCRBY)", [&](Client &c) { return NextJobId(c, 1s).has_value(); }},
  };
  for (const auto &[name, write] : writes) {
    SCOPED_TRACE(name);
    // The first write uses the client that was the leader; the others stand for
    // the same GCS, as a fenced client sends nothing more.
    Client &stale = &writes.front().second == &write ? old_leader : MakeLeader(1);
    const int64_t evals_before = EvalCalls();
    EXPECT_FALSE(write(stale)) << "the callback of a fenced write ran";
    ASSERT_TRUE(stale.WaitUntilFenced());
    EXPECT_TRUE(absl::StartsWith(stale.fenced.get(), kFencedErrorPrefix));
    // The wait above spans several retry intervals: the write reached Redis once.
    EXPECT_EQ(EvalCalls() - evals_before, 1);
    EXPECT_EQ(stale.times_fenced, 1);

    EXPECT_EQ(StoredValue("k"), "new");
    EXPECT_EQ(Redis({"HLEN", RedisKeyFor(kTable)}), "1");
    EXPECT_EQ(Redis({"GET", RedisKeyFor("JobCounter")}), "1");
    EXPECT_EQ(StoredEpoch(), "2:head");
  }

  // The successor keeps working.
  EXPECT_EQ(Put(new_leader, "k", "newer", /*overwrite=*/true),
            std::optional<bool>(false));
  EXPECT_EQ(NextJobId(new_leader), std::optional<int>(2));
  EXPECT_EQ(new_leader.times_fenced, 0);
}

// Two GCS can hold the same epoch: a lease that is deleted and created again takes
// the current time as its epoch, which can equal the epoch the deleted one had
// reached, and the first leader may still be running. Redis
// records the owner with the epoch, so the second one is fenced when it claims, and
// so is its write should it not claim, without changing anything. Both clients of
// the first GCS, which share its owner, keep working.
TEST_F(RedisStoreClientFencingTest, SameEpochUnderAnotherOwnerIsRejected) {
  Client &leader_tables = MakeLeader(1, "head-a");
  Client &leader_kv = MakeLeader(1, "head-a");
  ASSERT_TRUE(Claim(leader_tables));
  ASSERT_EQ(Put(leader_tables, "k", "v", /*overwrite=*/true), std::optional<bool>(true));
  ASSERT_EQ(Put(leader_kv, "k2", "v", /*overwrite=*/true), std::optional<bool>(true));
  ASSERT_EQ(NextJobId(leader_kv), std::optional<int>(1));
  EXPECT_EQ(StoredEpoch(), "1:head-a");

  Client &claiming = MakeLeader(1, "head-b");
  EXPECT_FALSE(Claim(claiming, 1s));
  ASSERT_TRUE(claiming.WaitUntilFenced());
  const std::string error = claiming.fenced.get();
  EXPECT_TRUE(absl::StartsWith(error, kFencedErrorPrefix)) << error;
  EXPECT_TRUE(absl::StrContains(error, "1:head-a")) << error;
  EXPECT_TRUE(absl::StrContains(error, "head-b")) << error;

  const std::vector<std::pair<std::string, std::function<bool(Client &)>>> writes = {
      {"put (HSET)",
       [&](Client &c) { return Put(c, "k", "other", true, 1s).has_value(); }},
      {"put if absent (HSETNX)",
       [&](Client &c) { return Put(c, "added", "other", false, 1s).has_value(); }},
      {"delete (HDEL)",
       [&](Client &c) {
         auto done = std::make_shared<std::promise<bool>>();
         auto future = done->get_future();
         c.store->AsyncDelete(
             kTable, "k", {[done](bool d) { done->set_value(d); }, *io_service_});
         return future.wait_for(1s) == std::future_status::ready;
       }},
      {"next job id (INCRBY)", [&](Client &c) { return NextJobId(c, 1s).has_value(); }},
  };
  for (const auto &[name, write] : writes) {
    SCOPED_TRACE(name);
    Client &other = MakeLeader(1, "head-b");
    const int64_t evals_before = EvalCalls();
    EXPECT_FALSE(write(other)) << "the callback of a fenced write ran";
    ASSERT_TRUE(other.WaitUntilFenced());
    EXPECT_EQ(EvalCalls() - evals_before, 1);
    EXPECT_EQ(StoredValue("k"), "v");
    EXPECT_EQ(Redis({"HLEN", RedisKeyFor(kTable)}), "2");
    EXPECT_EQ(Redis({"GET", RedisKeyFor("JobCounter")}), "1");
    EXPECT_EQ(StoredEpoch(), "1:head-a");
  }

  // The first GCS is unaffected, on both of its clients.
  EXPECT_EQ(Put(leader_tables, "k", "v2", /*overwrite=*/true),
            std::optional<bool>(false));
  EXPECT_EQ(NextJobId(leader_kv), std::optional<int>(2));
  ASSERT_TRUE(Claim(leader_kv));
  EXPECT_EQ(leader_tables.times_fenced, 0);
  EXPECT_EQ(leader_kv.times_fenced, 0);
  EXPECT_EQ(StoredEpoch(), "1:head-a");
}

// A write with a higher epoch fences the previous leader out even if nobody
// claimed that epoch first.
TEST_F(RedisStoreClientFencingTest, AHigherEpochWriteFencesWithoutAClaim) {
  Client &old_leader = MakeLeader(7);
  ASSERT_EQ(Put(old_leader, "k", "old", /*overwrite=*/true), std::optional<bool>(true));
  Client &new_leader = MakeLeader(8);
  ASSERT_EQ(Put(new_leader, "k2", "new", /*overwrite=*/true), std::optional<bool>(true));
  EXPECT_EQ(StoredEpoch(), "8:head");

  EXPECT_FALSE(Put(old_leader, "k", "stale", /*overwrite=*/true, 1s).has_value());
  EXPECT_TRUE(old_leader.WaitUntilFenced());
  EXPECT_EQ(StoredValue("k"), "old");
}

// The write watermark of a store client is fenced with its other writes: the
// stale leader cannot take the marker field away from its successor.
TEST_F(RedisStoreClientFencingTest, StaleLeaderCannotOverwriteTheWriteWatermark) {
  const std::string watermark_key = RedisKeyFor("WriteWatermark");
  Client &old_leader = MakeLeader(1);
  old_leader.store->EnableWriteWatermark("gcs_tables");
  ASSERT_EQ(Put(old_leader, "k", "old", /*overwrite=*/true), std::optional<bool>(true));

  Client &new_leader = MakeLeader(2);
  ASSERT_TRUE(Claim(new_leader));
  new_leader.store->EnableWriteWatermark("gcs_tables");
  ASSERT_EQ(Put(new_leader, "k", "new", /*overwrite=*/true), std::optional<bool>(false));
  // The marker of a write lands before the reply to a command sent after it.
  ASSERT_TRUE(Get(new_leader, "k").has_value());
  const std::string marker = Redis({"HGET", watermark_key, "gcs_tables"});
  ASSERT_NE(marker, "(nil)");

  // A write and the marker behind it.
  EXPECT_FALSE(Put(old_leader, "k", "stale", /*overwrite=*/true, 1s).has_value());
  EXPECT_TRUE(old_leader.WaitUntilFenced());
  EXPECT_EQ(Redis({"HGET", watermark_key, "gcs_tables"}), marker);

  // The first marker of a GCS that was promoted with a stale epoch.
  Client &late = MakeLeader(1);
  late.store->EnableWriteWatermark("gcs_tables");
  EXPECT_TRUE(late.WaitUntilFenced());
  EXPECT_EQ(Redis({"HGET", watermark_key, "gcs_tables"}), marker);
  EXPECT_EQ(StoredValue("k"), "new");
}

// Tests for RedisDelKeyPrefixSync (namespace cleanup). These assert exact
// command-count deltas from INFO commandstats: RedisDelKeyPrefixSync runs its
// own Connect(), and every non-Sentinel connect issues one DEL DUMMY, so
// cmdstat_del is never absent and only exact deltas prove which verb the
// delete loop used.
//
// CAUTION for new test cases: the fixture helpers go through RunArgvAsync,
// which treats every Redis *error reply* as transient -- it retries
// num_redis_request_retries times and then RAY_LOG(FATAL)s. A command the
// server rejects (unknown command, bad arguments, ACL denial) therefore aborts
// the test process after ~2s of retries instead of failing an assertion.
class RedisDelKeyPrefixSyncTest : public ::testing::Test {
 public:
  static void SetUpTestCase() { TestSetupUtil::StartUpRedisServers(std::vector<int>()); }

  static void TearDownTestCase() { TestSetupUtil::ShutDownRedisServers(); }

  void SetUp() override {
    original_cleanup_use_unlink_ =
        RayConfig::instance().redis_namespace_cleanup_use_unlink();
    if (std::getenv("REDIS_CHAOS") != nullptr) {
      GTEST_SKIP() << "Exact command-count assertions are incompatible with "
                      "REPLICAOF flapping.";
    }
    port_ = TEST_REDIS_SERVER_PORTS.front();
    TestSetupUtil::FlushRedisServer(port_);
    io_service_ = std::make_unique<instrumented_io_context>(
        /*emit_metrics=*/false, /*running_on_single_thread=*/true);
    context_ = std::make_unique<RedisContext>(*io_service_, clock_);
    RAY_CHECK_OK(context_->Connect("127.0.0.1",
                                   port_,
                                   /*username=*/"",
                                   /*password=*/"",
                                   /*enable_ssl=*/false));
    thread_ = std::make_unique<std::thread>([this]() {
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work(
          io_service_->get_executor());
      io_service_->run();
    });
  }

  void TearDown() override {
    RayConfig::instance().redis_namespace_cleanup_use_unlink() =
        original_cleanup_use_unlink_;
    if (io_service_ != nullptr) {
      io_service_->stop();
      thread_->join();
      context_.reset();
      io_service_.reset();
    }
  }

 protected:
  // Runs one command on the admin connection and returns its reply.
  std::shared_ptr<CallbackReply> RunCmd(std::vector<std::string> cmd) {
    std::promise<std::shared_ptr<CallbackReply>> promise;
    context_->RunArgvAsync(
        std::move(cmd),
        [&promise](const std::shared_ptr<CallbackReply> &reply) {
          promise.set_value(reply);
        },
        kAllTables);
    return promise.get_future().get();
  }

  // Creates one GCS-shaped hash per table under the namespace prefix.
  void SeedNamespace(const std::string &ns, const std::vector<std::string> &tables) {
    for (const auto &table : tables) {
      auto reply = RunCmd({"HSET", RedisKey{ns, table}.ToString(), "field", "value"});
      ASSERT_EQ(reply->ReadAsInteger(), 1);
    }
  }

  void ResetCommandStats() { RunCmd({"CONFIG", "RESETSTAT"}); }

  // Returns cmdstat_<command> calls since the last RESETSTAT, 0 if absent.
  int64_t CommandCalls(const std::string &command) {
    auto reply = RunCmd({"INFO", "commandstats"});
    const std::string &info = reply->ReadAsString();
    // Lines look like: cmdstat_del:calls=3,usec=...
    const std::string needle = absl::StrCat("cmdstat_", command, ":calls=");
    auto pos = info.find(needle);
    if (pos == std::string::npos) {
      return 0;
    }
    return std::stoll(info.substr(pos + needle.size()));
  }

  int64_t NumKeysWithPrefix(const std::string &ns) {
    auto reply = RunCmd({"KEYS", absl::StrCat("RAY", ns, "@*")});
    return static_cast<int64_t>(reply->ReadAsStringArray().size());
  }

  bool RunCleanup(const std::string &ns) {
    return RedisDelKeyPrefixSync(
        "127.0.0.1", port_, /*username=*/"", /*password=*/"", /*use_ssl=*/false, ns);
  }

  ray::Clock clock_;
  bool original_cleanup_use_unlink_ = false;
  int port_ = 0;
  std::unique_ptr<instrumented_io_context> io_service_;
  std::unique_ptr<RedisContext> context_;
  std::unique_ptr<std::thread> thread_;
};

TEST_F(RedisDelKeyPrefixSyncTest, DelIsUsedByDefault) {
  ASSERT_FALSE(RayConfig::instance().redis_namespace_cleanup_use_unlink());
  const std::vector<std::string> tables = {"KV", "NODE", "WORKERS"};
  SeedNamespace("del_ns", tables);
  ResetCommandStats();
  ASSERT_TRUE(RunCleanup("del_ns"));
  ASSERT_EQ(NumKeysWithPrefix("del_ns"), 0);
  // DEL DUMMY from Connect() plus one DEL per key.
  ASSERT_EQ(CommandCalls("del"), static_cast<int64_t>(tables.size()) + 1);
  ASSERT_EQ(CommandCalls("unlink"), 0);
}

TEST_F(RedisDelKeyPrefixSyncTest, UnlinkIsUsedWhenEnabled) {
  const std::vector<std::string> tables = {"KV", "NODE", "WORKERS"};
  SeedNamespace("unlink_ns", tables);
  RayConfig::instance().redis_namespace_cleanup_use_unlink() = true;
  ResetCommandStats();
  ASSERT_TRUE(RunCleanup("unlink_ns"));
  ASSERT_EQ(NumKeysWithPrefix("unlink_ns"), 0);
  // The cleanup's own Connect() issues exactly one DEL (DEL DUMMY); the delete
  // loop must not add to it.
  ASSERT_EQ(CommandCalls("del"), 1);
  ASSERT_EQ(CommandCalls("unlink"), static_cast<int64_t>(tables.size()));
}

TEST_F(RedisDelKeyPrefixSyncTest, CleanupIsIdempotent) {
  SeedNamespace("idem_ns", {"KV", "NODE"});
  ASSERT_TRUE(RunCleanup("idem_ns"));
  ASSERT_EQ(NumKeysWithPrefix("idem_ns"), 0);
  // The second run finds nothing and must still report success.
  ASSERT_TRUE(RunCleanup("idem_ns"));
}

TEST_F(RedisDelKeyPrefixSyncTest, OtherNamespacesSurvive) {
  SeedNamespace("ns1", {"KV", "NODE"});
  SeedNamespace("ns2", {"KV", "NODE"});
  ASSERT_TRUE(RunCleanup("ns1"));
  ASSERT_EQ(NumKeysWithPrefix("ns1"), 0);
  // Guards the SCAN match pattern.
  ASSERT_EQ(NumKeysWithPrefix("ns2"), 2);
}

}  // namespace gcs

}  // namespace ray
