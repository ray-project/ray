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

#include "ray/gcs/store_client/redis_auth.h"

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "gtest/gtest.h"
#include "hiredis/async.h"
#include "hiredis/hiredis.h"
#include "ray/asio/asio_util.h"
#include "ray/common/test_utils.h"
#include "ray/gcs/store_client/azure_redis_auth_helper.h"
#include "ray/gcs/store_client/redis_auth_renewal.h"
#include "ray/gcs/store_client/redis_context.h"
#include "ray/gcs/store_client/redis_store_client.h"
#include "ray/util/clock.h"

namespace ray::gcs {
namespace {

using namespace std::chrono_literals;  // NOLINT
constexpr char kSecret[] = "auth-test-secret-must-not-appear-in-errors";

class FakeRedisAuthProvider : public RedisAuthProvider {
 public:
  StatusOr<RedisCredentials> GetCredentials() override {
    ++calls;
    if (on_acquire) {
      on_acquire();
    }
    if (!failure.ok() && (fail_on_call == 0 || calls == fail_on_call)) {
      return failure;
    }
    return credentials;
  }

  RedisCredentials credentials;
  Status failure;
  int calls = 0;
  int fail_on_call = 0;
  std::function<void()> on_acquire;
};

TEST(RedisCredentialsTest, StaticAndUnauthenticatedCredentialsDoNotExpire) {
  StaticRedisAuthProvider unauthenticated("", "");
  const auto no_auth = unauthenticated.GetCredentials();
  ASSERT_TRUE(no_auth.ok());
  EXPECT_TRUE(no_auth->username.empty());
  EXPECT_TRUE(no_auth->secret.empty());
  EXPECT_EQ(no_auth->expires_at, absl::InfiniteFuture());
  EXPECT_TRUE(ValidateRedisCredentials(*no_auth, absl::FromUnixSeconds(1000)).ok());

  StaticRedisAuthProvider acl("user", kSecret);
  const auto credentials = acl.GetCredentials();
  ASSERT_TRUE(credentials.ok());
  EXPECT_EQ(credentials->username, "user");
  EXPECT_EQ(credentials->secret, kSecret);
  EXPECT_EQ(credentials->expires_at, absl::InfiniteFuture());
}

TEST(RedisCredentialsTest, RejectsInvalidAndExpiredCredentialsWithoutLeakingSecrets) {
  FakeClock clock;
  const std::vector<RedisCredentials> invalid{
      {kSecret, "", absl::InfiniteFuture()},
      {"", "", clock.Now() + absl::Minutes(5)},
      {"user", kSecret, clock.Now()},
      {"user", kSecret, clock.Now() - absl::Seconds(1)},
  };
  for (const auto &credentials : invalid) {
    const auto status = ValidateRedisCredentials(credentials, clock.Now());
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.ToString().find(kSecret), std::string::npos);
  }
  RedisCredentials valid{"user", kSecret, clock.Now() + absl::Seconds(1)};
  EXPECT_TRUE(ValidateRedisCredentials(valid, clock.Now()).ok());
  clock.AdvanceTime(absl::Seconds(1));
  EXPECT_FALSE(ValidateRedisCredentials(valid, clock.Now()).ok());
}

TEST(RedisCredentialsTest, ProviderFailurePrecedesNetworkAndHasSanitizedStatus) {
  instrumented_io_context io;
  FakeClock clock;
  RedisContext context(io, clock);
  FakeRedisAuthProvider provider;
  provider.failure = Status::RedisError(kSecret);
  const auto status = context.Connect("invalid.invalid", 1, provider);
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(provider.calls, 1);
  EXPECT_EQ(status.ToString().find(kSecret), std::string::npos);
  EXPECT_NE(status.message().find("credential acquisition"), std::string::npos);

  provider.failure = Status::OK();
  provider.credentials = {"user", kSecret, clock.Now()};
  EXPECT_FALSE(context.Connect("invalid.invalid", 1, provider).ok());
}

TEST(RedisCredentialsTest, ValidatesExpiryAfterAcquisitionReturns) {
  FakeClock clock;
  FakeRedisAuthProvider provider;
  provider.credentials = {"user", kSecret, clock.Now() + absl::Seconds(1)};
  provider.on_acquire = [&clock]() { clock.AdvanceTime(absl::Seconds(1)); };
  EXPECT_FALSE(AcquireRedisCredentials(provider, clock).ok());
}

TEST(RedisCredentialsTest, PreservesProviderErrorCodeWithoutItsPayload) {
  FakeClock clock;
  FakeRedisAuthProvider provider;
  for (const auto &failure : {Status::RedisError(kSecret),
                              Status::TimedOut(kSecret),
                              Status::InvalidArgument(kSecret)}) {
    provider.failure = failure;
    const auto result = AcquireRedisCredentials(provider, clock);
    EXPECT_EQ(result.code(), failure.code());
    EXPECT_EQ(result.message().find(kSecret), std::string::npos);
  }
}

TEST(RedisAuthReplyTest, RequiresExactOkAndSanitizesEveryFailure) {
  redisReply reply{};
  std::string payload = "OK";
  reply.type = REDIS_REPLY_STATUS;
  reply.str = payload.data();
  reply.len = payload.size();
  EXPECT_TRUE(RedisAuthReplyStatus(&reply).ok());
  EXPECT_TRUE(RedisAuthReplyStatus(nullptr).IsDisconnected());
  for (const int type :
       {REDIS_REPLY_ERROR, REDIS_REPLY_STRING, REDIS_REPLY_INTEGER, REDIS_REPLY_NIL}) {
    reply.type = type;
    payload = kSecret;
    reply.str = payload.data();
    reply.len = payload.size();
    const auto status = RedisAuthReplyStatus(&reply);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.ToString().find(kSecret), std::string::npos);
  }
  reply.type = REDIS_REPLY_STATUS;
  EXPECT_FALSE(RedisAuthReplyStatus(&reply).ok());
}

#ifdef __linux__
TEST(AzureRedisAuthHelperTest, ReadsCredentialsFromPrivatePipe) {
  const char *path = std::getenv("TEST_AZURE_REDIS_AUTH_HELPER");
  ASSERT_NE(path, nullptr);
  Clock clock;
  AzureRedisAuthHelper provider(
      std::filesystem::absolute(path).string(), "object-id", clock);
  const auto credentials = provider.GetCredentials();
  ASSERT_TRUE(credentials.ok()) << credentials.status();
  EXPECT_EQ(credentials->username, "object-id");
  EXPECT_EQ(credentials->secret, "fixture-token");
  EXPECT_GT(credentials->expires_at, clock.Now());
  const auto cached = provider.GetCredentials();
  ASSERT_TRUE(cached.ok());
  EXPECT_EQ(cached->secret, credentials->secret);
  provider.Cancel();
  EXPECT_EQ(provider.GetCredentials().code(), StatusCode::Interrupted);
}

TEST(AzureRedisAuthHelperTest, MissingHelperFailsWithoutAnonymousFallback) {
  Clock clock;
  AzureRedisAuthHelper provider("/nonexistent/azure_redis_auth", "object-id", clock);
  EXPECT_FALSE(provider.GetCredentials().ok());
}
#endif

class RedisAuthTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() { TestSetupUtil::StartUpRedisServers(std::vector<int>()); }
  static void TearDownTestSuite() { TestSetupUtil::ShutDownRedisServers(); }

  void SetUp() override {
    admin_.reset(redisConnect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front()));
    ASSERT_TRUE(admin_);
    ASSERT_EQ(admin_->err, 0);
    SetPassword(kSecret);
  }

  void TearDown() override {
    Reply reply(
        static_cast<redisReply *>(redisCommand(admin_.get(), "ACL DELUSER auth-test")),
        freeReplyObject);
    ASSERT_TRUE(reply);
    ASSERT_NE(reply->type, REDIS_REPLY_ERROR);
  }

  void SetPassword(const std::string &password) {
    Reply reply(static_cast<redisReply *>(
                    redisCommand(admin_.get(),
                                 "ACL SETUSER auth-test reset on >%b ~* +@all",
                                 password.data(),
                                 password.size())),
                freeReplyObject);
    ASSERT_TRUE(reply);
    ASSERT_EQ(reply->type, REDIS_REPLY_STATUS);
    ASSERT_STREQ(reply->str, "OK");
  }

  std::unique_ptr<RedisAsyncContext> MakeAsync() {
    auto *raw = redisAsyncConnect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front());
    RAY_CHECK(raw != nullptr && raw->err == 0);
    return std::make_unique<RedisAsyncContext>(
        io_, std::unique_ptr<redisAsyncContext, RedisContextDeleter>(raw));
  }

  void RunUntilResult() {
    io_.restart();
    io_.run_for(5s);
    ASSERT_TRUE(result_.has_value());
  }

  auto Callback() {
    return [this](Status status) {
      ++completions_;
      result_ = std::move(status);
      io_.stop();
    };
  }

  void Drain() {
    io_.restart();
    io_.poll();
  }

  void CheckPingAndDisconnect(RedisContext &context) {
    context.RunArgvAsync(
        {"PING"},
        [&](std::shared_ptr<CallbackReply>) { Callback()(Status::OK()); },
        kNoTable);
    RunUntilResult();
    EXPECT_TRUE(result_.has_value() && result_->ok());
    context.Disconnect();
    Drain();
  }

  using Reply = std::unique_ptr<redisReply, decltype(&freeReplyObject)>;
  FakeClock clock_;
  instrumented_io_context io_;
  std::unique_ptr<redisContext, RedisContextDeleter> admin_;
  std::optional<Status> result_;
  int completions_ = 0;
};

TEST_F(RedisAuthTest, GenericRequestPathRejectsAuthBeforeLoggingArguments) {
  auto context = MakeAsync();
  EXPECT_DEATH(
      {
        RedisRequestContext request(
            io_, nullptr, context.get(), {"aUtH", kSecret}, clock_, nullptr, kNoTable);
      },
      "AUTH must use the dedicated Redis authentication path");
}

TEST_F(RedisAuthTest, WaitsForAcknowledgementAndAllowsCallbackToSubmitCommands) {
  auto context = MakeAsync();
  context->Authenticate({"auth-test", kSecret}, clock_, 5000, [&](Status status) {
    EXPECT_TRUE(status.ok());
    // The user callback must run outside the hiredis reply-handling lock.
    const char *args[] = {"PING"};
    EXPECT_TRUE(context->RedisAsyncCommandArgv(nullptr, nullptr, 1, args, nullptr).ok());
    Callback()(status);
  });
  EXPECT_FALSE(result_.has_value());
  RunUntilResult();
  ASSERT_TRUE(result_->ok());
  EXPECT_EQ(completions_, 1);
  context.reset();
  Drain();
}

TEST_F(RedisAuthTest, RejectsBadPasswordAndAcceptsRotationOnRetainedConnection) {
  auto context = MakeAsync();
  context->Authenticate({"auth-test", "wrong-secret"}, clock_, 5000, Callback());
  RunUntilResult();
  ASSERT_FALSE(result_->ok());
  EXPECT_EQ(result_->ToString().find("wrong-secret"), std::string::npos);

  result_.reset();
  context->Authenticate({"auth-test", kSecret}, clock_, 5000, Callback());
  RunUntilResult();
  ASSERT_TRUE(result_->ok());

  const std::string rotated("rotated\0credential", 18);
  SetPassword(rotated);
  result_.reset();
  context->Authenticate({"auth-test", rotated}, clock_, 5000, Callback());
  RunUntilResult();
  EXPECT_TRUE(result_->ok());
  EXPECT_EQ(completions_, 3);
  context.reset();
  Drain();
}

TEST_F(RedisAuthTest, ExpiryWhileWaitingCannotBeReportedAsSuccess) {
  auto context = MakeAsync();
  context->Authenticate(
      {"auth-test", kSecret, clock_.Now() + absl::Seconds(1)}, clock_, 5000, Callback());
  clock_.AdvanceTime(absl::Seconds(1));
  RunUntilResult();
  EXPECT_FALSE(result_->ok());
  EXPECT_EQ(result_->ToString().find(kSecret), std::string::npos);
  context.reset();
  Drain();
}

TEST_F(RedisAuthTest, DestructionDuringAuthCompletesOnceWithoutUsingDestroyedContext) {
  auto context = MakeAsync();
  context->Authenticate({"auth-test", kSecret}, clock_, 5000, Callback());
  context.reset();
  RunUntilResult();
  EXPECT_TRUE(result_->IsDisconnected());
  Drain();
  EXPECT_EQ(completions_, 1);
}

TEST_F(RedisAuthTest, NoAuthAndRejectedSubmissionCompleteAsynchronously) {
  auto context = MakeAsync();
  context->Authenticate({"", ""}, clock_, 5000, Callback());
  EXPECT_FALSE(result_.has_value());
  RunUntilResult();
  EXPECT_TRUE(result_->ok());

  auto *raw = context->GetRawRedisAsyncContext();
  context->ResetRawRedisAsyncContext();
  redisAsyncFree(raw);
  result_.reset();
  context->Authenticate({"auth-test", kSecret}, clock_, 5000, Callback());
  EXPECT_FALSE(result_.has_value());
  RunUntilResult();
  EXPECT_TRUE(result_->IsDisconnected());
  EXPECT_EQ(completions_, 2);
  context.reset();
  Drain();
}

TEST_F(RedisAuthTest, InvalidCredentialsAndTimeoutAreRejectedBeforeAuthSubmission) {
  auto context = MakeAsync();
  for (const auto &credentials : std::vector<RedisCredentials>{
           {"auth-test", ""}, {"auth-test", kSecret, clock_.Now()}}) {
    result_.reset();
    context->Authenticate(credentials, clock_, 5000, Callback());
    EXPECT_EQ(sdslen(context->GetRawRedisAsyncContext()->c.obuf), 0);
    RunUntilResult();
    EXPECT_TRUE(result_->IsInvalidArgument());
  }
  result_.reset();
  context->Authenticate({"auth-test", kSecret}, clock_, 0, Callback());
  EXPECT_EQ(sdslen(context->GetRawRedisAsyncContext()->c.obuf), 0);
  RunUntilResult();
  EXPECT_TRUE(result_->IsInvalidArgument());
  context.reset();
  Drain();
}

TEST_F(RedisAuthTest, TimeoutCannotBeOverwrittenByLateSuccessfulReply) {
  using boost::asio::ip::tcp;
  tcp::acceptor acceptor(io_, tcp::endpoint(tcp::v4(), 0));
  auto *raw = redisAsyncConnect("127.0.0.1", acceptor.local_endpoint().port());
  ASSERT_NE(raw, nullptr);
  auto context = std::make_unique<RedisAsyncContext>(
      io_, std::unique_ptr<redisAsyncContext, RedisContextDeleter>(raw));
  context->Authenticate({"auth-test", kSecret}, clock_, 1, Callback());
  RunUntilResult();
  ASSERT_TRUE(result_->IsTimedOut());
  tcp::socket server(io_);
  acceptor.accept(server);
  struct Ping {
    instrumented_io_context &io;
    bool replied = false;
  } ping{io_};
  const char *args[] = {"PING"};
  ASSERT_TRUE(context
                  ->RedisAsyncCommandArgv(
                      [](redisAsyncContext *, void *reply, void *data) {
                        auto &ping = *static_cast<Ping *>(data);
                        ping.replied = reply != nullptr;
                        ping.io.stop();
                      },
                      &ping,
                      1,
                      args,
                      nullptr)
                  .ok());
  const std::string replies = "+OK\r\n+PONG\r\n";
  boost::asio::write(server, boost::asio::buffer(replies));
  io_.restart();
  io_.run_for(5s);
  EXPECT_TRUE(ping.replied);
  EXPECT_TRUE(result_->IsTimedOut());
  EXPECT_EQ(completions_, 1);
  context.reset();
  Drain();
}

TEST_F(RedisAuthTest, ProviderIsConsultedForEachNewSocketAndReconnect) {
  FakeRedisAuthProvider provider;
  provider.credentials = {"auth-test", kSecret};
  RedisContext context(io_, clock_);
  ASSERT_TRUE(
      context.Connect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), provider).ok());
  EXPECT_EQ(provider.calls, 2);
  // Destroy the first connection before its AUTH completion reaches the event loop.
  context.Disconnect();
  SetPassword("rotated");
  provider.credentials.secret = "rotated";
  ASSERT_TRUE(
      context.Connect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), provider).ok());
  EXPECT_EQ(provider.calls, 4);
  CheckPingAndDisconnect(context);
}

TEST_F(RedisAuthTest, SecondAcquisitionFailureClosesPartialConnection) {
  FakeRedisAuthProvider provider;
  provider.credentials = {"auth-test", kSecret};
  provider.failure = Status::RedisError(kSecret);
  provider.fail_on_call = 2;
  RedisContext context(io_, clock_);
  const auto status =
      context.Connect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), provider);
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(provider.calls, 2);
  EXPECT_EQ(status.ToString().find(kSecret), std::string::npos);
  ASSERT_TRUE(
      context.Connect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), provider).ok());
  CheckPingAndDisconnect(context);
}

TEST_F(RedisAuthTest, SynchronousAuthFailureIsSanitizedAndReconnectable) {
  RedisContext context(io_, clock_);
  const auto status = context.Connect("127.0.0.1",
                                      TEST_REDIS_SERVER_PORTS.front(),
                                      "auth-test",
                                      std::string(kSecret) + "bad");
  EXPECT_FALSE(status.ok());
  EXPECT_EQ(status.ToString().find(kSecret), std::string::npos);
  ASSERT_TRUE(
      context.Connect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), "auth-test", kSecret)
          .ok());
  CheckPingAndDisconnect(context);
}

TEST_F(RedisAuthTest, BinarySafeCredentialsAuthenticateBothConnections) {
  const std::string password("a\0b", 3);
  SetPassword(password);
  RedisContext context(io_, clock_);
  ASSERT_TRUE(
      context.Connect("127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), "auth-test", password)
          .ok());
  CheckPingAndDisconnect(context);
}

TEST_F(RedisAuthTest, CleanupUsesTheSharedStaticAuthPath) {
  Reply reply(static_cast<redisReply *>(
                  redisCommand(admin_.get(), "SET RAYauth-test@table value")),
              freeReplyObject);
  ASSERT_TRUE(reply);
  ASSERT_TRUE(RedisDelKeyPrefixSync("127.0.0.1",
                                    TEST_REDIS_SERVER_PORTS.front(),
                                    "auth-test",
                                    kSecret,
                                    false,
                                    "auth-test"));
  reply.reset(
      static_cast<redisReply *>(redisCommand(admin_.get(), "EXISTS RAYauth-test@table")));
  ASSERT_TRUE(reply);
  EXPECT_EQ(reply->integer, 0);
}

}  // namespace

class RedisAuthRenewalTest : public RedisAuthTest {
 protected:
  std::shared_ptr<RedisAuthRenewal> Start(RedisAsyncContext &connection,
                                          std::unique_ptr<RedisAuthProvider> provider) {
    RedisCredentials initial{"auth-test", kSecret, clock_.Now() + absl::Minutes(10)};
    auto renewal =
        StartWithCredentials(connection, std::move(provider), clock_, std::move(initial));
    clock_.AdvanceTime(absl::Seconds(310));
    return renewal;
  }

  std::shared_ptr<RedisAuthRenewal> StartWithCredentials(
      RedisAsyncContext &connection,
      std::unique_ptr<RedisAuthProvider> provider,
      ClockInterface &clock,
      RedisCredentials initial) {
    connection.Authenticate(initial, clock, 5000, Callback());
    RunUntilResult();
    EXPECT_TRUE(result_.has_value() && result_->ok());
    result_.reset();
    auto renewal = std::make_shared<RedisAuthRenewal>(
        io_, clock, connection, std::move(provider), 5000, Callback());
    renewal->Start(std::move(initial));
    return renewal;
  }

  Status ConnectWithRenewal(RedisContext &context,
                            std::unique_ptr<RedisAuthProvider> provider) {
    return context.ConnectWithRenewal(
        "127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), std::move(provider), false);
  }

  Status ConnectWithRenewal(RedisStoreClient &store,
                            std::unique_ptr<RedisAuthProvider> provider) {
    store.primary_context_->Disconnect();
    return ConnectWithRenewal(*store.primary_context_, std::move(provider));
  }

  bool RenewalStarted(const RedisContext &context, const std::string &secret = kSecret) {
    return context.auth_renewal_ && context.auth_renewal_->started_ &&
           context.auth_renewal_->current_.secret == secret;
  }

  uint64_t Generation(const RedisAuthRenewal &renewal) { return renewal.generation_; }

  void Refresh(RedisAuthRenewal &renewal) { renewal.Refresh(); }
  void Expire(RedisAuthRenewal &renewal) { renewal.CheckExpiry(); }
  void WaitForReauthSubmission(RedisAuthRenewal &renewal) {
    io_.restart();
    for (int i = 0; i < 20 && renewal.acquisition_.joinable(); ++i) {
      io_.run_one_for(250ms);
    }
    ASSERT_FALSE(renewal.acquisition_.joinable());
    ASSERT_TRUE(renewal.in_flight_);
  }

  uint64_t Finish(RedisAuthRenewal &renewal) {
    io_.restart();
    for (int i = 0; i < 20 && renewal.in_flight_; ++i) {
      io_.run_one_for(250ms);
    }
    EXPECT_FALSE(renewal.in_flight_);
    return renewal.generation_;
  }
};

TEST_F(RedisAuthRenewalTest, InitialAuthOnAnAlreadyRunningEventLoopStartsRenewal) {
  for (const bool delay_auth : {false, true}) {
    SCOPED_TRACE(delay_auth);
    std::promise<void> entered, resume;
    auto entered_io = entered.get_future();
    auto resume_io = resume.get_future();
    std::promise<bool> initialized;
    auto ready = initialized.get_future();
    InstrumentedIOContextWithThread running_io("redis-renewal-test");
    std::unique_ptr<RedisContext> context;
    bool resumed = false;
    // Stop IO before the connection is destroyed, but keep its service alive.
    const auto stop_io = absl::MakeCleanup([&] {
      if (!resumed) {
        resume.set_value();
      }
      running_io.Stop();
    });
    auto &io = running_io.GetIoService();
    io.post(
        [&] {
          entered.set_value();
          resume_io.wait();
        },
        "RedisAuthRenewalTest.Gate");
    EXPECT_EQ(entered_io.wait_for(5s), std::future_status::ready);
    if (!delay_auth) {
      resume.set_value();
      resumed = true;
    }
    context = std::make_unique<RedisContext>(io, clock_);
    auto provider = std::make_unique<FakeRedisAuthProvider>();
    provider->credentials = {"auth-test", kSecret, clock_.Now() + absl::Minutes(10)};
    const auto status = ConnectWithRenewal(*context, std::move(provider));
    if (delay_auth) {
      resume.set_value();
      resumed = true;
    }
    ASSERT_TRUE(status.ok()) << status;
    context->RunArgvAsync(
        {"PING"},
        [&](std::shared_ptr<CallbackReply>) {
          // AUTH completion was posted before this reply. Inspect only on IO.
          io.post([&] { initialized.set_value(RenewalStarted(*context)); },
                  "RedisAuthRenewalTest.Initialized");
        },
        kNoTable);
    ASSERT_EQ(ready.wait_for(5s), std::future_status::ready);
    EXPECT_TRUE(ready.get());
    running_io.Stop();
    context.reset();
  }
}

TEST_F(RedisAuthRenewalTest, TimersAutomaticallyRetryAndReauthenticate) {
  // This integration test exercises real Asio timers, not FakeClock transitions.
  Clock clock;
  auto connection = MakeAsync();
  auto provider = std::make_unique<FakeRedisAuthProvider>();
  auto *fake = provider.get();
  provider->failure = Status::TimedOut(kSecret);
  provider->fail_on_call = 1;
  provider->credentials = {"auth-test", "rotated", clock.Now() + absl::Minutes(20)};
  auto renewal =
      StartWithCredentials(*connection,
                           std::move(provider),
                           clock,
                           {"auth-test",
                            kSecret,
                            clock.Now() + absl::Seconds(kRedisAuthRefreshAheadSeconds) +
                                absl::Milliseconds(200)});
  SetPassword("rotated");
  const auto deadline = clock.SteadyNow() + 5s;
  io_.restart();
  while (Generation(*renewal) == 0 && !result_ && clock.SteadyNow() < deadline) {
    io_.run_one_for(100ms);
  }
  renewal->Stop();
  EXPECT_EQ(Generation(*renewal), 1);
  EXPECT_EQ(fake->calls, 2);
  EXPECT_FALSE(result_);
  renewal.reset();
  connection.reset();
  Drain();
}

TEST_F(RedisAuthRenewalTest, ReconnectAcquiresFreshCredentialsAndResumesRenewal) {
  auto provider = std::make_unique<FakeRedisAuthProvider>();
  auto *fake = provider.get();
  fake->credentials = {"auth-test", kSecret, clock_.Now() + absl::Minutes(10)};
  RedisContext context(io_, clock_);
  ASSERT_TRUE(ConnectWithRenewal(context, std::move(provider)).ok());
  auto ping = [&] {
    result_.reset();
    context.RunArgvAsync(
        {"PING"},
        [&](std::shared_ptr<CallbackReply>) {
          io_.post([&] { Callback()(Status::OK()); }, "RedisAuthRenewalTest.Ping");
        },
        kNoTable);
    RunUntilResult();
  };
  ping();
  ASSERT_TRUE(RenewalStarted(context));

  const std::string rotated("rotated\0credential", 18);
  SetPassword(rotated);
  fake->credentials = {"auth-test", rotated, clock_.Now() + absl::Minutes(20)};
  fake->failure = Status::TimedOut(kSecret);
  fake->fail_on_call = 3;  // Retry acquisition rather than reconnecting anonymously.
  Reply killed(static_cast<redisReply *>(
                   redisCommand(admin_.get(), "CLIENT KILL USER auth-test SKIPME yes")),
               freeReplyObject);
  ASSERT_TRUE(killed && killed->type == REDIS_REPLY_INTEGER && killed->integer > 0);
  clock_.AdvanceTime(absl::Minutes(10));
  ping();
  EXPECT_EQ(fake->calls, 4);
  EXPECT_TRUE(RenewalStarted(context, rotated));
  context.Disconnect();
  Drain();
}

TEST_F(RedisAuthRenewalTest, ReconnectCanReuseOrCancelAnInflightAcquisition) {
  class WaitingProvider : public RedisAuthProvider {
   public:
    WaitingProvider() : ready_(release.get_future()) {}
    StatusOr<RedisCredentials> GetCredentials() override {
      entered.set_value();
      ready_.wait();
      return RedisCredentials{"auth-test", "rotated", absl::FromUnixSeconds(10000)};
    }
    void Cancel() override {
      std::call_once(released_, [&] { release.set_value(); });
    }
    std::promise<void> entered, release;

   private:
    std::future<void> ready_;
    std::once_flag released_;
  };
  for (const bool stop : {false, true}) {
    SCOPED_TRACE(stop);
    auto connection = MakeAsync();
    auto provider = std::make_unique<WaitingProvider>();
    auto *fake = provider.get();
    auto entered = fake->entered.get_future();
    auto renewal = Start(*connection, std::move(provider));
    Refresh(*renewal);
    ASSERT_EQ(entered.wait_for(5s), std::future_status::ready);
    renewal->Pause();
    std::optional<RedisCredentials> acquired;
    renewal->AcquireForReconnect([&](StatusOr<RedisCredentials> credentials) {
      EXPECT_TRUE(credentials.ok());
      if (credentials.ok()) {
        acquired = std::move(credentials).value();
      }
      io_.stop();
    });
    if (stop) {
      renewal->Stop();
      Drain();
      EXPECT_FALSE(acquired.has_value());
    } else {
      fake->Cancel();
      io_.restart();
      io_.run_for(5s);
      ASSERT_TRUE(acquired.has_value());
      EXPECT_EQ(acquired->secret, "rotated");
    }
    EXPECT_EQ(Generation(*renewal), 0);
    EXPECT_FALSE(result_);
    renewal->Stop();
    connection.reset();
    Drain();
  }
}

TEST_F(RedisAuthRenewalTest, OldReauthCompletionCannotFailAResumedConnection) {
  auto connection = MakeAsync();
  auto provider = std::make_unique<FakeRedisAuthProvider>();
  provider->credentials = {
      "auth-test", "rejected-old-attempt", clock_.Now() + absl::Minutes(20)};
  auto renewal = Start(*connection, std::move(provider));
  Refresh(*renewal);
  WaitForReauthSubmission(*renewal);
  renewal->Pause();
  RedisCredentials replacement{"auth-test", kSecret, clock_.Now() + absl::Minutes(30)};
  renewal->Start(replacement);
  // The rejected old AUTH arrives before this probe's successful reply.
  connection->Authenticate(replacement, clock_, 5000, Callback());
  RunUntilResult();
  ASSERT_TRUE(result_.has_value());
  EXPECT_TRUE(result_->ok());
  EXPECT_EQ(completions_, 2);
  EXPECT_EQ(Generation(*renewal), 0);
  renewal->Stop();
  connection.reset();
  Drain();
}

TEST_F(RedisAuthRenewalTest, ExpiryTimerFailsWithoutAcknowledgedRenewal) {
  Clock clock;
  auto connection = MakeAsync();
  auto provider = std::make_unique<FakeRedisAuthProvider>();
  provider->failure = Status::TimedOut(kSecret);
  auto renewal =
      StartWithCredentials(*connection,
                           std::move(provider),
                           clock,
                           {"auth-test", kSecret, clock.Now() + absl::Milliseconds(500)});
  RunUntilResult();
  ASSERT_TRUE(result_.has_value());
  EXPECT_TRUE(result_->IsTimedOut());
  EXPECT_EQ(Generation(*renewal), 0);
  renewal.reset();
  connection.reset();
  Drain();
}

TEST_F(RedisAuthRenewalTest, DisconnectBeforeInitialAuthDoesNotStartRenewal) {
  auto provider = std::make_unique<FakeRedisAuthProvider>();
  provider->credentials = {"auth-test", kSecret, clock_.Now() + absl::Minutes(10)};
  RedisContext context(io_, clock_);
  ASSERT_TRUE(ConnectWithRenewal(context, std::move(provider)).ok());
  EXPECT_FALSE(RenewalStarted(context));
  context.Disconnect();
  Drain();
  EXPECT_FALSE(RenewalStarted(context));
}

TEST_F(RedisAuthRenewalTest, RetainedStoreStopsAcquisitionBeforeClockDestruction) {
  class BlockingRenewalProvider : public RedisAuthProvider {
   public:
    explicit BlockingRenewalProvider(ClockInterface &clock)
        : clock_(clock), released_(release_.get_future()) {}

    StatusOr<RedisCredentials> GetCredentials() override {
      if (++calls_ <= 2) {
        return RedisCredentials{"auth-test", kSecret, clock_.Now() + absl::Seconds(1)};
      }
      entered.set_value();
      released_.wait();
      // Cancellation must join even providers that read the clock while unwinding.
      clock_.Now();
      exited.set_value();
      return Status::Interrupted("cancelled");
    }

    void Cancel() override {
      std::call_once(cancelled_, [this] { release_.set_value(); });
    }

    std::promise<void> entered, exited;

   private:
    ClockInterface &clock_;
    int calls_ = 0;
    std::promise<void> release_;
    std::future<void> released_;
    std::once_flag cancelled_;
  };

  auto clock = std::make_unique<FakeClock>();
  auto store = std::make_shared<RedisStoreClient>(
      io_,
      RedisClientOptions{
          "127.0.0.1", TEST_REDIS_SERVER_PORTS.front(), "auth-test", kSecret},
      *clock);
  auto provider = std::make_unique<BlockingRenewalProvider>(*clock);
  auto entered = provider->entered.get_future();
  auto exited = provider->exited.get_future();
  ASSERT_TRUE(ConnectWithRenewal(*store, std::move(provider)).ok());
  std::function<void()> retained_health_check = [store] {};
  std::weak_ptr<RedisStoreClient> retained = store;
  io_.restart();
  for (int i = 0; i < 20 && entered.wait_for(0s) != std::future_status::ready; ++i) {
    io_.run_one_for(100ms);
  }
  ASSERT_EQ(entered.wait_for(0s), std::future_status::ready);
  io_.stop();
  store->StopAuthRenewal();
  ASSERT_EQ(exited.wait_for(0s), std::future_status::ready);
  store.reset();
  clock.reset();
  EXPECT_FALSE(retained.expired());
  retained_health_check = {};
  EXPECT_TRUE(retained.expired());
  Drain();
}

TEST_F(RedisAuthRenewalTest, RetainsValidCredentialsOnFailureThenRenewsAndExpires) {
  auto connection = MakeAsync();
  auto provider = std::make_unique<FakeRedisAuthProvider>();
  auto *fake = provider.get();
  fake->failure = Status::TimedOut(kSecret);
  auto renewal = Start(*connection, std::move(provider));
  Refresh(*renewal);
  EXPECT_EQ(Finish(*renewal), 0);
  EXPECT_FALSE(result_.has_value());

  SetPassword("rotated");
  fake->failure = Status::OK();
  fake->credentials = {"auth-test", "rotated", clock_.Now() + absl::Minutes(10)};
  Refresh(*renewal);
  EXPECT_EQ(Finish(*renewal), 1);
  EXPECT_FALSE(result_.has_value());

  clock_.AdvanceTime(absl::Minutes(10));
  Expire(*renewal);
  ASSERT_TRUE(result_.has_value());
  EXPECT_TRUE(result_->IsTimedOut());
  renewal.reset();
  connection.reset();
  Drain();
}

TEST_F(RedisAuthRenewalTest, RejectedReauthIsAnExplicitFailure) {
  auto connection = MakeAsync();
  auto provider = std::make_unique<FakeRedisAuthProvider>();
  provider->credentials = {
      "auth-test", "invalid-new-password", clock_.Now() + absl::Minutes(20)};
  auto renewal = Start(*connection, std::move(provider));
  Refresh(*renewal);
  EXPECT_EQ(Finish(*renewal), 0);
  ASSERT_TRUE(result_.has_value());
  EXPECT_FALSE(result_->ok());
  EXPECT_EQ(result_->ToString().find("invalid-new-password"), std::string::npos);
  renewal.reset();
  connection.reset();
  Drain();
}

TEST_F(RedisAuthRenewalTest, AcquisitionDoesNotBlockIoAndShutdownCancelsAndJoins) {
  class BlockingProvider : public RedisAuthProvider {
   public:
    BlockingProvider() : released_(release_.get_future()) {}
    StatusOr<RedisCredentials> GetCredentials() override {
      entered.set_value();
      released_.wait();
      return Status::Interrupted("cancelled");
    }
    void Cancel() override {
      std::call_once(cancelled_, [this] { release_.set_value(); });
    }
    std::promise<void> entered;

   private:
    std::promise<void> release_;
    std::future<void> released_;
    std::once_flag cancelled_;
  };
  auto connection = MakeAsync();
  auto provider = std::make_unique<BlockingProvider>();
  auto entered = provider->entered.get_future();
  auto renewal = Start(*connection, std::move(provider));
  Refresh(*renewal);
  ASSERT_EQ(entered.wait_for(5s), std::future_status::ready);
  bool heartbeat = false;
  io_.post([&] { heartbeat = true; }, "RedisAuthRenewalTest.Heartbeat");
  io_.restart();
  io_.poll();
  EXPECT_TRUE(heartbeat);
  renewal->Stop();
  renewal.reset();
  connection.reset();
  Drain();
  EXPECT_FALSE(result_.has_value());
}

}  // namespace ray::gcs
