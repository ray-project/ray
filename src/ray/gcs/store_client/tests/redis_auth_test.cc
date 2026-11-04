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
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "hiredis/async.h"
#include "hiredis/hiredis.h"
#include "ray/common/test_utils.h"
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

TEST(RedisCredentialsTest, GenericRequestPathRejectsAuthBeforeLoggingArguments) {
  instrumented_io_context io;
  FakeClock clock;
  EXPECT_DEATH(
      {
        RedisRequestContext request(
            io, nullptr, nullptr, {"aUtH", kSecret}, clock, nullptr, kNoTable);
      },
      "AUTH must use the dedicated Redis authentication path");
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

}  // namespace ray::gcs
