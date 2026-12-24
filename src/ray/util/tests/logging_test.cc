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

#include "ray/util/logging.h"

#ifndef _WIN32
#include <signal.h>
#endif

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include "absl/log/globals.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_split.h"
#include "gtest/gtest.h"
#include "nlohmann/json.hpp"
#include "ray/common/status.h"
#include "ray/util/env.h"
#include "ray/util/filesystem.h"
#include "ray/util/path_utils.h"
#include "ray/util/time.h"

using json = nlohmann::json;

namespace ray {

// This is not really test.
// This file just print some information using the logging macro.

void PrintLog() {
  RAY_LOG(DEBUG) << "This is the"
                 << " DEBUG"
                 << " message";
  RAY_LOG(INFO) << "This is the"
                << " INFO message";
  RAY_LOG(WARNING) << "This is the"
                   << " WARNING message";
  RAY_LOG(ERROR) << "This is the"
                 << " ERROR message";
  RAY_CHECK(true) << "This is a RAY_CHECK"
                  << " message but it won't show up";
  // The following 2 lines should not run since it will cause program failure.
  // RAY_LOG(FATAL) << "This is the FATAL message";
  // RAY_CHECK(false) << "This is a RAY_CHECK message but it won't show up";
}

TEST(PrintLogTest, LogTestWithoutInit) {
  // Without RayLog::StartRayLog, this should also work.
  PrintLog();
}

#if GTEST_HAS_STREAM_REDIRECTION
using testing::internal::CaptureStderr;
using testing::internal::CaptureStdout;
using testing::internal::GetCapturedStderr;
using testing::internal::GetCapturedStdout;

namespace {
void VerifyOnlyNthOccurenceLogged(bool fallback_to_debug) {
  const std::string kLogStr = "this is a test log";
  CaptureStderr();
  static int non_fallback_counter = 0;
  static int fallback_counter = 0;
  int &counter = fallback_to_debug ? fallback_counter : non_fallback_counter;
  for (int i = 0; i < 9; i++) {
    counter++;
    if (fallback_to_debug) {
      RAY_LOG_EVERY_N_OR_DEBUG(INFO, 3) << kLogStr;
    } else {
      RAY_LOG_EVERY_N(INFO, 3) << kLogStr;
    }
  }
  std::string output = GetCapturedStderr();
  for (int i = counter - 8; i <= counter; i++) {
    std::string expected_str = absl::StrFormat("[%d] this is a test log", i);
    if (i % 3 == 1) {
      EXPECT_NE(output.find(expected_str), std::string::npos);
    } else {
      EXPECT_EQ(output.find(expected_str), std::string::npos);
    }
  }

  size_t occurrences = 0;
  std::string::size_type start = 0;

  while ((start = output.find(kLogStr, start)) != std::string::npos) {
    ++occurrences;
    start += kLogStr.length();
  }
  EXPECT_EQ(occurrences, 3);
}

void VerifyAllOccurenceLogged() {
  const std::string kLogStr = "this is a test log";
  CaptureStderr();
  for (int i = 0; i < 10; i++) {
    RAY_LOG_EVERY_N_OR_DEBUG(INFO, 3) << kLogStr;
  }
  std::string output = GetCapturedStderr();
  size_t occurrences = 0;
  std::string::size_type start = 0;
  while ((start = output.find("[0] this is a test log", start)) != std::string::npos) {
    ++occurrences;
    start += kLogStr.length();
  }
  EXPECT_EQ(occurrences, 10);
}

void VerifyNothingLogged(bool fallback_to_debug) {
  const std::string kLogStr = "this is a test log";
  CaptureStderr();
  for (int i = 0; i < 10; i++) {
    if (fallback_to_debug) {
      RAY_LOG_EVERY_N_OR_DEBUG(INFO, 3) << kLogStr;
    } else {
      RAY_LOG_EVERY_N(INFO, 3) << kLogStr;
    };
  }
  std::string output = GetCapturedStderr();

  size_t occurrences = 0;
  std::string::size_type start = 0;

  while ((start = output.find(kLogStr, start)) != std::string::npos) {
    ++occurrences;
    start += kLogStr.length();
  }
  EXPECT_EQ(occurrences, 0);
}
}  // namespace

TEST(PrintLogTest, TestRayLogEveryN) {
  RayLog::severity_threshold_ = RayLogLevel::INFO;
  VerifyOnlyNthOccurenceLogged(/*fallback_to_debug*/ false);

  RayLog::severity_threshold_ = RayLogLevel::DEBUG;
  VerifyOnlyNthOccurenceLogged(/*fallback_to_debug*/ false);

  RayLog::severity_threshold_ = RayLogLevel::WARNING;
  VerifyNothingLogged(/*fallback_to_debug*/ false);

  RayLog::severity_threshold_ = RayLogLevel::INFO;
}

TEST(PrintLogTest, TestRayLogEveryNOrDebug) {
  RayLog::severity_threshold_ = RayLogLevel::INFO;
  VerifyOnlyNthOccurenceLogged(/*fallback_to_debug*/ true);

  RayLog::severity_threshold_ = RayLogLevel::DEBUG;
  VerifyAllOccurenceLogged();

  RayLog::severity_threshold_ = RayLogLevel::WARNING;
  VerifyNothingLogged(/*fallback_to_debug*/ true);

  RayLog::severity_threshold_ = RayLogLevel::INFO;
}

TEST(PrintLogTest, TestRayLogEveryMs) {
  CaptureStderr();
  const std::string kLogStr = "this is a test log";
  auto start_time = std::chrono::steady_clock::now().time_since_epoch();
  size_t num_iterations = 0;
  while (std::chrono::steady_clock::now().time_since_epoch() - start_time <
         std::chrono::milliseconds(100)) {
    num_iterations++;
    RAY_LOG_EVERY_MS(INFO, 10) << kLogStr;
  }
  std::string output = GetCapturedStderr();
  size_t occurrences = 0;
  std::string::size_type start = 0;

  while ((start = output.find(kLogStr, start)) != std::string::npos) {
    ++occurrences;
    start += kLogStr.length();
  }
  EXPECT_LT(occurrences, num_iterations);
  EXPECT_GT(occurrences, 5);
  EXPECT_LT(occurrences, 15);
}

// gRPC logs through absl; without GRPC_VERBOSITY its INFO messages would reach
// stderr. StartRayLog keeps absl at ERROR, as older gRPC did.
TEST(PrintLogTest, TestAbslMinLogLevelDefaultsToError) {
  ASSERT_EQ(std::getenv("GRPC_VERBOSITY"), nullptr);
  RayLog::StartRayLog("/tmp/gcs", RayLogLevel::INFO, /*log_filepath=*/"");
  EXPECT_EQ(absl::MinLogLevel(), absl::LogSeverityAtLeast::kError);
  RayLog::ShutDownRayLog();
}

TEST(PrintLogTest, TestTextLogging) {
  SetEnv("RAY_BACKEND_LOG_JSON", "0");
  RayLog::StartRayLog("/tmp/gcs", RayLogLevel::INFO, /*log_filepath=*/"");
  CaptureStdout();
  RAY_LOG(INFO).WithField("key1", "value1").WithField("key2", "value2")
      << "contextual log";

  std::vector<std::string> log_lines =
      absl::StrSplit(GetCapturedStdout(), '\n', absl::SkipEmpty());
  ASSERT_EQ(1, log_lines.size());
  ASSERT_NE(log_lines[0].find("contextual log key1=value1 key2=value2"),
            std::string::npos);

  RayLog::ShutDownRayLog();
  UnsetEnv("RAY_BACKEND_LOG_JSON");
}

TEST(PrintLogTest, TestJSONLogging) {
  SetEnv("RAY_BACKEND_LOG_JSON", "1");
  RayLog::StartRayLog("/tmp/raylet", RayLogLevel::INFO, /*log_filepath=*/"");
  CaptureStdout();
  RAY_LOG(DEBUG) << "this is not logged";
  RAY_LOG(INFO) << "this is info logged";
  RAY_LOG(WARNING) << "this needs\nescape\"";
  RAY_LOG(INFO).WithField("key1", "value1").WithField("key2", "value\n2")
      << "contextual log";
  // Make sure logging binary (invalid utf-8) won't crash
  // even though it might generate invalid json.
  RAY_LOG(INFO) << "\xC3\x28";

  std::vector<std::string> log_lines =
      absl::StrSplit(GetCapturedStdout(), '\n', absl::SkipEmpty());
  ASSERT_EQ(4, log_lines.size());
  json log1 = json::parse(log_lines[0]);
  json log2 = json::parse(log_lines[1]);
  json log3 = json::parse(log_lines[2]);
  ASSERT_EQ(log1[std::string(kLogKeyMessage)], "this is info logged");
  ASSERT_EQ(log2[std::string(kLogKeyMessage)], "this needs\nescape\"");
  ASSERT_EQ(log3[std::string(kLogKeyMessage)], "contextual log");
  ASSERT_TRUE(log3.contains(kLogKeyAsctime));
  ASSERT_TRUE(log3.contains(kLogKeyFilename));
  ASSERT_TRUE(log3.contains(kLogKeyLineno));
  ASSERT_EQ(log3[std::string(kLogKeyLevelname)], "I");
  ASSERT_EQ(log3[std::string(kLogKeyComponent)], "raylet");
  ASSERT_EQ(log3["key1"], "value1");
  ASSERT_EQ(log3["key2"], "value\n2");
  ASSERT_TRUE(log_lines[3].find("\xC3\x28") != std::string::npos);

  RayLog::ShutDownRayLog();
  UnsetEnv("RAY_BACKEND_LOG_JSON");
}

#endif /* GTEST_HAS_STREAM_REDIRECTION */

TEST(PrintLogTest, LogTestWithInit) {
  // Test empty app name.
  const std::string log_dir = ray::GetUserTempDir();
  const std::string log_filepath = GetLogFilepathFromDirectory(log_dir, /*app_name=*/"");
  RayLog::StartRayLog(/*app_name=*/"", RayLogLevel::DEBUG, log_filepath);
  PrintLog();
  RayLog::ShutDownRayLog();
}

// This test will output large amount of logs to stderr, should be disabled in travis.
TEST(LogPerfTest, PerfTest) {
  const std::string app_name = "/fake/path/to/appdire/LogPerfTest";
  const std::string log_dir = ray::GetUserTempDir();
  const std::string log_filepath = GetLogFilepathFromDirectory(log_dir, app_name);
  RayLog::StartRayLog(app_name, RayLogLevel::ERROR, log_filepath);
  int rounds = 10;

  int64_t start_time = current_time_ms();
  for (int i = 0; i < rounds; ++i) {
    RAY_LOG(DEBUG) << "This is the "
                   << "RAY_DEBUG message";
  }
  int64_t elapsed = current_time_ms() - start_time;
  std::cout << "Testing DEBUG log for " << rounds << " rounds takes " << elapsed << " ms."
            << std::endl;

  start_time = current_time_ms();
  for (int i = 0; i < rounds; ++i) {
    RAY_LOG(ERROR) << "This is the "
                   << "RAY_ERROR message";
  }
  elapsed = current_time_ms() - start_time;
  std::cout << "Testing RAY_ERROR log for " << rounds << " rounds takes " << elapsed
            << " ms." << std::endl;

  start_time = current_time_ms();
  for (int i = 0; i < rounds; ++i) {
    RAY_CHECK(i >= 0) << "This is a RAY_CHECK "
                      << "message but it won't show up";
  }
  elapsed = current_time_ms() - start_time;
  std::cout << "Testing RAY_CHECK(true) for " << rounds << " rounds takes " << elapsed
            << " ms." << std::endl;
  RayLog::ShutDownRayLog();
}

TEST(PrintLogTest, TestCheckOp) {
  int i = 1;
  RAY_CHECK_EQ(i, 1);
  ASSERT_DEATH(RAY_CHECK_EQ(i, 2), "1 vs 2");

  RAY_CHECK_NE(i, 0);
  ASSERT_DEATH(RAY_CHECK_NE(i, 1), "1 vs 1");

  RAY_CHECK_LE(i, 1);
  ASSERT_DEATH(RAY_CHECK_LE(i, 0), "1 vs 0");

  RAY_CHECK_LT(i, 2);
  ASSERT_DEATH(RAY_CHECK_LT(i, 1), "1 vs 1");

  RAY_CHECK_GE(i, 1);
  ASSERT_DEATH(RAY_CHECK_GE(i, 2), "1 vs 2");

  RAY_CHECK_GT(i, 0);
  ASSERT_DEATH(RAY_CHECK_GT(i, 1), "1 vs 1");

  int j = 0;
  RAY_CHECK_NE(i, j);
  ASSERT_DEATH(RAY_CHECK_EQ(i, j), "1 vs 0");
}

TEST(PrintLogTest, RayCheckOk) {
  Status status = Status::OK();
  RAY_CHECK_OK(status) << "this log is not printed";

  Status some_error_status = Status::Invalid("deadbeef");
  ASSERT_DEATH(RAY_CHECK_OK(some_error_status) << "this log is printed",
               "Check failed: some_error_status Status not OK: Invalid: "
               "deadbeef this log is printed");
}

#ifndef _WIN32
std::string TestFunctionLevel0() {
  std::ostringstream oss;
  oss << ray::StackTrace();
  std::string stack_trace = oss.str();
  RAY_LOG(INFO) << "TestFunctionLevel0\n" << stack_trace;
  return stack_trace;
}

std::string TestFunctionLevel1() {
  RAY_LOG(INFO) << "TestFunctionLevel1:";
  return TestFunctionLevel0();
}

std::string TestFunctionLevel2() {
  RAY_LOG(INFO) << "TestFunctionLevel2:";
  return TestFunctionLevel1();
}

TEST(PrintLogTest, TestStackTrace) {
  auto ret0 = TestFunctionLevel0();
  EXPECT_TRUE(ret0.find("TestFunctionLevel0") != std::string::npos) << ret0;
  auto ret1 = TestFunctionLevel1();
  EXPECT_TRUE(ret1.find("TestFunctionLevel1") != std::string::npos) << ret1;
  auto ret2 = TestFunctionLevel2();
  EXPECT_TRUE(ret2.find("TestFunctionLevel2") != std::string::npos) << ret2;
}

int TerminateHandlerLevel0() {
  RAY_LOG(INFO) << "TerminateHandlerLevel0";
  auto terminate_handler = std::get_terminate();
  (*terminate_handler)();
  return 0;
}

int TerminateHandlerLevel1() {
  RAY_LOG(INFO) << "TerminateHandlerLevel1";
  TerminateHandlerLevel0();
  return 1;
}

TEST(PrintLogTest, TestTerminateHandler) {
  ray::RayLog::InstallTerminateHandler();
  ASSERT_DEATH(TerminateHandlerLevel1(),
               ".*TerminateHandlerLevel0.*TerminateHandlerLevel1.*");
}
#endif

TEST(PrintLogTest, TestFailureSignalHandler) {
  ray::RayLog::InstallFailureSignalHandler(nullptr);
  ASSERT_DEATH(abort(), ".*SIGABRT received.*");
}

#ifndef _WIN32
static volatile sig_atomic_t dummy_handler_calls = 0;

static void DummySignalHandler(int /*signum*/) { dummy_handler_calls++; }

static void ResetSignalToDefault(int signal_num) {
  struct sigaction default_action;
  memset(&default_action, 0, sizeof(default_action));
  sigemptyset(&default_action.sa_mask);
  default_action.sa_handler = SIG_DFL;
  ASSERT_EQ(sigaction(signal_num, &default_action, NULL), 0);
}

class SignalActionTest : public ::testing::TestWithParam<int> {
 protected:
  void TearDown() override {
    RayLog::UninstallSignalAction();
    ResetSignalToDefault(GetParam());
  }
};

// A JVM in the same process installs its own SIGSEGV handler and relies on it for
// safepoint polls and implicit null checks. Uninstalling Ray's handler must give
// that handler back rather than resetting the disposition to SIG_DFL, which would
// turn the JVM's next perfectly ordinary SIGSEGV into a process-killing fault.
TEST_P(SignalActionTest, TestUninstallSignalActionRestoresPreexistingHandler) {
  const int signal_num = GetParam();
  // Start from a known state; the suite above may have left Ray's handler installed.
  ray::RayLog::UninstallSignalAction();

  struct sigaction preexisting;
  memset(&preexisting, 0, sizeof(preexisting));
  sigemptyset(&preexisting.sa_mask);
  preexisting.sa_handler = DummySignalHandler;
  ASSERT_EQ(sigaction(signal_num, &preexisting, NULL), 0);

  ray::RayLog::InstallFailureSignalHandler(nullptr);

  struct sigaction while_installed;
  memset(&while_installed, 0, sizeof(while_installed));
  ASSERT_EQ(sigaction(signal_num, NULL, &while_installed), 0);
  ASSERT_NE(while_installed.sa_handler, DummySignalHandler)
      << "Ray's handler should have taken over the signal";

  ray::RayLog::UninstallSignalAction();

  struct sigaction after_uninstall;
  memset(&after_uninstall, 0, sizeof(after_uninstall));
  ASSERT_EQ(sigaction(signal_num, NULL, &after_uninstall), 0);
  ASSERT_EQ(after_uninstall.sa_handler, DummySignalHandler)
      << "the pre-existing handler must be restored, not replaced with SIG_DFL";

  dummy_handler_calls = 0;
  ASSERT_EQ(raise(signal_num), 0);
  EXPECT_EQ(dummy_handler_calls, 1);
}

// The path every Ray process takes: no handler before Ray's install, so uninstall
// must put SIG_DFL back rather than leaving Ray's handler or anything else behind.
TEST_P(SignalActionTest, TestUninstallSignalActionRestoresDefault) {
  const int signal_num = GetParam();
  ray::RayLog::UninstallSignalAction();
  ResetSignalToDefault(signal_num);

  ray::RayLog::InstallFailureSignalHandler(nullptr);

  struct sigaction while_installed;
  memset(&while_installed, 0, sizeof(while_installed));
  ASSERT_EQ(sigaction(signal_num, NULL, &while_installed), 0);
  ASSERT_TRUE((while_installed.sa_flags & SA_SIGINFO) != 0 ||
              while_installed.sa_handler != SIG_DFL)
      << "Ray's handler should have taken over the signal";

  ray::RayLog::UninstallSignalAction();

  struct sigaction after_uninstall;
  memset(&after_uninstall, 0, sizeof(after_uninstall));
  ASSERT_EQ(sigaction(signal_num, NULL, &after_uninstall), 0);
  EXPECT_EQ(after_uninstall.sa_flags & SA_SIGINFO, 0);
  EXPECT_EQ(after_uninstall.sa_handler, SIG_DFL);
}

// The ordering that actually bit us: Ray initialises first, and only afterwards
// does something start a JVM, which installs its own SIGSEGV handler on top of
// Ray's. Ray's teardown must not remove a handler that was installed after its
// own -- it is not Ray's to remove, and its owner is still running.
TEST_P(SignalActionTest, TestUninstallSignalActionLeavesLaterHandlerAlone) {
  const int signal_num = GetParam();
  ray::RayLog::UninstallSignalAction();

  ray::RayLog::InstallFailureSignalHandler(nullptr);

  struct sigaction later;
  memset(&later, 0, sizeof(later));
  sigemptyset(&later.sa_mask);
  later.sa_handler = DummySignalHandler;
  ASSERT_EQ(sigaction(signal_num, &later, NULL), 0);

  ray::RayLog::UninstallSignalAction();

  struct sigaction after_uninstall;
  memset(&after_uninstall, 0, sizeof(after_uninstall));
  ASSERT_EQ(sigaction(signal_num, NULL, &after_uninstall), 0);
  ASSERT_EQ(after_uninstall.sa_handler, DummySignalHandler)
      << "a handler installed after Ray's must survive Ray's uninstall";

  dummy_handler_calls = 0;
  ASSERT_EQ(raise(signal_num), 0);
  EXPECT_EQ(dummy_handler_calls, 1);
}

// Exit codes for TestReinitDoesNotChainAbslHandlerToItself's child process.
constexpr int kReachedOriginalHandler = 42;
constexpr int kRestoredSignalNotCovered = 43;
constexpr int kLaterHandlerReplaced = 44;

static struct sigaction chaining_handler_previous;

// The original handler P that was in place before Ray's first install.
static void ExitFromOriginalHandler(int /*signum*/) { _exit(kReachedOriginalHandler); }

// A handler H that, like a JVM's or a crash reporter's, is installed on top of
// Ray's and forwards to whatever it replaced by calling it directly.
static void ChainingSignalHandler(int signum, siginfo_t *info, void *ucontext) {
  if ((chaining_handler_previous.sa_flags & SA_SIGINFO) != 0) {
    chaining_handler_previous.sa_sigaction(signum, info, ucontext);
  } else if (chaining_handler_previous.sa_handler != SIG_DFL &&
             chaining_handler_previous.sa_handler != SIG_IGN) {
    chaining_handler_previous.sa_handler(signum);
  }
}

static void RunReinitWithChainingHandler(int signal_num) {
  // Another failure signal that nothing replaces, so Ray restores it on shutdown.
  const int other_signal = SIGILL;
  ray::RayLog::UninstallSignalAction();
  ResetSignalToDefault(other_signal);

  struct sigaction original;
  memset(&original, 0, sizeof(original));
  sigemptyset(&original.sa_mask);
  original.sa_handler = ExitFromOriginalHandler;
  RAY_CHECK(sigaction(signal_num, &original, NULL) == 0);

  // ray.init(): Ray installs absl's handler A, which chains to P.
  ray::RayLog::InstallFailureSignalHandler(nullptr, /*call_previous_handler=*/true);
  struct sigaction absl_action;
  memset(&absl_action, 0, sizeof(absl_action));
  RAY_CHECK(sigaction(other_signal, NULL, &absl_action) == 0);

  // H is installed over A and saves A as its previous handler.
  struct sigaction chaining;
  memset(&chaining, 0, sizeof(chaining));
  sigemptyset(&chaining.sa_mask);
  chaining.sa_sigaction = ChainingSignalHandler;
  chaining.sa_flags = SA_SIGINFO;
  RAY_CHECK(sigaction(signal_num, &chaining, &chaining_handler_previous) == 0);

  // ray.shutdown() leaves H in place; ray.init() runs again.
  ray::RayLog::UninstallSignalAction();
  ray::RayLog::InstallFailureSignalHandler(nullptr, /*call_previous_handler=*/true);

  struct sigaction current;
  memset(&current, 0, sizeof(current));
  RAY_CHECK(sigaction(signal_num, NULL, &current) == 0);
  if ((current.sa_flags & SA_SIGINFO) == 0 ||
      current.sa_sigaction != ChainingSignalHandler) {
    _exit(kLaterHandlerReplaced);
  }
  memset(&current, 0, sizeof(current));
  RAY_CHECK(sigaction(other_signal, NULL, &current) == 0);
  if ((current.sa_flags & SA_SIGINFO) != (absl_action.sa_flags & SA_SIGINFO) ||
      current.sa_sigaction != absl_action.sa_sigaction) {
    _exit(kRestoredSignalNotCovered);
  }

  // H -> A must still end in P. Had absl been installed a second time, its
  // previous action for this signal would be H, giving H -> A -> H -> ... and P
  // would never run.
  raise(signal_num);
  _exit(0);
}

// https://github.com/ray-project/ray/issues/68711: a handler installed after Ray's
// that forwards to Ray's must not end up in a cycle with it across
// ray.shutdown() / ray.init(). Runs in a child process because absl's state is
// process-wide and cannot be reset.
TEST_P(SignalActionTest, TestReinitDoesNotChainAbslHandlerToItself) {
  const int signal_num = GetParam();
  // Re-execute the test binary for the child rather than forking: earlier tests
  // in this suite leave a handler over absl's, which this test must not inherit.
  const std::string saved_style = ::testing::FLAGS_gtest_death_test_style;
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(RunReinitWithChainingHandler(signal_num),
              ::testing::ExitedWithCode(kReachedOriginalHandler),
              "");
  ::testing::FLAGS_gtest_death_test_style = saved_style;
}

static void RunReinitThenLaterHandlerRestoresAbsl(int signal_num) {
  ray::RayLog::UninstallSignalAction();
  ResetSignalToDefault(signal_num);

  ray::RayLog::InstallFailureSignalHandler(nullptr);

  // A later handler takes over the signal and remembers absl's handler.
  struct sigaction later;
  memset(&later, 0, sizeof(later));
  sigemptyset(&later.sa_mask);
  later.sa_handler = DummySignalHandler;
  struct sigaction absl_action;
  memset(&absl_action, 0, sizeof(absl_action));
  RAY_CHECK(sigaction(signal_num, &later, &absl_action) == 0);

  // ray.shutdown() leaves it in place; ray.init() runs again and must leave it
  // in place too.
  ray::RayLog::UninstallSignalAction();
  ray::RayLog::InstallFailureSignalHandler(nullptr);

  // The later handler uninstalls itself while Ray is running, handing the signal
  // back to absl. The next ray.shutdown() must then restore the default.
  RAY_CHECK(sigaction(signal_num, &absl_action, NULL) == 0);
  ray::RayLog::UninstallSignalAction();

  struct sigaction after_uninstall;
  memset(&after_uninstall, 0, sizeof(after_uninstall));
  RAY_CHECK(sigaction(signal_num, NULL, &after_uninstall) == 0);
  if ((after_uninstall.sa_flags & SA_SIGINFO) != 0 ||
      after_uninstall.sa_handler != SIG_DFL) {
    _exit(1);
  }
  _exit(0);
}

// A handler that owned a signal across ray.shutdown() / ray.init() and later gives
// it back to absl's handler: Ray's next shutdown must not leave absl's handler
// installed.
TEST_P(SignalActionTest, TestShutdownAfterLaterHandlerRestoresAbsl) {
  const int signal_num = GetParam();
  const std::string saved_style = ::testing::FLAGS_gtest_death_test_style;
  ::testing::FLAGS_gtest_death_test_style = "threadsafe";
  EXPECT_EXIT(RunReinitThenLaterHandlerRestoresAbsl(signal_num),
              ::testing::ExitedWithCode(0),
              "");
  ::testing::FLAGS_gtest_death_test_style = saved_style;
}

INSTANTIATE_TEST_SUITE_P(PrintLogTest,
                         SignalActionTest,
                         ::testing::Values(SIGSEGV, SIGBUS, SIGTRAP));
#endif

}  // namespace ray
