// Copyright 2020 The Ray Authors.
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

#include "ray/util/process.h"

#include <gtest/gtest.h>
#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <boost/process/child.hpp>
#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

#include "ray/util/logging.h"
#include "ray/util/process_utils.h"
#include "ray/util/windows_utf8.h"

namespace ray {

TEST(UtilTest, IsProcessAlive) {
  namespace bp = boost::process;
  bp::child c("bash");
  auto pid = c.id();
  c.join();
  for (int i = 0; i < 5; ++i) {
    if (IsProcessAlive(pid)) {
      std::this_thread::sleep_for(std::chrono::seconds(1));
    } else {
      break;
    }
  }
  RAY_CHECK(!IsProcessAlive(pid));
}

TEST(UtilTest, GetAllProcsWithPpid) {
#if defined(__linux__)
  // Verify correctness by spawning several child processes,
  // then asserting that each PID is present in the output.

  namespace bp = boost::process;

  std::vector<bp::child> actual_child_procs;

  for (int i = 0; i < 10; ++i) {
    actual_child_procs.push_back(bp::child("bash"));
  }

  std::optional<std::vector<pid_t>> maybe_child_procs = GetAllProcsWithPpid(GetPID());

  // Assert optional has value.
  ASSERT_EQ(static_cast<bool>(maybe_child_procs), true);

  // Assert each actual process ID is contained in the returned vector.
  auto child_procs = *maybe_child_procs;
  for (auto &child_proc : actual_child_procs) {
    pid_t pid = child_proc.id();
    EXPECT_NE(std::find(child_procs.begin(), child_procs.end(), pid), child_procs.end());
  }

  // Clean up each child proc.
  for (auto &child_proc : actual_child_procs) {
    child_proc.join();
  }
#else
  auto result = GetAllProcsWithPpid(1);
  ASSERT_EQ(result, std::nullopt);
#endif
}

TEST(UtilTest, CompareProcessObjects) {
  // Test the std::equal_to<Process> specialization with actual Process objects
  Process null1, null2;
  Process valid1(GetPID()), valid2(GetPID());  // Both reference the current process
  Process other_valid(1);                      // A different valid process (init/systemd)

  // Null process checks
  ASSERT_TRUE(null1.IsNull());
  ASSERT_TRUE(!null1.IsValid());
  ASSERT_TRUE(std::equal_to<Process>()(null1, null1));

  // Valid process checks
  ASSERT_TRUE(!valid1.IsNull());
  ASSERT_TRUE(valid1.IsValid());

  ASSERT_TRUE(std::equal_to<Process>()(null1, null2));
  ASSERT_TRUE(!std::equal_to<Process>()(null1, valid1));

  ASSERT_TRUE(!std::equal_to<Process>()(valid1, null1));
  ASSERT_TRUE(std::equal_to<Process>()(valid1, valid2));
  ASSERT_TRUE(!std::equal_to<Process>()(valid1, other_valid));

  ASSERT_TRUE(std::equal_to<Process>()(valid1, valid1));
}

#ifndef _WIN32
TEST(UtilTest, ProcessLifetimePipeDetectsEofAndDupCloexec) {
  int life_pipe[2] = {-1, -1};
  ASSERT_EQ(pipe(life_pipe), 0);

  // Track getpid() with a lifetime pipe to simulate PID reuse after peer close.
  Process proc(getpid(), life_pipe[0]);
  int flags = fcntl(life_pipe[0], F_GETFD);
  ASSERT_NE(flags, -1);
  EXPECT_NE(flags & FD_CLOEXEC, 0);
  EXPECT_TRUE(proc.IsAlive());

  int dup_fd = proc.DupLifetimeFd();
  ASSERT_GE(dup_fd, 0);
  int dup_flags = fcntl(dup_fd, F_GETFD);
  ASSERT_NE(dup_flags, -1);
  EXPECT_NE(dup_flags & FD_CLOEXEC, 0);
  Process dup_proc(getpid(), dup_fd);
  EXPECT_TRUE(dup_proc.IsAlive());

  close(life_pipe[1]);
  EXPECT_FALSE(proc.IsAlive());
  EXPECT_FALSE(dup_proc.IsAlive());
  // If Kill() failed to honor POLLHUP on fd_, this would SIGKILL our own test process.
  proc.Kill();
  dup_proc.Kill();

  // Process without a lifetime fd returns -1 from DupLifetimeFd().
  Process pid_only(getpid());
  EXPECT_EQ(pid_only.DupLifetimeFd(), -1);
}
#endif

#ifdef _WIN32
namespace {

std::wstring GetSystemDir() {
  wchar_t system_dir[MAX_PATH];
  const UINT len = GetSystemDirectoryW(system_dir, MAX_PATH);
  RAY_CHECK(len > 0 && len < MAX_PATH) << "GetSystemDirectoryW failed";
  return std::wstring(system_dir, len);
}

// Spawns args through Process and returns the child's exit code, or -1 if the spawn
// failed.
int SpawnAndWait(const std::vector<std::string> &args,
                 const ProcessEnvironment &env = {}) {
  std::vector<const char *> argv;
  for (const std::string &arg : args) {
    argv.push_back(arg.c_str());
  }
  argv.push_back(nullptr);
  std::error_code ec;
  Process proc(argv.data(), ec, /*decouple=*/false, env);
  EXPECT_FALSE(ec) << "spawn failed: " << ec.message();
  if (ec) {
    return -1;
  }
  return proc.Wait();
}

}  // namespace

// Regression test for https://github.com/ray-project/ray/issues/64222.
// U+03A9 (Omega) has no equivalent in most ANSI code pages; code page 1252 maps it
// to 'O'. CreateProcessA turned the path below into one that doesn't exist.
TEST(UtilTest, SpawnsExecutableFromNonAsciiPath) {
  wchar_t temp_dir[MAX_PATH];
  const DWORD len = GetTempPathW(MAX_PATH, temp_dir);
  ASSERT_TRUE(len > 0 && len < MAX_PATH);
  // The PID keeps the ANSI-mangled form of this path from existing by accident.
  const std::wstring dir = std::wstring(temp_dir, len) + L"ray_process_test_Ω_" +
                           std::to_wstring(GetCurrentProcessId());
  ASSERT_TRUE(CreateDirectoryW(dir.c_str(), nullptr) ||
              GetLastError() == ERROR_ALREADY_EXISTS);
  // hostname.exe takes no arguments and exits 0, so any failure is the spawn's.
  const std::wstring exe = dir + L"\\hostname.exe";
  ASSERT_TRUE(CopyFileW((GetSystemDir() + L"\\hostname.exe").c_str(),
                        exe.c_str(),
                        /*bFailIfExists=*/FALSE))
      << "CopyFileW failed with error " << GetLastError();

  EXPECT_EQ(SpawnAndWait({WideToUtf8(exe)}), 0);

  DeleteFileW(exe.c_str());
  RemoveDirectoryW(dir.c_str());
}

// Both the inherited environment and the env argument must reach the child intact.
// The old code read the narrow CRT environment and built an ANSI environment block.
TEST(UtilTest, PassesNonAsciiEnvironmentToChild) {
  ASSERT_TRUE(SetEnvironmentVariableW(L"RAY_PROCESS_TEST_INHERITED", L"Ω"));
  const std::string powershell =
      WideToUtf8(GetSystemDir() + L"\\WindowsPowerShell\\v1.0\\powershell.exe");
  // Exits 7 only if both variables hold exactly U+03A9.
  const int exit_code =
      SpawnAndWait({powershell,
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "if ($env:RAY_PROCESS_TEST_INHERITED -ceq [string][char]0x3A9 -and "
                    "$env:RAY_PROCESS_TEST_EXPLICIT -ceq [string][char]0x3A9) { exit 7 } "
                    "else { exit 3 }"},
                   {{"RAY_PROCESS_TEST_EXPLICIT", "\xCE\xA9"}});
  SetEnvironmentVariableW(L"RAY_PROCESS_TEST_INHERITED", nullptr);
  EXPECT_EQ(exit_code, 7);
}
#endif  // _WIN32

}  // namespace ray
