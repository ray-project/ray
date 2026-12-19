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

#include "ray/gcs/store_client/azure_redis_auth_helper.h"

#ifdef __linux__
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/strings/str_split.h"

extern char **environ;
#endif

namespace ray::gcs {

StatusOr<RedisCredentials> AzureRedisAuthHelper::GetCredentials() {
#ifndef __linux__
  return Status::NotImplemented("Azure Entra Redis authentication is Linux-only");
#else
  if (cancelled_.load()) {
    return Status::Interrupted("Redis credential acquisition cancelled");
  }
  if (cached_ &&
      cached_->expires_at > clock_.Now() + absl::Seconds(kRedisAuthRefreshAheadSeconds)) {
    return *cached_;
  }
  if (executable_.empty() || executable_.front() != '/' || username_.empty()) {
    return Status::InvalidArgument(
        "Redis auth helper requires an absolute executable path and username");
  }

  int descriptors[2];
  if (pipe2(descriptors, O_CLOEXEC) != 0) {
    return Status::IOError("Failed to create Redis credential pipe");
  }
  const auto close_pipe = absl::MakeCleanup([&] {
    close(descriptors[0]);
    if (descriptors[1] >= 0) {
      close(descriptors[1]);
    }
  });
  if (fcntl(descriptors[0], F_SETFL, O_NONBLOCK) != 0) {
    return Status::IOError("Failed to configure Redis credential pipe");
  }
  posix_spawn_file_actions_t actions;
  if (posix_spawn_file_actions_init(&actions) != 0) {
    return Status::IOError("Failed to initialize Redis helper process");
  }
  const auto destroy_actions =
      absl::MakeCleanup([&] { posix_spawn_file_actions_destroy(&actions); });
  // Credentials use fd 3, never stdout/stderr, environment variables or argv.
  if (posix_spawn_file_actions_adddup2(&actions, descriptors[1], 3) != 0 ||
      (descriptors[0] != 3 &&
       posix_spawn_file_actions_addclose(&actions, descriptors[0]) != 0) ||
      (descriptors[1] != 3 &&
       posix_spawn_file_actions_addclose(&actions, descriptors[1]) != 0)) {
    return Status::IOError("Failed to configure Redis helper descriptors");
  }
  std::string command = "--credential-pipe";
  std::string executable = executable_;
  char *args[] = {executable.data(), command.data(), nullptr};
  pid_t pid;
  if (posix_spawn(&pid, executable.c_str(), &actions, nullptr, args, environ) != 0) {
    return Status::IOError("Failed to launch Redis auth helper");
  }
  close(descriptors[1]);
  descriptors[1] = -1;
  bool reaped = false;
  const auto reap = absl::MakeCleanup([&] {
    if (!reaped) {
      if (kill(pid, SIGKILL) != 0 && errno != ESRCH) {
        RAY_LOG(ERROR) << "Failed to terminate Redis auth helper";
      }
      int status;
      pid_t result;
      do {
        result = waitpid(pid, &status, 0);
      } while (result == -1 && errno == EINTR);
      if (result == -1 && errno != ECHILD) {
        RAY_LOG(ERROR) << "Failed to reap Redis auth helper";
      }
    }
  });

  const auto deadline = clock_.SteadyNow() + std::chrono::seconds(30);
  std::string response;
  bool eof = false;
  int exit_status = 0;
  while (!eof || !reaped) {
    if (cancelled_.load()) {
      return Status::Interrupted("Redis credential acquisition cancelled");
    }
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                               deadline - clock_.SteadyNow())
                               .count();
    if (remaining <= 0) {
      return Status::TimedOut("Redis auth helper exceeded its acquisition deadline");
    }
    pollfd input{descriptors[0], POLLIN, 0};
    const int ready = poll(eof ? nullptr : &input,
                           eof ? 0 : 1,
                           static_cast<int>(std::min<int64_t>(remaining, 100)));
    if (ready < 0 && errno != EINTR) {
      return Status::IOError("Failed to poll Redis credential pipe");
    }
    if (ready > 0) {
      char buffer[4096];
      const auto count = read(descriptors[0], buffer, sizeof(buffer));
      if (count > 0) {
        response.append(buffer, count);
        if (response.size() > 64 * 1024) {
          return Status::InvalidArgument("Redis helper response exceeded size limit");
        }
      } else if (count == 0) {
        eof = true;
      } else if (errno != EAGAIN && errno != EINTR) {
        return Status::IOError("Failed to read Redis credential pipe");
      }
    }
    if (!reaped) {
      const auto result = waitpid(pid, &exit_status, WNOHANG);
      if (result == pid) {
        reaped = true;
      } else if (result == -1 && errno != EINTR) {
        // ECHILD means ownership is gone; do not signal a potentially reused PID.
        reaped = errno == ECHILD;
        return Status::IOError("Failed to wait for Redis auth helper");
      }
    }
  }
  if (!WIFEXITED(exit_status) || WEXITSTATUS(exit_status) != 0) {
    return Status::RedisError("Redis auth helper failed to obtain credentials");
  }
  const std::vector<std::string> fields = absl::StrSplit(response, '\n');
  if (fields.size() != 4 || fields[0] != "v1" || fields[2].empty() ||
      !fields[3].empty()) {
    return Status::RedisError("Malformed Redis auth helper response");
  }
  int64_t expiry;
  const auto parsed =
      std::from_chars(fields[1].data(), fields[1].data() + fields[1].size(), expiry);
  if (parsed.ec != std::errc{} || parsed.ptr != fields[1].data() + fields[1].size() ||
      expiry <= 0) {
    return Status::RedisError("Invalid Redis auth helper expiration");
  }
  RedisCredentials credentials{username_, fields[2], absl::FromUnixSeconds(expiry)};
  RAY_RETURN_NOT_OK(ValidateRedisCredentials(credentials, clock_.Now()));
  cached_ = std::move(credentials);
  RAY_LOG(INFO) << "Acquired Azure Entra Redis credentials through SDK helper";
  return *cached_;
#endif
}

}  // namespace ray::gcs
