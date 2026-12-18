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

#include "ray/raylet/fork_server_client.h"

#ifdef __linux__
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <chrono>
#include <climits>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "absl/strings/str_cat.h"
#include "nlohmann/json.hpp"
#include "ray/util/logging.h"

namespace ray::raylet {

namespace {

#ifdef __linux__
class ScopedFd {
 public:
  explicit ScopedFd(int raw_fd = -1) : fd_(raw_fd) {}
  ScopedFd(const ScopedFd &) = delete;
  ScopedFd &operator=(const ScopedFd &) = delete;
  ~ScopedFd() { Reset(); }

  int Get() const { return fd_; }

  void Reset(int new_fd = -1) {
    if (fd_ >= 0) {
      close(fd_);
    }
    fd_ = new_fd;
  }

  int Release() {
    int released = fd_;
    fd_ = -1;
    return released;
  }

 private:
  int fd_ = -1;
};

bool WaitForSocketFd(int sock_fd,
                     short events,
                     std::chrono::steady_clock::time_point deadline,
                     int &out_errno) {
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      out_errno = ETIMEDOUT;
      return false;
    }
    const int64_t remaining_ms =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count();
    struct pollfd pfd = {sock_fd, events, 0};
    const int poll_result =
        poll(&pfd, 1, static_cast<int>(std::min<int64_t>(remaining_ms, INT_MAX)));
    if (poll_result < 0) {
      if (errno == EINTR) {
        continue;
      }
      out_errno = errno;
      return false;
    }
    if (poll_result == 0) {
      out_errno = ETIMEDOUT;
      return false;
    }
    return true;
  }
}

StatusSet<StatusT::IOError, StatusT::TimedOut> ConnectSocket(
    int sock_fd,
    const struct sockaddr_un &addr,
    std::chrono::steady_clock::time_point deadline) {
  if (connect(sock_fd, reinterpret_cast<const struct sockaddr *>(&addr), sizeof(addr)) ==
      0) {
    return StatusT::OK();
  }
  int connect_errno = errno;
  if (connect_errno == EINPROGRESS || connect_errno == EINTR) {
    if (WaitForSocketFd(sock_fd, POLLOUT, deadline, connect_errno)) {
      int so_error = 0;
      socklen_t so_len = sizeof(so_error);
      connect_errno = getsockopt(sock_fd, SOL_SOCKET, SO_ERROR, &so_error, &so_len) == -1
                          ? errno
                          : so_error;
    }
  }
  if (connect_errno == 0) {
    return StatusT::OK();
  }
  if (connect_errno == ETIMEDOUT) {
    return StatusT::TimedOut(strerror(connect_errno));
  }
  return StatusT::IOError(strerror(connect_errno));
}

StatusSet<StatusT::IOError, StatusT::TimedOut> SendRequest(
    int sock_fd,
    std::string_view payload,
    std::chrono::steady_clock::time_point deadline) {
  size_t total_sent = 0;
  while (total_sent < payload.size()) {
    ssize_t sent = send(
        sock_fd, payload.data() + total_sent, payload.size() - total_sent, MSG_NOSIGNAL);
    if (sent < 0) {
      if (errno == EINTR) {
        continue;
      }
      int write_errno = errno;
      if (write_errno == EAGAIN || write_errno == EWOULDBLOCK) {
        if (WaitForSocketFd(sock_fd, POLLOUT, deadline, write_errno)) {
          continue;
        }
      }
      if (write_errno == ETIMEDOUT) {
        return StatusT::TimedOut(strerror(write_errno));
      }
      return StatusT::IOError(strerror(write_errno));
    }
    total_sent += static_cast<size_t>(sent);
  }
  return StatusT::OK();
}

StatusSetOr<std::pair<pid_t, int>, StatusT::IOError, StatusT::TimedOut> RecvResponse(
    int sock_fd, std::chrono::steady_clock::time_point deadline) {
  std::string response;
  ScopedFd lifetime_fd_guard;
  bool io_timed_out = false;
  bool unexpected_fd_error = false;
  while (response.find('\n') == std::string::npos && response.size() < 4096) {
    char buf[256];
    struct iovec iov = {buf, sizeof(buf)};
    alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(int) * 4)] = {};
    struct msghdr msg = {};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf;
    msg.msg_controllen = sizeof(cmsg_buf);
    ssize_t bytes_read = recvmsg(sock_fd, &msg, MSG_CMSG_CLOEXEC);
    if (bytes_read < 0) {
      if (errno == EINTR) {
        continue;
      }
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        int poll_errno = 0;
        if (WaitForSocketFd(sock_fd, POLLIN, deadline, poll_errno)) {
          continue;
        }
        if (poll_errno == ETIMEDOUT) {
          io_timed_out = true;
        }
      }
      break;
    }
    if (bytes_read == 0) {
      break;
    }
    if (msg.msg_flags & MSG_CTRUNC) {
      unexpected_fd_error = true;
    }
    const auto *cmsg_buf_end =
        static_cast<const unsigned char *>(msg.msg_control) + msg.msg_controllen;
    for (struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr;
         cmsg = CMSG_NXTHDR(&msg, cmsg)) {
      if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS &&
          cmsg->cmsg_len >= CMSG_LEN(sizeof(int))) {
        const auto *data_begin = CMSG_DATA(cmsg);
        const auto *safe_end = std::min(
            reinterpret_cast<const unsigned char *>(cmsg) + cmsg->cmsg_len, cmsg_buf_end);
        const size_t num_fds =
            safe_end > data_begin
                ? static_cast<size_t>(safe_end - data_begin) / sizeof(int)
                : 0;
        for (size_t i = 0; i < num_fds; ++i) {
          int fd = -1;
          std::memcpy(&fd, data_begin + i * sizeof(int), sizeof(int));
          if (fd < 0) {
            continue;
          }
          if (!unexpected_fd_error && lifetime_fd_guard.Get() == -1) {
            lifetime_fd_guard.Reset(fd);
          } else {
            unexpected_fd_error = true;
            close(fd);
          }
        }
      }
    }
    if (unexpected_fd_error) {
      lifetime_fd_guard.Reset();
      return StatusT::IOError(
          "Unexpected or truncated file descriptors in fork server response");
    }
    response.append(buf, static_cast<size_t>(bytes_read));
  }

  const size_t newline_pos = response.find('\n');
  pid_t forked_pid = -1;
  if (newline_pos != std::string::npos) {
    const nlohmann::json resp_json = nlohmann::json::parse(
        response.data(), response.data() + newline_pos, nullptr, false);
    if (resp_json.is_object() && resp_json.contains("pid") &&
        resp_json["pid"].is_number_integer()) {
      const int64_t raw_pid = resp_json["pid"].get<int64_t>();
      if (raw_pid > 0 && raw_pid <= std::numeric_limits<pid_t>::max()) {
        forked_pid = static_cast<pid_t>(raw_pid);
      }
    }
  }
  if (forked_pid <= 0 || lifetime_fd_guard.Get() < 0) {
    constexpr size_t kMaxLoggedResponseLen = 256;
    const std::string response_summary =
        response.empty() ? (io_timed_out ? "(timed out)" : "(empty)")
                         : (response.size() > kMaxLoggedResponseLen
                                ? absl::StrCat(std::string_view(response).substr(
                                                   0, kMaxLoggedResponseLen),
                                               "...(truncated)")
                                : response);
    if (io_timed_out) {
      return StatusT::TimedOut(response_summary);
    }
    return StatusT::IOError(response_summary);
  }

  return std::make_pair(forked_pid, lifetime_fd_guard.Release());
}
#endif

}  // namespace

ForkServerClient::ForkServerClient(ClockInterface &clock) : clock_(clock) {}

ForkServerClient::ForkResult ForkServerClient::RequestFork(
    const std::string &socket_path,
    const std::vector<std::string> &worker_args,
    const ProcessEnvironment &env,
    const ProcessEnvironment &runtime_env_vars,
    const WorkerID &worker_id,
    int64_t timeout_ms) {
#ifndef __linux__
  return StatusT::NotFound("Fork server is only supported on Linux.");
#else
  if (socket_path.empty()) {
    return StatusT::NotFound("No fork server socket configured.");
  }

  struct sockaddr_un addr = {};
  addr.sun_family = AF_UNIX;
  if (socket_path.size() >= sizeof(addr.sun_path)) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Fork server socket path exceeds sun_path limit: " << socket_path
        << "; falling back to execvpe.";
    return StatusT::InvalidArgument("Fork server socket path exceeds sun_path limit.");
  }

  struct stat sock_st = {};
  const bool has_live_sock =
      stat(socket_path.c_str(), &sock_st) == 0 && S_ISSOCK(sock_st.st_mode);
  if (!has_live_sock) {
    unhealthy_sockets_.erase(socket_path);
    return StatusT::NotFound("Fork server socket does not exist.");
  }
  const uint64_t cur_dev = static_cast<uint64_t>(sock_st.st_dev);
  const uint64_t cur_ino = static_cast<uint64_t>(sock_st.st_ino);

  constexpr int64_t kUnhealthySocketCooldownMs = 5000;
  const int64_t now_steady_ms = clock_.SteadyNowMillis();
  auto unhealthy_it = unhealthy_sockets_.find(socket_path);
  if (unhealthy_it != unhealthy_sockets_.end()) {
    if (unhealthy_it->second.st_dev != cur_dev ||
        unhealthy_it->second.st_ino != cur_ino) {
      unhealthy_sockets_.erase(unhealthy_it);
    } else if (now_steady_ms < unhealthy_it->second.until_ms) {
      return StatusT::NotFound("Fork server socket is in cooldown.");
    } else {
      unhealthy_sockets_.erase(unhealthy_it);
    }
  }

  // Serialize strictly as UTF-8 and enforce the 4 MiB server line cap before connecting
  // so invalid or oversized requests fall back to execvpe without poisoning cooldown.
  // Must match _MAX_FORK_REQUEST_BYTES in python/ray/_private/workers/fork_server.py.
  constexpr size_t kMaxForkRequestBytes = 4 * 1024 * 1024;
  std::string payload;
  try {
    nlohmann::json request = {
        {"args", worker_args}, {"env", env}, {"runtime_env_vars", runtime_env_vars}};
    payload = request.dump();
    payload.push_back('\n');
  } catch (const nlohmann::json::exception &e) {
    RAY_LOG(WARNING).WithField(worker_id) << "Failed to serialize fork request ("
                                          << e.what() << "); falling back to execvpe.";
    return StatusT::InvalidArgument("Failed to serialize fork request.");
  }
  if (payload.size() > kMaxForkRequestBytes) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Fork request size (" << payload.size() << " bytes) exceeds "
        << kMaxForkRequestBytes << "-byte limit; falling back to execvpe.";
    return StatusT::InvalidArgument("Fork request exceeds max payload size.");
  }

  auto record_failure_and_fallback =
      [&](const std::variant<StatusT::IOError, StatusT::TimedOut> &err) -> ForkResult {
    const int64_t fail_ms = clock_.SteadyNowMillis();
    constexpr size_t kMaxTrackedUnhealthySockets = 64;
    if (unhealthy_sockets_.size() >= kMaxTrackedUnhealthySockets &&
        !unhealthy_sockets_.contains(socket_path)) {
      unhealthy_sockets_.clear();
    }
    // Key by pre-connect inode so a newly replaced socket isn't poisoned.
    unhealthy_sockets_[socket_path] =
        UnhealthySocket{fail_ms + kUnhealthySocketCooldownMs, cur_dev, cur_ino};
    return std::visit([](const auto &e) -> ForkResult { return e; }, err);
  };

  std::memcpy(addr.sun_path, socket_path.data(), socket_path.size());

  int raw_sock_fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  if (raw_sock_fd < 0) {
    return StatusT::NotFound("Failed to create Unix socket.");
  }
  ScopedFd sock_guard(raw_sock_fd);
  const int sock_fd = sock_guard.Get();

  // Single monotonic deadline across connect(), send(), and recvmsg().
  const int64_t effective_timeout_ms = std::max<int64_t>(1, timeout_ms);
  const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(effective_timeout_ms);

  const auto connect_status = ConnectSocket(sock_fd, addr, deadline);
  if (connect_status.has_error()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Failed to connect to fork server at " << socket_path << ": "
        << std::visit([](const auto &e) { return e.message(); }, connect_status.error())
        << "; falling back to execvpe.";
    return record_failure_and_fallback(connect_status.error());
  }

  const auto send_status = SendRequest(sock_fd, payload, deadline);
  if (send_status.has_error()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Failed to send fork request to " << socket_path << ": "
        << std::visit([](const auto &e) { return e.message(); }, send_status.error())
        << "; falling back to execvpe.";
    return record_failure_and_fallback(send_status.error());
  }

  auto recv_result = RecvResponse(sock_fd, deadline);
  if (recv_result.has_error()) {
    RAY_LOG(WARNING).WithField(worker_id)
        << "Invalid or timed-out response from fork server at " << socket_path << ": "
        << recv_result.message() << "; falling back to execvpe.";
    return record_failure_and_fallback(recv_result.error());
  }

  const pid_t forked_pid = recv_result.value().first;
  const int lifetime_fd = recv_result.value().second;
  unhealthy_sockets_.erase(socket_path);
  return std::unique_ptr<ProcessInterface>(
      std::make_unique<Process>(forked_pid, lifetime_fd));
#endif
}

}  // namespace ray::raylet
