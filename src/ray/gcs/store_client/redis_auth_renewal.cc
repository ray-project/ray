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

#include "ray/gcs/store_client/redis_auth_renewal.h"

#include <algorithm>
#include <utility>

namespace ray::gcs {

RedisAuthRenewal::RedisAuthRenewal(instrumented_io_context &io,
                                   ClockInterface &clock,
                                   RedisAsyncContext &connection,
                                   std::unique_ptr<RedisAuthProvider> provider,
                                   int64_t auth_timeout_ms,
                                   std::function<void(Status)> failure)
    : io_(io),
      clock_(clock),
      connection_(connection),
      provider_(std::move(provider)),
      auth_timeout_ms_(auth_timeout_ms),
      failure_(std::move(failure)),
      refresh_timer_(io),
      expiry_timer_(io) {
  RAY_CHECK(provider_);
  RAY_CHECK(failure_);
}

RedisAuthRenewal::~RedisAuthRenewal() { Stop(); }

void RedisAuthRenewal::Start(RedisCredentials credentials) {
  if (stopped_ || started_) {
    return;
  }
  started_ = true;
  retry_seconds_ = 1;
  current_ = std::move(credentials);
  const auto status = ValidateRedisCredentials(current_, clock_.Now());
  if (!status.ok() || current_.expires_at == absl::InfiniteFuture()) {
    Fail(Status::InvalidArgument("Renewable Redis credentials require a valid expiry"));
    return;
  }
  RAY_LOG(INFO) << "Redis AUTH renewal scheduled expires_unix="
                << absl::ToUnixSeconds(current_.expires_at);
  ArmExpiry();
  ScheduleRefresh(current_.expires_at - clock_.Now() -
                  absl::Seconds(kRedisAuthRefreshAheadSeconds));
}

void RedisAuthRenewal::Pause() {
  started_ = false;
  ++auth_epoch_;
  refresh_timer_.cancel();
  expiry_timer_.cancel();
  in_flight_ = acquisition_.joinable();
}

void RedisAuthRenewal::AcquireForReconnect(
    std::function<void(StatusOr<RedisCredentials>)> callback) {
  RAY_CHECK(!started_ && !reconnect_callback_);
  if (stopped_) {
    callback(Status::Interrupted("Redis credential acquisition stopped"));
    return;
  }
  reconnect_callback_ = std::move(callback);
  if (!acquisition_.joinable()) {
    Acquire();
  }
}

void RedisAuthRenewal::Stop() {
  if (stopped_) {
    return;
  }
  stopped_ = true;
  Pause();
  reconnect_callback_ = {};
  provider_->Cancel();
  if (acquisition_.joinable()) {
    acquisition_.join();
  }
  in_flight_ = false;
}

void RedisAuthRenewal::ScheduleRefresh(absl::Duration delay) {
  refresh_timer_.expires_after(
      absl::ToChronoMilliseconds(std::max(delay, absl::ZeroDuration())));
  refresh_timer_.async_wait([weak = weak_from_this()](boost::system::error_code error) {
    if (error == boost::asio::error::operation_aborted) {
      return;
    }
    if (auto self = weak.lock(); self && !self->stopped_) {
      if (error) {
        self->Fail(Status::IOError("Redis credential refresh timer failed"));
      } else {
        self->Refresh();
      }
    }
  });
}

void RedisAuthRenewal::ArmExpiry() {
  expiry_timer_.expires_after(absl::ToChronoMilliseconds(
      std::max(current_.expires_at - clock_.Now(), absl::ZeroDuration())));
  expiry_timer_.async_wait([weak = weak_from_this()](boost::system::error_code error) {
    if (error == boost::asio::error::operation_aborted) {
      return;
    }
    if (auto self = weak.lock(); self && !self->stopped_) {
      if (error) {
        self->Fail(Status::IOError("Redis credential expiry timer failed"));
      } else {
        self->CheckExpiry();
      }
    }
  });
}

void RedisAuthRenewal::CheckExpiry() {
  if (stopped_ || !started_) {
    return;
  }
  if (clock_.Now() >= current_.expires_at) {
    Fail(Status::TimedOut("Redis credentials expired without acknowledged renewal"));
  } else {
    ArmExpiry();
  }
}

void RedisAuthRenewal::Refresh() {
  if (stopped_ || !started_ || in_flight_) {
    return;
  }
  if (clock_.Now() >= current_.expires_at) {
    CheckExpiry();
    return;
  }
  const auto until_refresh =
      current_.expires_at - clock_.Now() - absl::Seconds(kRedisAuthRefreshAheadSeconds);
  if (until_refresh > absl::ZeroDuration()) {
    ScheduleRefresh(until_refresh);
    return;
  }
  refresh_timer_.cancel();
  Acquire();
}

void RedisAuthRenewal::Acquire() {
  in_flight_ = true;
  acquisition_ = std::thread([self = shared_from_this()] {
    auto credentials = AcquireRedisCredentials(*self->provider_, self->clock_);
    self->io_.post(
        [weak = self->weak_from_this(), credentials = std::move(credentials)]() mutable {
          if (auto state = weak.lock(); state && !state->stopped_) {
            state->Acquired(std::move(credentials));
          }
        },
        "RedisAuthRenewal.Acquired");
  });
}

void RedisAuthRenewal::Acquired(StatusOr<RedisCredentials> credentials) {
  acquisition_.join();
  in_flight_ = false;
  if (reconnect_callback_) {
    auto callback = std::exchange(reconnect_callback_, {});
    if (credentials.ok() && credentials->expires_at == absl::InfiniteFuture()) {
      callback(
          Status::InvalidArgument("Renewable Redis credentials require a finite expiry"));
    } else {
      callback(std::move(credentials));
    }
    return;
  }
  if (!started_) {
    return;
  }
  if (clock_.Now() >= current_.expires_at) {
    CheckExpiry();
    return;
  }
  if (!credentials.ok() || credentials->expires_at <= current_.expires_at ||
      credentials->expires_at <=
          clock_.Now() + absl::Seconds(kRedisAuthRefreshAheadSeconds) ||
      credentials->secret == current_.secret) {
    in_flight_ = false;
    Retry();
    return;
  }
  auto next = std::move(credentials).value();
  in_flight_ = true;
  // Authenticate copies its arguments into hiredis before returning.
  connection_.Authenticate(
      next,
      clock_,
      auth_timeout_ms_,
      [weak = weak_from_this(), next, epoch = auth_epoch_](Status status) mutable {
        if (auto self = weak.lock();
            self && !self->stopped_ && self->started_ && self->auth_epoch_ == epoch) {
          self->in_flight_ = false;
          if (!status.ok()) {
            self->Fail(status);
            return;
          }
          const auto margin = self->current_.expires_at - self->clock_.Now();
          if (margin <= absl::ZeroDuration()) {
            self->CheckExpiry();
            return;
          }
          self->current_ = std::move(next);
          self->retry_seconds_ = 1;
          ++self->generation_;
          RAY_LOG(INFO) << "Redis AUTH renewal acknowledged generation="
                        << self->generation_ << " expires_unix="
                        << absl::ToUnixSeconds(self->current_.expires_at)
                        << " previous_expiry_margin_seconds="
                        << absl::ToInt64Seconds(margin);
          self->ArmExpiry();
          self->ScheduleRefresh(self->current_.expires_at - self->clock_.Now() -
                                absl::Seconds(kRedisAuthRefreshAheadSeconds));
        }
      });
}

void RedisAuthRenewal::Retry() {
  RAY_LOG(WARNING) << "Redis credential acquisition did not provide a fresh token; "
                      "retaining acknowledged credentials and retrying";
  ScheduleRefresh(
      std::min(absl::Seconds(retry_seconds_), current_.expires_at - clock_.Now()));
  retry_seconds_ = std::min(retry_seconds_ * 2, 30);
}

void RedisAuthRenewal::Fail(Status status) {
  Stop();
  failure_(std::move(status));
}

}  // namespace ray::gcs
