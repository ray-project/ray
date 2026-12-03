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

#include <string.h>

#include <filesystem>

#ifdef _WIN32
#include <process.h>
#else
#include <execinfo.h>
#endif
#include <signal.h>
#ifndef _WIN32
#include <unistd.h>
#endif

#include <algorithm>
#include <array>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/debugging/failure_signal_handler.h"
#include "absl/debugging/stacktrace.h"
#include "absl/debugging/symbolize.h"
#include "absl/log/globals.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_format.h"
#include "ray/util/thread_utils.h"
#include "spdlog/sinks/basic_file_sink.h"
#include "spdlog/sinks/rotating_file_sink.h"
#include "spdlog/sinks/stdout_color_sinks.h"
#include "spdlog/spdlog.h"

namespace ray {

// Format pattern is 2020-08-21 17:00:00,000 I 100 1001 msg.
// %L is loglevel, %P is process id, %t for thread id.
constexpr char kLogFormatTextPattern[] = "[%Y-%m-%d %H:%M:%S,%e %L %P %t] %v";
constexpr char kLogFormatJsonPattern[] =
    R"({"asctime":"%Y-%m-%d %H:%M:%S,%e","levelname":"%L"%v})";

RayLogLevel RayLog::severity_threshold_ = RayLogLevel::INFO;
std::string RayLog::app_name_ = "";        // NOLINT
std::string RayLog::component_name_ = "";  // NOLINT
bool RayLog::log_format_json_ = false;
std::string RayLog::log_format_pattern_ = kLogFormatTextPattern;  // NOLINT

std::string RayLog::logger_name_ = "ray_log_sink";  // NOLINT
bool RayLog::is_failure_signal_handler_installed_ = false;
#ifndef _WIN32
std::vector<RayLog::SavedSignalAction> RayLog::saved_signal_actions_;  // NOLINT
std::vector<RayLog::SavedSignalAction> RayLog::absl_signal_actions_;   // NOLINT
bool RayLog::absl_handler_may_be_chained_ = false;
#endif
std::atomic<bool> RayLog::initialized_ = false;

namespace {
// The signals absl::InstallFailureSignalHandler takes over on our behalf. Kept in
// one place so the install and uninstall paths cannot drift apart.
// https://github.com/abseil/abseil-cpp/blob/fb3621f4f897824c0dbe0615fa94543df6192f30/absl/debugging/failure_signal_handler.cc#L94-L104
#ifdef _WIN32
constexpr std::array<int, 5> kFailureSignals = {
    SIGSEGV, SIGILL, SIGFPE, SIGABRT, SIGTERM};
#else
constexpr std::array<int, 7> kFailureSignals = {
    SIGSEGV, SIGILL, SIGFPE, SIGABRT, SIGTERM, SIGBUS, SIGTRAP};
#endif

#ifndef _WIN32
// Whether two dispositions name the same handler. Only the handler itself is
// compared: this is used to detect whether anything has replaced the disposition
// absl installed since InstallFailureSignalHandler.
bool IsSameSignalAction(const struct sigaction &lhs, const struct sigaction &rhs) {
  if ((lhs.sa_flags & SA_SIGINFO) != (rhs.sa_flags & SA_SIGINFO)) {
    return false;
  }
  if ((lhs.sa_flags & SA_SIGINFO) != 0) {
    return lhs.sa_sigaction == rhs.sa_sigaction;
  }
  return lhs.sa_handler == rhs.sa_handler;
}
#endif
}  // namespace

std::ostream &operator<<(std::ostream &os, const StackTrace &stack_trace) {
  static constexpr int MAX_NUM_FRAMES = 64;
  char buf[16 * 1024];
  void *frames[MAX_NUM_FRAMES];

#ifndef _WIN32
  // A deleter can be used with std::unique_ptr to free memory without passing function
  // pointer of free
  struct FreeDeleter {
    void operator()(void *ptr) const { free(ptr); }
  };

  const int num_frames = backtrace(frames, MAX_NUM_FRAMES);
  std::unique_ptr<char *, FreeDeleter> frame_symbols(
      backtrace_symbols(frames, num_frames));
  for (int i = 0; i < num_frames; ++i) {
    os << frame_symbols.get()[i];

    if (absl::Symbolize(frames[i], buf, sizeof(buf))) {
      os << " " << buf;
    }

    os << "\n";
  }
#else
  const int num_frames = absl::GetStackTrace(frames, MAX_NUM_FRAMES, 0);
  for (int i = 0; i < num_frames; ++i) {
    if (absl::Symbolize(frames[i], buf, sizeof(buf))) {
      os << buf;
    } else {
      os << "unknown";
    }
    os << "\n";
  }
#endif

  return os;
}

void TerminateHandler() {
  // Print the exception info, if any.
  if (auto e_ptr = std::current_exception()) {
    try {
      std::rethrow_exception(e_ptr);
    } catch (std::exception &e) {
      RAY_LOG(ERROR) << "Unhandled exception: " << typeid(e).name()
                     << ". what(): " << e.what() << " " << ray::StackTrace();
    } catch (...) {
      RAY_LOG(ERROR) << "Unhandled unknown exception. " << ray::StackTrace();
    }
  }

  RAY_LOG(ERROR) << "Stack trace: \n " << ray::StackTrace();

  std::abort();
}

inline const char *ConstBasename(const char *filepath) {
  const char *base = strrchr(filepath, '/');
#ifdef OS_WINDOWS  // Look for either path separator in Windows
  if (!base) base = strrchr(filepath, '\\');
#endif
  return base ? (base + 1) : filepath;
}

// Adapted from nlohmann/json
std::size_t json_extra_space(const std::string &s) {
  std::size_t result = 0;

  for (const auto &c : s) {
    switch (c) {
    case '"':
    case '\\':
    case '\b':
    case '\f':
    case '\n':
    case '\r':
    case '\t': {
      // from c (1 byte) to \x (2 bytes)
      result += 1;
      break;
    }

    default:
      break;
    }
  }

  return result;
}
std::string json_escape_string(const std::string &s) noexcept {
  const auto space = json_extra_space(s);
  if (space == 0) {
    return s;
  }

  // create a result string of necessary size
  std::string result(s.size() + space, '\\');
  std::size_t pos = 0;

  for (const auto &c : s) {
    switch (c) {
    // quotation mark (0x22)
    case '"': {
      result[pos + 1] = '"';
      pos += 2;
      break;
    }

    // reverse solidus (0x5c)
    case '\\': {
      // nothing to change
      pos += 2;
      break;
    }

    // backspace (0x08)
    case '\b': {
      result[pos + 1] = 'b';
      pos += 2;
      break;
    }

    // formfeed (0x0c)
    case '\f': {
      result[pos + 1] = 'f';
      pos += 2;
      break;
    }

    // newline (0x0a)
    case '\n': {
      result[pos + 1] = 'n';
      pos += 2;
      break;
    }

    // carriage return (0x0d)
    case '\r': {
      result[pos + 1] = 'r';
      pos += 2;
      break;
    }

    // horizontal tab (0x09)
    case '\t': {
      result[pos + 1] = 't';
      pos += 2;
      break;
    }

    default: {
      // all other characters are added as-is
      result[pos++] = c;
      break;
    }
    }
  }

  return result;
}

/// A logger that prints logs to stderr.
/// This is the default logger if logging is not initialized.
/// NOTE(lingxuan.zlx): Default stderr logger must be singleton and global
/// variable so core worker process can invoke `RAY_LOG` in its whole lifecycle.
class DefaultStdErrLogger final {
 public:
  std::shared_ptr<spdlog::logger> GetDefaultLogger() { return default_stderr_logger_; }

  static DefaultStdErrLogger &Instance() {
    static DefaultStdErrLogger instance;
    return instance;
  }

 private:
  DefaultStdErrLogger() {
    default_stderr_logger_ = spdlog::stderr_color_mt("stderr");
    default_stderr_logger_->set_pattern(RayLog::GetLogFormatPattern());
  }
  ~DefaultStdErrLogger() = default;
  DefaultStdErrLogger(DefaultStdErrLogger const &) = delete;
  DefaultStdErrLogger(DefaultStdErrLogger &&) = delete;
  std::shared_ptr<spdlog::logger> default_stderr_logger_;
};

// Spdlog's severity map.
static spdlog::level::level_enum GetMappedSeverity(RayLogLevel severity) {
  switch (severity) {
  case RayLogLevel::TRACE:
    return spdlog::level::trace;
  case RayLogLevel::DEBUG:
    return spdlog::level::debug;
  case RayLogLevel::INFO:
    return spdlog::level::info;
  case RayLogLevel::WARNING:
    return spdlog::level::warn;
  case RayLogLevel::ERROR:
    return spdlog::level::err;
  case RayLogLevel::FATAL:
    return spdlog::level::critical;
  default:
    RAY_LOG(FATAL) << "Unsupported logging level: " << static_cast<int>(severity);
    // This return won't be hit but compiler needs it.
    return spdlog::level::off;
  }
}

std::vector<FatalLogCallback> RayLog::fatal_log_callbacks_;

void RayLog::InitSeverityThreshold(RayLogLevel severity_threshold) {
  const char *var_value = std::getenv("RAY_BACKEND_LOG_LEVEL");
  if (var_value != nullptr) {
    std::string data = var_value;
    std::transform(data.begin(), data.end(), data.begin(), ::tolower);
    if (data == "trace") {
      severity_threshold = RayLogLevel::TRACE;
    } else if (data == "debug") {
      severity_threshold = RayLogLevel::DEBUG;
    } else if (data == "info") {
      severity_threshold = RayLogLevel::INFO;
    } else if (data == "warning") {
      severity_threshold = RayLogLevel::WARNING;
    } else if (data == "error") {
      severity_threshold = RayLogLevel::ERROR;
    } else if (data == "fatal") {
      severity_threshold = RayLogLevel::FATAL;
    } else {
      RAY_LOG(WARNING) << "Unrecognized setting of RAY_BACKEND_LOG_LEVEL=" << var_value;
    }
    RAY_LOG(INFO) << "Set ray log level from environment variable RAY_BACKEND_LOG_LEVEL"
                  << " to " << static_cast<int>(severity_threshold);
  }
  severity_threshold_ = severity_threshold;
}

void RayLog::InitLogFormat() {
  // Default is plain text
  log_format_json_ = false;
  log_format_pattern_ = kLogFormatTextPattern;

  if (const char *var_value = std::getenv("RAY_BACKEND_LOG_JSON"); var_value != nullptr) {
    if (std::string_view{var_value} == std::string_view{"1"}) {
      log_format_json_ = true;
      log_format_pattern_ = kLogFormatJsonPattern;
    }
  }
}

/*static*/ size_t RayLog::GetRayLogRotationMaxBytesOrDefault() {
#if defined(__APPLE__) || defined(__linux__)
  if (const char *ray_rotation_max_bytes = std::getenv("RAY_ROTATION_MAX_BYTES");
      ray_rotation_max_bytes != nullptr) {
    size_t max_size = 0;
    if (absl::SimpleAtoi(ray_rotation_max_bytes, &max_size)) {
      return max_size;
    }
  }
#endif
  return 0;
}

/*static*/ size_t RayLog::GetRayLogRotationBackupCountOrDefault() {
#if defined(__APPLE__) || defined(__linux__)
  if (const char *ray_rotation_backup_count = std::getenv("RAY_ROTATION_BACKUP_COUNT");
      ray_rotation_backup_count != nullptr) {
    size_t file_num = 0;
    if (absl::SimpleAtoi(ray_rotation_backup_count, &file_num) && file_num > 0) {
      return file_num;
    }
  }
#endif
  return 1;
}

namespace {

// gRPC >= 1.65 logs through absl. When GRPC_VERBOSITY is unset it leaves absl's
// minimum log level alone, and absl defaults to INFO, so gRPC INFO messages (e.g.
// "Got goaway") end up on stderr and are forwarded to the driver. Older gRPC
// defaulted to ERROR; keep that unless the user asks for more with
// GRPC_VERBOSITY. Ray's own logging goes through spdlog and is unaffected.
void InitAbslLogging() {
  static std::once_flag once;
  std::call_once(once, [] {
    const char *grpc_verbosity = std::getenv("GRPC_VERBOSITY");
    if (grpc_verbosity == nullptr || grpc_verbosity[0] == '\0') {
      absl::SetMinLogLevel(absl::LogSeverityAtLeast::kError);
    }
  });
}

}  // namespace

/*static*/ void RayLog::StartRayLog(const std::string &app_name,
                                    RayLogLevel severity_threshold,
                                    const std::string &log_filepath,
                                    const std::string &err_log_filepath,
                                    size_t log_rotation_max_size,
                                    size_t log_rotation_file_num) {
  InitAbslLogging();
  InitSeverityThreshold(severity_threshold);
  InitLogFormat();

  app_name_ = app_name;
  log_rotation_max_size_ = log_rotation_max_size;
  log_rotation_file_num_ = log_rotation_file_num;

  // All the logging sinks to add.
  std::array<spdlog::sink_ptr, 2> sinks;  // Intentionally no initialization.

  auto level = GetMappedSeverity(severity_threshold_);
  std::string app_name_without_path = app_name;
  if (app_name.empty()) {
    app_name_without_path = "DefaultApp";
  } else {
    // Find the app name without the path.
    std::string app_file_name = std::filesystem::path(app_name).filename().string();
    if (!app_file_name.empty()) {
      app_name_without_path = app_file_name;
    }
  }

  // Set sink for logs above the user defined level.
  if (!log_filepath.empty()) {
    // Sink all log stuff to default file logger we defined here. We may need
    // multiple sinks for different files or loglevel.
    auto file_logger = spdlog::get(RayLog::GetLoggerName());
    if (file_logger) {
      // Drop this old logger first if we need reset filename or reconfig
      // logger.
      spdlog::drop(RayLog::GetLoggerName());
    }

    spdlog::sink_ptr file_sink;
    if (log_rotation_max_size_ == 0) {
      file_sink = std::make_shared<spdlog::sinks::basic_file_sink_st>(log_filepath);
    } else {
      file_sink = std::make_shared<spdlog::sinks::rotating_file_sink_mt>(
          log_filepath, log_rotation_max_size_, log_rotation_file_num_);
    }
    file_sink->set_level(level);
    sinks[0] = std::move(file_sink);
  } else {
    component_name_ = app_name_without_path;
    auto console_sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
    console_sink->set_level(level);
    sinks[0] = std::move(console_sink);
  }

  // Set sink for error logs.
  if (!err_log_filepath.empty()) {
    spdlog::sink_ptr err_sink;
    if (log_rotation_max_size_ == 0) {
      err_sink = std::make_shared<spdlog::sinks::basic_file_sink_st>(err_log_filepath);
    } else {
      err_sink = std::make_shared<spdlog::sinks::rotating_file_sink_mt>(
          err_log_filepath, log_rotation_max_size_, log_rotation_file_num_);
    }
    err_sink->set_level(spdlog::level::err);
    sinks[1] = std::move(err_sink);
  } else {
    auto err_sink = std::make_shared<spdlog::sinks::stderr_color_sink_mt>();
    err_sink->set_level(spdlog::level::err);
    sinks[1] = std::move(err_sink);
  }

  // Set the combined logger.
  auto logger = std::make_shared<spdlog::logger>(RayLog::GetLoggerName(),
                                                 std::make_move_iterator(sinks.begin()),
                                                 std::make_move_iterator(sinks.end()));
  logger->set_level(level);
  // Set the pattern of all sinks.
  logger->set_pattern(log_format_pattern_);
  spdlog::set_default_logger(logger);

  initialized_ = true;
}

void RayLog::UninstallSignalAction() {
  if (!is_failure_signal_handler_installed_) {
    return;
  }
  RAY_LOG(DEBUG) << "Uninstall signal handlers.";
#ifdef _WIN32  // Do NOT use WIN32 (without the underscore); we want _WIN32 here
  for (int signal_num : kFailureSignals) {
    RAY_CHECK(signal(signal_num, SIG_DFL) != SIG_ERR);
  }
#else
  // Two rules here, both about not destroying a signal handler we do not own.
  //
  // A JVM is the motivating case: it raises SIGSEGV routinely -- safepoint polls
  // and implicit null checks are built on it -- and absorbs those signals in its
  // own handler. A Python process that touches a JNI-backed filesystem has one
  // in-process. Blindly writing SIG_DFL over its handler means the next entirely
  // ordinary JVM signal terminates the process.
  //
  // 1. If the current disposition is no longer the one absl installed, somebody
  //    else took over *after* us. Leave it alone; it is not ours to remove.
  // 2. Otherwise restore what was there before absl replaced it, rather than
  //    assuming that was SIG_DFL.
  std::vector<SavedSignalAction> to_restore;
  to_restore.swap(saved_signal_actions_);
  for (const auto &entry : to_restore) {
    struct sigaction current;
    memset(&current, 0, sizeof(current));
    if (sigaction(entry.signal_num, NULL, &current) != 0) {
      continue;
    }
    if (!IsSameSignalAction(current, entry.installed)) {
      RAY_LOG(DEBUG) << "Not uninstalling handler for signal " << entry.signal_num
                     << "; it was replaced after Ray installed its own.";
      // Whatever replaced absl's handler may forward to it. From now on absl's
      // table of previous actions must not be overwritten; see
      // InstallFailureSignalHandler.
      absl_handler_may_be_chained_ = true;
      continue;
    }
    RAY_CHECK(sigaction(entry.signal_num, &entry.previous, NULL) == 0);
  }
#endif
  is_failure_signal_handler_installed_ = false;
}

void RayLog::ShutDownRayLog() {
  if (!initialized_) {
    // If the log wasn't initialized, make it no-op.
    RAY_LOG(INFO) << "The log wasn't initialized. ShutdownRayLog requests are ignored";
    return;
  }
  UninstallSignalAction();
  if (spdlog::default_logger()) {
    spdlog::default_logger()->flush();
  }
  // NOTE(lingxuan.zlx) All loggers will be closed in shutdown but we don't need drop
  // console logger out because of some console logging might be used after shutdown ray
  // log. spdlog::shutdown();
}

void WriteFailureMessage(const char *data) {
  // The data & size represent one line failure message.
  // The second parameter `size-1` means we should strip last char `\n`
  // for pretty printing.
  if (nullptr != data) {
    RAY_LOG(ERROR) << std::string(data, strlen(data) - 1);
  }

  // If logger writes logs to files, logs are fully-buffered, which is different from
  // stdout (line-buffered) and stderr (unbuffered). So always flush here in case logs are
  // lost when logger writes logs to files.
  if (spdlog::default_logger()) {
    spdlog::default_logger()->flush();
  }
}

bool RayLog::IsFailureSignalHandlerEnabled() {
  return is_failure_signal_handler_installed_;
}

void RayLog::InstallFailureSignalHandler(const char *argv0, bool call_previous_handler) {
#ifdef _WIN32
  // If process fails to initialize, don't display an error window.
  SetErrorMode(GetErrorMode() | SEM_FAILCRITICALERRORS);
  // If process crashes, don't display an error window.
  SetErrorMode(GetErrorMode() | SEM_NOGPFAULTERRORBOX);
#endif
  if (is_failure_signal_handler_installed_) {
    return;
  }
#ifndef _WIN32
  // InitializeSymbolizer cannot be called twice on windows, (causes a
  // crash)and is called in other libraries like pytorchaudio. It does not seem
  // there is a API to determine if it has already been called, and is only
  // needed to provide better stack traces on crashes. So do not call it here.
  absl::InitializeSymbolizer(argv0);
  if (absl_handler_may_be_chained_) {
    // An earlier UninstallSignalAction left absl's handler A underneath a
    // handler H that replaced it, and H may forward to A. Calling
    // absl::InstallFailureSignalHandler again now would make absl overwrite the
    // "previous action" it chains to -- a static per-signal table -- with H,
    // giving A -> H -> A -> ...: a cycle in which the original handler is never
    // reached. Abseil also advises against installing its handler more than once.
    //
    // Instead put A back on the signals we restored on uninstall. absl's table
    // still chains those to what was there before absl's last install, so the
    // chain is the same as after that install. Signals that someone else now
    // owns are left alone, exactly as UninstallSignalAction leaves them. The
    // FailureSignalHandlerOptions of absl's last install stay in effect.
    ReinstallAbslSignalActions();
    is_failure_signal_handler_installed_ = true;
    return;
  }
#endif
  absl::FailureSignalHandlerOptions options;
  options.call_previous_handler = call_previous_handler;
  options.writerfn = WriteFailureMessage;
#ifndef _WIN32
  // Record what each disposition was before absl overwrites it, so that
  // UninstallSignalAction can restore it rather than resetting to SIG_DFL.
  saved_signal_actions_.clear();
  for (int signal_num : kFailureSignals) {
    SavedSignalAction entry;
    entry.signal_num = signal_num;
    memset(&entry.previous, 0, sizeof(entry.previous));
    memset(&entry.installed, 0, sizeof(entry.installed));
    RAY_CHECK(sigaction(signal_num, NULL, &entry.previous) == 0);
    saved_signal_actions_.push_back(entry);
  }
#endif
  absl::InstallFailureSignalHandler(options);
#ifndef _WIN32
  // And record what absl put there, so uninstall can tell "still ours" from
  // "somebody installed over us afterwards".
  for (auto &entry : saved_signal_actions_) {
    memset(&entry.installed, 0, sizeof(entry.installed));
    RAY_CHECK(sigaction(entry.signal_num, NULL, &entry.installed) == 0);
  }
  // Remember what absl's table now chains to; see above.
  absl_signal_actions_ = saved_signal_actions_;
#endif
  is_failure_signal_handler_installed_ = true;
}

#ifndef _WIN32
void RayLog::ReinstallAbslSignalActions() {
  saved_signal_actions_.clear();
  for (const auto &entry : absl_signal_actions_) {
    struct sigaction current;
    memset(&current, 0, sizeof(current));
    RAY_CHECK(sigaction(entry.signal_num, NULL, &current) == 0);
    if (IsSameSignalAction(current, entry.installed)) {
      // absl's handler is already in place, e.g. because the handler that
      // replaced it has since uninstalled itself and restored absl's.
    } else if (IsSameSignalAction(current, entry.previous)) {
      // UninstallSignalAction restored the pre-absl disposition. absl's table
      // still chains to that same disposition, so putting its handler back
      // recreates the original chain.
      RAY_CHECK(sigaction(entry.signal_num, &entry.installed, NULL) == 0);
    } else {
      // Someone else owns the signal now. It may still forward to absl's
      // handler; either way it is not ours to replace.
      RAY_LOG(DEBUG) << "Not reinstalling handler for signal " << entry.signal_num
                     << "; it is owned by another handler.";
    }
    // Track every signal, including ones owned by someone else: if that owner
    // later uninstalls itself and puts absl's handler back, UninstallSignalAction
    // must still restore the pre-absl disposition. If the owner is still there at
    // that point, UninstallSignalAction leaves it alone as usual.
    saved_signal_actions_.push_back(entry);
  }
}
#endif

void RayLog::InstallTerminateHandler() { std::set_terminate(TerminateHandler); }

bool RayLog::IsLevelEnabled(RayLogLevel log_level) {
  return log_level >= severity_threshold_;
}

std::string RayLog::GetLogFormatPattern() { return log_format_pattern_; }

std::string RayLog::GetLoggerName() { return logger_name_; }

void RayLog::AddFatalLogCallbacks(
    const std::vector<FatalLogCallback> &expose_log_callbacks) {
  fatal_log_callbacks_.insert(fatal_log_callbacks_.end(),
                              expose_log_callbacks.begin(),
                              expose_log_callbacks.end());
}

RayLog::RayLog(const char *file_name, int line_number, RayLogLevel severity)
    : is_enabled_(severity >= severity_threshold_),
      severity_(severity),
      is_fatal_(severity == RayLogLevel::FATAL) {
  if (is_fatal_) {
#ifdef _WIN32
    int pid = _getpid();
#else
    pid_t pid = getpid();
#endif
    expose_fatal_osstream_ << absl::StrFormat("%s:%d (PID: %d, TID: %s, errno: %d (%s)):",
                                              file_name,
                                              line_number,
                                              pid,
                                              std::to_string(GetTid()),
                                              errno,
                                              strerror(errno));
  }
  if (is_enabled_) {
    if (log_format_json_) {
      if (!component_name_.empty()) {
        WithField(kLogKeyComponent, component_name_);
      }
      WithField(kLogKeyFilename, ConstBasename(file_name));
      WithField(kLogKeyLineno, line_number);
    } else {
      if (!component_name_.empty()) {
        msg_osstream_ << "(" << component_name_ << ") ";
      }
      msg_osstream_ << ConstBasename(file_name) << ":" << line_number << ": ";
    }
  }
}

bool RayLog::IsEnabled() const { return is_enabled_; }

bool RayLog::IsFatal() const { return is_fatal_; }

RayLog::~RayLog() {
  if (IsFatal()) {
    msg_osstream_ << "\n*** StackTrace Information ***\n" << ray::StackTrace();
    expose_fatal_osstream_ << "\n*** StackTrace Information ***\n" << ray::StackTrace();
    for (const auto &callback : fatal_log_callbacks_) {
      callback("RAY_FATAL_CHECK_FAILED", expose_fatal_osstream_.str());
    }
  }

  auto logger = spdlog::get(RayLog::GetLoggerName());
  if (!logger) {
    logger = DefaultStdErrLogger::Instance().GetDefaultLogger();
  }
  // NOTE(lingxuan.zlx): See more fmt by visiting https://github.com/fmtlib/fmt.
  if (log_format_json_) {
    logger->log(GetMappedSeverity(severity_),
                /*fmt*/ R"(,"{}":"{}"{})",
                kLogKeyMessage,
                json_escape_string(msg_osstream_.str()),
                context_osstream_.str());
  } else {
    logger->log(GetMappedSeverity(severity_),
                /*fmt*/ "{}{}",
                msg_osstream_.str(),
                context_osstream_.str());
  }
  logger->flush();

  if (severity_ == RayLogLevel::FATAL) {
    std::_Exit(EXIT_FAILURE);
  }
}

template <>
RayLog &RayLog::WithFieldJsonFormat<std::string>(std::string_view key,
                                                 const std::string &value) {
  context_osstream_ << ",\"" << key << "\":\"" << json_escape_string(value) << "\"";
  return *this;
}

template <>
RayLog &RayLog::WithFieldJsonFormat<int>(std::string_view key, const int &value) {
  context_osstream_ << ",\"" << key << "\":" << value;
  return *this;
}

}  // namespace ray
