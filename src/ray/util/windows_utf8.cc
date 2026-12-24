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

#include "ray/util/windows_utf8.h"

#ifdef _WIN32
#include <windows.h>
// shellapi.h must come after windows.h.
#include <shellapi.h>

#include <climits>

#include "ray/util/logging.h"
#endif  // _WIN32

#include <string>
#include <string_view>

namespace ray {

#ifdef _WIN32

std::wstring Utf8ToWide(std::string_view utf8) {
  if (utf8.empty()) {
    return std::wstring();
  }
  RAY_CHECK_LE(utf8.size(), static_cast<size_t>(INT_MAX));
  const int utf8_len = static_cast<int>(utf8.size());
  const int wide_len = MultiByteToWideChar(CP_UTF8, 0, utf8.data(), utf8_len, nullptr, 0);
  RAY_CHECK_GT(wide_len, 0) << "MultiByteToWideChar failed with error " << GetLastError();
  std::wstring wide(static_cast<size_t>(wide_len), L'\0');
  MultiByteToWideChar(CP_UTF8, 0, utf8.data(), utf8_len, wide.data(), wide_len);
  return wide;
}

std::string WideToUtf8(std::wstring_view wide) {
  if (wide.empty()) {
    return std::string();
  }
  RAY_CHECK_LE(wide.size(), static_cast<size_t>(INT_MAX));
  const int wide_len = static_cast<int>(wide.size());
  const int utf8_len = WideCharToMultiByte(
      CP_UTF8, 0, wide.data(), wide_len, nullptr, 0, nullptr, nullptr);
  RAY_CHECK_GT(utf8_len, 0) << "WideCharToMultiByte failed with error " << GetLastError();
  std::string utf8(static_cast<size_t>(utf8_len), '\0');
  WideCharToMultiByte(
      CP_UTF8, 0, wide.data(), wide_len, utf8.data(), utf8_len, nullptr, nullptr);
  return utf8;
}

void Utf8CommandLineArgs::ReplaceArgv(int *argc, char ***argv) {
  int wide_argc = 0;
  wchar_t **wide_argv = CommandLineToArgvW(GetCommandLineW(), &wide_argc);
  if (wide_argv == nullptr) {
    return;
  }
  // CommandLineToArgvW and the CRT split command lines slightly differently in rare
  // cases (such as "" inside a quoted argument). If they disagree on the count, the
  // arguments don't line up, so keep the CRT's argv rather than guess.
  if (wide_argc != *argc) {
    LocalFree(wide_argv);
    return;
  }
  args_.clear();
  args_.reserve(static_cast<size_t>(wide_argc));
  for (int i = 0; i < wide_argc; ++i) {
    args_.push_back(WideToUtf8(wide_argv[i]));
  }
  LocalFree(wide_argv);

  argv_.clear();
  argv_.reserve(args_.size() + 1);
  for (std::string &arg : args_) {
    argv_.push_back(arg.data());
  }
  argv_.push_back(nullptr);
  *argv = argv_.data();
}

#else  // !_WIN32

void Utf8CommandLineArgs::ReplaceArgv(int * /*argc*/, char *** /*argv*/) {}

#endif  // _WIN32

}  // namespace ray
