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

#pragma once

#include <string>
#include <string_view>
#include <vector>

namespace ray {

#ifdef _WIN32
/// Converts a UTF-8 string to UTF-16, for passing to the Windows "W" APIs.
/// Invalid UTF-8 sequences are replaced with U+FFFD.
std::wstring Utf8ToWide(std::string_view utf8);

/// Converts a UTF-16 string from the Windows "W" APIs to UTF-8.
/// Unpaired surrogates are replaced with U+FFFD.
std::string WideToUtf8(std::wstring_view wide);
#endif  // _WIN32

/// Re-encodes the process's command-line arguments as UTF-8.
///
/// On Windows, main() receives argv in the system ANSI code page, which silently
/// replaces characters the code page can't represent. With code page 1252, for
/// example, U+03A9 (Omega) becomes 'O', so the path C:\to<Omega>\python.exe arrives
/// as C:\toO\python.exe: a different, usually missing, file. ReplaceArgv() rebuilds
/// the arguments from GetCommandLineW() instead, which matches the UTF-8 that the
/// rest of Ray expects. On other platforms argv already holds the bytes the caller
/// passed, and ReplaceArgv() leaves it unchanged.
///
/// This object owns the new argument strings, so it must outlive every use of the
/// replaced argv. Declare it at the top of main().
class Utf8CommandLineArgs {
 public:
  /// Points *argv at UTF-8 copies of the command-line arguments. Leaves *argc and
  /// *argv unchanged on non-Windows platforms, and if the wide command line doesn't
  /// split into *argc arguments.
  void ReplaceArgv(int *argc, char ***argv);

 private:
  std::vector<std::string> args_;
  std::vector<char *> argv_;
};

}  // namespace ray
