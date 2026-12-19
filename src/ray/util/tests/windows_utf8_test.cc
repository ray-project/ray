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

#include <gtest/gtest.h>

#include <cstdlib>
#include <string>

namespace ray {

#ifdef _WIN32

// "C:\to<U+03A9>\python.exe". The UTF-8 form is split into separate literals so the
// hex escape for 0xA9 can't absorb the characters after it.
constexpr char kUtf8Path[] =
    "C:\\to\xCE\xA9"
    "\\python.exe";
constexpr wchar_t kWidePath[] = L"C:\\to\u03A9\\python.exe";

TEST(WindowsUtf8Test, EmptyStrings) {
  EXPECT_EQ(Utf8ToWide(""), L"");
  EXPECT_EQ(WideToUtf8(L""), "");
}

TEST(WindowsUtf8Test, AsciiRoundTrip) {
  EXPECT_EQ(Utf8ToWide("C:\\Python\\python.exe"), L"C:\\Python\\python.exe");
  EXPECT_EQ(WideToUtf8(L"C:\\Python\\python.exe"), "C:\\Python\\python.exe");
}

TEST(WindowsUtf8Test, NonAsciiPathRoundTrip) {
  EXPECT_EQ(Utf8ToWide(kUtf8Path), kWidePath);
  EXPECT_EQ(WideToUtf8(kWidePath), kUtf8Path);
}

TEST(WindowsUtf8Test, CharacterOutsideBmpUsesSurrogatePair) {
  // U+1F600 is 4 bytes in UTF-8 and a surrogate pair in UTF-16.
  const std::string utf8 = "\xF0\x9F\x98\x80";
  const std::wstring wide = L"\xD83D\xDE00";
  EXPECT_EQ(Utf8ToWide(utf8), wide);
  EXPECT_EQ(WideToUtf8(wide), utf8);
}

TEST(WindowsUtf8Test, InvalidUtf8BecomesReplacementCharacter) {
  // 0xFF never appears in valid UTF-8.
  const std::string invalid = std::string("a") + '\xFF' + 'b';
  EXPECT_EQ(Utf8ToWide(invalid), L"a\uFFFDb");
}

TEST(WindowsUtf8Test, StringWithEmbeddedNul) {
  const std::string utf8("a\0b", 3);
  const std::wstring wide(L"a\0b", 3);
  EXPECT_EQ(Utf8ToWide(utf8), wide);
  EXPECT_EQ(WideToUtf8(wide), utf8);
}

TEST(WindowsUtf8Test, ReplaceArgvMatchesCrtArgvForAsciiArguments) {
  // The test binary's own command line is ASCII, so the UTF-8 argv must hold the
  // same strings as the CRT's argv.
  int argc = __argc;
  char **argv = __argv;
  Utf8CommandLineArgs utf8_args;
  utf8_args.ReplaceArgv(&argc, &argv);
  ASSERT_EQ(argc, __argc);
  ASSERT_NE(argv, __argv);
  for (int i = 0; i < argc; ++i) {
    EXPECT_STREQ(argv[i], __argv[i]);
  }
  EXPECT_EQ(argv[argc], nullptr);
}

TEST(WindowsUtf8Test, ReplaceArgvKeepsArgvWhenCountDiffers) {
  char arg0[] = "only-one-arg";
  char *original[] = {arg0, nullptr};
  // Claim a count that the real command line can't match.
  int argc = __argc + 1;
  char **argv = original;
  Utf8CommandLineArgs utf8_args;
  utf8_args.ReplaceArgv(&argc, &argv);
  EXPECT_EQ(argc, __argc + 1);
  EXPECT_EQ(argv, original);
}

#else  // !_WIN32

TEST(WindowsUtf8Test, ReplaceArgvIsNoOpOffWindows) {
  char arg0[] = "prog";
  char arg1[] = "--flag=C:\\to\xCE\xA9";
  char *original[] = {arg0, arg1, nullptr};
  int argc = 2;
  char **argv = original;
  Utf8CommandLineArgs utf8_args;
  utf8_args.ReplaceArgv(&argc, &argv);
  EXPECT_EQ(argc, 2);
  EXPECT_EQ(argv, original);
}

#endif  // _WIN32

}  // namespace ray
