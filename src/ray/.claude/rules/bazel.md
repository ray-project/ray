---
paths:
  - "**/BUILD.bazel"
---
- `ray_cc_test` already links `gtest` and `gtest_main` through `ray_gtest_main`, so don't add them to its `deps`. Set `use_ray_gtest_main = False` only to replace `ray_gtest_main`'s logic.
