import time

import pytest

import ray
from ray.data.exceptions import ExecutionTimeoutError
from ray.data.tests.conftest import *  # noqa
from ray.tests.conftest import *  # noqa

# These use `ray_start_regular` rather than the shared cluster: a UDF blocked
# forever keeps holding its CPU after the execution fails, which would starve
# whichever test ran next.


def test_execution_timeout_fails_a_long_execution(ray_start_regular):
    # Defined in the test so Ray pickles it by value. A module-level function
    # is pickled by reference, and the worker can't import this test module.
    def hang(row):
        time.sleep(10**6)
        return row

    ds = ray.data.range(1).map(hang)
    ds.context.execution_timeout_s = 2
    start = time.perf_counter()
    with pytest.raises(
        ExecutionTimeoutError,
        match=r"(?s)execution_timeout_s.*Operators still running:.*Map\(hang\)",
    ):
        ds.take_all()
    assert time.perf_counter() - start < 60


def test_execution_timeout_lets_a_short_execution_finish(ray_start_regular):
    ds = ray.data.range(10).map(lambda row: row)
    ds.context.execution_timeout_s = 60
    assert sorted(row["id"] for row in ds.take_all()) == list(range(10))


def test_execution_timeout_rejects_zero(ray_start_regular):
    ds = ray.data.range(10).map(lambda row: row)
    ds.context.execution_timeout_s = 0
    with pytest.raises(ValueError, match="execution_timeout_s must be positive"):
        ds.take_all()


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
