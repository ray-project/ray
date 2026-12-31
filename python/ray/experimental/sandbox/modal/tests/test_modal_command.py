"""Tests for the argv validation every exec and readiness probe goes through."""

import sys

import pytest

from ray.experimental.sandbox.modal._command import ARG_MAX_BYTES, validate_exec_args
from ray.experimental.sandbox.modal.exception import InvalidError


@pytest.mark.parametrize("args", ["echo hi", b"echo hi"])
def test_one_string_is_refused_rather_than_split_into_characters(args):
    """A str is a sequence of one-character strings, so "echo hi" was accepted
    and would have run `e` with arguments `c`, `h`, `o`, ...; bytes iterated as
    ints and drew a message about an int."""
    with pytest.raises(InvalidError, match="separate arguments"):
        validate_exec_args(args)


@pytest.mark.parametrize(
    "args,message",
    [
        ((), "No command"),
        (["echo", 1], "must be strings, got int"),
        (["x" * (ARG_MAX_BYTES + 1)], "exceeds"),
    ],
)
def test_an_unusable_argv_is_refused(args, message):
    with pytest.raises(InvalidError, match=message):
        validate_exec_args(args)


@pytest.mark.parametrize("args", [("echo", "hi"), ["ls"], ["printf", "café"]])
def test_a_sequence_of_strings_is_accepted(args):
    validate_exec_args(args)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", __file__]))
