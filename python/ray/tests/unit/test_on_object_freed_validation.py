import sys

import pytest

import ray


class SyncDef:
    def __on_object_freed__(self, object_id):
        pass


class AsyncDef:
    async def __on_object_freed__(self, object_id):
        pass


class ExtraOptionalArg:
    def __on_object_freed__(self, object_id, extra=None):
        pass


class VarArgs:
    def __on_object_freed__(self, *args):
        pass


class StaticHook:
    @staticmethod
    def __on_object_freed__(object_id):
        pass


class ClassHook:
    @classmethod
    def __on_object_freed__(cls, object_id):
        pass


@pytest.mark.parametrize(
    "cls", [SyncDef, AsyncDef, ExtraOptionalArg, VarArgs, StaticHook, ClassHook]
)
def test_valid_hook_signatures_accepted(cls):
    ray.remote(cls)


class NoArg:
    def __on_object_freed__(self):
        pass


class TwoArgs:
    def __on_object_freed__(self, object_id, other):
        pass


class KeywordOnlyArg:
    def __on_object_freed__(self, *, object_id):
        pass


class StaticNoArg:
    @staticmethod
    def __on_object_freed__():
        pass


class Generator:
    def __on_object_freed__(self, object_id):
        yield object_id


class AsyncGenerator:
    async def __on_object_freed__(self, object_id):
        yield object_id


class NotAMethod:
    __on_object_freed__ = None


@pytest.mark.parametrize(
    "cls, match",
    [
        (NoArg, "callable with one argument"),
        (TwoArgs, "callable with one argument"),
        (KeywordOnlyArg, "callable with one argument"),
        (StaticNoArg, "callable with one argument"),
        (Generator, "can't be a generator"),
        (AsyncGenerator, "can't be a generator"),
        (NotAMethod, "must be a method"),
    ],
)
def test_invalid_hook_rejected(cls, match):
    with pytest.raises(TypeError, match=match):
        ray.remote(cls)


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
