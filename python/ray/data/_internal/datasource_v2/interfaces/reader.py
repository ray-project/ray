import functools
from abc import ABC, abstractmethod
from typing import Any, Callable, Generic, Iterator

import pyarrow as pa

from ray.data._internal.datasource_v2 import InputSplit
from ray.data._internal.object_extensions.arrow import raise_on_pickle_object_schema
from ray.data._internal.untrusted_unpickling import (
    forbid_untrusted_unpickling,
    guard_iterator,
)
from ray.util.annotations import DeveloperAPI


@DeveloperAPI
class Reader(ABC, Generic[InputSplit]):
    """Abstract base class for reading data from input buckets.

    Readers execute on workers to actually read data. They receive an InputSplit
    (e.g., FileManifest for file-based sources) and yield Arrow tables. A reader
    for a format that pyarrow can't type, such as ``read_json(lines=True)``, may
    yield pandas DataFrames instead; a task's blocks must all be one type.

    The Reader is created by Scanner.create_reader() and is configured with all
    pushdown optimizations (columns, predicates, limits) that were applied.

    Every subclass's ``read`` is guarded automatically: it runs with unpickling
    forbidden, and any block it yields with a pickled-object column is refused.
    Add your own check only for a table whose values you read without yielding.
    """

    # Set to ``True`` only by a reader that builds object columns from Python
    # values it decoded itself, as WebDataset does. Its ``read`` then lets
    # pickled-object columns through.
    emits_python_objects: bool = False

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        # Wrap the ``read`` this class defines, if any; an inherited one is
        # already wrapped.
        read = cls.__dict__.get("read")
        if read is not None:
            cls.read = _guarded(read)

    @abstractmethod
    def read(self, input_split: InputSplit) -> Iterator[pa.Table]:
        """Read data from the input bucket and yield Arrow tables.

        A reader may yield pandas DataFrames instead, which are never converted
        to Arrow and so aren't checked for pickled-object columns.

        This method is called on workers to perform the actual read operation.
        It should respect all pushdowns configured on this reader.

        Implement this directly when ``FileReader`` does not decode your
        format or the source is not files at all. Your implementation should:

            1. Open each entry of ``input_split`` and decode it.
            2. Apply every pushdown this reader was configured with.
            3. Yield each table. Reads run with unpickling forbidden; don't
               unpickle external bytes yourself.

        Args:
            input_split: Work unit describing what data to read.

        Returns:
            Iterator[pa.Table]: Iterator of PyArrow Tables containing the read data.
        """
        ...


def _guarded(
    read: Callable[..., Iterator[pa.Table]],
) -> Callable[..., Iterator[pa.Table]]:
    """Wrap a reader's ``read`` so it runs guarded and its blocks are checked."""

    @functools.wraps(read)
    def guarded_read(self: Reader, input_split: InputSplit) -> Iterator[pa.Table]:
        blocks = guard_iterator(lambda: read(self, input_split))
        if self.emits_python_objects:
            return blocks
        return _refuse_pickled_object_blocks(blocks)

    return guarded_read


def _refuse_pickled_object_blocks(blocks: Iterator[pa.Table]) -> Iterator[pa.Table]:
    for block in blocks:
        if isinstance(block, (pa.Table, pa.RecordBatch)):
            # The consumer runs unguarded between yields, so set the flag the
            # check reads.
            with forbid_untrusted_unpickling():
                raise_on_pickle_object_schema(block.schema)
        yield block
