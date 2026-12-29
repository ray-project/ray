from abc import ABC, abstractmethod
from typing import Generic, Iterator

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

    Ray Data calls ``read`` through :meth:`guarded_read`, which runs it with
    unpickling forbidden and refuses any block it yields with a pickled-object
    column. Add your own check only for a table whose values you read without
    yielding.
    """

    def guarded_read(self, input_split: InputSplit) -> Iterator[pa.Table]:
        """Run ``read`` with unpickling forbidden and check each block.

        Ray Data reads through this, never ``read`` directly. Don't override it.

        Args:
            input_split: Work unit describing what data to read.

        Returns:
            Iterator[pa.Table]: The blocks ``read`` yields.
        """
        blocks = guard_iterator(lambda: self.read(input_split))
        if isinstance(self, EmitsPythonObjects) and self.emits_python_objects():
            return blocks
        return _refuse_pickled_object_blocks(blocks)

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


@DeveloperAPI
class EmitsPythonObjects(ABC):
    """Mixin for readers that build object columns from Python values they
    decoded themselves, as WebDataset does.

    ``Reader.guarded_read`` lets such a reader's pickled-object columns
    through. Never mix this in to pass through object columns that came from
    the source's bytes: unpickling those runs arbitrary code.
    """

    @abstractmethod
    def emits_python_objects(self) -> bool:
        """Whether this reader, as configured, can yield object columns it built.

        Returns:
            ``True`` to let this reader's pickled-object columns through.
        """
        ...


def _refuse_pickled_object_blocks(blocks: Iterator[pa.Table]) -> Iterator[pa.Table]:
    for block in blocks:
        if isinstance(block, (pa.Table, pa.RecordBatch)):
            # The consumer runs unguarded between yields, so set the flag the
            # check reads.
            with forbid_untrusted_unpickling():
                raise_on_pickle_object_schema(block.schema)
        yield block
