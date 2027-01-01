from typing import TYPE_CHECKING, Dict, List, Optional, Tuple, TypeVar, Union

import numpy as np

from ray.data._internal.delegating_block_builder import DelegatingBlockBuilder
from ray.data._internal.planner.exchange.interfaces import ExchangeTaskSpec
from ray.data._internal.progress.progress_bar import ProgressBar
from ray.data._internal.remote_fn import cached_remote_fn
from ray.data._internal.table_block import TableBlockAccessor
from ray.data._internal.util import NULL_SENTINEL
from ray.data.block import Block, BlockAccessor, BlockExecStats
from ray.types import ObjectRef

T = TypeVar("T")

if TYPE_CHECKING:
    import pyarrow

    from ray.data.block import BlockMetadataWithSchema


class SortKey:
    """SortKey class to convert between different sort args formats."""

    def __init__(
        self,
        key: Optional[Union[str, List[str]]] = None,
        descending: Union[bool, List[bool]] = False,
        boundaries: Optional[List[T]] = None,
    ):
        if key is None:
            key = []
        if isinstance(key, str):
            key = [key]
        if not (isinstance(key, list) and all(isinstance(k, str) for k in key)):
            raise ValueError(
                f"Key must be a string or a list of strings, but got {key}."
            )
        if isinstance(descending, bool):
            descending = [descending for _ in key]
        elif isinstance(descending, list):
            if len(descending) != len(key):
                raise ValueError(
                    "Length of `descending` does not match the length of the key."
                )
        self._columns = key
        self._descending = descending
        if boundaries:
            for item in boundaries:
                if not isinstance(item, (int, float)):
                    raise ValueError(
                        "The type of items in boundaries must be int or float."
                    )
            boundaries = list(set(boundaries))
            boundaries.sort()
        self._boundaries = boundaries

    def get_columns(self) -> List[str]:
        return self._columns

    def get_descending(self) -> List[bool]:
        return self._descending

    def to_arrow_sort_args(self) -> List[Tuple[str, str]]:
        return [
            (key, "descending" if desc else "ascending")
            for key, desc in zip(self._columns, self._descending)
        ]

    def to_pandas_sort_args(self) -> Tuple[List[str], List[bool]]:
        return self._columns, [not desc for desc in self._descending]

    def validate_schema(self, schema: Optional[Union[type, "pyarrow.lib.Schema"]]):
        """Check the key function is valid on the given schema."""
        if schema is None:
            # Dataset is empty/cleared, validation not possible.
            return

        if self._columns and len(schema.names) > 0:
            schema_names_set = set(schema.names)
            for column in self._columns:
                if column not in schema_names_set:
                    raise ValueError(
                        f"You specified the column '{column}', but there's no such "
                        "column in the dataset. The dataset has columns: "
                        f"{schema.names}"
                    )

    @property
    def boundaries(self):
        return self._boundaries


class SortTaskSpec(ExchangeTaskSpec):
    """The implementation for distributed sort tasks.

    The algorithm is similar to [External Merge Sort]
    (https://en.wikipedia.org/wiki/External_sorting).
    Sorting is done in 3 steps: sampling, sorting individual blocks, and
    merging sorted blocks.

    Sampling (`sample_boundaries`): we get a number of sample items from each block,
    sort them, and use them to compute boundaries that would partition all items into
    approximately equal ranges.

    Sorting (`map`): each block is sorted locally, then partitioned into smaller
    blocks according to the boundaries. Each partitioned block is passed to a merge
    task.

    Merging (`reduce`): a merge task would receive a block from every worker that
    consists of items in a certain range. It then merges the sorted blocks into one
    sorted block and becomes part of the new, sorted block.
    """

    SORT_SAMPLE_SUB_PROGRESS_BAR_NAME = "Sort Sample"
    # Target number of sample rows per output partition. The total sample
    # budget is divided evenly across input blocks.
    SORT_SAMPLE_POINTS_PER_PARTITION = 10

    def __init__(
        self,
        boundaries: List[T],
        sort_key: SortKey,
    ):
        super().__init__(
            map_args=[boundaries, sort_key],
            reduce_args=[sort_key],
        )

    @staticmethod
    def map(
        idx: int,
        block: Block,
        output_num_blocks: int,
        boundaries: List[T],
        sort_key: SortKey,
    ) -> List[Union[Block, "BlockMetadataWithSchema"]]:
        stats = BlockExecStats.builder()
        accessor = BlockAccessor.for_block(block)
        out = accessor.sort_and_partition(boundaries, sort_key)
        from ray.data.block import BlockMetadataWithSchema

        meta_with_schema = BlockMetadataWithSchema.from_block(
            block, block_exec_stats=stats.build()
        )
        return out + [meta_with_schema]

    @staticmethod
    def reduce(
        sort_key: SortKey,
        *mapper_outputs: List[Block],
        partial_reduce: bool = False,
    ) -> Tuple[Block, "BlockMetadataWithSchema"]:
        normalized_blocks = TableBlockAccessor.normalize_block_types(
            mapper_outputs,
            target_block_type=None,
        )
        blocks, meta_with_schema = BlockAccessor.for_block(
            normalized_blocks[0]
        ).merge_sorted_blocks(normalized_blocks, sort_key)
        return blocks, meta_with_schema

    @staticmethod
    def sample_boundaries(
        blocks: List[ObjectRef[Block]],
        sort_key: SortKey,
        num_reducers: int,
        sample_bar: Optional[ProgressBar] = None,
        label_selector: Optional[Dict[str, str]] = None,
    ) -> List[T]:
        """Return (num_reducers - 1) items in ascending order from the blocks that
        partition the domain into ranges with approximately equally many elements.
        Each boundary item is a tuple of a form (col1_value, col2_value, ...).
        """
        n_samples = int(
            num_reducers * SortTaskSpec.SORT_SAMPLE_POINTS_PER_PARTITION / len(blocks)
        )

        sample_block = cached_remote_fn(_sample_block)
        if label_selector:
            sample_block = sample_block.options(label_selector=label_selector)

        sample_results = [
            sample_block.remote(block, n_samples, sort_key) for block in blocks
        ]
        if sample_bar is None:
            sample_bar = ProgressBar(
                SortTaskSpec.SORT_SAMPLE_SUB_PROGRESS_BAR_NAME,
                len(blocks) * n_samples,
                unit="rows",
            )
        # TODO(zhilong): Update sort sample bar before finished.
        samples = sample_bar.fetch_until_complete(sample_results)
        del sample_results
        return SortTaskSpec.get_boundaries_from_samples(samples, sort_key, num_reducers)

    @staticmethod
    def get_boundaries_from_samples(
        samples: List[Block],
        sort_key: SortKey,
        num_reducers: int,
    ) -> List[T]:
        """Compute range boundaries from already-materialized sample blocks.

        This is split from :meth:`sample_boundaries` so streaming shuffle
        operators can schedule sampling as part of their own task lifecycle and
        reuse the same boundary calculation as the legacy sort implementation.
        """
        columns = sort_key.get_columns()
        samples = [s for s in samples if len(s) > 0]
        # The dataset is empty
        if len(samples) == 0:
            return [None] * (num_reducers - 1)

        # Pool the per-block samples into a single block and project its key
        # columns to NumPy for the boundary extraction below.
        builder = DelegatingBlockBuilder()
        for sample in samples:
            builder.add_block(sample)
        samples_table = builder.build()
        samples_dict = BlockAccessor.for_block(samples_table).to_numpy(columns=columns)
        sample_columns = tuple(samples_dict.values())
        descending = sort_key.get_descending()

        # Keep the samples columnar for native numeric sorts, materializing only
        # the chosen boundaries. Non-numeric samples, and numeric samples with
        # nulls or NaNs, are handled below.
        if (
            sample_columns
            and len(sample_columns) == len(descending)
            and all(
                col.ndim == 1
                and (
                    col.dtype.kind in "biu"
                    or (col.dtype.kind == "f" and not np.isnan(col).any())
                )
                for col in sample_columns
            )
        ):
            # Complement integers to reverse their order without overflow.
            sort_columns = [
                col if not desc else (-col if col.dtype.kind == "f" else ~col)
                for col, desc in zip(sample_columns, descending)
            ]
            # lexsort is stable and uses its last key as the primary key.
            order = np.lexsort(sort_columns[::-1])
            return [
                tuple(col[i] for col in sample_columns)
                for i in order[_boundary_indices(len(order), num_reducers)]
            ]

        # For samples without nulls or NaNs, sort natively in Arrow instead of
        # transposing them to a list of Python tuples and calling ``list.sort``
        # once per key. Arrow orders strings/binary by code point / byte order
        # and all other types by value, exactly matching the Python sort, so this
        # is a pure speedup: it avoids the O(num_keys * n log n) Python-level
        # comparisons of the fallback below. Samples with nulls or NaNs keep the
        # fallback, because their ordering (nulls first for descending keys, NaN
        # treated as null) differs from Arrow's null-last placement.
        import pyarrow as pa
        import pyarrow.compute as pac

        samples_arrow = BlockAccessor.for_block(samples_table).to_arrow()

        def _has_null_or_nan(column_name: str) -> bool:
            column = samples_arrow[column_name]
            if column.null_count > 0:
                return True
            column_type = column.type
            if pa.types.is_dictionary(column_type):
                # ``is_floating`` is False for a dictionary type, so NaN in a
                # dictionary-encoded float column would be missed and Arrow
                # would order it differently from the Python fallback (which
                # treats NaN as null). NaN values live in the dictionary (the
                # unique values), so only those need inspecting.
                if not pa.types.is_floating(column_type.value_type):
                    return False
                return any(
                    pac.any(pac.is_nan(chunk.dictionary)).as_py()
                    for chunk in column.chunks
                )
            return pa.types.is_floating(column_type) and bool(
                pac.any(pac.is_nan(column)).as_py()
            )

        if not any(_has_null_or_nan(col) for col in columns):
            try:
                order = pac.sort_indices(
                    samples_arrow, sort_keys=sort_key.to_arrow_sort_args()
                ).to_numpy()
                return [
                    tuple(col[i] for col in sample_columns)
                    for i in order[_boundary_indices(len(order), num_reducers)]
                ]
            except pa.ArrowException:
                # Arrow can't sort this key (e.g. nested or extension types);
                # fall through to the Python sort below instead of crashing.
                pass

        # This zip does the transposition from list of column values to list of tuples.
        samples_list = list(zip(*sample_columns))

        def is_na(x):
            # Check if x is None or NaN. Type casting to np.array first to avoid
            # isnan failing on strings and other types.
            if x is None:
                return True
            x = np.asarray(x)
            if np.issubdtype(x.dtype, np.number):
                return np.isnan(x)
            return False

        # To allow multi-directional sort, we utilize Python's stable sort: we
        # sort several times with different directions. We do this in reverse, so
        # that the last key we sort by is the primary sort key passed by the user.
        for i, desc in list(enumerate(descending))[::-1]:
            # Sort the list, but Nones should be NULL_SENTINEL to ensure safe sorting.
            samples_list.sort(
                key=lambda sample: NULL_SENTINEL if is_na(sample[i]) else sample[i],
                reverse=desc,
            )

        return [
            samples_list[i] for i in _boundary_indices(len(samples_list), num_reducers)
        ]


def _boundary_indices(num_samples: int, num_reducers: int) -> List[int]:
    # Keep the quantile calculation shared and exclude the two endpoints.
    return [
        int(q * (num_samples - 1)) for q in np.linspace(0, 1, num_reducers + 1)[1:-1]
    ]


def _sample_block(block: Block, n_samples: int, sort_key: SortKey) -> Block:
    return BlockAccessor.for_block(block).sample(n_samples, sort_key)
