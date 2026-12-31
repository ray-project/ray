import itertools
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Tuple,
    TypeVar,
    Union,
)

from ray._common.utils import env_integer
from ray.data._internal.block_batching.block_batching import batch_blocks
from ray.data._internal.execution.interfaces.task_context import (
    RerunPolicy,
    TaskContext,
)
from ray.data._internal.output_buffer import BlockOutputBuffer, OutputBlockSizeOption
from ray.data._internal.serialization_diagnostics import (
    SERIALIZATION_ERROR_TYPES,
    attach_stage_context_if_serialization_error,
)
from ray.data.block import (
    BatchFormat,
    Block,
    BlockAccessor,
    BlockStatsOverride,
    CustomOpStats,
    DataBatch,
)

_DEFAULT_BATCH_SIZE_BYTES: int = env_integer(
    "RAY_DATA_DEFAULT_BATCH_SIZE_BYTES", 16 * 1024 * 1024  # 16 MiB
)

# Allowed input/output data types for a MapTransformFn.
Row = Dict[str, Any]
MapTransformFnData = Union[Block, Row, DataBatch]


class CustomOpStatsReporter:
    """Per-task reporter that carries transforms' :class:`CustomOpStats`.

    ``_map_task`` creates one per task and threads it into the transform chain.
    Each producing transform calls ``op_stats_reporter.report(stats)`` once,
    before yielding output blocks, to append its :class:`CustomOpStats` to the
    reporter. Fused transforms each contribute one entry, so the reporter holds a
    list. ``_map_task`` reads :meth:`get_stats` after each output block and stamps
    the list onto the block metadata as part of ``TaskExecWorkerStats``

    A :class:`BlockStatsOverride` is per block instead: it describes the next
    block the task yields, so the reporter holds it in a one-shot slot that
    ``_map_task`` empties (:meth:`pop_block_stats_override`) as each block
    leaves the transform chain, and stamps it on that block's metadata only. ``MapTransformer``
    lets only the last transform of the task, with block shaping disabled,
    report one (see ``_reject_block_stats_override``).
    """

    def __init__(self) -> None:
        self._stats: List[CustomOpStats] = []
        self._pending_block_stats_override: Optional[BlockStatsOverride] = None

    def report(self, stats: CustomOpStats) -> None:
        """Record a producing transform's stats: a ``BlockStatsOverride``
        applies to the next block the task yields, anything else to the task."""
        if not isinstance(stats, BlockStatsOverride):
            self._stats.append(stats)
            return
        if self._pending_block_stats_override is not None:
            raise RuntimeError(
                "A BlockStatsOverride was reported twice before a block was "
                "yielded. Report it immediately before yielding the block it "
                "describes, from the last transform of the task."
            )
        self._pending_block_stats_override = stats

    def get_stats(self) -> List[CustomOpStats]:
        """Return all reported per-task CustomOpStats (empty if none were
        reported)."""
        return self._stats

    def pop_block_stats_override(self) -> Optional[BlockStatsOverride]:
        """Take the override reported for the block just yielded, if any."""
        override = self._pending_block_stats_override
        self._pending_block_stats_override = None
        return override

    def clear(self) -> None:
        """Drop any reported stats (called before each task attempt)."""
        self._stats = []
        self._pending_block_stats_override = None


# Narrow callback handed to producing transforms to report per-task
# :class:`CustomOpStats`, or a per-block :class:`BlockStatsOverride`.
CustomOpStatsReportFn = Callable[[CustomOpStats], None]


def _noop_report_custom_op_stats(stats: CustomOpStats) -> None:
    """Stateless default report callback for callers that don't collect stats."""


def _reject_block_stats_override(
    report_custom_op_stats: CustomOpStatsReportFn, transform_fn: "MapTransformFn"
) -> CustomOpStatsReportFn:
    """Wrap ``report_custom_op_stats`` for a transform that may not report a
    ``BlockStatsOverride``: it isn't the last transform of the task, or it
    reshapes its output. Per-task stats pass through unchanged."""

    def report(stats: CustomOpStats) -> None:
        if isinstance(stats, BlockStatsOverride):
            raise RuntimeError(
                f"{transform_fn!r} reported a BlockStatsOverride, but only the "
                "last transform of a task with block shaping disabled may: any "
                "other transform's blocks can be split or merged before they "
                "leave the task, which would put the override on another block."
            )
        report_custom_op_stats(stats)

    return report


IN = TypeVar("IN")
OUT = TypeVar("OUT")
# A transform callable accepts either ``(data, ctx)`` or, when it reports
# CustomOpStats, ``(data, ctx, report_custom_op_stats)``.
MapTransformCallable = Union[
    Callable[[Iterable[IN], TaskContext], Iterable[OUT]],
    Callable[[Iterable[IN], TaskContext, CustomOpStatsReportFn], Iterable[OUT]],
]


class MapTransformFnDataType(Enum):
    """An enum that represents the input/output data type of a MapTransformFn."""

    Block = 0
    Row = 1
    Batch = 2


class MapTransformFn(ABC):
    """Represents a single transform function in a MapTransformer."""

    def __init__(
        self,
        fn: Callable,
        input_type: MapTransformFnDataType,
        *,
        output_block_size_option: Optional[OutputBlockSizeOption] = None,
        should_report_custom_op_stats: bool = False,
        name: Optional[str] = None,
    ):
        """Initialize a :class:`MapTransformFn`.

        Args:
            fn: The wrapped transform callable. Invoked with ``(data, ctx)``, or
                ``(data, ctx, report_custom_op_stats)`` when
                ``should_report_custom_op_stats=True``.
            input_type: Expected type of the input data.
            output_block_size_option: (Optional) Output block size configuration.
            should_report_custom_op_stats: If ``True``, the wrapped callable accepts a
                third ``report_custom_op_stats`` callback argument and may report
                per-task :class:`CustomOpStats`, or a per-block
                :class:`BlockStatsOverride`, to the driver. Defaults to
                ``False``, in which case the callable is invoked with
                ``(data, ctx)`` only.
            name: Optional logical operator/stage name (e.g. ``"MapBatches(f)"``)
                used for error diagnostics.
        """
        self._fn = fn
        self._input_type = input_type
        self._output_block_size_option = output_block_size_option
        self._should_report_custom_op_stats = should_report_custom_op_stats
        self._name = name

    @property
    def name(self) -> Optional[str]:
        return self._name

    @abstractmethod
    def _post_process(self, results: Iterable[MapTransformFnData]) -> Iterable[Block]:
        pass

    def _apply_transform(
        self,
        ctx: TaskContext,
        inputs: Iterable[MapTransformFnData],
        report_custom_op_stats: CustomOpStatsReportFn = _noop_report_custom_op_stats,
    ) -> Iterable[MapTransformFnData]:
        """Call the wrapped fn, passing ``report_custom_op_stats`` only if it opted in.

        Keeps the common ``(data, ctx)`` signature for the vast majority of
        transforms; only those constructed with ``should_report_custom_op_stats=True``
        receive the report callback.
        """
        if self._should_report_custom_op_stats:
            return self._fn(inputs, ctx, report_custom_op_stats)
        return self._fn(inputs, ctx)

    def _pre_process(self, blocks: Iterable[Block]) -> Iterable[MapTransformFnData]:
        return blocks

    def _shape_blocks(self, results: Iterable[MapTransformFnData]) -> Iterable[Block]:
        """Shape results into blocks using a buffer."""
        return _BlockShapingIterator(
            results,
            self._input_type,
            self._output_block_size_option,
            stage_name=self._name,
        )

    def steps(
        self,
        ctx: TaskContext,
        report_custom_op_stats: CustomOpStatsReportFn,
        stage_idx: int,
    ) -> List["Step"]:
        """This transform as a flat list of pipeline steps.

        `_pre_process` and `_post_process` are already `Iterable -> Iterable`,
        so they are the step bodies as-is; only the wrapped fn needs a closure
        to bind the task context.
        """
        name = repr(self)
        return [
            Step(
                f"{name} input prep",
                MapTransformPhase.INPUT_PREP,
                stage_idx,
                self._pre_process,
            ),
            Step(
                f"{name} body",
                MapTransformPhase.FUNCTION_BODY,
                stage_idx,
                lambda it: self._apply_transform(ctx, it, report_custom_op_stats),
            ),
            Step(
                f"{name} output build",
                MapTransformPhase.OUTPUT_BUILD,
                stage_idx,
                self._post_process,
            ),
        ]

    def __call__(
        self,
        blocks: Iterable[Block],
        ctx: TaskContext,
        report_custom_op_stats: CustomOpStatsReportFn = _noop_report_custom_op_stats,
    ) -> Iterable[Block]:
        """Compose this transform's steps and apply them to ``blocks``.

        A :class:`Step` is inert: it carries a body and the metadata a summary
        groups by, and nothing here measures it. Timing is what
        :meth:`TransformClock.chain` adds, and
        :meth:`MapTransformer.apply_transform` is the caller that asks for it.
        A caller driving one transform on its own --
        ``generate_collect_write_stats_fn``, and tests -- gets the plain
        composition instead.
        """
        data: Iterable[Any] = blocks
        for step in self.steps(ctx, report_custom_op_stats, 0):
            data = step.apply(data)
        return data

    @property
    def output_block_size_option(self):
        return self._output_block_size_option

    @property
    def passes_blocks_through(self) -> bool:
        """Whether every block this transform's function yields leaves the
        transform as is, neither split nor merged. Only such a transform, and
        only as the last of its task, may report a ``BlockStatsOverride``."""
        return False

    def override_target_max_block_size(self, target_max_block_size: Optional[int]):
        if self._output_block_size_option is not None and (
            self._output_block_size_option.disable_block_shaping
            or self._output_block_size_option.target_num_rows_per_block is not None
        ):
            raise ValueError(
                "Cannot override target_max_block_size if block shaping is disabled or target_num_rows_per_block is set"
            )
        self._output_block_size_option = OutputBlockSizeOption.of(
            target_max_block_size=target_max_block_size
        )

    @property
    def target_max_block_size(self):
        if self._output_block_size_option is None:
            return None
        else:
            return self._output_block_size_option.target_max_block_size

    @property
    def target_num_rows_per_block(self):
        if self._output_block_size_option is None:
            return None
        else:
            return self._output_block_size_option.target_num_rows_per_block


class MapTransformPhase(Enum):
    """The phases a :class:`MapTransformFn` splits its work into.

    Steps carry one of these; the summary groups their times by it.
    """

    # Turning input blocks into the batches or rows the transform consumes.
    INPUT_PREP = 0
    # A transform body, whoever wrote it: a read and a write are functions like
    # any other, so they land here beside the ones the caller passed in.
    FUNCTION_BODY = 1
    # Assembling the transform's output back into blocks.
    OUTPUT_BUILD = 2


@dataclass(frozen=True)
class Step:
    """One ``Iterable -> Iterable`` link in a map task's pipeline.

    A task's whole transform is a flat list of these. ``apply`` is the work;
    everything else is metadata the summary groups by.

    ``bucket`` is ``None`` for a step that spans more than one phase, which is
    what a row transform gets when it is timed a stage at a time rather than a
    phase at a time. A phase no step carries is reported as "not measured"
    rather than as zero, so the ``None`` here is what produces the ``None``
    there.
    """

    label: str
    bucket: Optional[MapTransformPhase]
    stage_idx: int
    apply: Callable[[Iterable[Any]], Iterable[Any]]


class _TimedStep(Iterator[Any]):
    """Times one step, inclusive of everything upstream of it.

    Deliberately does not coordinate with the other steps: it starts a clock,
    pulls, and adds the elapsed time to its own total. Because the chain is
    linear -- step ``k`` is only ever pulled by step ``k + 1`` -- all of a
    step's time lies inside its consumer's windows, so subtracting neighbouring
    totals at drain time recovers each step's own work. Doing that arithmetic
    once, over a list, is easier to follow than threading a shared cursor
    through every ``__next__``.
    """

    __slots__ = ("_apply", "_upstream", "_iter", "_elapsed")

    def __init__(
        self,
        apply: Callable[[Iterable[Any]], Iterable[Any]],
        upstream: Iterable[Any],
    ):
        self._apply = apply
        self._upstream = upstream
        self._iter: Optional[Iterator[Any]] = None
        self._elapsed = 0.0

    def __iter__(self) -> "_TimedStep":
        return self

    def __next__(self) -> Any:
        start = time.perf_counter()
        try:
            if self._iter is None:
                # Building the iterable is the step's work too, and for some
                # steps it is all of it: a write performs its whole upload here
                # and hands back a buffer. Deferring the call to the first pull
                # puts that inside the same window as the pulls, so an eagerly
                # consuming stage needs no special case.
                self._iter = iter(self._apply(self._upstream))
            return next(self._iter)
        finally:
            self._elapsed += time.perf_counter() - start

    def drain(self) -> float:
        """Return this step's inclusive time since the last drain, and reset."""
        elapsed, self._elapsed = self._elapsed, 0.0
        return elapsed


@dataclass(frozen=True)
class MapTransformPhaseTimes:
    """Seconds a task spent in its map transform chain, per output block.

    ``total_s`` is the whole chain: forming batches or rows, the stage bodies,
    and building output blocks, for every stage of a (possibly fused) chain. It
    is deliberately not the time inside the functions the caller passed in --
    that is the narrower ``function_body_s``, which ``ds.stats()`` reports on
    its own "Function body" line.

    The three phase figures decompose ``total_s`` and sum back to it, saying
    where inside the chain the time went; they are all ``None`` when the chain
    measured only its total. Each is summed over every stage, so a fused
    operator reports one figure per phase rather than one per stage.

    ``stage_s`` splits the same total the other way: one entry per stage, in
    chain order. Each entry covers that stage's own input prep, body and output
    build -- these are the same per-step numbers the phase figures group, keyed
    by stage rather than by phase, which is why both decompositions sum to
    ``total_s``. Where the phase figures say what kind of work was slow, these
    say which of the fused stages it was in.
    """

    total_s: float = 0.0
    # None, not zero, when the chain measured only its total: a consumer has to
    # be able to tell "not measured" from "measured as zero".
    input_prep_s: Optional[float] = None
    function_body_s: Optional[float] = None
    output_build_s: Optional[float] = None
    # None unless `DataContext.per_stage_map_timing` is set. An unfused chain
    # reports a single entry equal to `total_s`.
    stage_s: Optional[Tuple[float, ...]] = None


class TransformClock:
    """Per-task timing for one map transform chain.

    Must stay per task, not per :class:`MapTransformer`: an actor pool reuses
    one transformer for every task the actor runs, and
    ``max_concurrent_calls_per_actor > 1`` runs several at once, so a shared
    total would mix their timings and let one task's :meth:`drain` discard
    another's.

    Each step times itself, inclusive of everything upstream of it.
    :meth:`drain` collects those totals, turns them into each step's own time
    and groups them, so a step measures itself and nothing else while data is
    flowing.
    """

    __slots__ = ("_steps", "_timers", "_per_stage")

    def __init__(self) -> None:
        self._steps: List["Step"] = []
        self._timers: List[_TimedStep] = []
        self._per_stage: bool = False

    def chain(
        self, steps: List["Step"], blocks: Iterable[Any], *, per_stage: bool = False
    ) -> Iterable[Any]:
        """Wrap each step in a timer and link them into one pipeline.

        ``data`` starts as the raw input blocks, and each pass through the
        loop wraps it one layer deeper. A checkpointed write, simplified to
        two stages, builds this::

            data = blocks
            data = _TimedStep(prepare.apply, blocks)  # timer 0 reads the blocks
            data = _TimedStep(commit.apply, timer0)   # timer 1 reads timer 0
            return data                               # the whole chain

        ``self._timers`` holds them in that same order, which is what lets
        :meth:`drain` recover each step's own time from its neighbour's.

        Nothing has run when this returns. Here is how that chain runs once
        the caller pulls it::

            next(timer1)      commit's body starts
            list(blocks)      commit drains its input, pulling timer0
            next(timer0)      prepare's body starts
            prepare returns   the pending checkpoints are now on ctx
            commit continues  it reads them and commits

        ``commit`` starts first; ``prepare`` runs inside its drain. Read
        ``ctx`` before draining and there is nothing there.
        """
        self._steps = steps
        self._timers = []
        self._per_stage = per_stage
        data: Iterable[Any] = blocks
        for step in steps:
            timer = _TimedStep(step.apply, data)
            self._timers.append(timer)
            data = timer
        return data

    @staticmethod
    def _self_times(inclusive: List[float]) -> List[float]:
        """Each step's own time: its window less its upstream's.

        A step's window contains everything upstream of it, and step ``k`` is
        only ever pulled by step ``k + 1``, so neighbouring totals differ by
        exactly the step's own work. The clamp absorbs floating-point rounding
        on that subtraction; the difference is otherwise non-negative.
        """
        return [
            max(0.0, total - (inclusive[i - 1] if i else 0.0))
            for i, total in enumerate(inclusive)
        ]

    def drain(self) -> "MapTransformPhaseTimes":
        """Return the time accumulated since the last drain, and reset.

        Draining a timer is what resets it, and the subtraction needs every
        step's total, so collect them all before deriving anything.
        """
        own = self._self_times([timer.drain() for timer in self._timers])
        by_bucket: Dict[MapTransformPhase, float] = {}
        by_stage: Dict[int, float] = {}
        for step, seconds in zip(self._steps, own):
            if step.bucket is not None:
                by_bucket[step.bucket] = by_bucket.get(step.bucket, 0.0) + seconds
            by_stage[step.stage_idx] = by_stage.get(step.stage_idx, 0.0) + seconds

        # A stage's three steps share its index, so its figure is its own
        # prep, body and block building added together. Every step carries a
        # stage, so these sum to the total whether the chain was timed phase by
        # phase or a stage at a time. `get_steps`
        # numbers stages with `enumerate` and every stage contributes at least
        # one step, so the keys run 0..n-1 with no gaps; indexing by position
        # rather than by sort order means a gap would report that stage as
        # zero instead of shifting every later stage's time up a slot.
        stage_s = (
            tuple(by_stage.get(idx, 0.0) for idx in range(max(by_stage) + 1))
            if self._per_stage and by_stage
            else None
        )

        # A step spanning all three phases carries no bucket, so if any step
        # carries one this chain was timed phase by phase. Deriving that from
        # the steps beats storing it: there is no flag to set inconsistently.
        if any(step.bucket is not None for step in self._steps):
            # Measured. A phase this chain happens not to run really did take
            # no time, so report zero -- `None` is reserved for "not measured",
            # which a consumer has to be able to tell apart.
            return MapTransformPhaseTimes(
                total_s=sum(own),
                input_prep_s=by_bucket.get(MapTransformPhase.INPUT_PREP, 0.0),
                function_body_s=by_bucket.get(MapTransformPhase.FUNCTION_BODY, 0.0),
                output_build_s=by_bucket.get(MapTransformPhase.OUTPUT_BUILD, 0.0),
                stage_s=stage_s,
            )
        return MapTransformPhaseTimes(total_s=sum(own), stage_s=stage_s)


def _coalesce_stage(steps: List["Step"], transform_fn: "MapTransformFn") -> "Step":
    """Fold a stage's three steps into one, timed as a unit."""
    applies = [step.apply for step in steps]

    def apply(data: Iterable[Any]) -> Iterable[Any]:
        for fn in applies:
            data = fn(data)
        return data

    return Step(
        label=f"{transform_fn!r} stage",
        # Spans input prep, body and output build, so it belongs to no single
        # phase -- which is what makes the phase figures report as "not
        # measured" for a chain timed this way.
        bucket=None,
        stage_idx=steps[0].stage_idx,
        apply=apply,
    )


class MapTransformer:
    """Encapsulates the data transformation logic of a physical MapOperator.

    A MapTransformer may consist of one or more steps, each of which is represented
    as a MapTransformFn. The first MapTransformFn must take blocks as input, and
    the last MapTransformFn must output blocks. The intermediate data types can
    be blocks, rows, or batches.
    """

    def __init__(
        self,
        transform_fns: List[MapTransformFn],
        *,
        init_fn: Optional[Callable[[], None]] = None,
        output_block_size_option_override: Optional[OutputBlockSizeOption] = None,
    ):
        """Initialize a :class:`MapTransformer`.

        Args:
            transform_fns: A list of `MapTransformFn`s that will be executed sequentially
                to transform data.
            init_fn: A function that will be called before transforming data.
                Used for the actor-based map operator.
            output_block_size_option_override: (Optional) Output block size configuration.
        """

        self._transform_fns: List[MapTransformFn] = []
        self._init_fn = init_fn if init_fn is not None else lambda: None
        self._output_block_size_option_override = output_block_size_option_override

        # Add transformations
        self.add_transform_fns(transform_fns)

    def add_transform_fns(self, transform_fns: List[MapTransformFn]) -> None:
        """Set the transform functions."""
        assert len(transform_fns) > 0
        self._transform_fns = self._combine_transformations(
            self._transform_fns, transform_fns
        )

    def get_transform_fns(self) -> List[MapTransformFn]:
        """Get the transform functions."""
        return self._transform_fns

    def override_target_max_block_size(self, target_max_block_size: Optional[int]):
        self._output_block_size_option_override = OutputBlockSizeOption.of(
            target_max_block_size=target_max_block_size
        )

    @property
    def target_max_block_size_override(self) -> Optional[int]:
        if self._output_block_size_option_override is None:
            return None
        else:
            return self._output_block_size_option_override.target_max_block_size

    def init(self) -> None:
        """Initialize the transformer.

        Should be called before applying the transform.
        """
        self._init_fn()

    def get_steps(
        self,
        ctx: TaskContext,
        report_custom_op_stats: CustomOpStatsReportFn,
        *,
        decomposed: bool,
    ) -> List["Step"]:
        """This task's whole transform, as a flat list of steps.

        The answer to "what is getting timed?" is this list. It is ordinary
        data: printable, and assertable in a unit test.

        ``decomposed=False`` collapses each stage's three steps into one, which
        is how a row transform pays one timer per stage instead of three -- a
        rewrite of the list rather than a second code path.
        """
        steps: List[Step] = []
        last_stage_idx = len(self._transform_fns) - 1
        for stage_idx, transform_fn in enumerate(self._transform_fns):
            # A BlockStatsOverride is matched to the next block leaving the
            # chain, which is the block it describes only if no step after the
            # reporting function splits or merges blocks.
            report = report_custom_op_stats
            if not (stage_idx == last_stage_idx and transform_fn.passes_blocks_through):
                report = _reject_block_stats_override(report, transform_fn)
            stage_steps = transform_fn.steps(ctx, report, stage_idx)
            if not decomposed:
                stage_steps = [_coalesce_stage(stage_steps, transform_fn)]
            steps.extend(stage_steps)
        return steps

    def apply_transform(
        self,
        input_blocks: Iterable[Block],
        ctx: TaskContext,
        report_custom_op_stats: CustomOpStatsReportFn = _noop_report_custom_op_stats,
        *,
        clock: "TransformClock",
    ) -> Iterable[Block]:
        """Chain this task's steps over the input blocks, timed by ``clock``.

        Args:
            input_blocks: The blocks to transform.
            ctx: The task context for this transform.
            report_custom_op_stats: Callback a producing transform calls to report
                its :class:`CustomOpStats`.
            clock: Where this task's timings accumulate. Keyword-only on
                purpose: a caller that silently skipped it would report zero
                rather than fail. The shuffle and repartition tasks pass a
                throwaway and never drain it -- they build their own
                :class:`BlockExecStats` and have nowhere to put the result --
                so those operators report no transform time at all.

        Returns:
            An iterable of the transformed output blocks.
        """
        # NOTE: We only need to configure last transforming function to do
        #       appropriate block sizing
        last_transform = self._transform_fns[-1]

        if self.target_max_block_size_override is not None:
            last_transform.override_target_max_block_size(
                self.target_max_block_size_override
            )

        from ray.data.context import DataContext

        # Timing costs a Python frame per item. A batch transform yields whole
        # batches, so three timers per stage is noise; a row transform yields
        # rows, where it is not. Row chains get one timer per stage instead,
        # and `accurate_map_phase_timing` opts them into the full split.
        per_row = any(
            fn._input_type is MapTransformFnDataType.Row for fn in self._transform_fns
        )
        data_context = DataContext.get_current()
        decomposed = not per_row or data_context.accurate_map_phase_timing

        # Independent of `decomposed`: a coalesced stage is still one step with
        # one stage index, so a row transform can have the per-stage split
        # without paying for the per-phase one. An unfused chain reports one
        # entry equal to its total rather than nothing, so the line does not
        # appear and disappear as fusion changes around it.
        per_stage = data_context.per_stage_map_timing

        steps = self.get_steps(ctx, report_custom_op_stats, decomposed=decomposed)
        return clock.chain(steps, input_blocks, per_stage=per_stage)

    def fuse(self, other: "MapTransformer") -> "MapTransformer":
        """Fuse two `MapTransformer`s together."""
        assert (
            self.target_max_block_size_override == other.target_max_block_size_override
            or (
                self.target_max_block_size_override is None
                or other.target_max_block_size_override is None
            )
        )
        # Define them as standalone variables to avoid fused_init_fn capturing the
        # entire `MapTransformer` object.
        self_init_fn = self._init_fn
        other_init_fn = other._init_fn

        def fused_init_fn():
            self_init_fn()
            other_init_fn()

        combined_transform_fns = self._combine_transformations(
            self._transform_fns,
            other._transform_fns,
        )

        transformer = MapTransformer(
            combined_transform_fns,
            init_fn=fused_init_fn,
            output_block_size_option_override=OutputBlockSizeOption.of(
                target_max_block_size=(
                    self.target_max_block_size_override
                    or other.target_max_block_size_override
                ),
            ),
        )

        return transformer

    @classmethod
    def _combine_transformations(
        cls, ones: List[MapTransformFn], others: List[MapTransformFn]
    ) -> list[Any]:
        return ones + others

    def __repr__(self) -> str:
        stage_names = [fn.name for fn in self._transform_fns if fn.name is not None]
        if stage_names:
            return f"MapTransformer({'->'.join(stage_names)})"
        return super().__repr__()


class RowMapTransformFn(MapTransformFn):
    """A rows-to-rows MapTransformFn."""

    def __init__(
        self,
        row_fn: MapTransformCallable[Row, Row],
        *,
        output_block_size_option: OutputBlockSizeOption,
        should_report_custom_op_stats: bool = False,
        name: Optional[str] = None,
    ):
        super().__init__(
            row_fn,
            input_type=MapTransformFnDataType.Row,
            output_block_size_option=output_block_size_option,
            should_report_custom_op_stats=should_report_custom_op_stats,
            name=name,
        )

    def _pre_process(self, blocks: Iterable[Block]) -> Iterable[MapTransformFnData]:
        return _RowBasedIterator(blocks)

    def _post_process(self, results: Iterable[MapTransformFnData]) -> Iterable[Block]:
        return self._shape_blocks(results)

    def __repr__(self) -> str:
        return f"RowMapTransformFn({self._fn})"


def _peek_first_nonempty_block(
    blocks: Iterable[Block],
) -> Tuple[Optional[BlockAccessor], Iterable[Block]]:
    """Advance the iterator past leading empty blocks to find the first non-empty block,
    returning the corresponding accessor and a reconstructed iterator of all blocks.
    We must reconstruct the iterator because we consume blocks as we advance through the iterator."""
    blocks_iter = iter(blocks)
    consumed = []
    for block in blocks_iter:
        consumed.append(block)
        accessor = BlockAccessor.for_block(block)
        if accessor.num_rows() > 0 and accessor.size_bytes() > 0:
            return accessor, itertools.chain(consumed, blocks_iter)
    return None, iter(consumed)


def _compute_auto_batch_size(
    blocks: Iterable[Block],
    target_batch_size_bytes: int = _DEFAULT_BATCH_SIZE_BYTES,
) -> Tuple[Optional[int], Iterable[Block]]:
    """Peek at the first non-empty block to estimate the batch size to use for the
    'auto' batch_size option."""
    sample, blocks = _peek_first_nonempty_block(blocks)
    if sample is None:
        return None, blocks
    bytes_per_row = sample.size_bytes() / sample.num_rows()
    computed_batch_size = max(1, int(target_batch_size_bytes / bytes_per_row))
    return computed_batch_size, blocks


class BatchMapTransformFn(MapTransformFn):
    """A batch-to-batch MapTransformFn."""

    def __init__(
        self,
        batch_fn: MapTransformCallable[DataBatch, DataBatch],
        *,
        batch_size: Union[Optional[int], Literal["auto"]] = None,
        batch_format: Optional[BatchFormat] = None,
        zero_copy_batch: bool = True,
        output_block_size_option: Optional[OutputBlockSizeOption] = None,
        target_batch_size_bytes: int = _DEFAULT_BATCH_SIZE_BYTES,
        should_report_custom_op_stats: bool = False,
        name: Optional[str] = None,
    ):
        super().__init__(
            batch_fn,
            input_type=MapTransformFnDataType.Batch,
            output_block_size_option=output_block_size_option,
            should_report_custom_op_stats=should_report_custom_op_stats,
            name=name,
        )

        self._batch_size = batch_size
        self._batch_format = batch_format
        self._zero_copy_batch = zero_copy_batch
        self._target_batch_size_bytes = target_batch_size_bytes

    def _pre_process(self, blocks: Iterable[Block]) -> Iterable[MapTransformFnData]:
        # An upstream stage of a fused task may raise an error the task skips.
        # The batcher then sees the end of its input, so the rows it holds come
        # out as a short batch before the error is raised.
        input_blocks = _InputEndingAtSkippedError(blocks)
        return _ErrorRaisedAtEnd(self._batches(input_blocks), input_blocks)

    def _batches(self, blocks: Iterable[Block]) -> Iterable[MapTransformFnData]:
        # TODO make batch-udf zero-copy by default
        if self._batch_size == "auto":
            batch_size, blocks = _compute_auto_batch_size(
                blocks, target_batch_size_bytes=self._target_batch_size_bytes
            )
        else:
            batch_size = self._batch_size
        ensure_copy = not self._zero_copy_batch
        return batch_blocks(
            blocks=iter(blocks),
            stats=None,
            batch_size=batch_size,
            batch_format=self._batch_format,
            ensure_copy=ensure_copy,
        )

    def _post_process(self, results: Iterable[MapTransformFnData]) -> Iterable[Block]:
        return self._shape_blocks(results)

    def __repr__(self) -> str:
        return f"BatchMapTransformFn({self._fn=}, {self._batch_format=}, {self._batch_size=}, {self._zero_copy_batch=})"


class BlockMapTransformFn(MapTransformFn):
    """A block-to-block MapTransformFn."""

    def __init__(
        self,
        block_fn: MapTransformCallable[Block, Block],
        *,
        disable_block_shaping: bool = False,
        output_block_size_option: Optional[OutputBlockSizeOption] = None,
        should_report_custom_op_stats: bool = False,
        name: Optional[str] = None,
    ):
        """Initializes the object with a transformation function, accompanying options, and
        configuration for handling blocks during processing.

        Args:
            block_fn: Callable function to apply a transformation to a block.
            disable_block_shaping: Disables block-shaping, making transformer to
                produce blocks as is.
            output_block_size_option: (Optional) Configure output block sizing.
            should_report_custom_op_stats: If ``True``, ``block_fn`` accepts a third
                ``report_custom_op_stats`` callback argument and may report
                per-task :class:`CustomOpStats`, or a per-block
                :class:`BlockStatsOverride`, to the driver.
            name: Optional logical operator/stage name used for error diagnostics.
        """

        super().__init__(
            block_fn,
            input_type=MapTransformFnDataType.Block,
            output_block_size_option=output_block_size_option,
            should_report_custom_op_stats=should_report_custom_op_stats,
            name=name,
        )

        self._disable_block_shaping = disable_block_shaping

    def _post_process(self, results: Iterable[MapTransformFnData]) -> Iterable[Block]:
        # Short-circuit for block transformations for which no
        # block-shaping is required
        if self._disable_block_shaping:
            return results

        return self._shape_blocks(results)

    @property
    def passes_blocks_through(self) -> bool:
        return self._disable_block_shaping

    def __repr__(self) -> str:
        return f"BlockMapTransformFn({self._fn=}, {self._output_block_size_option=})"


class _BlockShapingIterator(Iterator[Block]):
    """Iterator that shapes results into blocks using a buffer.

    Unlike a generator, local variables in __next__ go out of scope when the method
    returns, avoiding holding references to yielded values.

    When the results raise an error the job skips, the rows already buffered
    come out as a last block before the error, so the skipped task keeps the
    output it produced (see ``_should_emit_buffered_rows``).
    """

    def __init__(
        self,
        results: Iterable[MapTransformFnData],
        input_type: MapTransformFnDataType,
        output_block_size_option: Optional[OutputBlockSizeOption],
        stage_name: Optional[str] = None,
    ):
        self._results_iter = iter(results)
        self._buffer = BlockOutputBuffer(output_block_size_option)
        self._finalized = False
        # The error the results raised, held until the buffered rows are out.
        self._error: Optional[Exception] = None
        self._stage_name = stage_name

        if input_type == MapTransformFnDataType.Block:
            self._append_buffer = self._buffer.add_block
        elif input_type == MapTransformFnDataType.Batch:
            self._append_buffer = self._buffer.add_batch
        else:
            assert input_type == MapTransformFnDataType.Row
            self._append_buffer = self._buffer.add

    def _with_stage_context(self, error: Exception) -> Optional[Exception]:
        task_ctx = TaskContext.get_current()
        op_name = task_ctx.op_name if task_ctx is not None else None
        return attach_stage_context_if_serialization_error(
            error, self._stage_name or op_name, op_name
        )

    def __iter__(self) -> "_BlockShapingIterator":
        return self

    def __next__(self) -> Block:
        while True:
            # First, yield any ready blocks from buffer
            if self._buffer.has_next():
                try:
                    return self._buffer.next()
                except SERIALIZATION_ERROR_TYPES as e:
                    enriched = self._with_stage_context(e)
                    if enriched is not None:
                        raise enriched from (e.__cause__ or e)
                    raise

            # If finalized, no more data
            elif self._finalized:
                if self._error is not None:
                    error, self._error = self._error, None
                    raise error
                raise StopIteration

            try:
                # Fetch more results
                result = next(self._results_iter)
                try:
                    self._append_buffer(result)
                except SERIALIZATION_ERROR_TYPES as e:
                    enriched = self._with_stage_context(e)
                    if enriched is not None:
                        raise enriched from (e.__cause__ or e)
                    raise
            except StopIteration:
                self._buffer.finalize()
                self._finalized = True
            except Exception as e:
                if not self._buffer.has_buffered_rows():
                    raise
                if not _should_emit_buffered_rows(e):
                    raise
                self._error = e
                self._buffer.finalize()
                self._finalized = True


def _should_emit_buffered_rows(error: Exception) -> bool:
    """Whether a map task that raised ``error`` first emits its buffered rows.

    Only when the job skips the error (``DataContext.max_errored_blocks`` is not
    0) and the task does not run again. A rerun produces its blocks from the
    start and skips as many as were already emitted, so a last block cut short
    at the error would hide rows of the rerun's block in its place. The task's
    ``RerunPolicy`` says when it runs again.
    """
    from ray.data.context import DataContext

    if DataContext.get_current().max_errored_blocks == 0:
        return False
    task_context = TaskContext.get_current()
    policy = task_context.rerun_policy if task_context else RerunPolicy()
    return not policy.may_rerun(error)


class _InputEndingAtSkippedError(Iterator[Any]):
    """Input that ends where an upstream stage raises an error the task skips.

    The error is held, so a stage that buffers this input, such as a batcher,
    hands on the rows it holds as at the end of its input.
    ``_ErrorRaisedAtEnd`` then raises the held error.
    """

    def __init__(self, items: Iterable[Any]):
        self._items = iter(items)
        self.error: Optional[Exception] = None

    def __iter__(self) -> "_InputEndingAtSkippedError":
        return self

    def __next__(self) -> Any:
        try:
            return next(self._items)
        except StopIteration:
            raise
        except Exception as e:
            if not _should_emit_buffered_rows(e):
                raise
            self.error = e
        raise StopIteration


class _ErrorRaisedAtEnd(Iterator[Any]):
    """Passes ``items`` through, then raises the error ``source`` held, if any."""

    def __init__(self, items: Iterable[Any], source: _InputEndingAtSkippedError):
        self._items = iter(items)
        self._source = source

    def __iter__(self) -> "_ErrorRaisedAtEnd":
        return self

    def __next__(self) -> Any:
        try:
            return next(self._items)
        except StopIteration:
            if self._source.error is None:
                raise
        error, self._source.error = self._source.error, None
        raise error


class _RowBasedIterator(Iterator[Row]):
    """Iterator that extracts rows from blocks.

    Unlike a generator, local variables in __next__ go out of scope when the method
    returns, avoiding holding references to yielded values.
    """

    def __init__(self, blocks: Iterable[Block]):
        self._blocks_iter = iter(blocks)
        self._cur_row_iter: Optional[Iterator[Row]] = None

    def __iter__(self) -> "_RowBasedIterator":
        return self

    def __next__(self) -> Row:
        while True:
            # Try to get next row from current block
            if self._cur_row_iter is not None:
                try:
                    return next(self._cur_row_iter)
                except StopIteration:
                    pass

            # Get iterator from the next block
            block = next(self._blocks_iter)

            self._cur_row_iter = BlockAccessor.for_block(block).iter_rows(
                public_row_format=True
            )
