"""Expose rule classes in ray.data._internal.logical.rules."""

from .bind_generated_id_column import BindGeneratedIdColumn
from .combine_downloads import CombineDownloads
from .combine_shuffles import CombineShuffles
from .common_subexpr_elimination import CommonSubExprElimination
from .configure_map_task_memory import (
    ConfigureMapTaskMemoryRule,
    ConfigureMapTaskMemoryUsingOutputSize,
)
from .derive_list_files_pushdown import DeriveListFilesPushdown
from .eliminate_aggregate_shuffle import (
    EliminateAggregateShuffle,
    EnsureLocalAggregateReadsWholePartitions,
)
from .extract_equi_join_keys import ExtractEquiJoinKeys
from .inherit_target_max_block_size import InheritTargetMaxBlockSizeRule
from .limit_pushdown import LimitPushdownRule
from .operator_fusion import FuseOperators, are_remote_args_compatible
from .predicate_pushdown import PredicatePushdown
from .projection_pushdown import ProjectionPushdown
from .pushdown_count_files import PushdownCountFiles
from .pushdown_min_max_files import PushdownMinMaxFiles
from .pushdown_top_n_files import PushdownTopNFiles
from .set_read_parallelism import (
    SetReadParallelismRule,
    compute_additional_split_factor,
)
from .top_n_rewrite import TopNRewriteRule

__all__ = [
    "BindGeneratedIdColumn",
    "CombineDownloads",
    "CombineShuffles",
    "CommonSubExprElimination",
    "ConfigureMapTaskMemoryRule",
    "ConfigureMapTaskMemoryUsingOutputSize",
    "DeriveListFilesPushdown",
    "EliminateAggregateShuffle",
    "EnsureLocalAggregateReadsWholePartitions",
    "ExtractEquiJoinKeys",
    "FuseOperators",
    "InheritTargetMaxBlockSizeRule",
    "LimitPushdownRule",
    "PredicatePushdown",
    "ProjectionPushdown",
    "PushdownCountFiles",
    "PushdownMinMaxFiles",
    "PushdownTopNFiles",
    "SetReadParallelismRule",
    "TopNRewriteRule",
    "are_remote_args_compatible",
    "compute_additional_split_factor",
]
