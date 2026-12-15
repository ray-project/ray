"""``write_datasink``, which every ``write_*`` method delegates to.

API group: I/O and Conversion. Format-specific writers live in the
``write_*`` modules next to this one, grouped by destination.
"""

import logging
from typing import TYPE_CHECKING, Any, Dict, Optional

import ray
from ray.data._internal.compute import TaskPoolStrategy
from ray.data._internal.execution.util import memory_string
from ray.data._internal.logical.interfaces import LogicalPlan
from ray.data._internal.logical.operators import Write
from ray.data._internal.util import ConsumptionAPI
from ray.data.dataset.base import _DatasetBase
from ray.data.datasource import Datasink
from ray.data.datasource.datasink import WriteResult, _gen_datasink_write_result
from ray.data.datasource.file_datasink import _FileDatasink
from ray.data.datasource.util import _validate_head_node_resources_for_local_scheduling

# ray.data.dataset builds Dataset and MaterializedDataset from the mixins in this
# package, then binds them into this module so that methods can use them.
if TYPE_CHECKING:
    from ray.data.dataset import Dataset


logger = logging.getLogger(__name__)


class _WriteMixin(_DatasetBase):
    """Writes a Dataset to a :class:`~ray.data.Datasink`."""

    @ConsumptionAPI(pattern="Time complexity:")
    def write_datasink(
        self,
        datasink: Datasink,
        *,
        ray_remote_args: Optional[Dict[str, Any]] = None,
        concurrency: Optional[int] = None,
    ) -> None:
        """Writes the dataset to a custom :class:`~ray.data.Datasink`.

        Time complexity: O(dataset size / parallelism)

        Args:
            datasink: The :class:`~ray.data.Datasink` to write to.
            ray_remote_args: Kwargs passed to :func:`ray.remote` in the write tasks.
            concurrency: The maximum number of Ray tasks to run concurrently. Set this
                to control number of tasks to run concurrently. This doesn't change the
                total number of tasks run. By default, concurrency is dynamically
                decided based on the available resources.
        """  # noqa: E501
        if ray_remote_args is None:
            ray_remote_args = {}

        if not datasink.supports_distributed_writes:
            if ray.util.client.ray.is_connected():
                raise ValueError(
                    "If you're using Ray Client, Ray Data won't schedule write tasks "
                    "on the driver's node."
                )
            label_selector = ray_remote_args.get("label_selector", {})
            label_selector[
                ray._raylet.RAY_NODE_ID_KEY
            ] = ray.get_runtime_context().get_node_id()
            ray_remote_args["label_selector"] = label_selector
            ray_remote_args.pop("scheduling_strategy", None)

            _validate_head_node_resources_for_local_scheduling(
                ray_remote_args,
                op_description="Writing to a local:// path",
            )

        write_op = Write(
            datasink,
            input_dependencies=[self._logical_plan.dag],
            ray_remote_args=ray_remote_args,
            compute=TaskPoolStrategy(concurrency),
        )
        logical_plan = LogicalPlan(write_op, self.context)

        try:
            # Call on_write_start for _FileDatasink before execution to handle
            # SaveMode checks (ERROR raises, OVERWRITE deletes contents, IGNORE skips)
            # and directory creation. For other datasinks, on_write_start is called
            # automatically by the Write operator when the first input bundle arrives.
            if isinstance(datasink, _FileDatasink):
                datasink.on_write_start()
                # TODO (https://github.com/ray-project/ray/issues/59326): There should be no special handling for skipping writes.
                if datasink._skip_write:
                    logger.info(
                        f"Ignoring write because {datasink.path} already exists"
                    )
                    return

            self._write_ds = Dataset._from_parent(self, logical_plan).materialize()

            iter_, stats, _ = self._write_ds._execute_to_iterator()
            write_results = []

            for bundle in iter_:
                res = ray.get(bundle.block_refs)
                # Generate write result report
                write_results.append(_gen_datasink_write_result(res))

            combined_write_result = WriteResult.combine(*write_results)

            logger.info(
                "Data sink %s finished. %d rows and %s data written.",
                datasink.get_name(),
                combined_write_result.num_rows,
                memory_string(combined_write_result.size_bytes),
            )
            datasink.on_write_complete(combined_write_result)

        except Exception as e:
            datasink.on_write_failed(e)
            raise
