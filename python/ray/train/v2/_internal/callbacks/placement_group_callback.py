import logging
from typing import TYPE_CHECKING, Any, List, Optional

import ray
from ray._common.constants import HEAD_NODE_RESOURCE_NAME
from ray.exceptions import RayActorError
from ray.train.v2._internal.constants import GET_ACTOR_TIMEOUT_S
from ray.train.v2._internal.execution.callback import (
    ControllerCallback,
    WorkerGroupCallback,
)
from ray.train.v2._internal.execution.controller.placement_group_cleaner import (
    PlacementGroupCleaner,
)

if TYPE_CHECKING:
    from ray.train.v2._internal.execution.context import TrainRunContext
    from ray.train.v2._internal.execution.worker_group import (
        PlacementGroupHandle,
        WorkerGroup,
    )
    from ray.util.placement_group import PlacementGroup

logger = logging.getLogger(__name__)


class PlacementGroupCleanerCallback(ControllerCallback, WorkerGroupCallback):
    """Callback that manages a PlacementGroupCleaner for the training controller.

    This callback ensures that placement groups are cleaned up even if the controller
    dies ungracefully.
    """

    def __init__(
        self,
        check_interval_s: float = 1.0,
        get_actor_timeout_s: float = GET_ACTOR_TIMEOUT_S,
        stop_timeout: Optional[float] = None,
    ):
        """Initialize the callback.

        Args:
            check_interval_s: How often (in seconds) the cleaner should check
                if the controller is still alive.
            get_actor_timeout_s: How long to wait when calling the get actor state api.
            stop_timeout: How long to wait for the cleaner to stop.
        """
        self._check_interval_s = check_interval_s
        self._get_actor_timeout_s = get_actor_timeout_s
        self._stop_timeout = stop_timeout
        if self._stop_timeout is None:
            self._stop_timeout = max(
                2.0, self._check_interval_s * 2 + self._get_actor_timeout_s
            )
        self._cleaner: Optional[Any] = None
        self._controller_actor_id: Optional[str] = None
        self._registered_pg_ids: Optional[List[Any]] = None

    def after_controller_start(self, train_run_context: "TrainRunContext"):
        """Launch the detached PlacementGroupCleaner actor and start monitoring."""

        core_context = ray.runtime_context.get_runtime_context()
        self._controller_actor_id = core_context.get_actor_id()
        try:
            # Launch the cleaner as a detached actor so it survives controller death
            cleaner_actor_cls = ray.remote(num_cpus=0)(PlacementGroupCleaner)
            self._cleaner = cleaner_actor_cls.options(
                lifetime="detached",
                get_if_exists=False,
                resources={HEAD_NODE_RESOURCE_NAME: 0.001},
                scheduling_strategy="DEFAULT",
            ).remote(
                controller_actor_id=self._controller_actor_id,
                check_interval_s=self._check_interval_s,
                get_actor_timeout_s=self._get_actor_timeout_s,
                stop_timeout=self._stop_timeout,
            )

            logger.debug(
                f"PlacementGroupCleaner launched for run_id={train_run_context.run_id}"
            )
        except Exception as e:
            logger.warning(
                f"Failed to launch PlacementGroupCleaner: {e}. "
                "Placement groups may not be cleaned up if controller exits ungracefully."
            )
            self._cleaner = None
            return

        self._cleaner.start_monitoring.remote()

    def _register_placement_groups(self, pgs: List["PlacementGroup"]) -> None:
        if not self._cleaner or not self._controller_actor_id:
            logger.warning(
                "PlacementGroupCleaner not available. "
                "Placement groups may not be cleaned up if controller exits ungracefully."
            )
            return
        pg_ids = [pg.id for pg in pgs]
        if pg_ids == self._registered_pg_ids:
            return

        try:
            ray.get(self._cleaner.register_placement_group.remote(pgs))
        except Exception as e:
            logger.warning(
                f"Failed to register placement group with cleaner: {e}. "
                "Placement group may not be cleaned up if controller dies ungracefully."
            )
            return

        self._registered_pg_ids = pg_ids
        logger.debug(
            f"Registered {len(pgs)} placement group(s) with PlacementGroupCleaner."
        )

    def after_placement_group_created(
        self, placement_group_handle: "PlacementGroupHandle"
    ):
        """Register placement groups with the cleaner before waiting for readiness."""
        self._register_placement_groups(placement_group_handle.placement_groups)

    def after_worker_group_start(self, worker_group: "WorkerGroup"):
        """Register the worker group's placement group with the cleaner.

        Idempotent if already registered in ``after_placement_group_created``.
        """
        worker_group_state = worker_group.get_worker_group_state()
        self._register_placement_groups(
            worker_group_state.placement_group_handle.placement_groups
        )

    async def before_controller_shutdown(self):
        self._stop_cleaner()

    def before_controller_abort(self):
        self._stop_cleaner()

    def _stop_cleaner(self):
        if not self._cleaner:
            return

        try:
            # Stop the cleaner gracefully (it won't clean up the PG)
            ray.get(self._cleaner.stop.remote(), timeout=self._stop_timeout)
        except RayActorError:
            logger.debug(
                "PlacementGroupCleaner exited before stop completed; ignoring."
            )
        except Exception:
            logger.exception("Failed to stop PlacementGroupCleaner gracefully.")
        finally:
            self._cleaner = None
