import asyncio
import pickle
from copy import deepcopy
from types import SimpleNamespace
from unittest import mock
from unittest.mock import MagicMock

import pytest

from ray.exceptions import ActorDiedError, GetTimeoutError, RayActorError, RayTaskError
from ray.serve._private import api
from ray.serve._private.api import _get_actor_init_error
from ray.serve._private.common import TargetCapacityDirection
from ray.serve._private.controller import (
    ServeController,
    applications_match,
    calculate_target_capacity_direction,
)
from ray.serve._private.controller_health_metrics_tracker import (
    _HEALTH_METRICS_HISTORY_SIZE,
    ControllerHealthMetricsTracker,
)
from ray.serve._private.long_poll import LongPollNamespace
from ray.serve._private.tracing_utils import InvalidTracingConfigError
from ray.serve.schema import (
    ApplicationStatus,
    ControllerHealthMetrics,
    DurationStats,
    HTTPOptionsSchema,
    ServeApplicationSchema,
    ServeDeploySchema,
)


def create_app_config(name: str) -> ServeApplicationSchema:
    return ServeApplicationSchema(
        name=name, import_path=f"fake.{name}", route_prefix=f"/{name}"
    )


class TestApplicationsMatch:
    def test_config_with_self(self):
        config = ServeDeploySchema(
            applications=[
                ServeApplicationSchema(
                    name="app1",
                    import_path="fake.import",
                    route_prefix="/",
                ),
            ],
        )

        assert applications_match(config, config) is True

    def test_configs_with_matching_app_names(self):
        config1 = ServeDeploySchema(
            applications=[
                ServeApplicationSchema(
                    name="app1",
                    import_path="fake.import",
                    route_prefix="/app1",
                ),
                ServeApplicationSchema(
                    name="app2",
                    import_path="fake.import2",
                    route_prefix="/app2",
                ),
                ServeApplicationSchema(
                    name="app3",
                    import_path="fake.import3",
                    route_prefix="/app3",
                ),
            ],
        )

        # Configs contain apps with same name but different import paths.
        config2 = deepcopy(config1)
        config2.applications[0].import_path = "different_fake.import"
        assert applications_match(config1, config2) is True

        config2.applications[0].import_path = "extended.fake.import"
        assert applications_match(config1, config2) is True

        config2.applications[0].import_path = "fake:import"
        assert applications_match(config1, config2) is True

        # Configs contain apps with same name but different route_prefixes.
        config2 = deepcopy(config1)
        config2.applications[0].route_prefix += "_suffix"
        assert applications_match(config1, config2) is True

        # Configs contain apps with same name but different runtime_envs.
        config2 = deepcopy(config1)
        config2.applications[1].runtime_env = {"working_dir": "https://fake/uri"}
        assert applications_match(config1, config2) is True

        # Configs contain apps with same name but different target_capacities.
        config2 = deepcopy(config1)
        config2.target_capacity = 50
        assert applications_match(config1, config2) is True

        # Configs contain apps with same name but different http options.
        config2 = deepcopy(config1)
        config2.http_options = HTTPOptionsSchema(host="62.79.45.100")
        assert applications_match(config1, config2) is True

    def test_configs_with_different_app_names(self):
        config1 = ServeDeploySchema(
            applications=[
                ServeApplicationSchema(
                    name="app1",
                    import_path="fake.import",
                    route_prefix="/app1",
                ),
                ServeApplicationSchema(
                    name="app2",
                    import_path="fake.import2",
                    route_prefix="/app2",
                ),
                ServeApplicationSchema(
                    name="app3",
                    import_path="fake.import3",
                    route_prefix="/app3",
                ),
            ],
        )

        # Configs contain apps with different names but same import paths.
        config2 = deepcopy(config1)
        config2.applications[0].name = "different_app1"
        assert applications_match(config1, config2) is False

        # Configs contain different number of apps.
        config2 = deepcopy(config1)
        config2.applications.pop()
        assert applications_match(config1, config2) is False


class TestCalculateScaleDirection:
    @pytest.mark.parametrize(
        "curr_direction",
        [TargetCapacityDirection.UP, TargetCapacityDirection.DOWN],
    )
    @pytest.mark.parametrize(
        "new_direction",
        [TargetCapacityDirection.UP, TargetCapacityDirection.DOWN],
    )
    def test_change_target_capacity_numeric(self, curr_direction, new_direction):
        curr_target_capacity = 5

        curr_config = ServeDeploySchema(
            target_capacity=curr_target_capacity,
            applications=[
                create_app_config(name="app1"),
                create_app_config(name="app2"),
            ],
        )

        if new_direction == TargetCapacityDirection.UP:
            new_target_capacity = curr_target_capacity * 3.3
        elif new_direction == TargetCapacityDirection.DOWN:
            new_target_capacity = curr_target_capacity / 3.3

        new_config = deepcopy(curr_config)
        new_config.target_capacity = new_target_capacity

        # The new direction must be returned, regardless of the current direction.
        assert (
            calculate_target_capacity_direction(
                curr_config,
                new_config,
                curr_direction,
            )
            == new_direction
        )

    @pytest.mark.parametrize("target_capacity", [0, 50, 100, None])
    @pytest.mark.parametrize(
        "curr_direction",
        [TargetCapacityDirection.UP, TargetCapacityDirection.DOWN, None],
    )
    def test_no_change_target_capacity(self, target_capacity, curr_direction):
        """When target_capacity doesn't change, return the current direction."""

        if target_capacity is None:
            # When target_capacity is None, the current direction must be None.
            curr_direction = None

        curr_config = ServeDeploySchema(
            target_capacity=target_capacity,
            applications=[
                create_app_config(name="app1"),
                create_app_config(name="app2"),
                create_app_config(name="app3"),
            ],
        )

        assert (
            calculate_target_capacity_direction(
                curr_config,
                curr_config,
                curr_direction,
            )
            == curr_direction
        )

    @pytest.mark.parametrize("curr_target_capacity", [0, 50, 100, None])
    @pytest.mark.parametrize(
        "curr_direction",
        [TargetCapacityDirection.UP, TargetCapacityDirection.DOWN, None],
    )
    def test_enter_null_target_capacity(self, curr_target_capacity, curr_direction):
        """When target capacity becomes null, scale up/down behavior must stop."""

        if curr_target_capacity is None:
            # When target_capacity is None, the current direction must be None.
            curr_direction = None

        curr_config = ServeDeploySchema(
            target_capacity=curr_target_capacity,
            applications=[
                create_app_config(name="app1"),
                create_app_config(name="app2"),
                create_app_config(name="app3"),
            ],
        )

        new_config = deepcopy(curr_config)
        new_config.target_capacity = None

        assert (
            calculate_target_capacity_direction(
                curr_config,
                new_config,
                curr_direction,
            )
            is None
        )

    @pytest.mark.parametrize("new_target_capacity", [0, 50, 100])
    def test_exit_null_target_capacity(self, new_target_capacity):
        """When target capacity goes null -> non-null, scale down must start."""

        curr_config = ServeDeploySchema(
            target_capacity=None,
            applications=[create_app_config(name="app1")],
        )

        new_config = deepcopy(curr_config)
        new_config.target_capacity = new_target_capacity

        # When Serve is already running the applications at target_capacity
        # None, and then a target_capacity is applied, the direction must
        # become DOWN.
        assert (
            calculate_target_capacity_direction(
                curr_config,
                new_config,
                None,
            )
            == TargetCapacityDirection.DOWN
        )

    def test_scale_up_first_config(self):
        """Check how Serve handles the first config that's applied."""

        # Case 1: target_capacity is set. Serve should transition to scaling up.

        new_config = ServeDeploySchema(
            target_capacity=20,
            applications=[create_app_config(name="app1")],
        )
        assert (
            calculate_target_capacity_direction(
                None,
                new_config,
                None,
            )
            == TargetCapacityDirection.UP
        )

        # Case 2: target_capacity is not set. Serve should not be scaling.

        new_config = ServeDeploySchema(
            target_capacity=None,
            applications=[create_app_config(name="app1")],
        )
        assert (
            calculate_target_capacity_direction(
                None,
                new_config,
                None,
            )
            is None
        )

    @pytest.mark.parametrize("curr_target_capacity", [0, 50, 100, None])
    @pytest.mark.parametrize(
        "curr_direction",
        [TargetCapacityDirection.UP, TargetCapacityDirection.DOWN, None],
    )
    def test_config_live_apps_mismatch(self, curr_target_capacity, curr_direction):
        """Apply a config with apps that don't match the live apps.

        Serve should treat this like applying the first config. Its scaling
        direction should not be based on the previous config's target_capacity.
        """

        if curr_target_capacity is None:
            # When target_capacity is None, the current direction must be None.
            curr_direction = None

        curr_config = ServeDeploySchema(
            target_capacity=curr_target_capacity,
            applications=[
                create_app_config(name="app1"),
                create_app_config(name="app2"),
                create_app_config(name="app3"),
            ],
        )

        # Case 1: target_capacity is set. Serve should transition to scaling up.
        new_config = ServeDeploySchema(
            target_capacity=30,
            applications=[
                create_app_config(name="new_app1"),
                create_app_config(name="app2"),
            ],
        )

        assert (
            calculate_target_capacity_direction(
                curr_config,
                new_config,
                curr_direction,
            )
            is TargetCapacityDirection.UP
        )

        # Case 2: target_capacity is not set. Serve should not be scaling.
        new_config = ServeDeploySchema(
            target_capacity=None,
            applications=[
                create_app_config(name="new_app1"),
                create_app_config(name="app2"),
            ],
        )

        assert (
            calculate_target_capacity_direction(
                curr_config,
                new_config,
                curr_direction,
            )
            is None
        )


class TestDurationStats:
    """Tests for DurationStats model."""

    def test_empty_values(self):
        """Test statistics from empty list."""
        stats = DurationStats.from_values([])
        assert stats.mean == 0.0
        assert stats.std == 0.0
        assert stats.min == 0.0
        assert stats.max == 0.0

    def test_single_value(self):
        """Test statistics from single value."""
        stats = DurationStats.from_values([5.0])
        assert stats.mean == 5.0
        assert stats.std == 0.0
        assert stats.min == 5.0
        assert stats.max == 5.0

    def test_multiple_values(self):
        """Test statistics from multiple values."""
        values = [1.0, 2.0, 3.0, 4.0, 5.0]
        stats = DurationStats.from_values(values)
        assert stats.mean == 3.0
        assert stats.min == 1.0
        assert stats.max == 5.0
        # std for [1,2,3,4,5] with population std = sqrt(2)
        assert abs(stats.std - 1.4142135623730951) < 0.0001

    def test_dict_serialization(self):
        """Test that DurationStats serializes to dict."""
        stats = DurationStats(mean=1.0, std=0.5, min=0.5, max=1.5)
        result = stats.model_dump()
        assert result == {"mean": 1.0, "std": 0.5, "min": 0.5, "max": 1.5}


class TestControllerHealthMetrics:
    """Tests for ControllerHealthMetrics dataclass."""

    def test_default_values(self):
        """Test that all default values are initialized correctly."""
        metrics = ControllerHealthMetrics()
        assert metrics.timestamp == 0.0
        assert metrics.controller_start_time == 0.0
        assert metrics.uptime_s == 0.0
        assert metrics.num_control_loops == 0
        assert metrics.last_control_loop_time == 0.0
        assert metrics.loop_duration_s is None
        assert metrics.event_loop_delay_s == 0.0
        assert metrics.num_asyncio_tasks == 0
        assert metrics.process_memory_mb == 0.0

    def test_model_dump(self):
        """Test serialization to dictionary."""
        loop_stats = DurationStats(mean=0.3, std=0.1, min=0.1, max=0.5)
        metrics = ControllerHealthMetrics(
            timestamp=1000.0,
            controller_start_time=900.0,
            uptime_s=100.0,
            num_control_loops=50,
            loop_duration_s=loop_stats,
        )
        result = metrics.model_dump()

        assert isinstance(result, dict)
        assert result["timestamp"] == 1000.0
        assert result["controller_start_time"] == 900.0
        assert result["uptime_s"] == 100.0
        assert result["num_control_loops"] == 50
        assert result["loop_duration_s"]["mean"] == 0.3

    def test_all_fields_in_model_dump(self):
        """Ensure model_dump() includes all fields."""
        metrics = ControllerHealthMetrics()
        result = metrics.model_dump()

        expected_keys = [
            "timestamp",
            "controller_start_time",
            "uptime_s",
            "num_control_loops",
            "last_control_loop_time",
            "loop_duration_s",
            "loops_per_second",
            "last_sleep_duration_s",
            "expected_sleep_duration_s",
            "event_loop_delay_s",
            "num_asyncio_tasks",
            "deployment_state_update_duration_s",
            "application_state_update_duration_s",
            "proxy_state_update_duration_s",
            "node_update_duration_s",
            "handle_metrics_delay_ms",
            "replica_metrics_delay_ms",
            "process_memory_mb",
        ]

        for key in expected_keys:
            assert key in result, f"Missing key: {key}"


class TestCollectHealthMetrics:
    """Tests for the health metrics collection logic."""

    def test_loop_statistics_computation(self):
        """Test that loop statistics are computed correctly from tracker data."""
        tracker = ControllerHealthMetricsTracker()

        # Record some loop durations
        durations = [0.1, 0.2, 0.3, 0.4, 0.5]
        for d in durations:
            tracker.record_loop_duration(d)

        # Verify tracker state
        assert len(tracker.loop_durations) == 5
        assert tracker.loop_durations[-1] == 0.5

        # Collect metrics and verify DurationStats
        metrics = tracker.collect_metrics()
        assert metrics.loop_duration_s is not None
        assert metrics.loop_duration_s.mean == 0.3
        assert metrics.loop_duration_s.min == 0.1
        assert metrics.loop_duration_s.max == 0.5
        assert metrics.loop_duration_s.std > 0

    def test_metrics_delay_statistics(self):
        """Test that metrics delay statistics are computed correctly."""
        tracker = ControllerHealthMetricsTracker()

        # Record handle metrics delays
        handle_delays = [10.0, 20.0, 30.0, 40.0, 50.0]
        for d in handle_delays:
            tracker.record_handle_metrics_delay(d)

        # Record replica metrics delays
        replica_delays = [5.0, 15.0, 25.0, 35.0, 45.0]
        for d in replica_delays:
            tracker.record_replica_metrics_delay(d)

        # Collect metrics and verify DurationStats
        metrics = tracker.collect_metrics()

        assert metrics.handle_metrics_delay_ms is not None
        assert metrics.handle_metrics_delay_ms.mean == 30.0
        assert metrics.handle_metrics_delay_ms.min == 10.0
        assert metrics.handle_metrics_delay_ms.max == 50.0

        assert metrics.replica_metrics_delay_ms is not None
        assert metrics.replica_metrics_delay_ms.mean == 25.0
        assert metrics.replica_metrics_delay_ms.min == 5.0
        assert metrics.replica_metrics_delay_ms.max == 45.0

    def test_empty_metrics_delays(self):
        """Test handling of empty metrics delay lists."""
        tracker = ControllerHealthMetricsTracker()

        # When no delays recorded, DurationStats should have zero values
        metrics = tracker.collect_metrics()

        assert metrics.handle_metrics_delay_ms is not None
        assert metrics.handle_metrics_delay_ms.mean == 0.0
        assert metrics.handle_metrics_delay_ms.max == 0.0

        assert metrics.replica_metrics_delay_ms is not None
        assert metrics.replica_metrics_delay_ms.mean == 0.0
        assert metrics.replica_metrics_delay_ms.max == 0.0

    def test_event_loop_delay_calculation(self):
        """Test event loop delay is calculated correctly."""
        from ray.serve._private.constants import CONTROL_LOOP_INTERVAL_S

        tracker = ControllerHealthMetricsTracker()

        # Case 1: Sleep took longer than expected (overloaded)
        tracker.last_sleep_duration_s = CONTROL_LOOP_INTERVAL_S + 0.5
        delay = max(0.0, tracker.last_sleep_duration_s - CONTROL_LOOP_INTERVAL_S)
        assert delay == 0.5

        # Case 2: Sleep took expected time (healthy)
        tracker.last_sleep_duration_s = CONTROL_LOOP_INTERVAL_S
        delay = max(0.0, tracker.last_sleep_duration_s - CONTROL_LOOP_INTERVAL_S)
        assert delay == 0.0

        # Case 3: Sleep was shorter (shouldn't happen, but handle it)
        tracker.last_sleep_duration_s = CONTROL_LOOP_INTERVAL_S - 0.1
        delay = max(0.0, tracker.last_sleep_duration_s - CONTROL_LOOP_INTERVAL_S)
        assert delay == 0.0

    def test_loops_per_second_calculation(self):
        """Test loops per second calculation."""
        import time

        tracker = ControllerHealthMetricsTracker()
        tracker.controller_start_time = time.time() - 10.0  # Started 10 seconds ago
        tracker.num_control_loops = 5

        now = time.time()
        uptime = now - tracker.controller_start_time
        loops_per_second = tracker.num_control_loops / uptime if uptime > 0 else 0.0

        # Should be approximately 0.5 loops per second
        assert 0.4 < loops_per_second < 0.6

    def test_last_control_loop_time_propagated(self):
        """Test that last_control_loop_time on the tracker is propagated through
        collect_metrics."""
        tracker = ControllerHealthMetricsTracker()

        # Default: tracker has not recorded a control loop yet.
        metrics = tracker.collect_metrics()
        assert metrics.last_control_loop_time == 0.0

        # Set a specific timestamp and verify it is reflected in collected metrics.
        tracker.last_control_loop_time = 12345.6789
        metrics = tracker.collect_metrics()
        assert metrics.last_control_loop_time == 12345.6789

        # Update it again and verify the latest value is returned.
        tracker.last_control_loop_time = 99999.0
        metrics = tracker.collect_metrics()
        assert metrics.last_control_loop_time == 99999.0

    def test_component_update_durations_tracked(self):
        """Test that component update durations are tracked with DurationStats."""
        tracker = ControllerHealthMetricsTracker()

        # Record some component update durations
        dsm_durations = [0.1, 0.2, 0.3, 0.4, 0.5]
        asm_durations = [0.2, 0.3, 0.4, 0.5, 0.6]
        proxy_durations = [0.3, 0.4, 0.5, 0.6, 0.7]
        node_durations = [0.05, 0.06, 0.07, 0.08, 0.09]

        for d in dsm_durations:
            tracker.record_dsm_update_duration(d)
        for d in asm_durations:
            tracker.record_asm_update_duration(d)
        for d in proxy_durations:
            tracker.record_proxy_update_duration(d)
        for d in node_durations:
            tracker.record_node_update_duration(d)

        # Collect metrics and verify DurationStats
        metrics = tracker.collect_metrics()

        assert metrics.deployment_state_update_duration_s is not None
        assert metrics.deployment_state_update_duration_s.mean == 0.3
        assert metrics.deployment_state_update_duration_s.min == 0.1
        assert metrics.deployment_state_update_duration_s.max == 0.5

        assert metrics.application_state_update_duration_s is not None
        assert metrics.application_state_update_duration_s.mean == 0.4
        assert metrics.application_state_update_duration_s.min == 0.2
        assert metrics.application_state_update_duration_s.max == 0.6

        assert metrics.proxy_state_update_duration_s is not None
        assert metrics.proxy_state_update_duration_s.mean == 0.5
        assert metrics.proxy_state_update_duration_s.min == 0.3
        assert metrics.proxy_state_update_duration_s.max == 0.7

        assert metrics.node_update_duration_s is not None
        assert abs(metrics.node_update_duration_s.mean - 0.07) < 0.0001
        assert metrics.node_update_duration_s.min == 0.05
        assert metrics.node_update_duration_s.max == 0.09


class TestControllerHealthMetricsTracker:
    """Tests for ControllerHealthMetricsTracker."""

    def test_record_loop_duration(self):
        """Test recording loop durations."""
        tracker = ControllerHealthMetricsTracker()

        tracker.record_loop_duration(0.5)
        assert len(tracker.loop_durations) == 1
        assert tracker.loop_durations[-1] == 0.5

        tracker.record_loop_duration(0.3)
        assert len(tracker.loop_durations) == 2
        assert tracker.loop_durations[-1] == 0.3

    def test_rolling_window_size(self):
        """Test that rolling window doesn't exceed max size."""
        tracker = ControllerHealthMetricsTracker()

        # Record more than the max history size
        for i in range(_HEALTH_METRICS_HISTORY_SIZE + 50):
            tracker.record_loop_duration(float(i))

        assert len(tracker.loop_durations) == _HEALTH_METRICS_HISTORY_SIZE
        # The oldest values should have been dropped
        assert tracker.loop_durations[0] == 50.0

    def test_record_handle_metrics_delay(self):
        """Test recording handle metrics delays."""
        tracker = ControllerHealthMetricsTracker()

        tracker.record_handle_metrics_delay(100.0)
        assert len(tracker.handle_metrics_delays) == 1
        assert tracker.handle_metrics_delays[-1] == 100.0

    def test_record_replica_metrics_delay(self):
        """Test recording replica metrics delays."""
        tracker = ControllerHealthMetricsTracker()

        tracker.record_replica_metrics_delay(50.0)
        assert len(tracker.replica_metrics_delays) == 1
        assert tracker.replica_metrics_delays[-1] == 50.0

    def test_multiple_delay_records(self):
        """Test recording multiple metrics delays."""
        tracker = ControllerHealthMetricsTracker()

        for i in range(10):
            tracker.record_handle_metrics_delay(float(i * 10))
            tracker.record_replica_metrics_delay(float(i * 5))

        assert len(tracker.handle_metrics_delays) == 10
        assert len(tracker.replica_metrics_delays) == 10
        assert tracker.handle_metrics_delays[-1] == 90.0
        assert tracker.replica_metrics_delays[-1] == 45.0

    def test_record_dsm_update_duration(self):
        """Test recording deployment state manager update durations."""
        tracker = ControllerHealthMetricsTracker()

        tracker.record_dsm_update_duration(0.1)
        assert len(tracker.dsm_update_durations) == 1
        assert tracker.dsm_update_durations[-1] == 0.1

        tracker.record_dsm_update_duration(0.2)
        assert len(tracker.dsm_update_durations) == 2
        assert tracker.dsm_update_durations[-1] == 0.2

    def test_record_asm_update_duration(self):
        """Test recording application state manager update durations."""
        tracker = ControllerHealthMetricsTracker()

        tracker.record_asm_update_duration(0.15)
        assert len(tracker.asm_update_durations) == 1
        assert tracker.asm_update_durations[-1] == 0.15

    def test_record_proxy_update_duration(self):
        """Test recording proxy state update durations."""
        tracker = ControllerHealthMetricsTracker()

        tracker.record_proxy_update_duration(0.25)
        assert len(tracker.proxy_update_durations) == 1
        assert tracker.proxy_update_durations[-1] == 0.25

    def test_record_node_update_duration(self):
        """Test recording node update durations."""
        tracker = ControllerHealthMetricsTracker()

        tracker.record_node_update_duration(0.05)
        assert len(tracker.node_update_durations) == 1
        assert tracker.node_update_durations[-1] == 0.05

    def test_component_duration_rolling_window(self):
        """Test that component duration rolling windows respect max size."""
        tracker = ControllerHealthMetricsTracker()

        # Record more than the max history size
        for i in range(_HEALTH_METRICS_HISTORY_SIZE + 50):
            tracker.record_dsm_update_duration(float(i))

        assert len(tracker.dsm_update_durations) == _HEALTH_METRICS_HISTORY_SIZE
        # The oldest values should have been dropped
        assert tracker.dsm_update_durations[0] == 50.0


def _app_status_controller(
    statuses, ingress_running, ingress="ingress", endpoints=None
):
    controller = ServeController.__new__(ServeController)
    controller.endpoint_state = MagicMock()
    controller.endpoint_state.get_endpoints.side_effect = lambda: endpoints or {}
    controller.long_poll_host = MagicMock()
    controller._last_broadcasted_app_statuses = None
    controller.application_state_manager = MagicMock()
    controller.application_state_manager.list_app_statuses.side_effect = (
        lambda: statuses
    )
    controller.application_state_manager.get_ingress_deployment_name.return_value = (
        ingress
    )
    controller.deployment_state_manager = MagicMock()
    controller.deployment_state_manager.get_num_running_replicas.side_effect = (
        lambda _: ingress_running[0]
    )
    return controller


def test_broadcast_app_statuses_only_on_change():
    """The proxies get {app name: (status, serving)} once per change."""
    statuses = {"app": MagicMock(status=ApplicationStatus.DEPLOYING)}
    controller = _app_status_controller(statuses, ingress_running=[0])

    controller.broadcast_app_statuses_if_changed()
    controller.broadcast_app_statuses_if_changed()
    controller.long_poll_host.notify_changed.assert_called_once_with(
        {
            LongPollNamespace.APPLICATION_STATUSES: {
                "app": (ApplicationStatus.DEPLOYING, False)
            }
        }
    )

    statuses["app"] = MagicMock(status=ApplicationStatus.RUNNING)
    controller.broadcast_app_statuses_if_changed()
    assert controller.long_poll_host.notify_changed.call_count == 2
    controller.long_poll_host.notify_changed.assert_called_with(
        {
            LongPollNamespace.APPLICATION_STATUSES: {
                "app": (ApplicationStatus.RUNNING, True)
            }
        }
    )


def test_broadcast_app_statuses_serving_follows_ingress_replicas():
    """DEPLOYING is serving only while the ingress has running replicas."""
    from ray.serve._private.common import DeploymentID

    ingress_running = [2]
    statuses = {"app": MagicMock(status=ApplicationStatus.DEPLOYING)}
    controller = _app_status_controller(statuses, ingress_running=ingress_running)

    controller.broadcast_app_statuses_if_changed()
    controller.long_poll_host.notify_changed.assert_called_with(
        {
            LongPollNamespace.APPLICATION_STATUSES: {
                "app": (ApplicationStatus.DEPLOYING, True)
            }
        }
    )
    controller.deployment_state_manager.get_num_running_replicas.assert_called_with(
        DeploymentID(name="ingress", app_name="app")
    )

    ingress_running[0] = 0
    controller.broadcast_app_statuses_if_changed()
    controller.long_poll_host.notify_changed.assert_called_with(
        {
            LongPollNamespace.APPLICATION_STATUSES: {
                "app": (ApplicationStatus.DEPLOYING, False)
            }
        }
    )

    for status in (
        ApplicationStatus.DEPLOY_FAILED,
        ApplicationStatus.UNHEALTHY,
        ApplicationStatus.DELETING,
    ):
        ingress_running[0] = 3
        statuses["app"] = MagicMock(status=status)
        controller.broadcast_app_statuses_if_changed()
        controller.long_poll_host.notify_changed.assert_called_with(
            {LongPollNamespace.APPLICATION_STATUSES: {"app": (status, False)}}
        )


def test_broadcast_app_statuses_serving_during_declarative_rebuild():
    """A rebuild clears the target ingress; fall back to the routed endpoint."""
    from ray.serve._private.common import DeploymentID

    old_ingress = DeploymentID(name="old_ingress", app_name="app")
    statuses = {"app": MagicMock(status=ApplicationStatus.DEPLOYING)}
    controller = _app_status_controller(
        statuses,
        ingress_running=[1],
        ingress=None,
        endpoints={
            DeploymentID(name="other_ingress", app_name="other"): {"route": "/o"},
            old_ingress: {"route": "/"},
        },
    )

    controller.broadcast_app_statuses_if_changed()
    controller.long_poll_host.notify_changed.assert_called_with(
        {
            LongPollNamespace.APPLICATION_STATUSES: {
                "app": (ApplicationStatus.DEPLOYING, True)
            }
        }
    )
    controller.deployment_state_manager.get_num_running_replicas.assert_called_with(
        old_ingress
    )


def test_broadcast_app_statuses_not_serving_on_first_build():
    """No ingress and no routed endpoint yet (first deploy) is not serving."""
    statuses = {"app": MagicMock(status=ApplicationStatus.DEPLOYING)}
    controller = _app_status_controller(
        statuses, ingress_running=[1], ingress=None, endpoints={}
    )

    controller.broadcast_app_statuses_if_changed()
    controller.long_poll_host.notify_changed.assert_called_with(
        {
            LongPollNamespace.APPLICATION_STATUSES: {
                "app": (ApplicationStatus.DEPLOYING, False)
            }
        }
    )
    controller.deployment_state_manager.get_num_running_replicas.assert_not_called()


def test_get_actor_init_error():
    """Recover the exception raised by an actor's __init__ from its death error.

    Pins the ActorDiedError(RayTaskError) -> RayTaskError.cause layout that
    serve.start relies on to surface an invalid tracing config cleanly,
    including after the pickling Ray does to ship the error to the caller.
    """
    original = InvalidTracingConfigError("Invalid tracing config: bad exporter")
    died = ActorDiedError.from_task_error(RayTaskError("__init__", "tb", original))
    died = pickle.loads(pickle.dumps(died))
    assert died.actor_init_failed
    recovered = _get_actor_init_error(died)
    assert isinstance(recovered, InvalidTracingConfigError)
    assert str(recovered) == str(original)

    # A system-level death (not an __init__ failure) has no init error.
    assert _get_actor_init_error(ActorDiedError()) is None
    # Nor does an init failure that doesn't carry a RayTaskError.
    assert _get_actor_init_error(RayActorError(actor_init_failed=True)) is None


def _proxy_startup_error(error_type):
    cause = RuntimeError("proxy failed")
    if error_type is RayTaskError:
        # What ready() surfaces when the proxy's server fails to start.
        return RayTaskError("ready", "tb", cause).as_instanceof_cause()
    # What a proxy constructor failure surfaces.
    return ActorDiedError.from_task_error(RayTaskError("__init__", "tb", cause))


@pytest.fixture
def no_running_serve():
    with mock.patch.object(
        api, "_check_cached_client_alive", return_value=(None, None)
    ), mock.patch.object(
        api, "_get_global_client", side_effect=api.RayServeException()
    ), mock.patch.object(
        api, "_set_global_client"
    ) as set_global_client, mock.patch.object(
        api.usage_lib, "record_library_usage"
    ):
        yield set_global_client


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("error_type", [ActorDiedError, RayTaskError])
def test_failed_proxy_start_reraises(no_running_serve, use_async, error_type):
    """A proxy startup failure is re-raised as is and sets no client; the
    controller keeps running and replaces the proxy."""
    error = _proxy_startup_error(error_type)

    async def failing_ready():
        raise error

    refs = [failing_ready()] if use_async else ["ready_ref"]
    with mock.patch.object(
        api, "_create_controller_and_proxy_refs", return_value=(object(), refs)
    ), mock.patch.object(api.ray, "get", side_effect=error), mock.patch.object(
        api.ray, "kill"
    ) as kill:
        with pytest.raises(type(error)) as exc:
            if use_async:
                asyncio.run(api.serve_start_async())
            else:
                api.serve_start()

    assert exc.value is error
    kill.assert_not_called()
    no_running_serve.assert_not_called()


def test_proxy_start_timeout(no_running_serve):
    """A slow proxy may still become ready, so a timeout only raises."""
    with mock.patch.object(
        api, "_create_controller_and_proxy_refs", return_value=(object(), ["ref"])
    ), mock.patch.object(api.ray, "get", side_effect=GetTimeoutError()):
        with pytest.raises(TimeoutError, match="HTTP proxies not available"):
            api.serve_start()
    no_running_serve.assert_not_called()


class TestConfigCheckpoint:
    def _read(self, checkpoint):
        return ServeController._read_config_checkpoint(
            SimpleNamespace(kv_store=SimpleNamespace(get=lambda _key: checkpoint))
        )

    def test_reads_checkpoint_written_before_config_id(self):
        """Four-field checkpoints from older controllers still load."""
        app = {"name": "a", "import_path": "fake.a"}
        legacy = pickle.dumps((1.0, None, TargetCapacityDirection.UP, {"a": app}))
        deployment_time, config, direction = self._read(legacy)
        assert deployment_time == 1.0
        assert direction == TargetCapacityDirection.UP
        assert [a.name for a in config.applications] == ["a"]
        assert config.config_id is None

    def test_reads_config_id(self):
        app = {"name": "a", "import_path": "fake.a"}
        current = pickle.dumps((1.0, None, None, {"a": app}, "c1"))
        _, config, _ = self._read(current)
        assert config.config_id == "c1"
        assert self._read(None) == (0.0, None, None)


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", "-s", __file__]))
