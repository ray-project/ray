import os
import sys
import unittest

# coding: utf-8
from unittest.mock import patch

import pytest

from ray.autoscaler.v2.instance_manager.common import InstanceUtil
from ray.core.generated.instance_manager_pb2 import Instance


class InstanceUtilTest(unittest.TestCase):
    def test_basic(self):
        # New instance.
        instance = InstanceUtil.new_instance("i-123", "type_1", Instance.QUEUED)
        assert instance.instance_id == "i-123"
        assert instance.instance_type == "type_1"
        assert instance.status == Instance.QUEUED

        # Set status.
        assert InstanceUtil.set_status(instance, Instance.REQUESTED)
        assert instance.status == Instance.REQUESTED

        # Set status with invalid status.
        assert not InstanceUtil.set_status(instance, Instance.RAY_RUNNING)

        assert not InstanceUtil.set_status(instance, Instance.UNKNOWN)

    def test_transition_graph(self):
        # Assert on each edge in the graph.
        all_status = set(Instance.InstanceStatus.values())

        g = InstanceUtil.get_valid_transitions()

        assert g[Instance.QUEUED] == {
            Instance.REQUESTED,
            Instance.ALLOCATED,
            Instance.TERMINATED,
        }
        all_status.remove(Instance.QUEUED)

        assert g[Instance.REQUESTED] == {
            Instance.ALLOCATED,
            Instance.QUEUED,
            Instance.ALLOCATION_FAILED,
        }
        all_status.remove(Instance.REQUESTED)

        assert g[Instance.ALLOCATED] == {
            Instance.RAY_INSTALLING,
            Instance.RAY_RUNNING,
            Instance.RAY_STOPPING,
            Instance.RAY_STOPPED,
            Instance.TERMINATING,
            Instance.TERMINATED,
            Instance.ALLOCATION_TIMEOUT,
        }
        all_status.remove(Instance.ALLOCATED)

        assert g[Instance.RAY_INSTALLING] == {
            Instance.RAY_RUNNING,
            Instance.RAY_INSTALL_FAILED,
            Instance.RAY_STOPPED,
            Instance.TERMINATING,
            Instance.TERMINATED,
        }
        all_status.remove(Instance.RAY_INSTALLING)

        assert g[Instance.RAY_RUNNING] == {
            Instance.RAY_STOP_REQUESTED,
            Instance.RAY_STOPPING,
            Instance.RAY_STOPPED,
            Instance.TERMINATING,
            Instance.TERMINATED,
        }
        all_status.remove(Instance.RAY_RUNNING)

        assert g[Instance.ALLOCATION_TIMEOUT] == {
            Instance.TERMINATING,
            Instance.TERMINATED,
        }
        all_status.remove(Instance.ALLOCATION_TIMEOUT)

        assert g[Instance.RAY_STOP_REQUESTED] == {
            Instance.RAY_STOPPING,
            Instance.RAY_STOPPED,
            Instance.TERMINATING,
            Instance.TERMINATED,
            Instance.RAY_RUNNING,
        }
        all_status.remove(Instance.RAY_STOP_REQUESTED)

        assert g[Instance.RAY_STOPPING] == {
            Instance.RAY_STOPPED,
            Instance.TERMINATING,
            Instance.TERMINATED,
        }

        all_status.remove(Instance.RAY_STOPPING)

        assert g[Instance.RAY_STOPPED] == {Instance.TERMINATED, Instance.TERMINATING}
        all_status.remove(Instance.RAY_STOPPED)

        assert g[Instance.TERMINATING] == {
            Instance.TERMINATED,
            Instance.TERMINATION_FAILED,
        }
        all_status.remove(Instance.TERMINATING)

        assert g[Instance.TERMINATION_FAILED] == {
            Instance.TERMINATING,
            Instance.TERMINATED,
        }
        all_status.remove(Instance.TERMINATION_FAILED)

        assert g[Instance.TERMINATED] == set()
        all_status.remove(Instance.TERMINATED)

        assert g[Instance.ALLOCATION_FAILED] == set()
        all_status.remove(Instance.ALLOCATION_FAILED)

        assert g[Instance.RAY_INSTALL_FAILED] == {
            Instance.TERMINATED,
            Instance.TERMINATING,
        }
        all_status.remove(Instance.RAY_INSTALL_FAILED)

        assert g[Instance.UNKNOWN] == set()
        all_status.remove(Instance.UNKNOWN)

        assert len(all_status) == 0

    @patch("time.time_ns")
    def test_status_time(self, mock_time):
        mock_time.return_value = 1
        instance = InstanceUtil.new_instance("i-123", "type_1", Instance.QUEUED)
        # OK
        assert (
            InstanceUtil.get_status_transition_times_ns(instance, Instance.QUEUED)[0]
            == 1
        )
        # No filter.
        assert InstanceUtil.get_status_transition_times_ns(
            instance,
        ) == [1]

        # Missing status returns empty list
        assert (
            InstanceUtil.get_status_transition_times_ns(instance, Instance.REQUESTED)
            == []
        )

        # Multiple status.
        mock_time.return_value = 2
        InstanceUtil.set_status(instance, Instance.REQUESTED)
        mock_time.return_value = 3
        InstanceUtil.set_status(instance, Instance.QUEUED)
        mock_time.return_value = 4
        InstanceUtil.set_status(instance, Instance.REQUESTED)
        assert InstanceUtil.get_status_transition_times_ns(
            instance, Instance.QUEUED
        ) == [1, 3]

    @patch("ray.autoscaler.v2.instance_manager.common.MAX_STATUS_HISTORY_LENGTH", 10)
    @patch("time.time_ns")
    def test_status_history_is_bounded(self, mock_time):
        mock_time.return_value = 0
        instance = InstanceUtil.new_instance("i-123", "type_1", Instance.QUEUED)
        for attempt in range(100):
            mock_time.return_value = 2 * attempt + 1
            assert InstanceUtil.set_status(instance, Instance.REQUESTED)
            mock_time.return_value += 1
            assert InstanceUtil.set_status(instance, Instance.QUEUED)

        instance = Instance.FromString(instance.SerializeToString())
        assert len(instance.status_history) == 10
        assert instance.status_history[0].timestamp_ns == 191
        assert instance.status_history[-1].timestamp_ns == 200
        mock_time.return_value += 2 * 1_000_000_000
        assert InstanceUtil.has_timeout(instance, timeout_s=1)

    @patch("time.time_ns")
    def test_get_last_status_transition(self, mock_time):
        mock_time.return_value = 1
        instance = InstanceUtil.new_instance("i-123", "type_1", Instance.QUEUED)
        assert (
            InstanceUtil.get_last_status_transition(instance).instance_status
            == Instance.QUEUED
        )
        assert InstanceUtil.get_last_status_transition(instance).timestamp_ns == 1

        mock_time.return_value = 2
        InstanceUtil.set_status(instance, Instance.REQUESTED)
        assert (
            InstanceUtil.get_last_status_transition(instance).instance_status
            == Instance.REQUESTED
        )
        assert InstanceUtil.get_last_status_transition(instance).timestamp_ns == 2

        mock_time.return_value = 3
        InstanceUtil.set_status(instance, Instance.QUEUED)
        assert (
            InstanceUtil.get_last_status_transition(instance).instance_status
            == Instance.QUEUED
        )
        assert InstanceUtil.get_last_status_transition(instance).timestamp_ns == 3

        assert (
            InstanceUtil.get_last_status_transition(
                instance, select_instance_status=Instance.REQUESTED
            ).instance_status
            == Instance.REQUESTED
        )
        assert (
            InstanceUtil.get_last_status_transition(
                instance, select_instance_status=Instance.REQUESTED
            ).timestamp_ns
            == 2
        )

        assert (
            InstanceUtil.get_last_status_transition(
                instance, select_instance_status=Instance.RAY_RUNNING
            )
            is None
        )

    def test_is_cloud_instance_allocated(self):
        all_status = set(Instance.InstanceStatus.values())
        instance = InstanceUtil.new_instance("i-123", "type_1", Instance.QUEUED)
        positive_status = {
            Instance.ALLOCATED,
            Instance.RAY_INSTALLING,
            Instance.RAY_INSTALL_FAILED,
            Instance.RAY_RUNNING,
            Instance.RAY_STOP_REQUESTED,
            Instance.RAY_STOPPING,
            Instance.RAY_STOPPED,
            Instance.TERMINATING,
            Instance.TERMINATION_FAILED,
            Instance.ALLOCATION_TIMEOUT,
        }
        for s in positive_status:
            instance.status = s
            assert InstanceUtil.is_cloud_instance_allocated(instance.status)
            all_status.remove(s)

        # Unknown not possible.
        all_status.remove(Instance.UNKNOWN)
        for s in all_status:
            instance.status = s
            assert not InstanceUtil.is_cloud_instance_allocated(instance.status)

    def test_is_ray_running(self):
        all_statuses = set(Instance.InstanceStatus.values())
        positive_statuses = {
            Instance.RAY_RUNNING,
            Instance.RAY_STOP_REQUESTED,
            Instance.RAY_STOPPING,
        }
        all_statuses.remove(Instance.UNKNOWN)
        for s in positive_statuses:
            assert InstanceUtil.is_ray_running(s)
            all_statuses.remove(s)

        for s in all_statuses:
            assert not InstanceUtil.is_ray_running(s)

    def test_is_ray_pending(self):
        all_statuses = set(Instance.InstanceStatus.values())
        all_statuses.remove(Instance.UNKNOWN)
        positive_statuses = {
            Instance.QUEUED,
            Instance.REQUESTED,
            Instance.RAY_INSTALLING,
            Instance.ALLOCATED,
        }
        for s in positive_statuses:
            assert InstanceUtil.is_ray_pending(s), Instance.InstanceStatus.Name(s)
            all_statuses.remove(s)

        for s in all_statuses:
            assert not InstanceUtil.is_ray_pending(s), Instance.InstanceStatus.Name(s)

    def test_is_ray_running_reachable(self):
        all_status = set(Instance.InstanceStatus.values())
        positive_status = {
            Instance.QUEUED,
            Instance.REQUESTED,
            Instance.ALLOCATED,
            Instance.RAY_INSTALLING,
            Instance.RAY_RUNNING,
            Instance.RAY_STOP_REQUESTED,
        }
        for s in positive_status:
            assert InstanceUtil.is_ray_running_reachable(
                s
            ), Instance.InstanceStatus.Name(s)
            all_status.remove(s)

        # Unknown not possible.
        all_status.remove(Instance.UNKNOWN)
        for s in all_status:
            assert not InstanceUtil.is_ray_running_reachable(
                s
            ), Instance.InstanceStatus.Name(s)

    def test_reachable_from(self):
        def add_reachable_from(reachable, src, transitions):
            reachable[src] = set()
            for dst in transitions[src]:
                reachable[src].add(dst)
                reachable[src] |= (
                    reachable[dst] if reachable[dst] is not None else set()
                )

        expected_reachable = {s: None for s in Instance.InstanceStatus.values()}

        # Error status and terminal status.
        expected_reachable[Instance.ALLOCATION_FAILED] = set()
        expected_reachable[Instance.UNKNOWN] = set()
        expected_reachable[Instance.TERMINATED] = set()

        transitions = InstanceUtil.get_valid_transitions()

        # Recursively build the reachable set from terminal statuses.
        add_reachable_from(expected_reachable, Instance.TERMINATION_FAILED, transitions)
        add_reachable_from(expected_reachable, Instance.TERMINATING, transitions)
        # Add TERMINATION_FAILED again since it's also reachable from TERMINATING.
        add_reachable_from(expected_reachable, Instance.TERMINATION_FAILED, transitions)
        add_reachable_from(expected_reachable, Instance.RAY_STOPPED, transitions)
        add_reachable_from(expected_reachable, Instance.RAY_STOPPING, transitions)
        add_reachable_from(expected_reachable, Instance.RAY_STOP_REQUESTED, transitions)
        add_reachable_from(expected_reachable, Instance.RAY_RUNNING, transitions)
        # Add RAY_STOP_REQUESTED again since it's also reachable from RAY_RUNNING.
        add_reachable_from(expected_reachable, Instance.RAY_STOP_REQUESTED, transitions)
        add_reachable_from(expected_reachable, Instance.RAY_INSTALL_FAILED, transitions)
        add_reachable_from(expected_reachable, Instance.RAY_INSTALLING, transitions)
        add_reachable_from(expected_reachable, Instance.ALLOCATED, transitions)
        add_reachable_from(expected_reachable, Instance.REQUESTED, transitions)
        add_reachable_from(expected_reachable, Instance.QUEUED, transitions)
        # Add REQUESTED again since it's also reachable from QUEUED.
        add_reachable_from(expected_reachable, Instance.REQUESTED, transitions)
        add_reachable_from(expected_reachable, Instance.ALLOCATION_TIMEOUT, transitions)

        for s, expected in expected_reachable.items():
            assert InstanceUtil.get_reachable_statuses(s) == expected, (
                f"reachable_from({s}) = {InstanceUtil.get_reachable_statuses(s)} "
                f"!= {expected}"
            )

    def test_is_solicited_stop(self):
        # Positive 1: RAY_STOP_REQUESTED -> RAY_STOPPED.
        inst_direct = InstanceUtil.new_instance("i-1", "tpu", Instance.RAY_RUNNING)
        assert InstanceUtil.set_status(inst_direct, Instance.RAY_STOP_REQUESTED)
        assert InstanceUtil.set_status(inst_direct, Instance.RAY_STOPPED)
        assert InstanceUtil.is_solicited_stop(inst_direct)

        # Positive 2: RAY_STOP_REQUESTED -> RAY_STOPPING -> RAY_STOPPED.
        inst_draining = InstanceUtil.new_instance("i-2", "tpu", Instance.RAY_RUNNING)
        assert InstanceUtil.set_status(inst_draining, Instance.RAY_STOP_REQUESTED)
        assert InstanceUtil.set_status(inst_draining, Instance.RAY_STOPPING)
        assert InstanceUtil.set_status(inst_draining, Instance.RAY_STOPPED)
        assert InstanceUtil.is_solicited_stop(inst_draining)

        # Negative 1: Unsolicited crash (RAY_RUNNING -> RAY_STOPPED).
        inst_crash = InstanceUtil.new_instance("i-3", "tpu", Instance.RAY_RUNNING)
        assert InstanceUtil.set_status(inst_crash, Instance.RAY_STOPPED)
        assert not InstanceUtil.is_solicited_stop(inst_crash)

        # Negative 2: Unsolicited RAY_STOPPING -> RAY_STOPPED (no RAY_STOP_REQUESTED).
        inst_unsolicited_drain = InstanceUtil.new_instance(
            "i-4", "tpu", Instance.RAY_RUNNING
        )
        assert InstanceUtil.set_status(inst_unsolicited_drain, Instance.RAY_STOPPING)
        assert InstanceUtil.set_status(inst_unsolicited_drain, Instance.RAY_STOPPED)
        assert not InstanceUtil.is_solicited_stop(inst_unsolicited_drain)

        # Negative 3: Still RAY_STOP_REQUESTED / RAY_STOPPING (not RAY_STOPPED yet).
        inst_pending = InstanceUtil.new_instance("i-5", "tpu", Instance.RAY_RUNNING)
        assert InstanceUtil.set_status(inst_pending, Instance.RAY_STOP_REQUESTED)
        assert not InstanceUtil.is_solicited_stop(inst_pending)

        # Negative 4: Single-entry RAY_STOPPED history.
        inst_short = InstanceUtil.new_instance("i-6", "tpu", Instance.RAY_STOPPED)
        assert not InstanceUtil.is_solicited_stop(inst_short)

        # Negative 5: Rejected drain (RAY_STOP_REQUESTED -> RAY_RUNNING) followed by
        # an unsolicited crash (-> RAY_STOPPED) must not count as a solicited stop.
        inst_rejected_drain = InstanceUtil.new_instance(
            "i-7", "tpu", Instance.RAY_RUNNING
        )
        assert InstanceUtil.set_status(inst_rejected_drain, Instance.RAY_STOP_REQUESTED)
        assert InstanceUtil.set_status(inst_rejected_drain, Instance.RAY_RUNNING)
        assert InstanceUtil.set_status(inst_rejected_drain, Instance.RAY_STOPPED)
        assert not InstanceUtil.is_solicited_stop(inst_rejected_drain)

        # Trimmed status_history (MAX_STATUS_HISTORY_LENGTH) preserves solicited-stop
        # classification at the tail for both solicited and rejected-then-crashed cases.
        from ray.autoscaler.v2.instance_manager.common import MAX_STATUS_HISTORY_LENGTH

        inst_trimmed_solicited = InstanceUtil.new_instance(
            "i-8", "tpu", Instance.RAY_RUNNING
        )
        for _ in range(MAX_STATUS_HISTORY_LENGTH + 5):
            assert InstanceUtil.set_status(
                inst_trimmed_solicited, Instance.RAY_STOP_REQUESTED
            )
            assert InstanceUtil.set_status(inst_trimmed_solicited, Instance.RAY_RUNNING)
        assert InstanceUtil.set_status(
            inst_trimmed_solicited, Instance.RAY_STOP_REQUESTED
        )
        assert InstanceUtil.set_status(inst_trimmed_solicited, Instance.RAY_STOPPING)
        assert InstanceUtil.set_status(inst_trimmed_solicited, Instance.RAY_STOPPED)
        assert len(inst_trimmed_solicited.status_history) == MAX_STATUS_HISTORY_LENGTH
        assert InstanceUtil.is_solicited_stop(inst_trimmed_solicited)

        inst_trimmed_crashed = InstanceUtil.new_instance(
            "i-9", "tpu", Instance.RAY_RUNNING
        )
        for _ in range(MAX_STATUS_HISTORY_LENGTH + 5):
            assert InstanceUtil.set_status(
                inst_trimmed_crashed, Instance.RAY_STOP_REQUESTED
            )
            assert InstanceUtil.set_status(inst_trimmed_crashed, Instance.RAY_RUNNING)
        assert InstanceUtil.set_status(inst_trimmed_crashed, Instance.RAY_STOPPED)
        assert len(inst_trimmed_crashed.status_history) == MAX_STATUS_HISTORY_LENGTH
        assert not InstanceUtil.is_solicited_stop(inst_trimmed_crashed)


if __name__ == "__main__":
    if os.environ.get("PARALLEL_CI"):
        sys.exit(pytest.main(["-n", "auto", "--boxed", "-vs", __file__]))
    else:
        sys.exit(pytest.main(["-sv", __file__]))
