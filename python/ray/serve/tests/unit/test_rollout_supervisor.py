import sys
from typing import Dict, List, Optional

import pytest

from ray.serve._private.application_state import ApplicationStatusInfo
from ray.serve._private.common import ConfigSnapshot, RolloutState
from ray.serve._private.rollout_supervisor import RolloutSupervisor
from ray.serve.schema import ApplicationStatus


class MockApplicationStateManager:
    """
    Lightweight mock that tracks per-app statuses for unit testing
    the RolloutSupervisor without a real ApplicationStateManager.
    """

    def __init__(self):
        self._app_statuses: Dict[str, ApplicationStatusInfo] = {}

    def set_app_status(self, app_name, status) -> ApplicationStatusInfo:
        self._app_statuses[app_name] = ApplicationStatusInfo(
            status,
            message="",
            deployment_timestamp=0.0,
        )

    def remove_app(self, app_name):
        """Simulate an app that has finished deleting."""
        del self._app_statuses[app_name]

    def apply_app_configs(self, config: ConfigSnapshot):
        """Simulate apply_app_configs by setting all apps to DEPLOYING."""
        for app_name in config.config_dict:
            self.set_app_status(app_name, ApplicationStatus.DEPLOYING)

    def list_app_statuses(self) -> Dict[str, ApplicationStatusInfo]:
        return self._app_statuses


@pytest.fixture
def deployed_all_running():
    def _deploy(apps, auto_rollback=True):
        asm, rs, new_config = initialise(apps, auto_rollback)
        for app in apps:
            asm.set_app_status(app, ApplicationStatus.RUNNING)
        assert not rs.update()
        return asm, rs, new_config

    return _deploy


def make_config(apps: List, auto_rollback: bool = True) -> ConfigSnapshot:
    return ConfigSnapshot(
        config_dict={name: {} for name in apps},
        auto_rollback_enabled=auto_rollback,
    )


def check_supervisor_state(
    rs: RolloutSupervisor,
    current_config: ConfigSnapshot,
    last_good_config: Optional[ConfigSnapshot],
    state: RolloutState,
):
    """Assert that the supervisor's current_config, last_good_config, and
    state match the expected values."""
    assert rs.current_config == current_config, (
        f"Current config doesnt match: expected {current_config} "
        f"but got {rs.current_config}"
    )
    assert rs.last_good_config == last_good_config, (
        f"Last good config is incorrect: expected {last_good_config} "
        f"but got {rs.last_good_config}"
    )
    assert rs.state == state, f"States differ, expected {state} but got {rs.state}"


def initialise(apps: Optional[List] = None, auto_rollback=True):
    """
    1. Create a MockApplicationStateManager and RolloutSupervisor.
    2. Build a config from apps, and call on_new_config to enter WATCHING.
    3. Sets all apps to DEPLOYING to simulate apply_app_configs()."""
    if apps is None:
        apps = ["app1"]
    asm = MockApplicationStateManager()
    rs = RolloutSupervisor(asm)
    new_config = make_config(apps, auto_rollback)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    return asm, rs, new_config


def test_partially_deploying_then_running():
    """Test WATCHING -> WATCHING (partial progress) -> IDLE (all RUNNING).

    Verifies that the supervisor stays in WATCHING while only some apps are
    RUNNING and others still deploying, and transitions to IDLE once all apps reach RUNNING.
    """
    apps = ["app1", "app2"]
    asm, rs, config = initialise(apps)
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    asm.set_app_status("app1", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    asm.set_app_status("app2", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.IDLE)


def test_unhealthy_then_running():
    """Test WATCHING ->WATCHING(one running, one deploying)->WATCHING(one unhealthy,one running)->IDLE(all running).

    Verifies that the supervisor stays in WATCHING while one app is unhealthy, and transitions to IDLE
    once all apps reach RUNNING.
    """
    apps = ["app1", "app2"]
    asm, rs, config = initialise(apps)
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    asm.set_app_status("app1", ApplicationStatus.RUNNING)
    asm.set_app_status("app2", ApplicationStatus.DEPLOYING)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    asm.set_app_status("app1", ApplicationStatus.UNHEALTHY)
    asm.set_app_status("app2", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    asm.set_app_status("app1", ApplicationStatus.RUNNING)
    asm.set_app_status("app2", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.IDLE)


def test_deploy_failed_takes_priority_over_missing_app(deployed_all_running):
    """Test that DEPLOY_FAILED is detected even when another app is missing
    from the status manager.

    A deleted app should not mask a failure on a different app.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app3", "app4"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    # app3 finished deleting outside the declarative config.
    asm.remove_app("app3")
    asm.set_app_status("app4", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)


def test_no_rollback_without_last_good():
    """Test WATCHING -> IDLE when deploy fails with no last_good config.

    When no prior successful config exists, the supervisor cannot rollback
    and transitions directly to IDLE.
    """
    apps = ["app1", "app2"]
    asm, rs, config = initialise(apps)
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    asm.set_app_status("app1", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    asm.set_app_status("app2", ApplicationStatus.DEPLOY_FAILED)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.IDLE)


def test_rollback_on_failure(deployed_all_running):
    """Test IDLE -> WATCHING -> ROLLING_BACK -> ROLLED_BACK.

    A successful deploy establishes last_good, then a new deploy fails.
    The supervisor triggers rollback and transitions to ROLLED_BACK once
    the rollback config reaches RUNNING.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)
    check_supervisor_state(rs, config, config, RolloutState.IDLE)

    apps_new = ["app3", "app4", "app5"]
    new_config = make_config(apps_new, auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    check_supervisor_state(rs, new_config, config, RolloutState.WATCHING)

    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    asm.set_app_status("app5", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)

    for app in apps:
        asm.set_app_status(app, ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLED_BACK)


def test_rollback_ping_pong(deployed_all_running):
    """Test ROLLING_BACK -> ROLLBACK_FAILED -> (new config) -> WATCHING.

    After a deploy fails and the rollback also fails, the supervisor
    enters ROLLBACK_FAILED. A fresh config submission resets the supervisor
    to WATCHING.
    """
    apps = ["app1", "app2", "app3"]
    asm, rs, config = deployed_all_running(apps)
    check_supervisor_state(rs, config, config, RolloutState.IDLE)

    new_config = make_config(apps=["app3", "app4", "app5"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    check_supervisor_state(rs, new_config, config, RolloutState.WATCHING)

    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    asm.set_app_status("app5", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)

    for app in apps:
        asm.set_app_status(app, ApplicationStatus.DEPLOY_FAILED)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.ROLLBACK_FAILED)

    fresh_config = make_config(apps=["app6"], auto_rollback=True)
    rs.on_new_config(fresh_config)
    asm.apply_app_configs(fresh_config)
    check_supervisor_state(rs, fresh_config, None, RolloutState.WATCHING)


def test_new_config_supersedes_watching():
    """Test that a new config submitted while WATCHING replaces the current
    config and stays in WATCHING.
    """
    apps = ["app1", "app2", "app3"]
    asm, rs, config = initialise(apps)
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)
    new_config = make_config(apps=["app3", "app4", "app5"])
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    check_supervisor_state(rs, new_config, None, RolloutState.WATCHING)


def test_new_config_supersedes_rolling_back(deployed_all_running):
    """Test that a new config submitted while ROLLING_BACK cancels the
    rollback and resets the supervisor to WATCHING with the new config.
    """
    apps = ["app1", "app2", "app3"]
    asm, rs, config = deployed_all_running(apps)
    check_supervisor_state(rs, config, config, RolloutState.IDLE)

    new_config = make_config(apps=["app3", "app4", "app5"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)

    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    asm.set_app_status("app5", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)

    supersede_config = make_config(apps=["app6"])
    rs.on_new_config(supersede_config)
    asm.apply_app_configs(supersede_config)
    check_supervisor_state(rs, supersede_config, config, RolloutState.WATCHING)


def test_disabled_rollback_promotes_on_success():
    """Test that auto_rollback=False config is still promoted to last_good
    when all apps reach RUNNING.
    """
    apps = ["app1", "app2", "app3"]
    asm, rs, config = initialise(apps, auto_rollback=False)
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    for app in apps:
        asm.set_app_status(app, ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.IDLE)


def test_disabled_rollback_no_rollback_on_failure():
    """Test that auto_rollback=False config that fails, transitions to IDLE
    without triggering a rollback.
    """
    apps = ["app1", "app2", "app3"]
    asm, rs, config = initialise(apps, auto_rollback=False)
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    for app in apps:
        asm.set_app_status(app, ApplicationStatus.DEPLOY_FAILED)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.IDLE)


def test_rollback_disabled_success_becomes_rollback_target():
    """Test that a successful auto_rollback=False config can serve as
    rollback target when a subsequent auto_rollback=True config fails.
    """
    apps = ["app1", "app2", "app3"]
    asm, rs, config = initialise(apps, auto_rollback=False)
    check_supervisor_state(rs, config, None, RolloutState.WATCHING)

    for app in apps:
        asm.set_app_status(app, ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.IDLE)

    apps2 = ["app4"]
    new_config = make_config(apps2, auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    check_supervisor_state(rs, new_config, config, RolloutState.WATCHING)

    asm.set_app_status("app4", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)


@pytest.mark.parametrize("deleted_status", ["DELETING", "MISSING"])
def test_deleted_app_while_watching_goes_idle_without_promoting(
    deployed_all_running, deleted_status
):
    """Test WATCHING -> IDLE without promotion when an app is deleted outside
    the declarative config and every remaining app is RUNNING.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app1", "app2", "app3"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)

    if deleted_status == "DELETING":
        asm.set_app_status("app1", ApplicationStatus.DELETING)
    else:
        asm.remove_app("app1")
    asm.set_app_status("app2", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, new_config, config, RolloutState.WATCHING)

    asm.set_app_status("app3", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, new_config, config, RolloutState.IDLE)


@pytest.mark.parametrize("deleted_status", ["DELETING", "MISSING"])
def test_deleted_app_while_watching_still_rolls_back_on_failure(
    deployed_all_running, deleted_status
):
    """Test that a DEPLOY_FAILED in another app still triggers a rollback
    after an app was deleted outside the declarative config.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app1", "app2", "app3"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)

    if deleted_status == "DELETING":
        asm.set_app_status("app1", ApplicationStatus.DELETING)
    else:
        asm.remove_app("app1")
    assert not rs.update()
    check_supervisor_state(rs, new_config, config, RolloutState.WATCHING)

    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)


@pytest.mark.parametrize("deleted_status", ["DELETING", "MISSING"])
def test_deleted_app_while_rolling_back_goes_idle(deployed_all_running, deleted_status):
    """Test ROLLING_BACK -> IDLE (not ROLLED_BACK) when an app in the rollback
    config is deleted outside the declarative config and every remaining app
    is RUNNING.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app3"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)

    asm.apply_app_configs(config)
    if deleted_status == "DELETING":
        asm.set_app_status("app1", ApplicationStatus.DELETING)
    else:
        asm.remove_app("app1")
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)

    asm.set_app_status("app2", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.IDLE)


@pytest.mark.parametrize("deleted_status", ["DELETING", "MISSING"])
def test_deleted_app_while_rolling_back_still_fails_on_failure(
    deployed_all_running, deleted_status
):
    """Test that a DEPLOY_FAILED during rollback still moves to
    ROLLBACK_FAILED after an app was deleted outside the declarative config.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app3"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)

    asm.apply_app_configs(config)
    if deleted_status == "DELETING":
        asm.set_app_status("app1", ApplicationStatus.DELETING)
    else:
        asm.remove_app("app1")
    asm.set_app_status("app2", ApplicationStatus.DEPLOY_FAILED)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.ROLLBACK_FAILED)


@pytest.mark.parametrize("deleted_status", ["DELETING", "MISSING"])
def test_unhealthy_takes_priority_over_deleted_app(
    deployed_all_running, deleted_status
):
    """Test that the supervisor keeps WATCHING while a remaining app is
    UNHEALTHY, even after another app was deleted outside the declarative
    config, and only goes IDLE once the remaining apps are RUNNING.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app1", "app2"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)

    if deleted_status == "DELETING":
        asm.set_app_status("app1", ApplicationStatus.DELETING)
    else:
        asm.remove_app("app1")
    asm.set_app_status("app2", ApplicationStatus.UNHEALTHY)
    assert not rs.update()
    check_supervisor_state(rs, new_config, config, RolloutState.WATCHING)

    asm.set_app_status("app2", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, new_config, config, RolloutState.IDLE)


def test_update_before_any_config_is_noop():
    """Test that update() in the initial IDLE state, before any config is
    submitted, returns False and leaves the supervisor unchanged.
    """
    asm = MockApplicationStateManager()
    rs = RolloutSupervisor(asm)
    assert not rs.update()
    check_supervisor_state(rs, None, None, RolloutState.IDLE)


def test_idle_ignores_later_unhealthy(deployed_all_running):
    """Test that once a config is promoted and the supervisor is IDLE, an app
    later becoming UNHEALTHY (e.g. a replica crash) does not trigger a rollback.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)
    check_supervisor_state(rs, config, config, RolloutState.IDLE)

    asm.set_app_status("app1", ApplicationStatus.UNHEALTHY)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.IDLE)


def test_rolled_back_ignores_later_unhealthy(deployed_all_running):
    """Test that ROLLED_BACK is terminal: an app later becoming UNHEALTHY
    (e.g. a replica crash) does not change the state.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app3"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()

    for app in apps:
        asm.set_app_status(app, ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLED_BACK)

    asm.set_app_status("app1", ApplicationStatus.UNHEALTHY)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLED_BACK)


def test_rollback_failed_ignores_later_updates(deployed_all_running):
    """Test that ROLLBACK_FAILED is terminal: update() does nothing until a
    new config is submitted.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app3"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()

    asm.set_app_status("app1", ApplicationStatus.DEPLOY_FAILED)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.ROLLBACK_FAILED)

    for app in apps:
        asm.set_app_status(app, ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, None, RolloutState.ROLLBACK_FAILED)


def test_deploy_failed_takes_priority_over_unhealthy(deployed_all_running):
    """Test that a DEPLOY_FAILED app triggers a rollback even when another
    app is UNHEALTHY.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app3", "app4"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    asm.set_app_status("app3", ApplicationStatus.UNHEALTHY)
    asm.set_app_status("app4", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)


def test_unhealthy_while_rolling_back_waits(deployed_all_running):
    """Test that the supervisor stays ROLLING_BACK while a rollback app is
    UNHEALTHY, and moves to ROLLED_BACK once it recovers.
    """
    apps = ["app1", "app2"]
    asm, rs, config = deployed_all_running(apps)

    new_config = make_config(["app3"], auto_rollback=True)
    rs.on_new_config(new_config)
    asm.apply_app_configs(new_config)
    asm.set_app_status("app3", ApplicationStatus.DEPLOY_FAILED)
    assert rs.update()

    asm.set_app_status("app1", ApplicationStatus.RUNNING)
    asm.set_app_status("app2", ApplicationStatus.UNHEALTHY)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLING_BACK)

    asm.set_app_status("app2", ApplicationStatus.RUNNING)
    assert not rs.update()
    check_supervisor_state(rs, config, config, RolloutState.ROLLED_BACK)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
