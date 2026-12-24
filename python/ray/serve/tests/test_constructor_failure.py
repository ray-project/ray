import sys

import pytest

import ray
from ray import serve
from ray._common.test_utils import SignalActor, wait_for_condition
from ray.serve._private.common import DeploymentID, DeploymentStatus, ReplicaState
from ray.serve._private.test_utils import FailedReplicaStore
from ray.serve.schema import ApplicationStatus


def test_deploy_with_consistent_constructor_failure(serve_instance):
    # Test failed to deploy with total of 1 replica
    @serve.deployment(num_replicas=1)
    class ConstructorFailureDeploymentOneReplica:
        def __init__(self):
            raise RuntimeError("Intentionally throwing on only one replica")

        async def serve(self, request):
            return "hi"

    with pytest.raises(RuntimeError):
        serve.run(ConstructorFailureDeploymentOneReplica.bind())

    # Assert no replicas are running in deployment deployment after failed
    # deploy call
    deployment_id = DeploymentID(name="ConstructorFailureDeploymentOneReplica")
    deployment_dict = ray.get(serve_instance._controller._all_running_replicas.remote())
    assert deployment_dict[deployment_id] == []

    # # Test failed to deploy with total of 2 replicas
    @serve.deployment(num_replicas=2)
    class ConstructorFailureDeploymentTwoReplicas:
        def __init__(self):
            raise RuntimeError("Intentionally throwing on both replicas")

        async def serve(self, request):
            return "hi"

    with pytest.raises(RuntimeError):
        serve.run(ConstructorFailureDeploymentTwoReplicas.bind())

    # Assert no replicas are running in deployment deployment after failed
    # deploy call
    deployment_id = DeploymentID(name="ConstructorFailureDeploymentTwoReplicas")
    deployment_dict = ray.get(serve_instance._controller._all_running_replicas.remote())
    assert deployment_dict[deployment_id] == []


def test_deploy_with_partial_constructor_failure(serve_instance):
    # Test deploy with 2 replicas but one of them failed all
    # attempts.
    failed_store = FailedReplicaStore.remote()

    @serve.deployment(num_replicas=2)
    class PartialConstructorFailureDeployment:
        def __init__(self, store):
            if ray.get(store.should_fail.remote()):
                raise RuntimeError("Consistently throwing on same replica.")

        async def serve(self, request):
            return "hi"

    serve._run(PartialConstructorFailureDeployment.bind(failed_store), _blocking=False)

    deployment_id = DeploymentID(name="PartialConstructorFailureDeployment")

    def _one_replica_running() -> bool:
        deployment_dict = ray.get(
            serve_instance._controller._all_running_replicas.remote()
        )
        return len(deployment_dict.get(deployment_id, [])) == 1

    wait_for_condition(_one_replica_running, timeout=30)

    # Wait past the failed-to-start threshold
    # (min(max_constructor_retry_count, num_replicas * 3) = 6 here)
    # to prove the deployment stays stuck and never transitions.
    def _enough_retries_and_still_stable() -> bool:
        fail_count = ray.get(failed_store.get_fail_count.remote())
        return fail_count >= 8 and _one_replica_running()

    wait_for_condition(_enough_retries_and_still_stable, timeout=90)


def test_deploy_with_transient_constructor_failure(serve_instance):
    # Test failed to deploy with total of 2 replicas,
    # but first constructor call fails.
    failed_store = FailedReplicaStore.remote(fail_first=True)

    @serve.deployment(num_replicas=2)
    class TransientConstructorFailureDeployment:
        def __init__(self, store):
            if ray.get(store.should_fail.remote()):
                raise RuntimeError("Intentionally throw on first try.")

        async def serve(self, request):
            return "hi"

    serve.run(TransientConstructorFailureDeployment.bind(failed_store))
    # Assert 2 replicas are running in deployment deployment after partially
    # successful deploy call with transient error
    deployment_dict = ray.get(serve_instance._controller._all_running_replicas.remote())
    deployment_id = DeploymentID(name="TransientConstructorFailureDeployment")
    assert len(deployment_dict[deployment_id]) == 2


def test_outdated_starting_replicas_do_not_poison_new_version_deploy(serve_instance):
    """Outdated STARTING replicas failing must not lock a healthy new version in DEPLOY_FAILED."""
    app_name = "outdated_startup_failure_app"
    sig = SignalActor.options(name="outdated_startup_failure_sig").remote()
    try:

        @serve.deployment(
            name="Dep",
            num_replicas=4,
            max_constructor_retry_count=2,
            ray_actor_options={"num_cpus": 0.1},
        )
        class BrokenV1:
            def __init__(self):
                s = ray.get_actor("outdated_startup_failure_sig")
                ray.get(s.wait.remote())
                raise RuntimeError("broken v1 constructor")

            def __call__(self):
                return "v1"

        serve._run(
            BrokenV1.bind(),
            name=app_name,
            route_prefix="/outdated_failure",
            _blocking=False,
        )

        # Wait until all 4 V1 replicas are blocked inside __init__.
        wait_for_condition(
            lambda: ray.get(sig.cur_num_waiters.remote()) == 4,
            timeout=30,
        )

        dep_id = DeploymentID(name="Dep", app_name=app_name)
        v1_replicas = ray.get(
            serve_instance._controller._dump_replica_states_for_testing.remote(dep_id)
        )
        v1_starting = v1_replicas.get([ReplicaState.STARTING])
        assert len(v1_starting) == 4
        v1_version = v1_starting[0].version

        # Push completely healthy V2 while V1 replicas are still STARTING.
        @serve.deployment(
            name="Dep",
            num_replicas=4,
            max_constructor_retry_count=2,
            ray_actor_options={"num_cpus": 0.1},
        )
        class HealthyV2:
            def __call__(self):
                return "v2_healthy"

        handle = serve._run(
            HealthyV2.bind(),
            name=app_name,
            route_prefix="/outdated_failure",
            _blocking=False,
        )

        # Wait until the controller has ingested V2 as the target version and
        # started rolling out (stopping a subset of V1 while >=2 outdated V1
        # replicas remain STARTING) before releasing the V1 failures.
        def v2_rollout_started_with_outdated_v1_starting():
            replicas = ray.get(
                serve_instance._controller._dump_replica_states_for_testing.remote(
                    dep_id
                )
            )
            v1_still_starting = [
                r
                for r in replicas.get([ReplicaState.STARTING])
                if r.version == v1_version
            ]
            v1_stopping = [
                r
                for r in replicas.get([ReplicaState.STOPPING])
                if r.version == v1_version
            ]
            return len(v1_stopping) >= 1 and len(v1_still_starting) >= 2

        wait_for_condition(v2_rollout_started_with_outdated_v1_starting, timeout=30)

        # Release V1 replicas so remaining outdated STARTING replicas fail.
        ray.get(sig.send.remote())

        def is_v2_healthy():
            app_st = serve.status().applications.get(app_name)
            if app_st is None or app_st.status != ApplicationStatus.RUNNING:
                return False
            dep_st = app_st.deployments.get("Dep")
            return dep_st is not None and dep_st.status == DeploymentStatus.HEALTHY

        wait_for_condition(is_v2_healthy, timeout=30)
        assert handle.remote().result() == "v2_healthy"
    finally:
        ray.get(sig.send.remote())
        serve.delete(app_name, _blocking=True)
        ray.kill(sig)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
