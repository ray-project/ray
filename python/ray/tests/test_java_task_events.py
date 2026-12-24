import base64
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from ray._common.test_utils import wait_for_condition
from ray._private.services import get_ray_jars_dir
from ray._private.test_utils import format_web_url, wait_for_dashboard_agent_available
from ray.job_submission import JobSubmissionClient

_DRIVER = """
import io.ray.api.ActorHandle;
import io.ray.api.Ray;
import io.ray.api.options.ActorLifetime;

public class JavaEventDriver {
  public static class Counter {
    public int value() { return 42; }
  }

  public static void main(String[] args) {
    Ray.init();
    try {
      // Keep the worker alive for its periodic event flush after the driver exits.
      ActorHandle<Counter> actor = Ray.actor(Counter::new)
          .setLifetime(ActorLifetime.DETACHED).setName("counter").remote();
      int value = actor.task(Counter::value).remote().get(30000);
      if (value != 42) throw new AssertionError(value);
    } finally {
      Ray.shutdown();
    }
  }
}
"""


@pytest.mark.skipif(sys.platform == "win32", reason="Requires a POSIX job entrypoint")
def test_java_submission_exports_actor_task(ray_start_cluster, httpserver, tmp_path):
    """Join events just as History Server would, without relying on event order."""
    jar = Path(get_ray_jars_dir()) / "ray_dist.jar"
    source = tmp_path / "JavaEventDriver.java"
    source.write_text(_DRIVER)
    subprocess.run(["javac", "-cp", str(jar), str(source)], check=True)

    httpserver.expect_request("/", method="POST").respond_with_data("")
    cluster = ray_start_cluster
    cluster.add_node(
        num_cpus=2,
        # GCS exports driver definitions. Per-node env_vars reach the raylet
        # and its children, while _system_config also reaches GCS.
        _system_config={
            "enable_ray_event": True,
            "enable_core_worker_ray_event_to_aggregator": True,
        },
        env_vars={
            "RAY_DASHBOARD_AGGREGATOR_AGENT_EVENTS_EXPORT_ADDR": httpserver.url_for(
                "/"
            ),
            "RAY_DASHBOARD_AGGREGATOR_AGENT_EXPOSABLE_EVENT_TYPES": (
                "DRIVER_JOB_DEFINITION_EVENT,ACTOR_TASK_DEFINITION_EVENT,TASK_LIFECYCLE_EVENT"
            ),
        },
    )
    cluster.wait_for_nodes()
    wait_for_dashboard_agent_available(cluster)
    client = JobSubmissionClient(format_web_url(cluster.webui_url))
    submission = client.submit_job(
        entrypoint=shlex.join(
            [
                "java",
                "-Dray.run-mode=CLUSTER",
                f"-Dray.address={cluster.address}",
                f"-Dray.job.code-search-path={tmp_path}",
                "-cp",
                os.pathsep.join([str(jar), str(tmp_path)]),
                "JavaEventDriver",
            ]
        )
    )
    wait_for_condition(
        lambda: client.get_job_status(submission).is_terminal(), timeout=60
    )
    info = client.get_job_info(submission)
    assert info.status == "SUCCEEDED", client.get_job_logs(submission)
    assert info.job_id, "The submission should be associated with its Java driver"

    def event_snapshot():
        # The HTTP server can append batches while a poll is in progress.
        return [
            event
            for request, _ in list(httpserver.log)
            for event in json.loads(request.data)
        ]

    def exported(events, key):
        return (event[key] for event in events if key in event)

    def driver_ids():
        return {
            job["jobId"]
            for job in exported(event_snapshot(), "driverJobDefinitionEvent")
            if job.get("config", {}).get("metadata", {}).get("job_submission_id")
            == submission
        }

    wait_for_condition(driver_ids, timeout=30, raise_exceptions=True)
    (job_id,) = driver_ids()
    assert base64.b64decode(job_id).hex() == info.job_id

    def task_exported():
        # The driver publishes the definition. RUNNING is emitted by the Java worker.
        events = event_snapshot()
        task_ids = {
            task["taskId"]
            for task in exported(events, "actorTaskDefinitionEvent")
            if task["jobId"] == job_id and task["language"] == "JAVA"
        }
        states = {task_id: set() for task_id in task_ids}
        for update in exported(events, "taskLifecycleEvent"):
            task_id = update["taskId"]
            if update["jobId"] == job_id and task_id in states:
                states[task_id].update(s["state"] for s in update["stateTransitions"])
        return any({"RUNNING", "FINISHED"} <= seen for seen in states.values())

    wait_for_condition(task_exported, timeout=30, raise_exceptions=True)

    # A missing session name causes the history collector to reject the entire batch.
    for event in event_snapshot():
        assert event["sessionName"] == cluster.head_node.session_name


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
