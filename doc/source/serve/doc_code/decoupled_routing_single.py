import asyncio

import ray
from ray import serve
from ray.serve.context import get_replica_context
from ray.serve.handle import DeploymentHandle


# __begin_single_selection_example__
@serve.deployment(num_replicas=2)
class Backend:
    def process(self, msg: str):
        replica_id = get_replica_context().replica_id.unique_id
        return {"actual_replica_id": replica_id, "response": msg}


@serve.deployment
class SimpleProxy:
    def __init__(self, backend: DeploymentHandle):
        self.backend = backend

    async def handle_request(self, request: str):
        # Context manager reserves a slot on the selected replica; the slot is
        # released automatically if dispatch is skipped (e.g. on exception).
        async with self.backend.process.choose_replica(request) as selection:
            assert selection.replica_id is not None
            assert selection.node_ip is not None

            # Dispatch to the replica we selected above.
            response = await self.backend.process.dispatch(selection, request)

            return {"selected_replica_id": selection.replica_id, **response}


# __end_single_selection_example__


if __name__ == "__main__":
    ray.init()
    try:
        # __begin_run_single_selection_example__
        handle = serve.run(SimpleProxy.bind(Backend.bind()))
        result = asyncio.get_event_loop().run_until_complete(
            handle.handle_request.remote("test_message")
        )
        print(result)
        # __end_run_single_selection_example__
    finally:
        serve.shutdown()
        ray.shutdown()
