import asyncio

import ray
from contextlib import AsyncExitStack
from ray import serve
from ray.serve.context import get_replica_context
from ray.serve.handle import DeploymentHandle


# __begin_parallel_pd_proxy_example__
@serve.deployment(num_replicas=2)
class PrefillServer:
    def chat(self, msg: str):
        replica_id = get_replica_context().replica_id.unique_id
        return {"actual_replica_id": replica_id, "response": msg}


@serve.deployment(num_replicas=2)
class DecodeServer:
    def chat(self, msg: str):
        replica_id = get_replica_context().replica_id.unique_id
        return {"actual_replica_id": replica_id, "response": msg}


@serve.deployment
class PDProxy:
    def __init__(
        self,
        prefill_server: DeploymentHandle,
        decode_server: DeploymentHandle,
    ):
        self.prefill = prefill_server
        self.decode = decode_server

    async def handle_request(self, request: str):
        # Reserve replicas from BOTH deployments in parallel. AsyncExitStack
        # guarantees that both slots are released if dispatch is skipped.
        async with AsyncExitStack() as stack:
            p_selection, d_selection = await asyncio.gather(
                stack.enter_async_context(
                    self.prefill.chat.choose_replica()
                ),
                stack.enter_async_context(
                    self.decode.chat.choose_replica()
                ),
            )

            p_msg = f"prefill:{request}"
            d_msg = f"decode:{request}"

            # Dispatch to both selected replicas, injecting cross-deployment
            # addressing information into the requests as needed.
            p_result, d_result = await asyncio.gather(
                self.prefill.chat.dispatch(p_selection, p_msg),
                self.decode.chat.dispatch(d_selection, d_msg),
            )
            return {
                "prefill": {
                    "selected_replica_id": p_selection.replica_id,
                    **p_result,
                },
                "decode": {
                    "selected_replica_id": d_selection.replica_id,
                    **d_result,
                },
            }


# __end_parallel_pd_proxy_example__


if __name__ == "__main__":
    ray.init()
    try:
        # __begin_run_parallel_pd_proxy_example__
        handle = serve.run(PDProxy.bind(PrefillServer.bind(), DecodeServer.bind()))
        result = asyncio.get_event_loop().run_until_complete(
            handle.handle_request.remote("test_parallel")
        )
        print(result)
        # __end_run_parallel_pd_proxy_example__
    finally:
        serve.shutdown()
        ray.shutdown()
