from fastapi import FastAPI, Request

from ray import serve

target_api = FastAPI()
router_api = FastAPI()


@serve.deployment
@serve.ingress(target_api)
class Target:
    @target_api.api_route("/{path:path}", methods=["GET", "POST"])
    async def handle(self, path: str, request: Request):
        return {"path": request.url.path}


@serve.deployment
@serve._router_application
@serve.ingress(router_api)
class Router:
    @router_api.post("/internal/route")
    async def route(self):
        handle = serve.get_deployment_handle("Target", app_name="target")
        async with handle.choose_replica(_reserve=False) as selection:
            replica_id = selection._replica.replica_id.to_full_id_str()
        return {"application": "target", "replica_id": replica_id}


target_app = Target.bind()._with_router_application_target()
router_app = Router.bind()
