"""Ray Serve GPU embedding deployment using @serve.batch for dynamic micro-batching.

Features:
- SentenceTransformer("sentence-transformers/all-MiniLM-L6-v2") on CUDA in FP16
- Ray Serve native @serve.batch(max_batch_size=32, batch_wait_timeout_s=0.005)
- Direct-ingress fast path: the test Service targets the replica HTTP server on :30000
  (Ray's HAProxy/Python ingress on :8000 is bypassed)
- orjson serialization
"""

import asyncio
import time
import orjson
import torch
from ray import serve
from ray.util.metrics import Histogram
from starlette.requests import Request
from starlette.responses import Response

_NOT_FOUND_RESP = Response(
    b'{"detail":"Not Found"}', status_code=404, media_type="application/json"
)
_METHOD_NOT_ALLOWED_RESP = Response(
    b'{"detail":"Method Not Allowed"}', status_code=405, media_type="application/json"
)


@serve.deployment(
    name="EmbeddingDeployment",
    ray_actor_options={"num_gpus": 1, "num_cpus": 2, "resources": {"worker_only": 1}},
    max_ongoing_requests=1000,
    autoscaling_config=None,
)
class EmbeddingDeployment:
    def __init__(self):
        from sentence_transformers import SentenceTransformer

        self.device = "cuda:0" if torch.cuda.is_available() else "cpu"
        print(
            f"[Ray GPU] Initializing model on {self.device} (CUDA available: {torch.cuda.is_available()})..."
        )
        self.model = SentenceTransformer(
            "sentence-transformers/all-MiniLM-L6-v2", device=self.device
        )
        if torch.cuda.is_available():
            self.model.half()

        _boundaries = [0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0]
        self._total_latency = Histogram(
            "ray_embed_request_latency_ms",
            description="End-to-end /embed latency in ms",
            boundaries=_boundaries,
        )
        self._batch_latency = Histogram(
            "ray_embed_batch_inference_latency_ms",
            description="Pure batch GPU model.encode latency in ms",
            boundaries=_boundaries,
        )

    def _encode_batch(self, batch_texts: list[str]):
        t0 = time.perf_counter()
        with torch.inference_mode():
            embeddings = self.model.encode(
                batch_texts, batch_size=len(batch_texts), convert_to_numpy=True
            )
        t1 = time.perf_counter()
        pure_model_ms = (t1 - t0) * 1000.0
        return embeddings, pure_model_ms

    @serve.batch(
        max_batch_size=32, batch_wait_timeout_s=0.005, max_concurrent_batches=1
    )
    async def batched_encode(self, texts: list[str]):
        # Offload CPU tokenization and GPU kernel execution to a worker thread
        # so the Ray replica actor event loop is not blocked during computation.
        embeddings, pure_model_ms = await asyncio.to_thread(self._encode_batch, texts)
        self._batch_latency.observe(pure_model_ms)
        # Return 1-to-1 result with pure GPU model latency
        return [(emb.tolist(), pure_model_ms) for emb in embeddings]

    async def __call__(self, request: Request) -> Response:
        path = request.url.path
        method = request.method

        if path in ("/readiness", "/healthz"):
            if method == "GET":
                return Response(
                    orjson.dumps(
                        {
                            "status": "ok",
                            "cuda": torch.cuda.is_available(),
                            "device": self.device,
                        }
                    ),
                    media_type="application/json",
                )
            return _METHOD_NOT_ALLOWED_RESP

        if path == "/embed":
            if method == "POST":
                return await self._handle_embed(await request.body())
            return _METHOD_NOT_ALLOWED_RESP

        return _NOT_FOUND_RESP

    async def _handle_embed(self, raw: bytes) -> Response:
        t0 = time.perf_counter()
        try:
            payload = orjson.loads(raw)
            if not isinstance(payload, dict):
                raise TypeError("Expected a JSON object")
        except Exception as exc:  # noqa: BLE001
            return Response(
                orjson.dumps({"detail": f"Invalid JSON body: {exc}"}),
                status_code=400,
                media_type="application/json",
            )

        text = payload.get("text", "")
        req_id = payload.get("id", "")

        t_m0 = time.perf_counter()
        embedding, pure_model_ms = await self.batched_encode(text)
        t_m1 = time.perf_counter()

        t1 = time.perf_counter()
        total_ms = (t1 - t0) * 1000.0
        batch_wait_ms = (t_m1 - t_m0) * 1000.0
        self._total_latency.observe(total_ms)

        body = orjson.dumps(
            {
                "id": req_id,
                "embedding": embedding,
                "model_latency_ms": round(pure_model_ms, 3),
                "batch_wait_ms": round(batch_wait_ms, 3),
                "total_latency_ms": round(total_ms, 3),
            }
        )
        return Response(body, media_type="application/json")


app = EmbeddingDeployment.bind()
