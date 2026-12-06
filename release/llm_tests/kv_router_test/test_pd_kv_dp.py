"""KV-aware P/D with data parallelism through HAProxy: a data-parallel group of
two ranks per stage. Each rank is a replica its stage's tracker scores on its
own."""

import itertools
import sys

import pytest

from ray import serve

from utils import (
    deploy_pd_apps,
    pd_book,
    pd_broadcast,
    pd_completion,
    pd_free,
    pd_other_replica,
    pd_replicas,
    wait_until_pd_cached,
    wait_until_pd_idle,
)


@pytest.mark.requires_4GPU
class TestPDKvDataParallel:
    @pytest.fixture(scope="class")
    def model(self):
        model = deploy_pd_apps("serve_pd_kv_dp.yaml")
        yield model
        serve.shutdown()

    def test_handoff_between_all_ranks(self, model):
        pairs = itertools.product(pd_replicas("prefill"), pd_replicas("decode"))
        for i, (prefill, decode) in enumerate(pairs, start=1):
            wait_until_pd_idle()
            other_prefill = pd_other_replica("prefill", prefill)
            # Load the other rank of each stage, so the request lands on this pair.
            busy_prefill, _ = pd_book("prefill", 4000, other_prefill)
            busy_decode, _ = pd_book("decode", 4000, pd_other_replica("decode", decode))
            # A prompt no rank has cached, with one right answer.
            first = 1000 * i
            prompt = " ".join(str(n) for n in range(first, first + 100))
            response, picks = pd_completion(model, prompt)
            assert (picks["prefill"], picks["decode"]) == (prefill, decode)
            assert str(first + 100) in response["choices"][0]["text"]
            # The KV cache is credited to the rank that ran the prompt.
            wait_until_pd_cached("prefill", prompt, prefill)
            for overlap in pd_broadcast("get_kv_overlap_blocks", "prefill", prompt):
                assert overlap[other_prefill] == 0
            pd_free("prefill", busy_prefill)
            pd_free("decode", busy_decode)


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
