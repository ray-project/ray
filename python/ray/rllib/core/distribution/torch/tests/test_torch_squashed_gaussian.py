import unittest

import torch

from ray.rllib.core.distribution.torch.torch_distribution import TorchSquashedGaussian


class TestTorchSquashedGaussian(unittest.TestCase):
    def test_deterministic_actions_squash_location(self):
        loc = torch.tensor([[-20.0, -0.5], [0.5, 20.0]])
        logits = torch.cat([loc, torch.zeros_like(loc)], dim=-1)
        dist = TorchSquashedGaussian.from_logits(logits)

        torch.testing.assert_close(dist.to_deterministic().sample(), loc.tanh())

    def test_deterministic_actions_with_asymmetric_bounds(self):
        dist = TorchSquashedGaussian(loc=0.5, scale=torch.ones(2), low=-2.0, high=4.0)

        # The scalar location broadcasts to both actions before rescaling.
        expected = 1.0 + 3.0 * torch.full((2,), 0.5).tanh()
        torch.testing.assert_close(dist.to_deterministic().sample(), expected)

    def test_logp_is_positive_for_a_saturated_policy(self):
        # Regression test for #65036
        # A confident policy (large mean, small std) puts almost all of its mass
        # near the action boundary, so its own samples have a large *positive*
        # log-density. If we regress, we return a large
        # negative value instead. The fix must return a finite, positive logp.
        loc = torch.full((1024, 6), 10.0)  # mean well past tanh's linear range
        log_std = torch.full((1024, 6), -2.0)  # small std -> confident policy
        dist = TorchSquashedGaussian.from_logits(torch.cat([loc, log_std], dim=-1))

        _, logp = dist.rsample_and_logp()

        self.assertTrue(torch.isfinite(logp).all())
        self.assertGreater(logp.mean().item(), 0.0)


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
