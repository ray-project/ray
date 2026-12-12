import tempfile
import unittest

import gymnasium as gym
import numpy as np
import torch
from torch.profiler import ProfilerActivity, profile

import ray
import ray.rllib.algorithms.ppo as ppo
from ray.rllib.algorithms.ppo.ppo import (
    LEARNER_RESULTS_CURR_KL_COEFF_KEY,
    LEARNER_RESULTS_KL_KEY,
)
from ray.rllib.core.columns import Columns
from ray.rllib.core.rl_module.rl_module import DEFAULT_MODULE_ID
from ray.rllib.evaluation.postprocessing import Postprocessing
from ray.rllib.examples.envs.classes.multi_agent import MultiAgentCartPole
from ray.rllib.policy.sample_batch import MultiAgentBatch
from ray.rllib.utils.metrics import (
    LEARNER_RESULTS,
)
from ray.rllib.utils.test_utils import check
from ray.tune.registry import register_env

# Fake CartPole episode of n time steps.
FAKE_BATCH = {
    Columns.OBS: np.array(
        [[0.1, 0.2, 0.3, 0.4], [0.5, 0.6, 0.7, 0.8], [0.9, 1.0, 1.1, 1.2]],
        dtype=np.float32,
    ),
    Columns.NEXT_OBS: np.array(
        [[0.1, 0.2, 0.3, 0.4], [0.5, 0.6, 0.7, 0.8], [0.9, 1.0, 1.1, 1.2]],
        dtype=np.float32,
    ),
    Columns.ACTIONS: np.array([0, 1, 1]),
    Columns.REWARDS: np.array([1.0, -1.0, 0.5], dtype=np.float32),
    Columns.TERMINATEDS: np.array([False, False, True]),
    Columns.TRUNCATEDS: np.array([False, False, False]),
    Columns.VF_PREDS: np.array([0.5, 0.6, 0.7], dtype=np.float32),
    Columns.ACTION_DIST_INPUTS: np.array(
        [[-2.0, 0.5], [-3.0, -0.3], [-0.1, 2.5]], dtype=np.float32
    ),
    Columns.ACTION_LOGP: np.array([-0.5, -0.1, -0.2], dtype=np.float32),
    Columns.EPS_ID: np.array([0, 0, 0]),
}


def _masked_loss_batch(padding_target=None):
    """A torch batch of FAKE_BATCH's three timesteps, optionally padded.

    With `padding_target`, the batch gets one more timestep, masked out by
    `Columns.LOSS_MASK`, whose advantage and value target are `padding_target`.
    """
    n = 3
    batch = {
        Columns.OBS: torch.from_numpy(FAKE_BATCH[Columns.OBS]),
        Columns.ACTIONS: torch.from_numpy(FAKE_BATCH[Columns.ACTIONS]),
        Columns.ACTION_DIST_INPUTS: torch.from_numpy(
            FAKE_BATCH[Columns.ACTION_DIST_INPUTS]
        ),
        Columns.ACTION_LOGP: torch.from_numpy(FAKE_BATCH[Columns.ACTION_LOGP]),
        Postprocessing.ADVANTAGES: torch.tensor([1.0, -0.5, 0.25]),
        Postprocessing.VALUE_TARGETS: torch.tensor([0.9, 0.1, 0.6]),
    }
    if padding_target is None:
        return batch
    padding = {
        Columns.OBS: torch.zeros(1, 4),
        Columns.ACTIONS: torch.zeros(1, dtype=batch[Columns.ACTIONS].dtype),
        Columns.ACTION_DIST_INPUTS: torch.zeros(1, 2),
        Columns.ACTION_LOGP: torch.zeros(1),
        Postprocessing.ADVANTAGES: torch.tensor([padding_target]),
        Postprocessing.VALUE_TARGETS: torch.tensor([padding_target]),
    }
    batch = {k: torch.cat([v, padding[k]]) for k, v in batch.items()}
    batch[Columns.LOSS_MASK] = torch.arange(n + 1) < n
    return batch


def _ppo_loss(learner, batch):
    module = learner.module[DEFAULT_MODULE_ID]
    return learner.compute_loss_for_module(
        module_id=DEFAULT_MODULE_ID,
        config=learner.config.get_config_for_module(DEFAULT_MODULE_ID),
        batch=batch,
        fwd_out=module.forward_train(batch),
    )


class TestPPO(unittest.TestCase):
    ENV = gym.make("CartPole-v1")

    @classmethod
    def setUpClass(cls):
        ray.init()

    @classmethod
    def tearDownClass(cls):
        ray.shutdown()

    def test_save_to_path_and_restore_from_path(self):
        """Tests saving and loading the state of the PPO Learner Group."""
        config = (
            ppo.PPOConfig()
            .environment("CartPole-v1")
            .env_runners(
                num_env_runners=0,
            )
            .training(
                gamma=0.99,
                model=dict(
                    fcnet_hiddens=[10, 10],
                    fcnet_activation="linear",
                    vf_share_layers=False,
                ),
            )
        )

        algo_config = config.copy(copy_frozen=False)
        algo_config.validate()
        algo_config.freeze()
        learner_group1 = algo_config.build_learner_group(env=self.ENV)
        learner_group2 = algo_config.build_learner_group(env=self.ENV)
        with tempfile.TemporaryDirectory() as tmpdir:
            learner_group1.save_to_path(tmpdir)
            learner_group2.restore_from_path(tmpdir)
            # Remove functions from state b/c they are not comparable via `check`.
            s1 = learner_group1.get_state()
            s2 = learner_group2.get_state()
            check(s1, s2)

    def test_skipped_update_leaves_the_kl_coeff_alone(self):
        """A skipped update measures no KL, so it must not move the KL coefficient."""
        learner = ppo.PPOConfig().training(kl_coeff=0.01).build_learner(env=self.ENV)
        # What an earlier, real update leaves behind once its window is empty.
        learner.metrics.log_value(
            (DEFAULT_MODULE_ID, LEARNER_RESULTS_KL_KEY), float("nan"), window=1
        )
        before = learner.curr_kl_coeffs_per_module[DEFAULT_MODULE_ID].item()

        learner.update(batch=MultiAgentBatch(policy_batches={}, env_steps=0))

        check(before, learner.curr_kl_coeffs_per_module[DEFAULT_MODULE_ID].item())

    def test_masked_loss_matches_the_unpadded_loss(self):
        """A masked-out timestep leaves the loss and its gradients unchanged."""
        learner = ppo.PPOConfig().build_learner(env=self.ENV)
        params = list(learner.module[DEFAULT_MODULE_ID].parameters())

        results = []
        for padding_target in (None, 1000.0):
            loss = _ppo_loss(learner, _masked_loss_batch(padding_target))
            grads = torch.autograd.grad(loss, params, allow_unused=True)
            results.append((loss.detach(), grads))

        (loss, grads), (masked_loss, masked_grads) = results
        torch.testing.assert_close(masked_loss, loss)
        for grad, masked_grad in zip(grads, masked_grads):
            if grad is None:
                self.assertIsNone(masked_grad)
            else:
                torch.testing.assert_close(masked_grad, grad)

        # A non-finite masked-out value must not reach the loss either. (Its
        # gradient is `nan` with or without the mask: the masked-out entry's
        # upstream gradient is 0, times a `nan` local derivative.)
        for padding_target in (float("nan"), float("inf")):
            with torch.no_grad():
                masked_loss = _ppo_loss(learner, _masked_loss_batch(padding_target))
            torch.testing.assert_close(masked_loss, loss)

    def test_masked_loss_does_not_index_with_the_mask(self):
        """Boolean indexing runs `aten::nonzero`, a device-to-host sync on CUDA."""
        learner = ppo.PPOConfig().build_learner(env=self.ENV)
        batch = _masked_loss_batch(padding_target=0.0)

        with profile(activities=[ProfilerActivity.CPU]) as prof:
            _ppo_loss(learner, batch).backward()

        ops = {event.key for event in prof.key_averages()}
        self.assertNotIn("aten::nonzero", ops)

    def test_kl_coeff_changes(self):
        # Simple environment with 4 independent cartpole entities
        register_env(
            "multi_agent_cartpole", lambda _: MultiAgentCartPole({"num_agents": 2})
        )

        initial_kl_coeff = 0.01
        config = (
            ppo.PPOConfig()
            .environment("CartPole-v1")
            .env_runners(
                num_env_runners=0,
                rollout_fragment_length=50,
                exploration_config={},
            )
            .training(
                gamma=0.99,
                model=dict(
                    fcnet_hiddens=[10, 10],
                    fcnet_activation="linear",
                    vf_share_layers=False,
                ),
                kl_coeff=initial_kl_coeff,
            )
            .environment("multi_agent_cartpole")
            .multi_agent(
                policies={"p0", "p1"},
                policy_mapping_fn=lambda agent_id, episode, **kwargs: (
                    "p{}".format(agent_id % 2)
                ),
            )
        )

        algo = config.build()
        # Call train while results aren't returned because this is
        # a asynchronous Algorithm and results are returned asynchronously.
        curr_kl_coeff_1 = None
        curr_kl_coeff_2 = None
        while not curr_kl_coeff_1 or not curr_kl_coeff_2:
            results = algo.train()

            # Attempt to get the current KL coefficient from the learner.
            # Iterate until we have found both coefficients at least once.
            if "p0" in results[LEARNER_RESULTS]:
                curr_kl_coeff_1 = results[LEARNER_RESULTS]["p0"][
                    LEARNER_RESULTS_CURR_KL_COEFF_KEY
                ]
            if "p1" in results[LEARNER_RESULTS]:
                curr_kl_coeff_2 = results[LEARNER_RESULTS]["p1"][
                    LEARNER_RESULTS_CURR_KL_COEFF_KEY
                ]

        self.assertNotEqual(curr_kl_coeff_1, initial_kl_coeff)
        self.assertNotEqual(curr_kl_coeff_2, initial_kl_coeff)


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
