import tempfile
import unittest

import gymnasium as gym

import ray
import ray.rllib.algorithms.dqn as dqn
from ray.rllib.algorithms.algorithm import Algorithm
from ray.rllib.examples.envs.classes.random_env import RandomEnv
from ray.rllib.utils.test_utils import check_train_results_new_api_stack


class TestDQN(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ray.init()

    @classmethod
    def tearDownClass(cls) -> None:
        ray.shutdown()

    def test_dqn_compilation(self):
        """Test whether DQN can be built and trained."""
        num_iterations = 2
        config = (
            dqn.dqn.DQNConfig()
            .environment("CartPole-v1")
            .env_runners(num_env_runners=2)
            .training(num_steps_sampled_before_learning_starts=0)
        )

        # Double-dueling DQN.
        print("Double-dueling")
        algo = config.build()
        for i in range(num_iterations):
            results = algo.train()
            check_train_results_new_api_stack(results)
            print(results)

        algo.stop()

        # Rainbow.
        print("Rainbow")
        config.training(num_atoms=10, double_q=True, dueling=True, n_step=5)
        algo = config.build()
        for i in range(num_iterations):
            results = algo.train()
            check_train_results_new_api_stack(results)
            print(results)

        algo.stop()

    def test_store_buffer_in_checkpoints(self):
        """Test whether the replay buffer is saved and restored, if configured."""
        config = (
            dqn.dqn.DQNConfig()
            # The EnvRunner's episode is still running in each step below.
            .environment(
                RandomEnv,
                env_config={
                    "observation_space": gym.spaces.Box(-1.0, 1.0, (2,)),
                    "p_terminated": 0.0,
                },
            )
            .env_runners(num_env_runners=1)
            .training(
                store_buffer_in_checkpoints=True,
                num_steps_sampled_before_learning_starts=0,
            )
            .reporting(min_sample_timesteps_per_iteration=100)
        )
        algo = config.build()
        algo.train()
        num_timesteps = algo.local_replay_buffer.get_num_timesteps()
        self.assertGreater(num_timesteps, 0)

        with tempfile.TemporaryDirectory() as checkpoint_dir:
            algo.save_to_path(checkpoint_dir)
            new_algo = Algorithm.from_checkpoint(checkpoint_dir)
            # Restore the first algorithm as well after it has trained further.
            algo.train()
            algo.restore_from_path(checkpoint_dir)

        for restored_algo in [new_algo, algo]:
            buffer = restored_algo.local_replay_buffer
            self.assertEqual(buffer.get_num_timesteps(), num_timesteps)
            restored_algo.train()
            self.assertGreater(buffer.get_num_timesteps(), num_timesteps)
            restored_algo.stop()


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
