import unittest

import numpy as np

from ray.rllib.env.single_agent_episode import SingleAgentEpisode
from ray.rllib.utils.replay_buffers.episode_replay_buffer import (
    EpisodeReplayBuffer,
)
from ray.rllib.utils.test_utils import check


class TestEpisodeReplayBuffer(unittest.TestCase):
    @staticmethod
    def _get_episode(episode_len=None, id_=None):
        eps = SingleAgentEpisode(id_=id_, observations=[0.0], infos=[{}])
        ts = np.random.randint(1, 200) if episode_len is None else episode_len
        for t in range(ts):
            eps.add_env_step(
                observation=float(t + 1),
                action=int(t),
                reward=0.1 * (t + 1),
                infos={},
            )
        eps.is_terminated = np.random.random() > 0.5
        eps.is_truncated = False if eps.is_terminated else np.random.random() > 0.8
        return eps

    def test_add_and_eviction_logic(self):
        """Tests batches getting properly added to buffer and cause proper eviction."""

        # Fill a buffer till capacity (100 ts).
        buffer = EpisodeReplayBuffer(capacity=100)

        episode = self._get_episode(id_="A", episode_len=50)
        buffer.add(episode)
        self.assertTrue(buffer.get_num_episodes() == 1)
        self.assertTrue(buffer.get_num_timesteps() == 50)

        episode = self._get_episode(id_="B", episode_len=25)
        buffer.add(episode)
        self.assertTrue(buffer.get_num_episodes() == 2)
        self.assertTrue(buffer.get_num_timesteps() == 75)

        # No eviction yet (but we are full).
        episode = self._get_episode(id_="C", episode_len=25)
        buffer.add(episode)
        self.assertTrue(buffer.get_num_episodes() == 3)
        self.assertTrue(buffer.get_num_timesteps() == 100)

        # Trigger eviction of first episode by adding a single timestep episode.
        episode = self._get_episode(id_="D", episode_len=1)
        buffer.add(episode)

        self.assertTrue(buffer.get_num_episodes() == 3)
        self.assertTrue(buffer.get_num_timesteps() == 51)
        self.assertTrue({eps.id_ for eps in buffer.episodes} == {"B", "C", "D"})

        # Add another big episode and trigger another eviction.
        episode = self._get_episode(id_="E", episode_len=200)
        buffer.add(episode)
        self.assertTrue(buffer.get_num_episodes() == 1)
        self.assertTrue(buffer.get_num_timesteps() == 200)
        self.assertTrue({eps.id_ for eps in buffer.episodes} == {"E"})

        # Add another small episode and trigger another eviction.
        episode = self._get_episode(id_="F", episode_len=2)
        buffer.add(episode)
        self.assertTrue(buffer.get_num_episodes() == 1)
        self.assertTrue(buffer.get_num_timesteps() == 2)
        self.assertTrue({eps.id_ for eps in buffer.episodes} == {"F"})

        # Add N small episodes.
        for i in range(10):
            episode = self._get_episode(id_=str(i), episode_len=10)
            buffer.add(episode)
        self.assertTrue(buffer.get_num_episodes() == 10)
        self.assertTrue(buffer.get_num_timesteps() == 100)

        # Add a 20-ts episode and expect to have evicted 3 episodes.
        episode = self._get_episode(id_="G", episode_len=21)
        buffer.add(episode)
        self.assertTrue(buffer.get_num_episodes() == 8)
        self.assertTrue(buffer.get_num_timesteps() == 91)
        self.assertTrue(
            {eps.id_ for eps in buffer.episodes}
            == {"3", "4", "5", "6", "7", "8", "9", "G"}
        )

    def test_episode_replay_buffer_sample_logic(self):
        """Tests whether batches are correctly formed when sampling from the buffer."""
        buffer = EpisodeReplayBuffer(capacity=10000)

        for _ in range(200):
            episode = self._get_episode()
            buffer.add(episode)

        for _ in range(1000):
            sample = buffer.sample(batch_size_B=16, batch_length_T=64)
            obs, actions, rewards, is_first, is_last, is_terminated, is_truncated = (
                sample["obs"],
                sample["actions"],
                sample["rewards"],
                sample["is_first"],
                sample["is_last"],
                sample["is_terminated"],
                sample["is_truncated"],
            )
            # Make sure terminated and truncated are never both True.
            assert not np.any(np.logical_and(is_truncated, is_terminated))

            # Make sure, is_first and is_last are trivially correct.
            assert np.all(is_last[:, -1])
            assert np.all(is_first[:, 0])

            # All fields have same shape.
            assert (
                obs.shape[:2]
                == rewards.shape
                == actions.shape
                == is_first.shape
                == is_last.shape
                == is_terminated.shape
            )

            # All rewards match obs.
            assert np.all(np.equal(obs * 0.1, rewards))
            # All actions are always the same as their obs, except when terminated (one
            # less).
            assert np.all(np.where(is_last, True, np.equal(obs, actions)))
            # All actions on is_terminated=True must be the same as the previous ones
            # (we repeat the action b/c the last one is anyways a dummy one (action
            # picked in terminal observation/state)).
            assert np.all(
                np.where(
                    is_terminated[:, 1:],
                    np.equal(actions[:, 1:], actions[:, :-1]),
                    True,
                )
            )
            # Where is_terminated, the next rewards should always be 0.0
            # (reset rewards).
            assert np.all(np.where(is_terminated[:, :-1], rewards[:, 1:] == 0.0, True))

    def test_episode_replay_buffer_episode_sample_logic(self):

        buffer = EpisodeReplayBuffer(capacity=10000)

        for _ in range(200):
            episode = self._get_episode()
            buffer.add(episode)

        for i in range(1000):
            sample = buffer.sample(batch_size_B=16, n_step=1, sample_episodes=True)
            check(buffer.get_sampled_timesteps(), 16 * (i + 1))
            for eps in sample:

                (
                    obs,
                    action,
                    reward,
                    next_obs,
                    is_terminated,
                    is_truncated,
                    n_step,
                ) = (
                    eps.get_observations(0),
                    eps.get_actions(-1),
                    eps.get_rewards(-1),
                    eps.get_observations(-1),
                    eps.is_terminated,
                    eps.is_truncated,
                    eps.get_extra_model_outputs("n_step", -1),
                )

                # Make sure terminated and truncated are never both True.
                assert not (is_truncated and is_terminated)

                # Note, floating point numbers cannot be compared directly.
                tolerance = 1e-8
                # Assert that actions correspond to the observations.
                check(obs, action, atol=tolerance)
                # Assert that next observations are correctly one step after
                # observations.
                check(next_obs, obs + 1, atol=tolerance)
                # Assert that the reward comes from the next observation.
                check(reward * 10, next_obs, atol=tolerance)

                # Assert that all n-steps are 1.0 as passed into `sample`.
                check(n_step, 1.0, atol=tolerance)

    def test_n_step_at_end_of_episode(self):
        """Compares n-step samples with transitions summed up step by step."""
        gamma = 0.9
        buffer = EpisodeReplayBuffer(capacity=10000)
        buffer.rng = np.random.default_rng(0)
        episodes = {}
        for length in (1, 3, 10):
            for done in ({"terminated": True}, {"truncated": True}, {}):
                episode = SingleAgentEpisode(
                    id_=f"{length}-{done}",
                    observations=list(range(length + 1)),
                    actions=list(range(length)),
                    rewards=[float(t + 1) for t in range(length)],
                    extra_model_outputs={"logp": [-t for t in range(length)]},
                    len_lookback_buffer=0,
                    **done,
                )
                episodes[episode.id_] = episode
                buffer.add(episode)

        for n_step in (1, 3, 5, (2, 4)):
            sample = buffer.sample(
                num_items=1000,
                n_step=n_step,
                gamma=gamma,
                sample_episodes=True,
                include_extra_model_outputs=True,
            )
            self.assertEqual(len(sample), 1000)
            drawn_n_steps = set()
            for eps in sample:
                episode, t = episodes[eps.id_], eps.t_started
                actual_n_step = eps.get_extra_model_outputs("n_step", 0)
                drawn_n_steps.add(actual_n_step)
                # Walk through the episode for n steps or until it ends.
                max_steps = actual_n_step if isinstance(n_step, tuple) else n_step
                num_steps = 0
                ret = 0.0
                while num_steps < max_steps and t + num_steps < len(episode):
                    ret += gamma**num_steps * episode.get_rewards(t + num_steps)
                    num_steps += 1
                at_end = t + num_steps == len(episode)

                check(actual_n_step, num_steps)
                check(eps.get_observations([0, -1]), [t, t + num_steps])
                check(eps.get_actions(0), t)
                check(eps.get_rewards(0), ret)
                check(eps.get_extra_model_outputs("logp", 0), -t)
                self.assertEqual(eps.is_terminated, at_end and episode.is_terminated)
                self.assertEqual(eps.is_truncated, at_end and episode.is_truncated)
                if isinstance(n_step, tuple) and actual_n_step < n_step[0]:
                    self.assertTrue(at_end)
            # `n_step` is a closed interval.
            if isinstance(n_step, tuple):
                self.assertEqual(drawn_n_steps, {1, 2, 3, 4})


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
