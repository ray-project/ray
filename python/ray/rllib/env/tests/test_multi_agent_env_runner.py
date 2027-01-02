import unittest

import gymnasium as gym
import numpy as np

import ray
from ray.rllib.algorithms.ppo.ppo import PPOConfig
from ray.rllib.connectors.env_to_module import FlattenObservations
from ray.rllib.env.multi_agent_env import MultiAgentEnv
from ray.rllib.env.multi_agent_env_runner import MultiAgentEnvRunner
from ray.rllib.examples.envs.classes.multi_agent import MultiAgentCartPole
from ray.rllib.utils.metrics import (
    EPISODE_AGENT_RETURN_MEAN,
    EPISODE_MODULE_RETURN_MEAN,
)
from ray.rllib.utils.test_utils import check


class ChangingNumAgentsEnv(MultiAgentEnv):
    """Multi-agent env whose agents terminate one-by-one at a fixed cadence.

    Used to reproduce https://github.com/ray-project/ray/issues/61602: when an
    agent terminates exactly at a `truncate_episodes` rollout boundary, its
    `SingleAgentEpisode` is dropped from the continuation chunk by
    `MultiAgentEpisode.cut()`, while the (cached) module-to-env
    `memorized_map_structure` built right before the cut still references it.

    Mirrors the reproduction env from the issue: a removed agent receives a final
    reward and a termination flag, but no final observation. Removals are
    deterministic (highest-id removable agent first) so that a removal reliably
    lands on the truncation boundary.
    """

    def __init__(self, config=None):
        super().__init__()
        config = config or {}
        num_agents = config.get("num_agents", 6)
        # Keep this many low-id agents alive for the whole episode, so the episode
        # is never `done` exactly at a removal/truncation boundary (which is the
        # buggy case we want to exercise).
        self._num_persistent = config.get("num_persistent", 2)
        # Remove one removable agent every `remove_interval` env steps.
        self._remove_interval = config.get("remove_interval", 5)
        self._max_steps = config.get("max_steps", 201)

        self.possible_agents = [str(i) for i in range(num_agents)]
        self.observation_spaces = {
            aid: gym.spaces.Box(0.0, 1.0, (1,), np.float32)
            for aid in self.possible_agents
        }
        self.action_spaces = {
            aid: gym.spaces.Discrete(2) for aid in self.possible_agents
        }
        self.agents = []
        self._t = 0

    def reset(self, *, seed=None, options=None):
        self._t = 0
        self.agents = list(self.possible_agents)
        obs = {aid: self.observation_spaces[aid].sample() for aid in self.agents}
        return obs, {}

    def step(self, action_dict):
        self._t += 1
        # Reward all currently-present agents (even one removed this step).
        rewards = {aid: 1.0 for aid in self.agents}
        terminateds = {"__all__": False}
        truncateds = {"__all__": False}

        # Deterministically remove the highest-id removable agent on the cadence.
        removable = self.agents[self._num_persistent :]
        if self._t % self._remove_interval == 0 and removable:
            removed = removable[-1]
            self.agents.remove(removed)
            terminateds[removed] = True

        if self._t >= self._max_steps:
            terminateds["__all__"] = True

        # Only agents that were NOT removed this step get a new observation.
        obs = {aid: self.observation_spaces[aid].sample() for aid in self.agents}
        return obs, rewards, terminateds, truncateds, {}


class TurnsEnv(MultiAgentEnv):
    """Two agents act in turns and end after 6 env steps.

    The last env step returns no observations or, with `final_obs=True`, repeats the
    previous ones of both agents.
    """

    def __init__(self, config):
        super().__init__()
        self._final_obs = config["final_obs"]
        self.agents = self.possible_agents = ["a0", "a1"]
        self.observation_spaces = dict.fromkeys(self.agents, gym.spaces.Discrete(6))
        self.action_spaces = dict.fromkeys(self.agents, gym.spaces.Discrete(2))

    def reset(self, *, seed=None, options=None):
        self._t = 0
        return {"a0": 0}, {}

    def step(self, action_dict):
        self._t += 1
        done = self._t == 6
        if not done:
            obs = {f"a{self._t % 2}": self._t}
        else:
            obs = {"a0": 4, "a1": 5} if self._final_obs else {}
        rewards = dict.fromkeys(self.agents, 1.0)
        return obs, rewards, {"__all__": done}, {"__all__": False}, {}


class TestMultiAgentEnvRunner(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ray.init()

    @classmethod
    def tearDownClass(self) -> None:
        ray.shutdown()

    def test_sample_timesteps(self):
        # Build a multi agent config.
        config = self._build_config()
        # Create a `MultiAgentEnvRunner` instance.
        env_runner = MultiAgentEnvRunner(config=config)

        # Now sample 10 timesteps.
        episodes = env_runner.sample(num_timesteps=10)
        # Assert that we have 10 timesteps sampled.
        check(sum(len(episode) for episode in episodes), 10)

        # Now sample 200 timesteps.
        episodes = env_runner.sample(num_timesteps=200)
        # Ensure that two episodes are returned.
        # Note, after 200 timesteps the test environment truncates.
        self.assertGreaterEqual(len(episodes), 2)
        # Also ensure that the first episode was truncated.
        check(episodes[0].is_terminated, True)
        # Assert that indeed 200 timesteps were sampled.
        check(sum(len(e) for e in episodes), 200)
        # Assert that the timesteps however in the episodes are 210.
        # Note, the first episode started at `t_started=10`.
        check(sum(e.env_t for e in episodes), 210)
        # Assert that all agents extra model outputs are recorded.
        for agent_eps in episodes[0].agent_episodes.values():
            check("action_logp" in agent_eps.extra_model_outputs, True)
            check(
                len(agent_eps.actions),
                len(agent_eps.extra_model_outputs["action_logp"]),
            )
            check(
                len(agent_eps.actions),
                len(agent_eps.extra_model_outputs["action_dist_inputs"]),
            )

    def test_sample_episodes(self):
        # Build a multi agent config.
        config = self._build_config()
        # Create a `MultiAgentEnvRunner` instance.
        env_runner = MultiAgentEnvRunner(config=config)

        # Now sample 5 episodes.
        episodes = env_runner.sample(num_episodes=5)
        # Assert that we have 5 episodes sampled.
        check(len(episodes), 5)
        # Also assert that the episodes are indeed truncated.
        check(all(eps.is_terminated for eps in episodes), True)
        # Assert that all agents have the extra model outputs.
        for eps in episodes:
            for agent_eps in eps.agent_episodes.values():
                check("action_logp" in agent_eps.extra_model_outputs, True)
                check(
                    len(agent_eps.actions),
                    len(agent_eps.extra_model_outputs["action_logp"]),
                )
                check(
                    len(agent_eps.actions),
                    len(agent_eps.extra_model_outputs["action_dist_inputs"]),
                )

        # Now sample 10 timesteps and then 1 episode.
        episodes = env_runner.sample(num_timesteps=10)
        episodes += env_runner.sample(num_episodes=1)
        # Ensure that the episodes both start at zero.
        for eps in episodes:
            check(eps.env_t_started, 0)

        # Now sample 1 episode and then 10 timesteps.
        episodes = env_runner.sample(num_episodes=1)
        episodes += env_runner.sample(num_timesteps=10)
        # Assert that in both cases we start at zero.
        for eps in episodes:
            check(eps.env_t_started, 0)

    def test_counting_by_agent_steps(self):
        """Tests whether counting by agent_steps works."""
        # Build a multi agent config.
        config = self._build_config(num_agents=4, num_policies=1)
        config.multi_agent(count_steps_by="agent_steps")
        config.env_runners(
            rollout_fragment_length=20,
            num_envs_per_env_runner=4,
        )

        # Create a `MultiAgentEnvRunner` instance.
        env_runner = MultiAgentEnvRunner(config=config)
        episodes = env_runner.sample()
        assert len(episodes) == 4
        assert all(e.agent_steps() == 20 for e in episodes)

    def test_agent_terminating_at_truncation_boundary(self):
        """Agents that terminate on a truncate_episodes boundary must not crash.

        Regression test for https://github.com/ray-project/ray/issues/61602.
        With `batch_mode="truncate_episodes"` and a set `rollout_fragment_length`,
        an agent that terminates exactly at the rollout boundary is dropped from
        the continuation episode by `MultiAgentEpisode.cut()`. The module-to-env
        `UnBatchToIndividualItems` connector used to `KeyError` on the next
        `sample()` call because the cached `memorized_map_structure` still
        referenced that (now removed) agent.
        """
        # Cadence of agent removals == rollout boundary, so a removal reliably
        # lands right on the truncation boundary that triggered the bug.
        remove_interval = 5
        num_agents = 6
        num_persistent = 2
        # Low-id agents (`"0"`, `"1"`) live for the whole episode; the removable
        # rest (`"2"`..`"5"`) are removed one-by-one on the truncation boundaries.
        removable_agents = {str(i) for i in range(num_persistent, num_agents)}
        config = (
            PPOConfig()
            .environment(
                ChangingNumAgentsEnv,
                env_config={
                    "num_agents": num_agents,
                    "num_persistent": num_persistent,
                    "remove_interval": remove_interval,
                },
            )
            .env_runners(
                num_env_runners=0,
                rollout_fragment_length=remove_interval,
                batch_mode="truncate_episodes",
            )
            .multi_agent(
                policies={"p0"},
                policy_mapping_fn=lambda aid, *a, **kw: "p0",
                count_steps_by="env_steps",
            )
        )

        env_runner = MultiAgentEnvRunner(config=config)
        # Several consecutive `sample()` calls: the first fills the cache, and each
        # subsequent one runs the module-to-env pipeline against a `cut()`
        # continuation whose agents changed at the boundary.
        terminated_agents = set()
        for _ in range(8):
            episodes = env_runner.sample()
            check(sum(len(e) for e in episodes), remove_interval)

            # Check the returned episode data, not just that `sample()` did not
            # crash: every single-agent episode must carry exactly one reward per
            # timestep (coherent, well-aligned per-agent rows out of the
            # connector), and record which agents actually terminated.
            for episode in episodes:
                for agent_id, sa_episode in episode.agent_episodes.items():
                    check(len(sa_episode.get_rewards()), len(sa_episode))
                    if sa_episode.is_done:
                        terminated_agents.add(agent_id)

            # Regression test for #61602: the env-to-module `AgentToModuleMapping`
            # filter must keep done/removed agents out of `memorized_map_structure`.
            mms = env_runner._shared_data.get("memorized_map_structure") or {}
            existing = {
                (e.id_, aid)
                for e in env_runner._ongoing_episodes
                for aid in e.agent_episodes
            }
            for pairs in mms.values():
                for eps_id, agent_id in pairs:
                    assert (eps_id, agent_id) in existing, (eps_id, agent_id)

        # The test only exercises #61602 if agents actually terminate on the
        # truncation boundaries. Assert the exact scenario played out: every
        # removable agent finished and no persistent agent did. Otherwise the
        # checks above would pass vacuously on an env that never changed agents.
        assert terminated_agents == removable_agents, (
            terminated_agents,
            removable_agents,
        )

    def _build_config(self, num_agents=2, num_policies=2):
        # Build the configuration and use `PPO`.
        assert num_policies == 1 or num_agents == num_policies

        config = (
            PPOConfig()
            .environment(
                MultiAgentCartPole,
                env_config={"num_agents": num_agents},
            )
            .multi_agent(
                policies={f"p{i}" for i in range(num_policies)},
                policy_mapping_fn=(
                    lambda aid, *args, **kwargs: (
                        f"p{aid}" if num_agents == num_policies else "p0"
                    )
                ),
            )
        )

        return config

    def test_agents_end_without_final_observations(self):
        """Agents that end without an observation keep their last steps.

        The last observation gets repeated as the env sent it, not as changed by a
        connector.
        """

        def sample(final_obs):
            env_runner = MultiAgentEnvRunner(
                config=PPOConfig()
                .environment(TurnsEnv, env_config={"final_obs": final_obs})
                .env_runners(
                    env_to_module_connector=lambda env, spaces, device: (
                        FlattenObservations(multi_agent=True)
                    )
                )
                .multi_agent(
                    policies={"p0"}, policy_mapping_fn=lambda aid, *a, **kw: "p0"
                )
            )
            # Cut the episodes after 5, 4, 3, 2, and 1 env steps.
            return [
                {
                    agent_id: (sa_episode.get_observations(), sa_episode.is_terminated)
                    for agent_id, sa_episode in episode.agent_episodes.items()
                }
                for _ in range(6)
                for episode in env_runner.sample(num_timesteps=5)
            ]

        # `check` only notices a missing agent in its second argument.
        check(sample(final_obs=True), sample(final_obs=False))

    def test_module_metrics_returns_equal_sum_of_agent_returns(self):
        """Check if module metrics returns equals sum of returns of agents assigned to that module.

        Related to https://github.com/ray-project/ray/issues/59860
        """
        # Build a multi agent config.
        config = self._build_config(num_agents=4, num_policies=1)
        # Create a `MultiAgentEnvRunner` instance.
        env_runner = MultiAgentEnvRunner(config=config)
        # Now run one episode
        env_runner.sample(num_episodes=1)
        # Collect metrics from that episode
        metrics = env_runner.get_metrics()
        # Expected singular policy name when setting num_agents != num_policies and num_policies = 1
        assert "p0" in metrics[EPISODE_MODULE_RETURN_MEAN].keys()
        # Collect episode return, module return, and sum of agent returns
        episode_return_mean = metrics["episode_return_mean"].reduce()
        module_episode_returns_mean = metrics[EPISODE_MODULE_RETURN_MEAN]["p0"].reduce()
        sum_agent_episode_returns_mean = sum(
            value.reduce() for value in metrics[EPISODE_AGENT_RETURN_MEAN].values()
        )
        # Expect episode_return_mean == module_return_mean == sum_agent_returns_mean
        assert (
            episode_return_mean
            == module_episode_returns_mean
            == sum_agent_episode_returns_mean
        )


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
