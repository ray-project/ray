from ray.rllib.algorithms.callbacks import DefaultCallbacks


class PPOCostMetricsCallback(DefaultCallbacks):

    def on_episode_start(
        self,
        *,
        worker,
        base_env,
        policies,
        episode,
        env_index,
        **kwargs,
    ):
        episode.user_data["episode_cost"] = 0.0

    def on_episode_step(
        self,
        *,
        worker,
        base_env,
        episode,
        env_index,
        **kwargs,
    ):
        # Custo do agente inter-slice.
        info = episode.last_info_for("player_0")

        if (
            isinstance(info, dict)
            and "cost" in info
        ):
            episode.user_data["episode_cost"] += float(
                info["cost"]
            )

    def on_episode_end(
        self,
        *,
        worker,
        base_env,
        policies,
        episode,
        env_index,
        **kwargs,
    ):
        episode.custom_metrics["episode_cost"] = float(
            episode.user_data["episode_cost"]
        )