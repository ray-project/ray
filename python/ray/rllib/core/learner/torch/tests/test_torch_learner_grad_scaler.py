from functools import partial

import gymnasium as gym
import torch

from ray.rllib.algorithms.ppo import PPOConfig
from ray.rllib.core.rl_module.multi_rl_module import MultiRLModuleSpec
from ray.rllib.core.rl_module.rl_module import RLModuleSpec


def test_grad_scaler_skips_overflow_without_sanitizing_gradients():
    learner = (
        PPOConfig()
        .environment("CartPole-v1")
        .learners(num_learners=0, num_gpus_per_learner=0)
        .training(grad_clip=0.5, grad_clip_by="global_norm")
        .experimental(_torch_grad_scaler_class=partial(torch.amp.GradScaler, "cpu"))
        .build_learner(env=gym.make("CartPole-v1"))
    )
    module_id = next(iter(learner.module.keys()))
    optimizer = learner.get_optimizer(module_id)
    params = [p for group in optimizer.param_groups for p in group["params"]]
    initial = [p.detach().clone() for p in params]
    loss = sum(p.sum() for p in params)
    grads = learner.compute_gradients({module_id: loss})
    grads[params[0]].fill_(float("inf"))
    scaler = learner._grad_scalers[module_id]
    initial_scale = scaler.get_scale()

    grads = learner.postprocess_gradients(grads)
    learner.apply_gradients(grads)

    assert scaler.get_scale() == initial_scale / 2
    assert not optimizer.state
    for param, before in zip(params, initial):
        torch.testing.assert_close(param, before)

    loss = sum(p.sum() for p in params)
    grads = learner.postprocess_gradients(learner.compute_gradients({module_id: loss}))
    learner.apply_gradients(grads)
    assert optimizer.state
    assert not torch.equal(params[0], initial[0])


def test_grad_scaler_unscales_before_grad_clip():
    def build_learner(use_scaler: bool):
        torch.manual_seed(0)
        cfg = (
            PPOConfig()
            .environment("CartPole-v1")
            .learners(num_learners=0, num_gpus_per_learner=0)
            .training(grad_clip=0.5, grad_clip_by="global_norm")
        )
        if use_scaler:
            cfg = cfg.experimental(
                _torch_grad_scaler_class=partial(
                    torch.amp.GradScaler, "cpu", init_scale=65536.0
                )
            )
        return cfg.build_learner(env=gym.make("CartPole-v1"))

    ref_learner = build_learner(use_scaler=False)
    scaled_learner = build_learner(use_scaler=True)
    module_id = next(iter(ref_learner.module.keys()))

    for p_scaled, p_ref in zip(
        scaled_learner.module[module_id].parameters(),
        ref_learner.module[module_id].parameters(),
    ):
        p_scaled.data.copy_(p_ref.data)

    ref_params = list(ref_learner.module[module_id].parameters())
    scaled_params = list(scaled_learner.module[module_id].parameters())

    ref_grads = ref_learner.postprocess_gradients(
        ref_learner.compute_gradients(
            {module_id: 10.0 * sum(p.sum() for p in ref_params)}
        )
    )
    scaled_grads = scaled_learner.postprocess_gradients(
        scaled_learner.compute_gradients(
            {module_id: 10.0 * sum(p.sum() for p in scaled_params)}
        )
    )

    scaled_total_norm = torch.linalg.vector_norm(
        torch.stack([torch.linalg.vector_norm(g) for g in scaled_grads.values()])
    )
    torch.testing.assert_close(
        scaled_total_norm, torch.tensor(0.5), atol=1e-4, rtol=1e-4
    )

    ref_learner.apply_gradients(ref_grads)
    scaled_learner.apply_gradients(scaled_grads)
    for p_scaled, p_ref in zip(scaled_params, ref_params):
        torch.testing.assert_close(p_scaled, p_ref, atol=1e-6, rtol=1e-6)


def test_grad_scaler_skips_inactive_modules():
    env = gym.make("CartPole-v1")
    learner = (
        PPOConfig()
        .environment("CartPole-v1")
        .learners(num_learners=0, num_gpus_per_learner=0)
        .multi_agent(
            policies={"p0", "p1"},
            policy_mapping_fn=lambda aid, *a, **kw: "p0",
        )
        .rl_module(
            rl_module_spec=MultiRLModuleSpec(
                rl_module_specs={"p0": RLModuleSpec(), "p1": RLModuleSpec()}
            )
        )
        .training(grad_clip=0.5, grad_clip_by="global_norm")
        .experimental(_torch_grad_scaler_class=partial(torch.amp.GradScaler, "cpu"))
        .build_learner(env=env)
    )
    # Empty step before any scaler has scaled a loss must be a safe no-op.
    empty_grads = learner.postprocess_gradients(learner.compute_gradients({}))
    learner.apply_gradients(empty_grads)
    assert not learner._grad_scalers

    # Updating only p0 while p1 has no loss must not touch or step p1's scaler.
    p0_params = list(learner.module["p0"].parameters())
    grads = learner.postprocess_gradients(
        learner.compute_gradients({"p0": sum(p.sum() for p in p0_params)})
    )
    learner.apply_gradients(grads)
    assert "p0" in learner._grad_scalers
    assert "p1" not in learner._grad_scalers


if __name__ == "__main__":
    import sys

    import pytest

    sys.exit(pytest.main(["-v", __file__]))
