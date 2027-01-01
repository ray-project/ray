import gymnasium as gym
import pytest
import torch

from ray.rllib.algorithms.ppo import PPOConfig


def _build_learner(torch_skip_nan_gradients: bool):
    return (
        PPOConfig()
        .environment("CartPole-v1")
        .framework("torch", torch_skip_nan_gradients=torch_skip_nan_gradients)
        .learners(num_learners=0, num_gpus_per_learner=0)
        .build_learner(env=gym.make("CartPole-v1"))
    )


def _apply_gradients(learner, inject_nan: bool):
    """Runs one update on a simple loss and returns the optimizer and parameters.

    If `inject_nan` is True, the first gradient tensor gets a `nan` entry.
    """
    module_id = next(iter(learner.module.keys()))
    optimizer = learner.get_optimizer(module_id)
    params = [p for group in optimizer.param_groups for p in group["params"]]
    initial = [p.detach().clone() for p in params]

    grads = learner.compute_gradients({module_id: sum(p.sum() for p in params)})
    if inject_nan:
        grads[learner.get_param_ref(params[0])].view(-1)[0] = float("nan")
    learner.apply_gradients(grads)
    return optimizer, params, initial


def test_skip_nan_gradients_true_skips_update_on_nan_gradient():
    learner = _build_learner(torch_skip_nan_gradients=True)

    optimizer, params, initial = _apply_gradients(learner, inject_nan=True)

    # The optimizer must not step: parameters untouched and no optimizer state.
    for param, before in zip(params, initial):
        torch.testing.assert_close(param.detach(), before)
    assert len(optimizer.state) == 0


def test_skip_nan_gradients_true_steps_on_finite_gradients():
    learner = _build_learner(torch_skip_nan_gradients=True)

    optimizer, params, initial = _apply_gradients(learner, inject_nan=False)

    assert optimizer.state
    assert not torch.equal(params[0].detach(), initial[0])


def test_skip_nan_gradients_false_zeroes_nan_gradient_and_steps():
    learner = _build_learner(torch_skip_nan_gradients=False)

    optimizer, params, initial = _apply_gradients(learner, inject_nan=True)

    # The `nan` gradient is set to zero and the optimizer still steps.
    assert optimizer.state
    assert all(torch.isfinite(p).all() for p in params)
    assert not torch.equal(params[1].detach(), initial[1])


if __name__ == "__main__":
    import sys

    sys.exit(pytest.main(["-v", __file__]))
