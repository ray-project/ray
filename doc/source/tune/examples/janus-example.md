---
myst:
  html_meta:
    description: "Fit a color correction matrix with JANUS in Ray Tune. Compare JANUS with TPE and CMA-ES on the same data and trial budget."
---

(tune-janus-example)=

# Use signed residuals for color calibration with Ray Tune and JANUS

Suppose the target value for a red channel is 100. Predictions of 98 and 102 both have a squared error of 4, but they need opposite corrections. The signed residual (prediction minus target) preserves that distinction as −2 or +2.

In this example, you fit a three-by-three color correction matrix to 24 synthetic red, green, and blue (RGB) patches. Each trial computes 72 signed errors, one per patch and channel. Ray Tune ranks trials by a single metric, the sum of squared errors.

[JANUS](https://github.com/hongyuanyu/JANUS/blob/a9cdddf092746dd8bb1ce01846acc3720eee3005/janus_optuna/ray_tune.py), a third-party search algorithm, reuses the errors from previous trials to estimate how each of the nine matrix entries affects each residual. After one batch, JANUS can propose a correction along the parameter directions the trials cover. Once the trials span all nine directions, JANUS also uses the Jacobian to guide exploration. You can supply the residuals without computing gradients or running the model again.

:::::{tab-set}

::::{tab-item} 100-D search in 3D

![JANUS and CMA-ES search paths projected from 100 dimensions into 3D.](https://raw.githubusercontent.com/hongyuanyu/JANUS/a9cdddf092746dd8bb1ce01846acc3720eee3005/assets/search_3d.gif)

::::

::::{tab-item} How JANUS works

![JANUS fits a Jacobian from residuals and proposes a batch of candidates.](https://raw.githubusercontent.com/hongyuanyu/JANUS/a9cdddf092746dd8bb1ce01846acc3720eee3005/assets/how_janus_works.gif)

::::

:::::

## Install the search algorithm

Use Python 3.12 and Git. The command pins JANUS 0.5.0 and the versions used for this comparison.

```bash
python -m pip install "janus-optuna[ray] @ git+https://github.com/hongyuanyu/JANUS.git@a9cdddf092746dd8bb1ce01846acc3720eee3005" \
    "optuna==5.1.0" \
    "ray[tune]==2.61.0" \
    "cmaes==0.13.1" \
    "numpy==2.5.5"
```

## Report the loss and residuals together

Report the scalar loss and the signed residuals in the same final call to `tune.report`. The trainable below flattens the errors in patch order, with red, green, then blue for each patch. Keep the order, units, and length fixed across trials so each entry represents the same measurement.

```python
import numpy as np
from janus_optuna.ray_tune import JanusSearch
from ray import tune
from ray.tune.search import ConcurrencyLimiter

patches = np.random.default_rng(42).uniform(0.1, 0.9, (24, 3))
target = patches @ np.array([
    [1.12, -0.07, -0.05],
    [-0.08, 1.19, -0.11],
    [0.03, -0.13, 1.10],
]).T
space = {
    f"m{i}{j}": tune.uniform(0.6, 1.4) if i == j else tune.uniform(-0.4, 0.4)
    for i in range(3)
    for j in range(3)
}


def calibrate(config):
    matrix = np.array([config[key] for key in space]).reshape(3, 3)
    errors = (patches @ matrix.T - target).ravel()
    tune.report({"loss": float(errors @ errors), "signed_residuals": errors.tolist()})
```

## Run trials in batches

Use `ConcurrencyLimiter` with `batch=True` to let the search algorithm update after a batch completes. For nine parameters, JANUS uses a population of ten by default. Tune can run fewer trials at once if you have fewer resources.

Start with the identity matrix to measure the error before color correction. Pass it to `points_to_evaluate` so Tune scores it as the first of 60 trials. If you already have a calibration matrix, use its entries instead.

```python
def fit(search, budget):
    tuner = tune.Tuner(
        calibrate,
        param_space=space,
        tune_config=tune.TuneConfig(
            metric="loss",
            mode="min",
            search_alg=ConcurrencyLimiter(search, max_concurrent=10, batch=True),
            num_samples=budget,
            reuse_actors=True,
            trial_dirname_creator=lambda trial: trial.trial_id,
        ),
        run_config=tune.RunConfig(verbose=0),
    )
    results = tuner.fit()
    if results.errors or len(results) != budget:
        raise RuntimeError("Some trials failed or didn't finish.")
    return results


identity = {f"m{i}{j}": float(i == j) for i in range(3) for j in range(3)}
search = JanusSearch(seed=0, points_to_evaluate=[identity])
results = fit(search, 60)
best = results.get_best_result(metric="loss", mode="min")
print(best.metrics["loss"])
print(np.array([best.config[key] for key in space]).reshape(3, 3))
residuals = np.array(best.metrics["signed_residuals"]).reshape(24, 3)
patch, channel = np.unravel_index(np.abs(residuals).argmax(), residuals.shape)
print(patch, "RGB"[channel], residuals[patch, channel])
```

The last line prints the zero-based patch index, color channel, and signed residual for the largest absolute error in the best trial. For example, output of `2 G -0.074` means the green channel of the third patch falls about 0.074 below its target.

## Compare JANUS with TPE and CMA-ES

You can reuse the same trainable and search space to compare three search algorithms. Use {doc}`OptunaSearch <optuna-example>` for Optuna's Tree-structured Parzen Estimator (TPE) and covariance matrix adaptation evolution strategy (CMA-ES). Both use the loss. `JanusSearch` also passes the 72 residuals to JANUS. All three rank trials by the same loss.

This optional comparison runs 4,800 trials. Each search starts with the same ten configurations for a given seed. These trials count toward the budget of 160. To try one seed first, change `range(10)` in the outer loop to `range(1)`.

```python
import optuna
from janus_optuna import JanusSampler
from ray.tune.search.optuna import OptunaSearch


def make_search(method, seed):
    rng = np.random.default_rng(seed)
    points = [
        {k: rng.uniform(v.lower, v.upper) for k, v in space.items()}
        for _ in range(10)
    ]
    common = {"seed": seed, "n_startup_trials": 10}
    if method == "TPE":
        sampler = optuna.samplers.TPESampler(**common)
    elif method == "CMA-ES":
        sampler = optuna.samplers.CmaEsSampler(**common, popsize=10)
    elif method == "JANUS":
        sampler = JanusSampler(**common, cma_opts={"popsize": 10})
    else:
        raise ValueError(method)
    adapter = JanusSearch if method == "JANUS" else OptunaSearch
    search = adapter(
        metric="loss", mode="min", sampler=sampler, points_to_evaluate=points
    )
    return search


methods = ["TPE", "CMA-ES", "JANUS"]
losses = []
for seed in range(10):
    row = []
    for method in methods:
        trial_results = fit(make_search(method, seed), 160)
        winner = trial_results.get_best_result(metric="loss", mode="min")
        row.append(winner.metrics["loss"])
    losses.append(row)

print(dict(zip(methods, np.median(losses, axis=0))))
```

![JANUS reaches near-zero loss on this linear calibration task. TPE and CMA-ES reduce loss more gradually.](janus-ray-comparison.png)

The synthetic targets are exact linear combinations of the input channels. Ten starting configurations can determine all nine matrix entries when their differences span the search space. With noisy measurements or a nonlinear model, expect a nonzero error and compare the methods on your own data.

## Adapt the example to your measurements

Use this pattern when each trial compares predictions with the same observations, such as sensor readings at fixed times. `JanusSearch` stores the vector on the matching Optuna trial before it completes. If the vector is missing, contains nonfinite values, or changes length, the adapter marks the scored trial as failed in Optuna. Ray Tune can still include it in the results.

Residuals can appear in logs and checkpoints. Report only the measurements you need.
