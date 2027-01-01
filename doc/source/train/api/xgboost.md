---
myst:
  html_meta:
    description: "API reference for ray.train.xgboost: XGBoostTrainer, its report callback, and a helper that builds an external memory DMatrix from a dataset shard."
---

(train-api-xgboost)=

# XGBoost

The `ray.train.xgboost` module runs distributed XGBoost training.

```{eval-rst}
.. currentmodule:: ray
```

```{eval-rst}
.. autosummary::
    :nosignatures:
    :toctree: doc/

    ~train.xgboost.XGBoostTrainer
    ~train.xgboost.RayTrainReportCallback
    ~train.xgboost.ext_mem_quantile_dmatrix
```
