---
myst:
  html_meta:
    description: "Obtain and aggregate training metrics reported from multiple Ray Train workers."
---

(train-monitoring-and-logging)=

# Monitor and log metrics

{func}`ray.train.report(metrics, checkpoint) <ray.train.report>` persists a {ref}`checkpoint <train-checkpointing>` so that Ray Train can {ref}`restore training after a failure <train-fault-tolerance>`. Ray Train attaches the metrics that you pass to `ray.train.report` to that checkpoint. Ray Train doesn't persist metrics reported without a checkpoint.

Ray Train uses the metrics attached to checkpoints for the following:

* Ranking checkpoints so that Ray Train keeps the best ones. See {ref}`train-dl-configure-checkpoints`.
* Validating checkpoints on a validation set with a validation function that you define. See {ref}`train-validating-checkpoints`.
* Returning the metrics of the latest and best checkpoints in the {class}`~ray.train.Result`. See {ref}`train-inspect-results`.

To track metrics such as loss and accuracy over the course of training, log them from the workers to an experiment tracking tool such as MLflow or W&B. See {ref}`train-experiment-tracking-native`.

Ray Train attaches only the metrics that the rank 0 worker reports to the checkpoint. However, `ray.train.report` acts as a barrier to ensure consistency, so you must call it on each worker. To aggregate results from multiple workers, see {ref}`train-aggregating-results`.


(train-aggregating-results)=

(how-to-obtain-and-aggregate-results-from-different-workers)=

## Obtain and aggregate results from different workers

In real applications, you might need optimization metrics beyond accuracy and loss, such as recall, precision, and F-beta score. You might also need metrics from multiple workers. Ray Train currently reports metrics only from the rank 0 worker. To report metrics from multiple workers, use third-party libraries or the distributed primitives of your machine learning framework.


::::{tab-set}
:::{tab-item} Native PyTorch
Ray Train natively supports [TorchMetrics](https://torchmetrics.readthedocs.io/en/latest/), which provides machine learning metrics for distributed, scalable PyTorch models.

The following example reports both the aggregated R2 score and the mean training and validation loss from all workers:

```{literalinclude} ../doc_code/metric_logging.py
:language: python
:start-after: __torchmetrics_start__
:end-before: __torchmetrics_end__
```
:::
::::


(train-metric-only-reporting-deprecation)=

## Metrics reported without a checkpoint

Ray Train doesn't persist metrics that you report with `ray.train.report(metrics, checkpoint=None)`. They don't appear in the {class}`~ray.train.Result` that `trainer.fit()` returns. `Result.latest_checkpoint_metrics` holds the metrics of the latest checkpoint, and `Result.metrics_dataframe` has one row for each checkpoint. If your training function reports metrics after its last checkpoint, the `Result` doesn't include them. See {ref}`train-inspect-results`.

Ray Train keeps only the slim set of experiment tracking features that fault tolerance needs. To track metrics over the course of training, report them directly from the workers to experiment tracking tools such as MLflow and W&B. See {ref}`train-experiment-tracking-native` for examples.

Don't call `ray.train.report` on every training step. Ray Train reads one report from each worker about every 2 seconds, so more frequent calls block the training loop until Ray Train reads the previous report.

Ray Train still passes the metrics from every `ray.train.report` call, with or without a checkpoint, to {meth}`UserCallback.after_report <ray.train.UserCallback.after_report>`. Use a callback to implement custom metric-handling logic, as the following example shows:

```{literalinclude} ../doc_code/metric_logging.py
:language: python
:start-after: __report_callback_start__
:end-before: __report_callback_end__
```


To use Ray Tune {class}`Callbacks <ray.tune.Callback>` that depend on free-floating metrics that workers report, {ref}`run Ray Train as a single Ray Tune trial <train-with-tune-callbacks>`.

For details, see the following resources:

* [Train V2 REP](https://github.com/ray-project/enhancements/blob/main/reps/2024-10-18-train-tune-api-revamp/2024-10-18-train-tune-api-revamp.md): The Ray Enhancement Proposal with technical details about the API changes in Train V2.
* [Train V2 migration guide](https://github.com/ray-project/ray/issues/49454): The full migration guide for Train V2.
