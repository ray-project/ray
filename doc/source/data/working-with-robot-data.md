---
myst:
  html_meta:
    description: "Read LeRobot datasets with Ray Data, build windows of future actions with padding masks, and train a policy with imitation learning on Ray Train."
---

(working-with-robot-data)=

# Working with robot data

Imitation learning trains a policy to predict what a person did next, given what the robot's cameras and sensors showed. Robot recordings need a few steps that other datasets don't:

* {ref}`Read windows of actions <reading-robot-data>` that don't cross from one episode into the next.
* {ref}`Normalize states and actions, and resize images <preparing-robot-data>`.
* {ref}`Leave padded actions out of the loss <masking-padded-actions>`.
* {ref}`Train a policy <training-a-robot-policy>`, and validate it on episodes that it hasn't seen.

The example on this page trains a small policy on [LeRobot](https://huggingface.co/lerobot) data with two cameras. To run it, use Python 3.12 or later, install [FFmpeg](https://github.com/meta-pytorch/torchcodec#installing-torchcodec), and install these packages:

```bash
pip install "ray[data,train]" "lerobot>=0.5,<0.6" torchvision s3fs
```

(reading-robot-data)=

## Read windows of actions

{func}`~ray.data.read_lerobot` returns one row per frame, with the decoded camera images, the robot's state, and the action. Many policies predict a chunk of future actions rather than one. To get these chunks, pass the time offsets that you want for each column in `delta_timestamps`:

```{literalinclude} doc_code/working-with-robot-data/train_policy.py
:language: python
:start-after: __read_start__
:end-before: __read_end__
```

The `action` column now holds the 16 actions from the current frame on, with shape `(16, 7)`. The offsets are in seconds and must be multiples of the time between two frames, here 0.1 seconds.

Near the end of an episode, fewer than 16 actions are left. `read_lerobot` never takes actions from the next episode. It repeats the last action, and marks the repeats as `True` in an extra column, `action_is_pad`.

To give the policy more than one image, add the camera to `delta_timestamps`. For example, `"observation.images.image": [-0.1, 0.0]` returns the previous and the current image, with shape `(2, 256, 256, 3)`.

(preparing-robot-data)=

## Normalize and resize

States and actions mix units, such as meters and radians, so normalize them. The `stats` column has the statistics of each feature as a JSON string:

```{literalinclude} doc_code/working-with-robot-data/train_policy.py
:language: python
:start-after: __prepare_start__
:end-before: __prepare_end__
```

`prepare` returns only the columns that the policy needs, because {meth}`~ray.data.DataIterator.iter_torch_batches` can't convert strings such as the `task` column to tensors.

:::{note}
If you read several datasets at once, a batch can have rows from more than one of them, each with its own `stats`. In that case, normalize the rows of each `dataset_index` separately.
:::

(masking-padded-actions)=

## Leave padded actions out of the loss

A padded action is a copy that nobody performed. If the loss counts it, the policy learns to stop too early. Divide by the number of real actions, so that the batches near the end of an episode don't count less:

```{literalinclude} doc_code/working-with-robot-data/train_policy.py
:language: python
:start-after: __loss_start__
:end-before: __loss_end__
```

(training-a-robot-policy)=

## Train a policy

Ray Data reads and decodes the episodes while {class}`~ray.train.torch.TorchTrainer` trains. Pass the episodes for training and validation as separate datasets. `read_lerobot` skips the video of episodes that you don't ask for.

```{literalinclude} doc_code/working-with-robot-data/train_policy.py
:language: python
:start-after: __train_start__
:end-before: __train_end__
```

This dataset has only three episodes, so the policy can't control a robot, and the validation error rises again after a few epochs. For a real one, train on many more episodes and replace `Policy` with your model. The rest of the example stays the same.

:::{tip}
A low validation error doesn't mean that the policy completes its task, because small errors add up while the robot moves. Test your policy in a simulator or on the robot too. To run such a test for each checkpoint during training, see {ref}`train-validating-checkpoints`.
:::

## Next steps

* To train on more data than one machine can read in time, see {ref}`Data loading and preprocessing <data-ingest-torch>`.
* To mix several robot datasets in fixed proportions, see [Mixing data](mixing-data.md).
