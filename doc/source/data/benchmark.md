---
myst:
  html_meta:
    description: "Ray Data performance benchmarks across image, document, audio, and video workloads with comparisons to Daft, and shuffle benchmarks for joins, aggregations, sort, random shuffle, and TPC-H."
---

# Ray Data benchmarks

This page documents benchmark results and the methodology for evaluating Ray Data performance across several data modalities and workloads.

---

## Workload summary

These benchmarks compare Ray Data 2.50 with Daft 0.6.2, an open source multimodal data processing library built on Ray. They cover the following five workloads:

- **Image classification**: Processing 800k ImageNet images using ResNet18. The pipeline downloads images, deserializes them, applies transformations, runs ResNet18 inference on GPU, and outputs predicted labels.
- **Document embedding**: Processing 10k PDF documents from Digital Corpora. The pipeline reads PDF documents, extracts text page by page, splits the text into overlapping chunks, embeds the chunks with an `all-MiniLM-L6-v2` model on GPU, and outputs embeddings with metadata.
- **Audio transcription**: Transcribing 113,800 audio files from the Mozilla Common Voice 17 dataset with a Whisper-tiny model. The pipeline loads FLAC audio files, resamples to 16kHz, extracts features with Whisper's processor, runs GPU-accelerated batch inference with the model, and outputs transcriptions with metadata.
- **Video object detection**: Processing 10k video frames from the Hollywood2 action videos dataset with YOLOv11n for object detection. The pipeline loads video frames, resizes them to 640x640, runs batch inference with YOLO to detect objects, extracts individual object crops, and outputs object metadata and cropped images in Parquet format.
- **Large-scale image embedding**: Processing 4 TiB of base64-encoded images from a Parquet dataset with ViT for image embedding. The pipeline decodes base64 images, converts them to RGB, resizes and normalizes them with ViTImageProcessor, runs GPU-accelerated batch inference with ViT to generate embeddings, and outputs results to Parquet format.

:::{note}
These results are a point-in-time snapshot of Ray Data 2.50. The benchmark code linked on this page points at the [`ray-2.50.0`](https://github.com/ray-project/ray/tree/ray-2.50.0) tag, the version used to collect these numbers.
:::

---

## Results summary

![Bar chart of run time in seconds for Ray Data 2.50 and Daft 0.6.2 on each of the five workloads, where lower is better](/data/images/multimodal_inference_results.png)

The following table lists the result for each workload in seconds:

```{list-table}
:header-rows: 1
:stub-columns: 1
:name: benchmark-results-summary
-   - Workload
    - Daft (s)
    - Ray Data (s)
-   - Image classification
    - 195.3 ± 2.5
    - **111.2 ± 1.2**
-   - Document embedding
    - 51.3 ± 1.3
    - **29.4 ± 0.8**
-   - Audio transcription
    - 510.5 ± 10.4
    - **312.6 ± 3.1**
-   - Video object detection
    - 735.3 ± 7.6
    - **623 ± 1.4**
-   - Large-scale image embedding
    - 752.75 ± 5.5
    - **105.81 ± 0.79**
```

Each result is the mean and standard deviation across four runs. A warmup run first downloads the model and removes startup overhead that would otherwise affect the result.

## Workload configuration

The following table lists the dataset, data path, cluster configuration, and benchmark code for each workload:

```{list-table}
:header-rows: 1
:stub-columns: 1
:name: workload-configuration
-   - Workload
    - Dataset
    - Data path
    - Cluster configuration
    - Code
-   - Image classification
    - 800k images from ImageNet
    - `s3://ray-example-data/imagenet/metadata_file.parquet`
    - 1 head, 8 workers of varying instance types
    - [Benchmark code](https://github.com/ray-project/ray/tree/ray-2.50.0/release/nightly_tests/multimodal_inference_benchmarks/image_classification)
-   - Document embedding
    - 10k PDFs from Digital Corpora
    - `s3://ray-example-data/digitalcorpora/metadata`
    - g6.xlarge head, 8 g6.xlarge workers
    - [Benchmark code](https://github.com/ray-project/ray/tree/ray-2.50.0/release/nightly_tests/multimodal_inference_benchmarks/document_embedding)
-   - Audio transcription
    - 113,800 audio files from Mozilla Common Voice 17 en dataset
    - `s3://air-example-data/common_voice_17/parquet/`
    - g6.xlarge head, 8 g6.xlarge workers
    - [Benchmark code](https://github.com/ray-project/ray/tree/ray-2.50.0/release/nightly_tests/multimodal_inference_benchmarks/audio_transcription)
-   - Video object detection
    - 1,000 videos from Hollywood-2 Human Actions dataset
    - `s3://ray-example-data/videos/Hollywood2-actions-videos/Hollywood2/AVIClips/`
    - 1 head, 8 workers of varying instance types
    - [Benchmark code](https://github.com/ray-project/ray/tree/ray-2.50.0/release/nightly_tests/multimodal_inference_benchmarks/video_object_detection)
-   - Large-scale image embedding
    - 4 TiB of Parquet files containing base64-encoded images
    - `s3://ray-example-data/image-datasets/10TiB-b64encoded-images-in-parquet-v3/`
    - m5.24xlarge head, 40 g6e.xlarge GPU workers, 64 r6i.8xlarge CPU workers
    - [Benchmark code](https://github.com/ray-project/ray/tree/ray-2.50.0/release/nightly_tests/multimodal_inference_benchmarks/large_image_embedding)
```

## Image classification across different instance types

This experiment compares Ray Data with Daft on the image classification workload across several instance types. Each result is the mean and standard deviation across three runs. A warmup run first downloads the model and removes startup overhead that would otherwise affect the result.

```{list-table}
:header-rows: 1
:stub-columns: 1
:name: image-classification-results
-   -
    - g6.xlarge (4 CPUs)
    - g6.2xlarge (8 CPUs)
    - g6.4xlarge (16 CPUs)
    - g6.8xlarge (32 CPUs)
-   - Ray Data (s)
    - 456.2 ± 39.9
    - **195.5 ± 7.6**
    - **144.8 ± 1.9**
    - **111.2 ± 1.2**
-   - Daft (s)
    - **315.0 ± 31.2**
    - 202.0 ± 2.2
    - 195.0 ± 6.6
    - 195.3 ± 2.5
```

## Video object detection across different instance types

This experiment compares Ray Data with Daft on the video object detection workload across several instance types. Each result is the mean and standard deviation across four runs. A warmup run first downloads the model and removes startup overhead that would otherwise affect the result.

```{list-table}
:header-rows: 1
:stub-columns: 1
:name: video-object-detection-results
-   -
    - g6.xlarge (4 CPUs)
    - g6.2xlarge (8 CPUs)
    - g6.4xlarge (16 CPUs)
    - g6.8xlarge (32 CPUs)
-   - Ray Data (s)
    - 922 ± 13.8
    - **704.8 ± 25.0**
    - **629 ± 1.8**
    - **623 ± 1.4**
-   - Daft (s)
    - **758.8 ± 10.4**
    - 735.3 ± 7.6
    - 747.5 ± 13.4
    - 771.3 ± 25.6
```

---

(shuffle-benchmarks)=

## Shuffle benchmarks

These benchmarks compare Ray 2.62, which runs every shuffle through {ref}`disk-based shuffle <disk-based-shuffle>`, with Ray 2.58, which shuffled through the Ray object store, across joins, aggregations, sort, random shuffle, and the 22 queries of TPC-H. All TPC-H runs use scale factor 1000, or SF1000, which is about 1 TB of input data.

Every workload ran on eight `m5d.4xlarge` workers, each with 16 vCPUs, 64 GiB of RAM, and two 300 GB local NVMe disks, plus an `m5d.2xlarge` head node, which adds up to 128 vCPUs and 512 GiB of RAM across the workers. Each workload ran twice and the table reports the faster time. For TPC-H, Spark 4.2.0 ran on a Databricks cluster with the same worker instance type and count, with adaptive query execution and broadcast joins turned off. Disk-based shuffle completed every run without spilling a single object. The TPC-H query scripts live under [release/nightly_tests/dataset/tpch](https://github.com/ray-project/ray/tree/master/release/nightly_tests/dataset/tpch).

:::{note}
These results are a point-in-time snapshot of Ray 2.62 and Ray 2.58.
:::

### Summary

The following table lists the run time of each workload in seconds and the speedup of Ray 2.62 over Ray 2.58:

```{list-table}
:header-rows: 1
:stub-columns: 1
:name: shuffle-benchmark-summary
-   - Workload
    - Ray 2.58 (object store)
    - Ray 2.62 (disk shuffle)
    - Speedup
-   - TPC-H SF1000, 22 queries total
    - 3,190
    - **1,204**
    - 2.65x
-   - TPC-H SF1000, 22 queries geometric mean
    - 94.5
    - **48.6**
    - 1.94x
-   - Joins on TPC-H SF1000, 4 join types
    - 593 to 631
    - **306.0 to 308.1**
    - 2x
-   - High-cardinality aggregation on TPC-H SF1000
    - 158
    - **90.6**
    - 1.74x
-   - Sort, 1 TB generated data
    - 1,110.5
    - **479.0**
    - 2.32x
-   - Random shuffle, 1 TB generated data
    - 541.1
    - **369.2**
    - 1.47x
```

### TPC-H

![Bar chart of total run time for all 22 TPC-H SF1000 queries on Ray 2.62, Ray 2.58, and Spark 4.2.0, where lower is better](/data/images/disk_shuffle/tpch_totals.png)

Across all 22 queries, Ray 2.62 finished in 1,204 seconds against 3,190 on Ray 2.58, a 2.65x speedup. Twenty-one queries got faster and Q1 stayed flat, with the biggest gains on shuffle-heavy queries such as Q17, Q18, Q3, and Q9, topping out at 6.75x on Q17. Spark 4.2.0 took 2,115 seconds, which puts Ray 2.62 1.76x ahead overall and faster on 18 of the 22 queries.

![Bar chart of per-query run time for the 22 TPC-H SF1000 queries on Ray 2.62, Ray 2.58, and Spark 4.2.0, where lower is better](/data/images/disk_shuffle/tpch_per_query.png)

By geometric mean, Ray 2.62 averages 48.6 seconds per query, versus 94.5 on Ray 2.58 and 70.9 on Spark 4.2.0.

### Sort and random shuffle

![Line chart of sort and random shuffle run time on 100 GB to 1 TB of generated data on Ray 2.62 with disk-based shuffle and Ray 2.58 with the object store, where lower is better](/data/images/disk_shuffle/sort_random_shuffle.png)

Ray 2.58 spilled at every input size, reaching 2.70 TB on the 1 TB sort and 1.81 TB on the 1 TB random shuffle, while disk-based shuffle spilled nothing. The sort speedup grew with input size, from 1.63x at 100 GB to 2.32x at 1 TB, and random shuffle held steady between 1.44x and 1.49x.

### Joins

![Bar chart of inner, left outer, right outer, and full outer join run time on Ray 2.62 and Ray 2.58, where lower is better](/data/images/disk_shuffle/join_by_type.png)

Across the four join types, Ray 2.58 took about 600 seconds and spilled roughly 0.6 TB per run, while Ray 2.62 took about 307 seconds without spilling.

### Aggregations

![Bar chart of high-cardinality groupby aggregation run time on Ray 2.62 and Ray 2.58, where lower is better](/data/images/disk_shuffle/agg_high_cardinality.png)

On a high-cardinality group-by, disk-based shuffle cut the run time from 158 seconds to 90.6, a 1.74x speedup. Part of that comes from {ref}`adaptive partial aggregation <adaptive-partial-aggregation>`, which skips map-side pre-aggregation when most keys are distinct.
