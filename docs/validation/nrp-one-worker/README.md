# NRP one-worker GPU placement, 2026-11-29

The combined policy selected the faster GPU in all 20 matched pairs. Its GPU memory-fill phase finished 31.8% sooner by the median, but the job took 34.7% longer end to end. Both devices advertised the same Ray accelerator type, G.

| Median across 20 jobs per policy | GPU-count baseline | Combined |
| --- | ---: | ---: |
| Selected GPU | GTX 1080 Ti (head) | RTX 2080 Ti (remote worker) |
| Timed GPU phase | 0.693 s | 0.473 s |
| Job completion time | 0.830 s | 1.118 s |
| Pairs with shorter job completion time | 20 | 0 |

Across pairs, the median GPU time saved was 0.221 s and the median increase in job completion time was 0.279 s. Every job ran on the planned Ray node and GPU UUID and returned the expected sample value.

## Experiment

The two Ray 2.55.0 pods each requested two CPUs, 6 GiB RAM and one GPU. The driver ran on the GTX 1080 Ti host (fiona8-1.calit2.uci.edu, driver 580.178.04). The RTX 2080 Ti ran on nrp-g1.nysernet.org (driver 595.91.07). The head was intentionally assigned the GTX so the GPU-count policy's alphabetical tie-break would select it. This design tests a placement decision where the policies can disagree.

Each job repeatedly filled the same 128 MiB CUDA buffer 2,048 times, for 256 GiB of writes. Calibration discarded the first job per GPU and used the median synchronized GPU time from five more jobs per model. The frozen profiles were 0.6932 s for the GTX and 0.4718 s for the RTX. Each of the 20 evaluation pairs ran both policies sequentially, alternating which policy went first. Job completion time starts before planning and ends when the Ray backend returns, including reservation, dispatch, CUDA setup and result retrieval. Calibration is outside that timer.

For one worker the planner assigns zero inter-worker communication cost. It therefore optimized the measured GPU phase. The remaining job overhead outweighed the GPU savings on this allocation. The experiment cannot attribute that overhead specifically to network latency because host, GPU and driver locality varied together. The next test should sweep job size on the same allocation and measure reservation, dispatch and setup separately to find where remote placement improves completion time.

## Reproduce

Use a two-node NVIDIA Ray cluster with one GPU per node and unique custom node resources named topology_node:head and topology_node:worker. Install the project runtime dependencies on both nodes, including Ray and NVML Python bindings. From the repository root on the head run:

```bash
PYTHONPATH=. python docs/validation/nrp-one-worker/run.py
```

The [driver](run.py) writes /tmp/model-result.json. The [raw results](results.json) include inventory, calibration samples and every ordered pair.
