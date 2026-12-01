# One-worker size sweep on NRP

A local NVIDIA A10 and remote Tesla V100-SXM2-32GB ran six sizes of a 128 MiB memory-fill job. Six calibration pairs per size supplied the median time per fill and median non-fill overhead on each node. The frozen rule predicted a crossover at 3,455 fills. Ten fresh pairs per size bracketed the crossover between 2,048 and 4,096 fills.

Across the 60 evaluation pairs, compute-only placement chose the shorter observed job 29 times. Adding per-node overhead chose it 55 times and reduced summed completion time from 90.81 s to 84.48 s (7.0%). Both GPUs ran each pair. When policies agreed, both used the same observation. These measurements cover one allocation and one synthetic workload.

![Median completion time and interquartile range](completion-time.png)

[Raw measurements](results.json) · [Ray benchmark](run.py) · [Analysis](analyze.py)
