# Warm inference latency versus prompt length

A client in the NVIDIA A40 pod at CSU Bakersfield sent sequential, nonstreaming HTTP completion requests to its local replica and to an NVIDIA A10 at Nebraska. Both replicas used vLLM 0.26.0, Qwen3-0.6B revision c1899de289a04d12100db370d81485cdf75e47ca, eager execution, disabled prefix caching, a 4,096-token context, and 65% GPU memory utilization. Each pod used one CPU. The A40 pod had 10 GiB of RAM and driver 615.71.10. The A10 pod had 8 GiB and driver 595.91.07.

The client tokenized a source passage once and sent token IDs to control prompt length. It forced the requested generation length, checked server-reported prompt and output counts, and measured elapsed time from opening a new HTTP request through reading the entire response. This includes connection setup and response transport. Model loading and client tokenization are outside the timer. The run measures direct vLLM serving without a routing layer. Shared serving capacity, batching under load, and processing raw text over persistent connections require separate experiments.

Each replica received each input/output combination once for warm-up. Ten subsequent blocks used shuffled workload order and alternated which endpoint ran first within each pair. Both endpoints received identical input IDs within a pair. The experiment compares complete placements: GPU, host, and network path all vary.

To reproduce with two warm endpoints running the same model and settings:

```bash
python run.py http://LOCAL:8000 http://REMOTE:8000 results.json
python analyze.py
```

The analysis requires Matplotlib. Hardware labels in the plotting script identify this allocation.

## Observations

Across 80 matched pairs, the local A40 had lower end-to-end latency every time. Median latency ranged from 281 to 287 ms on the A40 and 411 to 458 ms on the A10 for 16 generated tokens. For 128 generated tokens the ranges were 2.226 to 2.258 s and 2.649 to 2.922 s respectively. No placement crossover appeared at these sizes on this allocation. This comparison cannot isolate the effect of GPU model from host and client locality.

![Median warm inference latency by input and output token count](latency.png)

[Raw observations](results.json) · [Client](run.py) · [Analysis](analyze.py)

The [client-locality follow-up](../nrp-client-locality/README.md) tests both client locations and records GPU utilization.
