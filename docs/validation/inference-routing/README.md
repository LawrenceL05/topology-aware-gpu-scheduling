# Frozen overhead-aware routing on real inference

Two warm Qwen3-0.6B replicas on NRP used vLLM 0.26.0, eager execution, prefix caching disabled and revision c1899de289a04d12100db370d81485cdf75e47ca. Endpoint a was the A10 on hcc-nrp-shor-c5925.unl.edu, colocated with the client; endpoint b was the A100 PCIe 40 GB on oru.gp-argo.greatplains.net. Inference was sequential across endpoints, alternating the first endpoint across blocks.

For each combination of 32 or 512 input tokens and batch size 1 or 4, the driver fits a line to median batch completion times at 8 and 64 generated tokens. Four calibration blocks follow one warm-up block. The slope estimates incremental time per output token; the intercept includes input processing, connection, request and fixed serving costs. These are client-observed estimates. A batch is submitted as one nonstreaming completion request containing the entire list of prompts, with exact token counts checked. The fixed output budget is known to the router.

The [selector](../../../topology_scheduler/inference.py) implements three rules. GPU-count resolves the tie lexically to endpoint a. Compute-only minimizes slope times output length. Adjusted adds the fitted intercept. Before any held-out execution, the driver predicts the choices from frozen calibration data. It then executes both potential placements, saving the chosen policy and both observed times. Six new blocks contain 48 paired batch observations. Normalized batch JCT divides the selected placement time by its matched baseline; each block and each workload shape receive equal weight. The analysis resamples whole blocks to form descriptive 95% intervals on this allocation. These measurements do not establish generalization to other GPU pairs or naturally varying response lengths.

From the repository root:

    python docs/validation/inference-routing/run.py LOCAL_URL REMOTE_URL results.json --policy adjusted

Place results.json beside analyze.py and run the script to reproduce the comparisons. Transport failures are retained in the raw records and excluded from complete-pair statistics. Calibration stops on failure. [Raw observations](results.json)

## Results by client location

The reverse run kept a=A10 and b=A100 and moved the client to the A100 pod, refitting and freezing profiles before a fresh holdout. Each client generated 48 measured pairs; all 192 measured endpoint executions returned the expected token counts.

| Client | Policy | Mean normalized batch JCT vs GPU-count | 95% block-bootstrap interval | Faster placements |
|---|---|---:|---:|---:|
| A10 host | All three | 1.000 | 1.000–1.000 | 43/48 |
| A100 host | GPU-count and compute-only | 1.000 | 1.000–1.000 | 30/48 |
| A100 host | Adjusted | 0.9301 | 0.9037–0.9535 | 34/48 |

On the A10 host every policy picked the A10 for every shape. The interval collapses because identical choices use the same placement observation. On the A100 host the adjusted rule chose the local A100 for both output lengths at 32 input tokens and batch size four. The other decisions matched compute-only. Mean normalized JCT was 7.0% lower on that client. This is an average of matched ratios, not a reduction in aggregate wall time or evidence of improvement on both clients. The calibration and test use the same workload shapes and fixed output lengths with fresh executions.

Use analyze.py reverse-results.json to reproduce the reverse-client comparison. [Reverse-client observations](reverse-results.json)

## Dispatch a single request

Pass --dispatch-from CALIBRATION_JSON --request REQUEST_JSON --policy adjusted to the same driver and supply a separate output path. This mode fits only the saved calibration rows, selects one endpoint, and sends exactly one request. Preserve endpoint ordering and use calibration from the same client location. Supply the calibrated model, a rectangular batch of token IDs and a positive max_tokens budget. The [recorded smoke response](dispatch.json) came from a live selected-endpoint call on the A10 client.
