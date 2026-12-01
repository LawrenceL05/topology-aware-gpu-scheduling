"""Select a warm replica from frozen, workload-specific endpoint profiles."""

from math import isfinite
from typing import Mapping


def select_endpoint(
    policy: str,
    seconds_per_token: Mapping[str, float],
    fixed_seconds: Mapping[str, float],
    output_tokens: int,
) -> str:
    """Select with a known output budget; ties follow lexical endpoint order."""
    if not seconds_per_token:
        raise ValueError("At least one endpoint is required")
    if policy == "gpu_count":
        return min(seconds_per_token)
    if policy not in {"compute", "adjusted"}:
        raise ValueError(f"Unknown inference policy {policy!r}")
    if not isinstance(output_tokens, int) or output_tokens < 1:
        raise ValueError("output_tokens must be a positive integer")
    if policy == "adjusted" and seconds_per_token.keys() != fixed_seconds.keys():
        raise ValueError("Both profiles must cover the same endpoints")
    scores = {}
    for name, rate in seconds_per_token.items():
        fixed = fixed_seconds[name] if policy == "adjusted" else 0.0
        if not all(isfinite(v) and v >= 0 for v in (rate, fixed)):
            raise ValueError("Expected finite nonnegative profile costs")
        scores[name] = rate * output_tokens + fixed
    return min(sorted(scores), key=scores.get)
