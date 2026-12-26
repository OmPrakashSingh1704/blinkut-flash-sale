"""Merge the RESULT_FILE outputs of several Locust processes into one report
with exact percentiles (each file holds the full latency histogram).

    python loadtest/merge_results.py results/*.json
"""

import json
import sys
from collections import Counter


def percentile(hist: Counter, total: int, q: float) -> int:
    seen = 0
    for ms in sorted(hist):
        seen += hist[ms]
        if seen >= q * total:
            return ms
    return 0


def main(paths: list[str]) -> None:
    runs = [json.load(open(p, encoding="utf-8")) for p in paths]
    hist, outcomes, errors = Counter(), Counter(), Counter()
    for run in runs:
        hist.update({int(float(k)): v for k, v in run["response_times"].items()})
        outcomes.update(run["outcomes"])
        errors.update(run["errors"])
    total = sum(r["requests"] for r in runs)
    failures = sum(r["failures"] for r in runs)
    # Throughput over the common window: the processes start within a second of each other.
    seconds = max(r["end"] for r in runs) - min(r["start"] for r in runs)
    print(f"processes         {len(runs)}")
    print(f"requests          {total} in {seconds:.0f} s ({total / seconds:,.0f}/s overall)")
    print(f"p50 / p95 / p99   {percentile(hist, total, .5)} / {percentile(hist, total, .95)} / "
          f"{percentile(hist, total, .99)} ms   (max {max(hist)} ms)")
    print(f"error rate        {failures / total * 100:.3f}% ({failures} unexpected responses)")
    print(f"reserve outcomes  201={outcomes['reserve 201']}  409={outcomes['reserve 409']}  429={outcomes['reserve 429']}")
    print(f"shed elsewhere    {outcomes['shed 429']}")
    for error, n in errors.most_common(8):
        print(f"  {n:>6}  {error[:150]}")


if __name__ == "__main__":
    main(sys.argv[1:])
