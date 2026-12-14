"""Run the Spark job with one of its steps sabotaged, to simulate a code regression.

    python -m triage.fault_injection.spark_with_fault --fault no_dedupe --ds 2026-10-12
"""
import argparse
import sys

from spark_jobs import clean_ads_cost

FAULTS = {
    # a refactor that drops the window function: duplicates and stale restatements leak through
    "no_dedupe": lambda: setattr(clean_ads_cost, "dedupe", lambda df: df),
}

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--fault", choices=sorted(FAULTS), required=True)
    args, rest = p.parse_known_args()
    FAULTS[args.fault]()
    sys.argv = [sys.argv[0], *rest]
    clean_ads_cost.main()
