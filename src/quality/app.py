import argparse
import json
from dataclasses import asdict
from pathlib import Path

import duckdb

from backfill.rebuild import rebuild_downstream_views
from quality.runner import QualityCheckResult, run_quality_checks


def build_quality_report(
    results: list[QualityCheckResult],
) -> dict:
    pass_count = sum(
        result.status == "PASS"
        for result in results
    )

    warn_count = sum(
        result.status == "WARN"
        for result in results
    )

    fail_count = sum(
        result.status == "FAIL"
        for result in results
    )

    if fail_count > 0:
        overall_status = "FAIL"
    elif warn_count > 0:
        overall_status = "WARN"
    else:
        overall_status = "PASS"

    return {
        "overall_status": overall_status,
        "summary": {
            "total_checks": len(results),
            "passed": pass_count,
            "warnings": warn_count,
            "failed": fail_count,
        },
        "checks": [
            asdict(result)
            for result in results
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Run dataset-level quality checks "
            "against existing Bronze data."
        )
    )

    parser.add_argument(
        "--bronze-root",
        type=Path,
        default=Path(
            "data/bronze/order_events"
        ),
        help=(
            "Path to the Bronze order-events directory."
        ),
    )

    args = parser.parse_args()

    connection = duckdb.connect()

    try:
        rebuild_downstream_views(
            connection,
            bronze_root=args.bronze_root,
        )

        results = run_quality_checks(
            connection
        )

        report = build_quality_report(
            results
        )

        print(
            json.dumps(
                report,
                indent=2,
                sort_keys=True,
            )
        )
    finally:
        connection.close()


if __name__ == "__main__":
    main()