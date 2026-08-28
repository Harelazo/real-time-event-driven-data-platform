from quality.app import build_quality_report
from quality.runner import QualityCheckResult


def test_quality_report_is_structured_and_understandable():
    results = [
        QualityCheckResult(
            check_name="clean_check",
            status="PASS",
            observed=0,
            expected="No violations.",
            details="Check passed.",
        ),
        QualityCheckResult(
            check_name="bronze_duplicates",
            status="WARN",
            observed=2,
            expected=(
                "Duplicates may exist in Bronze."
            ),
            details=(
                "Found 2 duplicate occurrences."
            ),
        ),
        QualityCheckResult(
            check_name="curated_uniqueness",
            status="FAIL",
            observed=1,
            expected=(
                "Curated event_id must be unique."
            ),
            details=(
                "Found 1 duplicate event_id."
            ),
        ),
    ]

    report = build_quality_report(results)

    assert report["overall_status"] == "FAIL"

    assert report["summary"] == {
        "total_checks": 3,
        "passed": 1,
        "warnings": 1,
        "failed": 1,
    }

    failed_check = report["checks"][2]

    assert (
        failed_check["check_name"]
        == "curated_uniqueness"
    )

    assert failed_check["status"] == "FAIL"
    assert failed_check["observed"] == 1

    assert (
        failed_check["expected"]
        == "Curated event_id must be unique."
    )

    assert (
        failed_check["details"]
        == "Found 1 duplicate event_id."
    )