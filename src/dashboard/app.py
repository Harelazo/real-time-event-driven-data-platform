from datetime import date
from pathlib import Path

import streamlit as st

from dashboard.data import load_dashboard_data


BRONZE_ROOT = Path("data/bronze/order_events")


def format_percentage(value: float | None) -> str:
    if value is None:
        return "N/A"

    return f"{value:.1%}"


def format_seconds(value: float | None) -> str:
    if value is None:
        return "N/A"

    return f"{value:.1f} sec"


def main() -> None:
    st.set_page_config(
        page_title="Order Analytics Dashboard",
        page_icon="📊",
        layout="wide",
    )

    st.title("Order Analytics Dashboard")

    st.caption(
        "Local analytics built from Bronze Parquet, "
        "DuckDB views, existing SQL analytics, and Data Quality checks."
    )

    if not BRONZE_ROOT.exists():
        st.error(
            "Bronze data was not found. "
            "Generate or restore data before opening the dashboard."
        )
        return

    st.sidebar.header("Filters")

    date_scope = st.sidebar.radio(
        "Event date scope",
        options=[
            "All dates",
            "Specific date",
        ],
    )

    selected_event_date: date | None = None

    if date_scope == "Specific date":
        selected_event_date = st.sidebar.date_input(
            "Event date",
            value=date(2026, 1, 1),
        )

    if selected_event_date is None:
        st.sidebar.caption(
            "Showing analytics across all available event dates."
        )
    else:
        st.sidebar.caption(
            f"Showing analytics for {selected_event_date.isoformat()}."
        )

    try:
        data = load_dashboard_data(
            bronze_root=BRONZE_ROOT,
            event_date=selected_event_date,
        )
    except Exception as exc:
        st.error(
            f"Failed to load dashboard data: {exc}"
        )
        return

    metrics = data["metrics"]
    duplicates = data["duplicates"]
    anomalies = data["anomalies"]
    schema_versions = data["schema_versions"]
    quality = data["quality"]

    if selected_event_date is None:
        st.info("Data scope: All event dates")
    else:
        st.info(
            "Data scope: "
            f"{selected_event_date.isoformat()}"
        )

    st.subheader("Overview")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Total Orders",
        metrics["total_orders"],
    )

    col2.metric(
        "Payment Rate",
        format_percentage(
            metrics["payment_completion_rate"]
        ),
    )

    col3.metric(
        "Cancellation Rate",
        format_percentage(
            metrics["cancellation_rate"]
        ),
    )

    col4.metric(
        "Bronze Duplicates",
        duplicates["duplicate_count"],
    )

    st.subheader("Order Lifecycle")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Paid Orders",
        metrics["paid_orders"],
    )

    col2.metric(
        "Cancelled Orders",
        metrics["cancelled_orders"],
    )

    col3.metric(
        "Shipped Orders",
        metrics["shipped_orders"],
    )

    col4.metric(
        "Unique Events",
        duplicates["unique_event_count"],
    )

    col1, col2 = st.columns(2)

    col1.metric(
        "Avg. Creation → Payment",
        format_seconds(
            metrics[
                "avg_creation_to_payment_seconds"
            ]
        ),
    )

    col2.metric(
        "Avg. Creation → Shipment",
        format_seconds(
            metrics[
                "avg_creation_to_shipment_seconds"
            ]
        ),
    )

    st.subheader("Duplicate Metrics")

    duplicate_table = [
        {
            "Metric": "Raw Bronze Events",
            "Value": duplicates["raw_count"],
        },
        {
            "Metric": "Unique Events",
            "Value": duplicates[
                "unique_event_count"
            ],
        },
        {
            "Metric": "Duplicate Events",
            "Value": duplicates[
                "duplicate_count"
            ],
        },
    ]

    st.dataframe(
        duplicate_table,
        use_container_width=True,
        hide_index=True,
    )

    st.subheader("Schema Versions")

    if schema_versions:
        st.dataframe(
            schema_versions,
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info("No schema-version data available.")

    st.subheader("Anomalies")

    if anomalies:
        st.warning(
            f"{len(anomalies)} anomalies detected."
        )

        st.dataframe(
            anomalies,
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.success("No lifecycle anomalies detected.")

    st.subheader("Data Quality")

    overall_status = quality["overall_status"]
    summary = quality["summary"]

    if overall_status == "PASS":
        st.success("Overall Data Quality: PASS")
    elif overall_status == "WARN":
        st.warning("Overall Data Quality: WARN")
    else:
        st.error("Overall Data Quality: FAIL")

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Checks",
        summary["total_checks"],
    )

    col2.metric(
        "Passed",
        summary["passed"],
    )

    col3.metric(
        "Warnings",
        summary["warnings"],
    )

    col4.metric(
        "Failed",
        summary["failed"],
    )

    st.dataframe(
        quality["checks"],
        use_container_width=True,
        hide_index=True,
    )


if __name__ == "__main__":
    main()