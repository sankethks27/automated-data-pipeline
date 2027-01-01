from pathlib import Path
import json

import pandas as pd
import streamlit as st


# --------------------------------------------------
# APPLICATION CONFIGURATION
# --------------------------------------------------

ROOT = Path(__file__).resolve().parents[1]
MARTS = ROOT / "data" / "marts"
REPORTS = ROOT / "reports"

st.set_page_config(
    page_title="NYC Green Taxi Data Pipeline",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded"
)


# --------------------------------------------------
# DATA LOADING
# --------------------------------------------------

@st.cache_data
def load_csv(path):
    file_path = Path(path)

    if not file_path.exists():
        return pd.DataFrame()

    return pd.read_csv(file_path)


@st.cache_data
def load_json(path):
    file_path = Path(path)

    if not file_path.exists():
        return {}

    with open(file_path, encoding="utf-8") as f:
        return json.load(f)


monthly = load_csv(MARTS / "monthly.csv")
daily = load_csv(MARTS / "daily.csv")
borough = load_csv(MARTS / "pickup_borough.csv")
hourly = load_csv(MARTS / "hourly.csv")
payment = load_csv(MARTS / "payment.csv")

pipeline = load_csv(REPORTS / "pipeline_results.csv")
quality = load_csv(REPORTS / "data_quality_checks.csv")

audit = load_csv(MARTS / "partition_audit.csv")

summary = load_json(REPORTS / "summary.json")
reconciliation = load_json(
    MARTS / "warehouse_reconciliation.json"
)

# --------------------------------------------------
# DATA AVAILABILITY CHECK
# --------------------------------------------------

if monthly.empty or pipeline.empty:
    st.error(
        "Required pipeline data is missing. "
        "Check the repository data/marts and reports folders."
    )
    st.stop()


# --------------------------------------------------
# HEADER
# --------------------------------------------------

st.title("🚕 NYC Green Taxi Analytics")
st.subheader("Automated ETL Pipeline Monitoring Dashboard")

st.markdown(
    """
    An interactive analytics dashboard built using
    Python, SQL, DuckDB and Apache Airflow.

    **Dataset:** NYC TLC Green Taxi Trip Records

    **Reporting period:** January – March 2024
    """
)

st.info(
    "This dashboard presents the committed, verified "
    "pipeline results. It is a historical reporting "
    "snapshot, not a live Airflow scheduler."
)


# --------------------------------------------------
# SIDEBAR
# --------------------------------------------------

st.sidebar.title("Pipeline Navigation")

page = st.sidebar.radio(
    "Select Dashboard",
    [
        "Overview",
        "Monthly Analytics",
        "Daily Analytics",
        "Borough Analysis",
        "Hourly Analysis",
        "Payment Analysis",
        "Data Quality",
        "Pipeline Audit"
    ]
)

months = sorted(pipeline["month"].astype(str).unique())

selected_month = st.sidebar.selectbox(
    "Select reporting month",
    months,
    index=len(months) - 1
)

st.sidebar.divider()

st.sidebar.markdown(
    """
    **Technologies**

    - Python
    - Pandas
    - DuckDB
    - SQL
    - Apache Airflow
    - Streamlit
    """
)


# --------------------------------------------------
# OVERVIEW
# --------------------------------------------------

if page == "Overview":

    st.header("Pipeline Performance Overview")

    raw = int(summary.get("raw_rows", 0))
    accepted = int(summary.get("accepted_rows", 0))
    rejected = int(summary.get("quarantined_rows", 0))

    total = float(
        summary.get("recorded_total_usd", 0)
    )

    col1, col2, col3, col4 = st.columns(4)

    col1.metric(
        "Raw Records",
        f"{raw:,}"
    )

    col2.metric(
        "Accepted Records",
        f"{accepted:,}"
    )

    col3.metric(
        "Quarantined Records",
        f"{rejected:,}"
    )

    col4.metric(
        "Recorded Total",
        f"${total:,.2f}"
    )

    st.divider()

    st.subheader("Monthly Pipeline Performance")

    monthly_chart = monthly.set_index("source_month")

    st.bar_chart(
        monthly_chart[
            ["accepted_trips"]
        ]
    )

    st.subheader("Monthly Recorded Trip Amount")

    st.line_chart(
        monthly.set_index("source_month")[
            ["recorded_total_usd"]
        ]
    )

    st.subheader("Data Processing Distribution")

    distribution = pd.DataFrame({
        "Category": ["Accepted", "Quarantined"],
        "Records": [accepted, rejected]
    })

    st.bar_chart(
        distribution.set_index("Category")
    )

    st.subheader("Pipeline Execution Summary")

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Successful DAG Runs",
        summary.get("dag_runs_successful", 0)
    )

    c2.metric(
        "Successful Task Instances",
        summary.get("task_instances_successful", 0)
    )

    c3.metric(
        "Automated Tests Passed",
        summary.get("automated_tests_passed", 0)
    )

    st.caption(
        "Execution metrics are historical results "
        "recorded in the project reports."
    )


# --------------------------------------------------
# MONTHLY ANALYTICS
# --------------------------------------------------

elif page == "Monthly Analytics":

    st.header("Monthly Taxi Analytics")

    st.dataframe(
        monthly,
        use_container_width=True,
        hide_index=True
    )

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Accepted Trips")

        st.bar_chart(
            monthly.set_index("source_month")[
                ["accepted_trips"]
            ]
        )

    with col2:
        st.subheader("Recorded Amount")

        st.bar_chart(
            monthly.set_index("source_month")[
                ["recorded_total_usd"]
            ]
        )

    st.subheader("Average Trip Characteristics")

    st.dataframe(
        monthly[
            [
                "source_month",
                "avg_total_usd",
                "avg_distance_miles",
                "avg_duration_minutes"
            ]
        ],
        use_container_width=True,
        hide_index=True
    )


# --------------------------------------------------
# DAILY ANALYTICS
# --------------------------------------------------

elif page == "Daily Analytics":

    st.header("Daily Trip Analytics")

    daily["service_date"] = pd.to_datetime(
        daily["service_date"]
    )

    filtered = daily[
        daily["service_date"].dt.strftime("%Y-%m")
        == selected_month
    ].copy()

    if filtered.empty:
        st.warning("No daily data available.")
    else:

        st.metric(
            "Daily Records",
            f"{filtered['accepted_trips'].sum():,}"
        )

        st.subheader("Daily Accepted Trips")

        st.line_chart(
            filtered.set_index("service_date")[
                ["accepted_trips"]
            ]
        )

        st.subheader("Daily Recorded Amount")

        st.line_chart(
            filtered.set_index("service_date")[
                ["recorded_total_usd"]
            ]
        )

        st.subheader("Daily Data")

        st.dataframe(
            filtered,
            use_container_width=True,
            hide_index=True
        )


# --------------------------------------------------
# BOROUGH ANALYSIS
# --------------------------------------------------

elif page == "Borough Analysis":

    st.header("Taxi Pickup Borough Analysis")

    st.bar_chart(
        borough.set_index("borough")[
            ["accepted_trips"]
        ]
    )

    st.subheader("Recorded Amount by Borough")

    st.bar_chart(
        borough.set_index("borough")[
            ["recorded_total_usd"]
        ]
    )

    st.subheader("Borough Statistics")

    st.dataframe(
        borough,
        use_container_width=True,
        hide_index=True
    )


# --------------------------------------------------
# HOURLY ANALYSIS
# --------------------------------------------------

elif page == "Hourly Analysis":

    st.header("Hourly Taxi Pickup Analysis")

    st.subheader("Trips by Hour")

    st.bar_chart(
        hourly.set_index("pickup_hour")[
            ["accepted_trips"]
        ]
    )

    st.subheader("Average Trip Distance by Hour")

    st.line_chart(
        hourly.set_index("pickup_hour")[
            ["avg_distance_miles"]
        ]
    )

    peak = hourly.loc[
        hourly["accepted_trips"].idxmax()
    ]

    st.success(
        f"Peak pickup hour: {int(peak['pickup_hour']):02d}:00 "
        f"with {int(peak['accepted_trips']):,} trips."
    )


# --------------------------------------------------
# PAYMENT ANALYSIS
# --------------------------------------------------

elif page == "Payment Analysis":

    st.header("Taxi Payment Analysis")

    st.subheader("Accepted Trips by Payment Type")

    st.bar_chart(
        payment.set_index("payment_label")[
            ["accepted_trips"]
        ]
    )

    st.subheader("Recorded Amount by Payment Type")

    st.bar_chart(
        payment.set_index("payment_label")[
            ["recorded_total_usd"]
        ]
    )

    st.dataframe(
        payment,
        use_container_width=True,
        hide_index=True
    )


# --------------------------------------------------
# DATA QUALITY
# --------------------------------------------------

elif page == "Data Quality":

    st.header("Data Quality Monitoring")

    st.metric(
        "Quality Checks Passed",
        summary.get("quality_checks_passed", 0)
    )

    filtered_quality = quality[
        quality["month"].astype(str) == selected_month
    ].copy()

    if not filtered_quality.empty:

        passed = filtered_quality["passed"].astype(str).str.lower().isin(
            ["true", "1"]
        ).sum()

        failed = len(filtered_quality) - passed

        c1, c2 = st.columns(2)

        c1.metric("Passed", int(passed))
        c2.metric("Failed", int(failed))

        st.subheader("Validation Results")

        st.dataframe(
            filtered_quality,
            use_container_width=True,
            hide_index=True
        )

        if failed == 0:
            st.success("All validation checks passed.")
        else:
            st.error("One or more validation checks failed.")

    st.subheader("Monthly Rejection Rate")

    st.bar_chart(
        pipeline.set_index("month")[
            ["rejection_pct"]
        ]
    )

    st.caption(
        "Quarantined records are preserved with rejection "
        "reasons rather than silently discarded."
    )


# --------------------------------------------------
# PIPELINE AUDIT
# --------------------------------------------------

elif page == "Pipeline Audit":

    st.header("Pipeline Execution and Warehouse Audit")

    st.subheader("Monthly ETL Results")

    st.dataframe(
        pipeline,
        use_container_width=True,
        hide_index=True
    )

    st.subheader("Partition Audit")

    if not audit.empty:
        display_audit = audit.drop(
            columns=[
                "source_sha256",
                "clean_sha256",
                "quarantine_sha256"
            ],
            errors="ignore"
        )

        st.dataframe(
            display_audit,
            use_container_width=True,
            hide_index=True
        )

    st.subheader("Warehouse Reconciliation")

    reconciled = reconciliation.get(
        "reconciled", False
    )

    if reconciled:
        st.success(
            "All warehouse partitions reconciled successfully."
        )
    else:
        st.error(
            "Warehouse reconciliation requires investigation."
        )

    st.json(reconciliation)

    st.subheader("Pipeline Project Information")

    st.write(
        "Raw records:",
        f"{summary.get('raw_rows', 0):,}"
    )

    st.write(
        "Accepted records:",
        f"{summary.get('accepted_rows', 0):,}"
    )

    st.write(
        "Quarantined records:",
        f"{summary.get('quarantined_rows', 0):,}"
    )

    st.write(
        "Automated tests:",
        summary.get("automated_tests_passed", 0)
    )


# --------------------------------------------------
# FOOTER
# --------------------------------------------------

st.divider()

st.markdown(
    """
    **Automated Data Pipeline | Portfolio Project 23**

    Developed by Sanketh KS

    [GitHub Repository](https://github.com/sankethks27/automated-data-pipeline)

    Data source: NYC Taxi & Limousine Commission.

    This application displays the project's committed
    historical ETL outputs. It does not initiate new
    pipeline runs or represent a live production scheduler.
    """
)
