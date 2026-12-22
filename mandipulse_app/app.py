
import streamlit as st
import pandas as pd
import plotly.express as px
from database import get_data, test_connection
from alerts import (
    generate_price_movement_alerts,
    generate_anomaly_alerts,
    get_price_alerts
)

# ==================================================
# 1. PAGE CONFIGURATION
# ==================================================

st.set_page_config(
    page_title="MandiPulse | Market Intelligence",
    page_icon="🌾",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ==================================================
# 2. CUSTOM CSS
# ==================================================

st.markdown("""
<style>

/* Main application */
.stApp {
    background-color: #0e1117;
    color: #f5f7fa;
}

/* Sidebar */
[data-testid="stSidebar"] {
    background-color: #102a27;
}

/* Sidebar text */
[data-testid="stSidebar"] * {
    color: #ffffff;
}

/* KPI cards */
[data-testid="stMetric"] {
    background-color: #173b32 !important;
    padding: 22px !important;
    border-radius: 12px !important;
    border: 1px solid #285747 !important;
}

/* KPI labels */
[data-testid="stMetricLabel"] {
    color: #c5d9d0 !important;
    font-size: 15px !important;
}

/* KPI values */
[data-testid="stMetricValue"] {
    color: #ffffff !important;
    font-size: 30px !important;
    font-weight: 700 !important;
}

/* KPI delta */
[data-testid="stMetricDelta"] {
    color: #7ee2a8 !important;
}

/* Headings */
h1, h2, h3 {
    color: #ffffff !important;
}

/* Paragraphs */
p {
    color: #d5d9df;
}

/* Select boxes */
[data-baseweb="select"] {
    background-color: #173b32;
}

/* Dataframes */
[data-testid="stDataFrame"] {
    border: 1px solid #285747;
    border-radius: 10px;
}

/* Dividers */
hr {
    border-color: #34443f;
}

</style>
""", unsafe_allow_html=True)


# ==================================================
# 3. DATABASE FUNCTIONS
# ==================================================

@st.cache_data(ttl=300)
def load_historical():

    return get_data("""
        SELECT
            observation_date,
            market_name,
            commodity,
            variety,
            modal_price,
            min_price,
            max_price,
            observation_count
        FROM historical_prices
        ORDER BY observation_date
    """)


@st.cache_data(ttl=300)
def load_forecasts():

    return get_data("""
        SELECT
            forecast_date,
            target_date,
            market_name,
            commodity,
            variety,
            forecast_horizon,
            current_price,
            predicted_price,
            actual_price,
            lower_bound,
            upper_bound,
            model_name
        FROM forecast_predictions
        ORDER BY target_date
    """)


@st.cache_data(ttl=300)
def load_anomalies():

    return get_data("""
        SELECT
            observation_date,
            market_name,
            commodity,
            variety,
            modal_price,
            robust_z_score,
            price_change_pct,
            anomaly_type,
            priority,
            review_status
        FROM anomaly_records
        ORDER BY observation_date DESC
    """)


@st.cache_data(ttl=300)
def load_procurement():

    return get_data("""
        SELECT
            recommendation_date,
            destination_market,
            source_market,
            commodity,
            variety,
            quantity_quintals,
            market_price,
            transport_cost,
            landed_cost,
            savings_per_quintal,
            total_potential_savings
        FROM procurement_recommendations
        ORDER BY recommendation_date DESC
    """)


@st.cache_data(ttl=300)
def load_markets():

    return get_data("""
        SELECT
            market_name,
            district_name,
            state_name,
            market_address,
            pincode,
            latitude,
            longitude,
            coordinate_status
        FROM market_master
        ORDER BY market_name
    """)


# ==================================================
# 4. APPLICATION HEADER
# ==================================================

st.title("🌾 MandiPulse")

st.caption(
    "Smart Food Price Intelligence & Procurement Advisor"
)

if not test_connection():
    st.error("PostgreSQL connection unavailable.")
    st.stop()

try:

    historical = load_historical()
    forecasts = load_forecasts()
    anomalies = load_anomalies()
    procurement = load_procurement()
    markets = load_markets()

except Exception as error:

    st.error(f"Data loading failed: {error}")
    st.stop()


# ==================================================
# 5. SIDEBAR NAVIGATION
# ==================================================

st.sidebar.title("🌾 MandiPulse")

st.sidebar.caption(
    "Agricultural Market Intelligence Platform"
)

st.sidebar.success("PostgreSQL Connected")

page = st.sidebar.radio(
    "Navigation",
    [
        "Overview",
        "Price Explorer",
        "Forecasting",
        "Anomaly Detection",
        "Procurement Advisor",
        "Market Intelligence",
        "Smart Alerts"
    ]
)

st.sidebar.divider()

st.sidebar.caption(
    "Database: Mandi_plus"
)

# ==================================================
# 6. GLOBAL FILTERS
# ==================================================

if not historical.empty:

    commodities = sorted(
        historical["commodity"].dropna().unique().tolist()
    )

    available_markets = sorted(
        historical["market_name"].dropna().unique().tolist()
    )

    selected_commodity = st.sidebar.selectbox(
        "Select Commodity",
        commodities
    )

    selected_markets = st.sidebar.multiselect(
        "Select Markets",
        available_markets,
        default=available_markets
    )

    filtered = historical[
        (historical["commodity"] == selected_commodity)
        & (historical["market_name"].isin(selected_markets))
    ].copy()

else:

    selected_commodity = None
    selected_markets = []
    filtered = historical.copy()


# ==================================================
# 7. OVERVIEW PAGE
# ==================================================

if page == "Overview":

    st.header("Market Overview")

    st.write(
        "Agricultural market performance at a glance."
    )

    if historical.empty:

        st.warning("No historical data available.")

    else:

        total_observations = len(historical)

        average_price = historical["modal_price"].mean()

        total_markets = historical["market_name"].nunique()

        total_commodities = historical["commodity"].nunique()

        latest_date = historical["observation_date"].max()

        # KPI Cards

        c1, c2, c3, c4 = st.columns(4)

        c1.metric(
            "Total Observations",
            f"{total_observations:,}"
        )

        c2.metric(
            "Average Modal Price",
            f"₹{average_price:,.2f}"
        )

        c3.metric(
            "Active Markets",
            total_markets
        )

        c4.metric(
            "Commodities",
            total_commodities
        )

        st.caption(
            f"Latest available observation: {latest_date}"
        )

        st.divider()

        # Market-wise average price

        left, right = st.columns(2)

        with left:

            st.subheader("Market-wise Average Price")

            market_avg = (
                historical.groupby("market_name")["modal_price"]
                .mean()
                .reset_index()
            )

            fig = px.bar(
                market_avg,
                x="market_name",
                y="modal_price",
                color="market_name",
                title="Average Price by Market",
                labels={
                    "market_name": "Market",
                    "modal_price": "Price (₹/quintal)"
                },
                template="plotly_dark"
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

        # Commodity-wise price

        with right:

            st.subheader("Commodity-wise Average Price")

            commodity_avg = (
                historical.groupby("commodity")["modal_price"]
                .mean()
                .reset_index()
            )

            fig = px.pie(
                commodity_avg,
                names="commodity",
                values="modal_price",
                hole=0.45,
                title="Commodity Distribution",
                template="plotly_dark"
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

        # Historical trend

        st.subheader("Historical Price Trend")

        trend = (
            historical.groupby("observation_date")["modal_price"]
            .mean()
            .reset_index()
        )

        fig = px.line(
            trend,
            x="observation_date",
            y="modal_price",
            title="Average Daily Modal Price",
            labels={
                "observation_date": "Date",
                "modal_price": "Price (₹/quintal)"
            },
            template="plotly_dark"
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )


# ==================================================
# 8. PRICE EXPLORER PAGE
# ==================================================

elif page == "Price Explorer":

    st.header("📊 Price Explorer")

    if filtered.empty:

        st.warning("No data available for selected filters.")

    else:

        c1, c2, c3 = st.columns(3)

        c1.metric(
            "Average Price",
            f"₹{filtered['modal_price'].mean():,.2f}"
        )

        c2.metric(
            "Minimum Price",
            f"₹{filtered['modal_price'].min():,.2f}"
        )

        c3.metric(
            "Maximum Price",
            f"₹{filtered['modal_price'].max():,.2f}"
        )

        fig = px.line(
            filtered.sort_values("observation_date"),
            x="observation_date",
            y="modal_price",
            color="market_name",
            markers=True,
            title=f"{selected_commodity} Price Comparison",
            labels={
                "observation_date": "Date",
                "modal_price": "Modal Price (₹/quintal)",
                "market_name": "Market"
            },
            template="plotly_dark"
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

        st.subheader("Historical Price Records")

        st.dataframe(
            filtered.sort_values(
                "observation_date",
                ascending=False
            ),
            use_container_width=True,
            hide_index=True
        )


# ==================================================
# 9. FORECASTING PAGE
# ==================================================

elif page == "Forecasting":

    st.header("📈 Price Forecasting")

    if forecasts.empty:

        st.warning("No forecast data available.")

    else:

        forecast_commodity = st.selectbox(
            "Forecast Commodity",
            sorted(
                forecasts["commodity"].dropna().unique()
            )
        )

        horizon = st.selectbox(
            "Forecast Horizon",
            [7, 14]
        )

        forecast_data = forecasts[
            (forecasts["commodity"] == forecast_commodity)
            & (forecasts["forecast_horizon"] == horizon)
        ].copy()

        if not forecast_data.empty:

            f1, f2, f3 = st.columns(3)

            f1.metric(
                "Forecast Records",
                len(forecast_data)
            )

            f2.metric(
                "Average Predicted Price",
                f"₹{forecast_data['predicted_price'].mean():,.2f}"
            )

            f3.metric(
                "Average Current Price",
                f"₹{forecast_data['current_price'].mean():,.2f}"
            )

            forecast_market = st.selectbox(
                "Select Market",
                sorted(
                    forecast_data["market_name"].dropna().unique()
                )
            )

            market_forecast = forecast_data[
                forecast_data["market_name"] == forecast_market
            ].sort_values("target_date")

            # Predicted vs actual

            fig = px.line(
                market_forecast,
                x="target_date",
                y=["predicted_price", "actual_price"],
                title="Predicted vs Actual Price",
                labels={
                    "target_date": "Target Date",
                    "value": "Price (₹/quintal)",
                    "variable": "Price Type"
                },
                template="plotly_dark"
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

            # Prediction interval

            st.subheader("Prediction Range")

            range_data = market_forecast.dropna(
                subset=["lower_bound", "upper_bound"]
            )

            if not range_data.empty:

                fig = px.line(
                    range_data,
                    x="target_date",
                    y=[
                        "lower_bound",
                        "predicted_price",
                        "upper_bound"
                    ],
                    title="Forecast Prediction Interval",
                    template="plotly_dark"
                )

                st.plotly_chart(
                    fig,
                    use_container_width=True
                )

            st.dataframe(
                market_forecast,
                use_container_width=True,
                hide_index=True
            )

        else:

            st.warning(
                "No forecast available for selected filters."
            )


# ==================================================
# 10. ANOMALY DETECTION PAGE
# ==================================================

elif page == "Anomaly Detection":

    st.header("🚨 Anomaly Detection")

    if anomalies.empty:

        st.warning("No anomaly records available.")

    else:

        a1, a2, a3 = st.columns(3)

        a1.metric(
            "Total Flags",
            len(anomalies)
        )

        a2.metric(
            "High Priority",
            int(
                (anomalies["priority"] == "High").sum()
            )
        )

        a3.metric(
            "Pending Review",
            int(
                (anomalies["review_status"] == "PENDING").sum()
            )
        )

        st.divider()

        st.subheader("Anomaly Classification")

        anomaly_counts = (
            anomalies["anomaly_type"]
            .value_counts()
            .reset_index()
        )

        anomaly_counts.columns = [
            "Anomaly Type",
            "Count"
        ]

        fig = px.bar(
            anomaly_counts,
            x="Anomaly Type",
            y="Count",
            color="Anomaly Type",
            title="Anomaly Categories",
            template="plotly_dark"
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

        priority_filter = st.multiselect(
            "Filter Priority",
            sorted(
                anomalies["priority"].dropna().unique()
            ),
            default=sorted(
                anomalies["priority"].dropna().unique()
            )
        )

        anomaly_filtered = anomalies[
            anomalies["priority"].isin(priority_filter)
        ]

        st.subheader("Anomaly Review Records")

        st.dataframe(
            anomaly_filtered,
            use_container_width=True,
            hide_index=True
        )

        st.info(
            "Anomaly records are provisional analytical flags "
            "for investigation, not confirmed errors or fraud."
        )


# ==================================================
# 11. PROCUREMENT ADVISOR PAGE
# ==================================================

elif page == "Procurement Advisor":

    st.header("🛒 Procurement Intelligence")

    if procurement.empty:

        st.warning(
            "No procurement recommendations available."
        )

    else:

        p1, p2, p3 = st.columns(3)

        p1.metric(
            "Recommendations",
            len(procurement)
        )

        p2.metric(
            "Historical Potential Savings",
            f"₹{procurement['total_potential_savings'].sum():,.0f}"
        )

        p3.metric(
            "Average Savings / Quintal",
            f"₹{procurement['savings_per_quintal'].mean():,.2f}"
        )

        st.divider()

        st.subheader("Source Market Comparison")

        source_summary = (
            procurement.groupby("source_market")
            .agg(
                Average_Landed_Cost=("landed_cost", "mean"),
                Total_Potential_Savings=(
                    "total_potential_savings", "sum"
                )
            )
            .reset_index()
        )

        fig = px.bar(
            source_summary,
            x="source_market",
            y="Average_Landed_Cost",
            color="source_market",
            title="Average Landed Cost by Source Market",
            template="plotly_dark",
            labels={
                "source_market": "Source Market",
                "Average_Landed_Cost": "Landed Cost (₹)"
            }
        )

        st.plotly_chart(
            fig,
            use_container_width=True
        )

        st.subheader("Procurement Recommendations")

        st.dataframe(
            procurement,
            use_container_width=True,
            hide_index=True
        )

        st.caption(
            "Historical potential savings are estimates based on "
            "assumed quantity and illustrative transport costs. "
            "They are not realized savings."
        )


# ==================================================
# 12. MARKET INTELLIGENCE PAGE
# ==================================================

elif page == "Market Intelligence":

    st.header("🗺️ Geographic Market Intelligence")

    if markets.empty:

        st.warning("No market master records available.")

    else:

        st.subheader("Market Directory")

        st.dataframe(
            markets[
                [
                    "market_name",
                    "district_name",
                    "state_name",
                    "market_address",
                    "pincode",
                    "coordinate_status"
                ]
            ],
            use_container_width=True,
            hide_index=True
        )

        st.divider()

        st.subheader("Market Price Comparison")

        if not historical.empty:

            latest_prices = (
                historical.sort_values("observation_date")
                .groupby(
                    ["market_name", "commodity", "variety"]
                )
                .tail(1)
            )

            commodity_choice = st.selectbox(
                "Select Commodity",
                sorted(
                    latest_prices["commodity"].dropna().unique()
                )
            )

            comparison = latest_prices[
                latest_prices["commodity"] == commodity_choice
            ]

            fig = px.bar(
                comparison,
                x="market_name",
                y="modal_price",
                color="variety",
                barmode="group",
                title=f"{commodity_choice} Latest Available Prices",
                template="plotly_dark",
                labels={
                    "market_name": "Market",
                    "modal_price": "Modal Price (₹/quintal)",
                    "variety": "Variety"
                }
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

        st.info(
            "Exact APMC gate coordinates are not verified for "
            "all markets. Geographic mapping requires verification."
        )

elif page == "Smart Alerts":

    st.title("Smart Price Alerts")
    st.caption(
        "Monitor significant price movements and historical anomaly flags."
    )

    st.info(
        "These alerts are generated from the historical database. "
        "They are not live market notifications."
    )

    st.subheader("Generate New Alerts")

    threshold = st.slider(
        "Price movement threshold (%)",
        min_value=5,
        max_value=50,
        value=15,
        step=5
    )

    max_gap_days = 3

    if st.button("Generate Alerts", type="primary"):

        with st.spinner("Analyzing historical price data..."):

            movement_result = generate_price_movement_alerts(
                threshold=threshold,
                max_gap_days=max_gap_days
            )

            anomaly_result = generate_anomaly_alerts()

        st.success("Alert generation completed.")

        col1, col2, col3 = st.columns(3)

        col1.metric(
            "Price Movements Detected",
            movement_result["detected_movements"]
        )

        col2.metric(
            "New Movement Alerts",
            movement_result["new_alerts_inserted"]
        )

        col3.metric(
            "New Anomaly Alerts",
            anomaly_result
        )

    st.divider()

    st.subheader("Alert History")

    alerts_df = get_price_alerts()

    if not alerts_df.empty:

        col1, col2, col3 = st.columns(3)

        with col1:
            severity_filter = st.multiselect(
                "Filter by Severity",
                options=sorted(
                    alerts_df["severity"].dropna().unique().tolist()
                ),
                default=sorted(
                    alerts_df["severity"].dropna().unique().tolist()
                )
            )

        with col2:
            type_filter = st.multiselect(
                "Filter by Alert Type",
                options=sorted(
                    alerts_df["alert_type"].dropna().unique().tolist()
                ),
                default=sorted(
                    alerts_df["alert_type"].dropna().unique().tolist()
                )
            )

        with col3:
            status_filter = st.multiselect(
                "Filter by Status",
                options=sorted(
                    alerts_df["alert_status"].dropna().unique().tolist()
                ),
                default=sorted(
                    alerts_df["alert_status"].dropna().unique().tolist()
                )
            )

        filtered_alerts = alerts_df[
            alerts_df["severity"].isin(severity_filter)
            & alerts_df["alert_type"].isin(type_filter)
            & alerts_df["alert_status"].isin(status_filter)
        ]

        st.metric("Total Alerts", len(filtered_alerts))

        st.dataframe(
            filtered_alerts,
            use_container_width=True,
            hide_index=True
        )

        csv_data = filtered_alerts.to_csv(index=False).encode("utf-8")

        st.download_button(
            label="Download Alerts CSV",
            data=csv_data,
            file_name="mandipulse_price_alerts.csv",
            mime="text/csv"
        )

    else:
        st.info(
            "No alerts available yet. Click Generate Alerts to analyze "
            "the available historical records."
        )


# ==================================================
# 13. FOOTER
# ==================================================

st.divider()

st.caption(
    "MandiPulse | Agricultural Market Intelligence | "
    "Python • Streamlit • PostgreSQL • Plotly"
)
