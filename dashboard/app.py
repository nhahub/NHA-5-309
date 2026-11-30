"""Real-time supply-chain dashboard (Streamlit) - "Soft Botanical Intelligence" design.

    streamlit run dashboard/app.py          # reads SERVING_DB_PATH (default serving/serving.db)

Data flow is unchanged: Spark Structured Streaming -> SQLite serving store -> this app (read-only), refreshed
automatically with `st.fragment(run_every=...)`.  All queries live in `dashboard/queries.py`, all chart builders in
`dashboard/charts.py`, all styling in `dashboard/theme.py`.
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st

from dashboard import charts as C
from dashboard import queries as Q
from dashboard import theme as T

DB = os.environ.get("SERVING_DB_PATH", "serving/serving.db")
REFRESH = int(os.environ.get("DASHBOARD_REFRESH_SECONDS", "5"))
LIVE_SECONDS = int(os.environ.get("DASHBOARD_LIVE_SECONDS", "30"))     # "Live" while the stream updated within this window

PAGES = {  # label -> (material icon, one-line description shown in the header)
    "Operations": ("monitoring", "Orders, delivery performance and the latest activity"),
    "Sales": ("trending_up", "Revenue, categories and sellers as they stream in"),
    "Customers & payments": ("groups", "How customers pay and how they rate their orders"),
    "Data quality": ("fact_check", "What the pipeline accepted, rejected and why"),
}

st.set_page_config(page_title="Supply Chain Monitor", page_icon=":material/eco:", layout="wide")
T.inject(st)
st.session_state.setdefault("page", "Operations")


def _go(page: str) -> None:
    st.session_state.page = page


with st.sidebar:
    st.markdown(T.sidebar_brand(), unsafe_allow_html=True)
    for label, (icon, _) in PAGES.items():
        st.button(label, key="nav_" + label.split()[0].lower(), icon=f":material/{icon}:", width="stretch",
                  type="primary" if st.session_state.page == label else "secondary", on_click=_go, args=(label,))
    st.markdown(T.sidebar_footer(REFRESH, DB), unsafe_allow_html=True)


def fmt_money(v: float) -> str:
    return f"R$ {v:,.0f}"


def show(fig, key: str, empty: str = "No data yet for this chart.") -> None:
    """Chart inside its card, or a calm placeholder of the same footprint (keeps the layout stable)."""
    if fig is None:
        st.markdown(T.empty(empty), unsafe_allow_html=True)
    else:
        st.plotly_chart(fig, width="stretch", config=T.PLOT_CONFIG, key=key)


def section(title: str, caption: str | None = None) -> None:
    st.markdown(T.section(title, caption), unsafe_allow_html=True)


# ------------------------------------------------------------------------------------------------ KPI band
def kpi_band(k: dict) -> None:
    """Four essentials first; the rest on demand (progressive disclosure). All values come from Q.kpi_summary()."""
    c = st.columns(4)
    with c[0], st.container(key="kpi_orders"):
        st.metric("Orders", f"{k['orders']:,.0f}", delta=f"{k['delivered']:,.0f} delivered", delta_color="off", delta_arrow="off")
    with c[1], st.container(key="kpi_revenue"):
        st.metric("Revenue (GMV)", fmt_money(k["revenue"]), delta=f"freight {fmt_money(k['freight'])}", delta_color="off", delta_arrow="off")
    with c[2], st.container(key="kpi_ontime"):
        on_time = f"{1 - k['late_rate']:.1%}" if k["delivered"] else "–"
        st.metric("On-time delivery", on_time, delta=f"of {k['delivered']:,.0f} delivered", delta_color="off", delta_arrow="off",
                  help="Share of delivered orders that arrived on or before the estimated date (100% minus the late rate).")
    with c[3], st.container(key="kpi_late"):
        st.metric("Late deliveries", f"{k['late_rate']:.1%}", delta=f"{k['late']:,.0f} orders", delta_color="off", delta_arrow="off",
                  help="Delivered after the estimated date")
    with st.expander("More metrics"):
        m = st.columns(3)
        m[0].metric("Avg order value", fmt_money(k["avg_order_value"]))
        m[1].metric("Avg delivery time", f"{k['avg_delivery_days']:.1f} d")
        m[2].metric("Avg review", f"{k['avg_review']:.2f} ★", delta=f"{k['reviews']:,.0f} reviews", delta_color="off", delta_arrow="off")


# ------------------------------------------------------------------------------------------------ pages
def page_operations(con, k) -> None:
    section("Delivery at a glance", "Where orders stand and where deliveries run late")
    a, b = st.columns(2)
    with a:
        show(C.orders_by_status(Q.orders_by_status(con)), "status")
    with b:
        show(C.late_by_state(Q.late_by_state(con)), "late", "Not enough delivered orders per state yet.")
    section("Throughput", "Orders per minute of stream time; late orders in terracotta")
    show(C.orders_timeline(Q.orders_timeline(con)), "otl")
    section("Live activity", "Most recent orders processed")
    recent = Q.recent_orders(con)
    st.markdown(T.feed(recent.head(8).to_dict("records")), unsafe_allow_html=True)
    with st.expander("Full order table"):
        st.dataframe(recent, width="stretch", hide_index=True)


def page_sales(con, k) -> None:
    section("Revenue", "Revenue and freight per minute of stream time")
    show(C.revenue_timeline(Q.revenue_timeline(con)), "rev")
    a, b = st.columns(2)
    with a:
        section("Categories")
        show(C.top_categories(Q.top_categories(con)), "cat")
    with b:
        section("Sellers")
        show(C.top_sellers(Q.top_sellers(con)), "sel")


def page_customers(con, k) -> None:
    a, b = st.columns(2)
    with a:
        section("Payments", "Share of payment value by method")
        show(C.payment_mix(Q.payment_mix(con)), "pay")
    with b:
        section("Reviews", "Terracotta = unhappy, sage = happy")
        show(C.review_distribution(Q.review_distribution(con)), "rev_dist")


def page_quality(con, k) -> None:
    section("Pipeline intake", "Every message is validated; rejected ones are quarantined, never lost")
    m = st.columns(3)
    m[0].metric("Messages processed", f"{k['messages']:,.0f}")
    with m[1], st.container(key="kpi_rejected"):
        st.metric("Rejected (quarantined)", f"{k['bad_messages']:,.0f}")
    m[2].metric("Rejection rate", f"{k['invalid_rate']:.2%}")
    a, b = st.columns(2)
    with a:
        show(C.quality_by_topic(Q.quality_by_topic(con)), "q1")
    with b:
        show(C.quality_reasons(Q.quality_breakdown(con)), "q2", "No rejected messages. Nothing to explain.")
    with st.expander("Streaming query progress"):
        st.dataframe(Q.pipeline_health(con), width="stretch", hide_index=True)


PAGE_FUNCS = {"Operations": page_operations, "Sales": page_sales, "Customers & payments": page_customers,
              "Data quality": page_quality}


# ------------------------------------------------------------------------------------------------ live region
@st.fragment(run_every=REFRESH)
def live() -> None:
    page = st.session_state.page
    con = Q.connect(DB)
    try:
        status = Q.data_status(con, LIVE_SECONDS)
        st.markdown(T.header(status["state"], status["updated_at"], status["age_seconds"], "Supply Chain Monitor", PAGES[page][1]),
                    unsafe_allow_html=True)
        if con is None:
            st.info(f"Waiting for the streaming job to create `{DB}` … start the producer and the Spark job.")
            return
        if status["state"] == "error":
            st.error(f"The serving store `{DB}` exists but could not be read. Check the streaming job and the volume mount.")
            return
        k = Q.kpi_summary(con)
        if k["messages"] == 0:
            st.info("Serving store is empty: no events processed yet.")
            return
        kpi_band(k)
        PAGE_FUNCS[page](con, k)
    except Exception as exc:  # noqa: BLE001 - a rendering/query problem must never leave a blank or stack-traced page
        st.error(f"The dashboard could not refresh ({type(exc).__name__}). It will retry automatically.")
    finally:
        if con is not None:
            con.close()


live()
