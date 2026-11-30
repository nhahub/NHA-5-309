"""Chart builders (DataFrame -> styled Plotly figure, or None when there is nothing to draw).

Same data and encodings as the original dashboard; only the look changed.  Colour semantics are fixed across the app:
sage = positive / delivered, terracotta = late / rejected / cancelled, blue = information, sand = neutral,
lavender = secondary categories.
"""
from __future__ import annotations

from typing import Optional

import pandas as pd
import plotly.express as px

from dashboard import theme as T


def _ok(df: Optional[pd.DataFrame]) -> bool:
    return df is not None and not df.empty


def _time_axis(fig, df: pd.DataFrame) -> None:
    """Make a time series readable from the very first minute: visible markers, and a sane axis when only one
    1-minute window exists (a lone point has no line, and the auto-range would span nanoseconds)."""
    fig.update_traces(mode="lines+markers", marker=dict(size=7))
    fig.update_xaxes(type="date")
    stamps = pd.to_datetime(df["window_start"], errors="coerce").dropna()
    if stamps.nunique() < 2 and len(stamps):
        t = stamps.iloc[0]
        fig.update_xaxes(range=[t - pd.Timedelta(minutes=3), t + pd.Timedelta(minutes=4)], tickformat="%H:%M")


def orders_by_status(df):
    if not _ok(df):
        return None
    d = df.sort_values("orders")
    d = d.assign(label=d["order_status"].map(lambda s: T.STATUS_LABEL.get(s, str(s).title())))
    fig = px.bar(d, x="orders", y="label", orientation="h", color="order_status", color_discrete_map=T.STATUS_COLORS,
                 labels={"orders": "Orders", "label": ""}, text="orders")
    fig.update_traces(texttemplate="%{x:,}", textposition="outside", cliponaxis=False, textfont=dict(color=T.INK, size=12))
    fig.update_xaxes(range=[0, float(d["orders"].max()) * 1.18])
    return T.style(fig, "Orders by status")


def late_by_state(df):
    if not _ok(df):
        return None
    d = df.head(12)
    fig = px.bar(d, x="customer_state", y="late_rate", color="avg_days", labels={"customer_state": "State", "late_rate": "Late rate", "avg_days": "avg days"},
                 color_continuous_scale=[T.SAND, T.TERRA])
    fig.update_yaxes(tickformat=".0%")
    fig.update_layout(coloraxis_colorbar=dict(title="avg days", thickness=10, len=0.6, tickfont=dict(color=T.MUTED, size=10)))
    return T.style(fig, "Late-delivery rate by customer state")


def orders_timeline(df):
    if not _ok(df):
        return None
    fig = px.line(df, x="window_start", y=["orders", "late_orders"], color_discrete_map={"orders": T.SAGE, "late_orders": T.TERRA},
                  labels={"value": "Orders", "window_start": "", "variable": ""})
    fig.update_traces(line=dict(width=2.6))
    fig.for_each_trace(lambda t: t.update(name={"orders": "Orders", "late_orders": "Late orders"}.get(t.name, t.name)))
    _time_axis(fig, df)
    return T.style(fig, "Orders per minute (stream time)", legend=True)


def revenue_timeline(df):
    if not _ok(df):
        return None
    fig = px.area(df, x="window_start", y=["revenue", "freight"], color_discrete_map={"revenue": T.BLUE, "freight": T.SAND},
                  labels={"value": "R$", "window_start": "", "variable": ""})
    fig.for_each_trace(lambda t: t.update(name={"revenue": "Revenue", "freight": "Freight"}.get(t.name, t.name), line=dict(width=1.8)))
    _time_axis(fig, df)
    return T.style(fig, "Revenue & freight per minute", legend=True)


def top_categories(df):
    if not _ok(df):
        return None
    d = df.sort_values("revenue").assign(full=lambda x: x["category"].astype(str))
    d["category"] = d["full"].map(lambda c: c if len(c) <= 24 else c[:23] + "…")
    fig = px.bar(d, x="revenue", y="category", orientation="h", color_discrete_sequence=[T.BLUE], custom_data=["full"],
                 labels={"revenue": "Revenue (R$)", "category": ""})
    fig.update_traces(hovertemplate="%{customdata[0]}<br>R$ %{x:,.0f}<extra></extra>")
    return T.style(fig, "Top 10 categories by revenue", height=380)


def top_sellers(df):
    if not _ok(df):
        return None
    d = df.assign(label=df["seller"].astype(str) + " · " + df["seller_state"].fillna("?").astype(str))
    fig = px.bar(d, x="label", y="revenue", color_discrete_sequence=[T.LAVENDER], labels={"label": "", "revenue": "Revenue (R$)"})
    fig.update_xaxes(tickangle=-30)
    return T.style(fig, "Top 10 sellers by revenue (state shown)")


def payment_mix(df):
    if not _ok(df):
        return None
    fig = px.pie(df, names="payment_type", values="value", hole=0.58, color_discrete_sequence=T.CATEGORICAL)
    fig.update_traces(textinfo="percent", textposition="outside", textfont=dict(color=T.INK, size=12),
                      marker=dict(line=dict(color=T.CARD, width=3)), sort=True)
    return T.style(fig, "Payment value by type", legend=True)


def review_distribution(df):
    if not _ok(df):
        return None
    d = df.assign(score=df["review_score"].astype(int).astype(str))
    fig = px.bar(d, x="score", y="reviews", color="score", color_discrete_map={str(k): v for k, v in T.SCORE_COLORS.items()},
                 category_orders={"score": ["1", "2", "3", "4", "5"]}, labels={"score": "Review score", "reviews": "Reviews"})
    return T.style(fig, "Review score distribution")


def quality_by_topic(df):
    if not _ok(df):
        return None
    fig = px.bar(df, x="topic", y="messages", color="status", barmode="stack",
                 color_discrete_map={"valid": T.SAGE, "rejected": T.TERRA}, labels={"messages": "Messages", "topic": ""})
    return T.style(fig, "Valid vs rejected messages per topic", legend=True)


def quality_reasons(df):
    if not _ok(df):
        return None
    d = df.assign(label=df["topic"].astype(str) + ": " + df["reason"].astype(str)).sort_values("messages")
    fig = px.bar(d, x="messages", y="label", orientation="h", color_discrete_sequence=[T.TERRA], labels={"messages": "Messages", "label": ""})
    return T.style(fig, "Rejection reasons", height=max(300, 90 + 34 * len(d)))
