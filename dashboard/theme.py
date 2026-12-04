"""Visual identity: "Supply Chain Platform Infographic" (DEPI) - navy, teal and indigo on a cool off-white.

One place for the palette, derived tints, the CSS injected into Streamlit and the Plotly styling, so every
component (cards, badges, charts, feed) uses the same tokens.  Nothing here touches data or queries.

Palette (the ONLY base colours, sampled from Supply_Chain_Platform_Infographic.pdf).  Every other colour is a tint/shade
*derived* from these by `mix()`:
    White #FFFFFF (cards) | Navy #0B1B34 (text / sidebar) | Teal #0B7F72 (positive, Pipeline 1) | Indigo #4B3FD1 (secondary, Pipeline 2)
    Aqua #2DD4C0 (highlight) | Amber #B5530A (warning)
Accent colours are used as FILLS only; text is always Navy (or a Navy tint) so contrast stays accessible.
"""
from __future__ import annotations

import html
from string import Template
from typing import Dict, Optional

# ----------------------------------------------------------------------------------------------- palette
CARD = "#FFFFFF"       # White
TEAL = "#0B7F72"
INDIGO = "#4B3FD1"
AQUA = "#2DD4C0"
AMBER = "#B5530A"
INK = "#0B1B34"        # Navy
BG = "#F4F5F9"         # cool off-white page background (infographic)
BASE_PALETTE = {"white": CARD, "teal": TEAL, "indigo": INDIGO, "aqua": AQUA, "amber": AMBER, "navy": INK}


def _rgb(h: str):
    h = h.lstrip("#")
    return tuple(int(h[i:i + 2], 16) for i in (0, 2, 4))


def mix(a: str, b: str, w: float) -> str:
    """Blend colour `a` (weight w) with `b` (weight 1-w) -> hex."""
    ra, rb = _rgb(a), _rgb(b)
    return "#%02X%02X%02X" % tuple(round(x * w + y * (1 - w)) for x, y in zip(ra, rb))


def soft(hex_: str, strength: float) -> str:
    """Light tint of an accent on the card colour (used for badge / pill backgrounds)."""
    return mix(hex_, CARD, strength)


def deep(hex_: str, amount: float = 0.38) -> str:
    """Darker shade of an accent (towards Charcoal) - used for small dots that need to stand out."""
    return mix(INK, hex_, amount)


def luminance(h: str) -> float:
    def ch(c):
        c /= 255
        return c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4
    r, g, b = (ch(c) for c in _rgb(h))
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


def contrast(a: str, b: str) -> float:
    """WCAG 2.x contrast ratio (>= 4.5 for body text, >= 3 for large text / UI components)."""
    la, lb = sorted((luminance(a), luminance(b)), reverse=True)
    return (la + 0.05) / (lb + 0.05)


# derived tokens
SAND = mix(AMBER, CARD, 0.45)           # neutral / "waiting" fill (derived from amber)
MUTED = mix(INK, CARD, 0.74)            # secondary text
LINE = mix(INK, CARD, 0.10)             # soft borders
GRID = mix(INK, CARD, 0.06)             # chart grid lines
SIDE_TEXT = mix(CARD, INK, 0.90)        # sidebar labels
SIDE_MUTED = mix(CARD, INK, 0.66)       # sidebar captions
SIDE_HOVER = mix(CARD, INK, 0.10)       # sidebar hover surface
SIDE_CARD = mix(CARD, INK, 0.07)

TINTS = {"ok": soft(TEAL, 0.55), "info": soft(AQUA, 0.45), "wait": soft(SAND, 0.60), "warn": soft(AMBER, 0.38),
         "error": soft(AMBER, 0.50)}
DOTS = {"ok": deep(TEAL), "info": deep(AQUA), "wait": deep(SAND), "warn": deep(AMBER, 0.8), "error": deep(AMBER, 0.8)}

# One status -> colour mapping used by charts, badges and the activity feed (consistent across all sections).
STATUS_COLORS: Dict[str, str] = {
    "delivered": TEAL, "shipped": AQUA, "processing": INDIGO, "invoiced": soft(INDIGO, 0.6),
    "approved": SAND, "created": soft(SAND, 0.6), "canceled": AMBER, "unavailable": soft(AMBER, 0.65)}
STATUS_LABEL = {"delivered": "Delivered", "shipped": "Shipped", "processing": "Processing", "invoiced": "Invoiced",
                "approved": "Approved", "created": "Created", "canceled": "Cancelled", "unavailable": "Unavailable"}
CATEGORICAL = [INDIGO, TEAL, AQUA, SAND, mix(INK, CARD, 0.45)]      # no terracotta: it is reserved for warnings
SCORE_COLORS = {1: AMBER, 2: soft(AMBER, 0.65), 3: SAND, 4: soft(TEAL, 0.75), 5: TEAL}   # review score 1..5

FONT = ('"Inter", "Segoe UI", "Helvetica Neue", Arial, system-ui, -apple-system, sans-serif')

# ----------------------------------------------------------------------------------------------- CSS
_CSS = Template(r"""
:root{--bg:$BG;--card:$CARD;--ink:$INK;--muted:$MUTED;--line:$LINE;--teal:$TEAL;--sand:$SAND;--amber:$AMBER;
      --r-lg:20px;--r-md:16px;--r-sm:12px;}
html,body,.stApp{background:var(--bg);color:var(--ink);font-family:$FONT;}
[data-testid="stHeader"]{background:transparent;}
[data-testid="stStatusWidget"]{display:none;}              /* no "Running..." flicker on every refresh */
[data-testid="stMainBlockContainer"]{max-width:1240px;padding:1.6rem 2rem 3rem;}
h1,h2,h3,h4{color:var(--ink);letter-spacing:-.01em;}

/* ---------- sidebar (navy, rounded navigation) ---------- */
[data-testid="stSidebar"]{background:var(--ink);border-radius:0 22px 22px 0;}
[data-testid="stSidebar"] [data-testid="stSidebarContent"]{padding:.6rem .7rem 1rem;}
[data-testid="stSidebar"] *{color:$SIDE_TEXT;}
.sb-brand{display:flex;align-items:center;gap:.75rem;padding:.8rem .6rem 1.3rem;}
.sb-brand b{display:block;font-size:1.02rem;line-height:1.2;color:var(--card);}
.sb-brand span{display:block;font-size:.76rem;color:$SIDE_MUTED;}
[data-testid="stSidebar"] .stButton>button{justify-content:flex-start;gap:.5rem;width:100%;border:0;border-radius:12px;
   background:transparent;padding:.6rem .85rem;font-weight:500;box-shadow:none;}
[data-testid="stSidebar"] .stButton>button p{text-align:left;color:inherit;}
[data-testid="stSidebar"] .stButton>button:hover{background:$SIDE_HOVER;}
[data-testid="stSidebar"] .stButton>button[data-testid="stBaseButton-primary"]{background:$AQUA;color:var(--ink);font-weight:600;}
[data-testid="stSidebar"] .stButton>button[data-testid="stBaseButton-primary"] *{color:var(--ink);}
.sb-foot{margin-top:1.4rem;padding:.8rem .9rem;border-radius:14px;background:$SIDE_CARD;font-size:.78rem;line-height:1.5;color:$SIDE_MUTED;}
.sb-foot b{color:$SIDE_TEXT;font-weight:600;}

/* ---------- header ---------- */
.hdr{display:flex;justify-content:space-between;align-items:flex-end;gap:1rem;flex-wrap:wrap;margin:0 0 1.2rem;}
.hdr h1{font-size:1.75rem;font-weight:650;margin:0;padding:0;line-height:1.15;}
.hdr p{margin:.3rem 0 0;color:var(--muted);font-size:.95rem;}
.hdr-right{display:flex;align-items:center;gap:.75rem;flex-wrap:wrap;}
.stamp{color:var(--muted);font-size:.84rem;font-variant-numeric:tabular-nums;}
.pill{display:inline-flex;align-items:center;gap:.45rem;padding:.3rem .8rem;border-radius:999px;font-size:.8rem;font-weight:600;color:var(--ink);}
.pill i{width:.55rem;height:.55rem;border-radius:50%;display:inline-block;}
.pill-ok{background:$T_OK;}.pill-ok i{background:$D_OK;}
.pill-wait{background:$T_WAIT;}.pill-wait i{background:$D_WAIT;}
.pill-error{background:$T_ERROR;}.pill-error i{background:$D_ERROR;}

/* ---------- section titles ---------- */
.sec{margin:1.5rem 0 .6rem;}
.sec h3{font-size:1.02rem;font-weight:650;margin:0;}
.sec p{margin:.15rem 0 0;color:var(--muted);font-size:.85rem;}

/* ---------- KPI cards (native st.metric, restyled) ---------- */
[data-testid="stMetric"]{background:var(--card);border:1px solid var(--line);border-radius:18px;padding:1rem 1.15rem;
   box-shadow:0 1px 2px rgba(11,27,52,.06);}
[data-testid="stMetricLabel"] p{color:var(--muted);font-size:.84rem;font-weight:500;}
[data-testid="stMetricValue"]{color:var(--ink);font-size:2rem;font-weight:600;font-variant-numeric:tabular-nums;line-height:1.25;}
[data-testid="stMetricDelta"]{color:var(--muted) !important;font-size:.8rem;}
[data-testid="stMetricDelta"] svg{display:none;}
.st-key-kpi_ontime [data-testid="stMetric"]{border-left:5px solid var(--teal);}      /* positive */
.st-key-kpi_late [data-testid="stMetric"]{border-left:5px solid var(--amber);}       /* warning  */
.st-key-kpi_rejected [data-testid="stMetric"]{border-left:5px solid var(--amber);}

/* ---------- charts, tables, expanders, alerts ---------- */
[data-testid="stPlotlyChart"]{background:var(--card);border:1px solid var(--line);border-radius:18px;padding:.35rem .45rem;overflow:hidden;}
[data-testid="stDataFrame"]{border-radius:14px;overflow:hidden;}
[data-testid="stExpander"] details{background:var(--card);border:1px solid var(--line);border-radius:16px;}
[data-testid="stExpander"] summary{font-weight:600;}
[data-testid="stAlert"]{border-radius:14px;border:1px solid var(--line);}
.empty{background:var(--card);border:1px dashed var(--line);border-radius:18px;padding:2.2rem 1rem;text-align:center;color:var(--muted);font-size:.9rem;}

/* ---------- live activity feed ---------- */
.feed{background:var(--card);border:1px solid var(--line);border-radius:18px;padding:.35rem;}
.feed-row{display:flex;align-items:center;gap:.8rem;padding:.7rem .85rem;border-radius:12px;}
.feed-row+.feed-row{border-top:1px solid var(--line);border-radius:0 0 12px 12px;}
.dot{width:.65rem;height:.65rem;border-radius:50%;flex:none;display:inline-block;}
.dot.ring{background:transparent !important;border:2px solid var(--amber);}
.feed-main{flex:1;min-width:0;}
.feed-title{font-weight:600;font-variant-numeric:tabular-nums;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
.feed-sub{color:var(--muted);font-size:.82rem;}
.feed-time{color:var(--muted);font-size:.82rem;white-space:nowrap;font-variant-numeric:tabular-nums;}
.badge{display:inline-block;padding:.12rem .6rem;border-radius:999px;font-size:.74rem;font-weight:600;margin-left:.5rem;color:var(--ink);vertical-align:middle;}
.badge-warn{background:$T_WARN;}.badge-error{background:$T_ERROR;}.badge-ok{background:$T_OK;}.badge-info{background:$T_INFO;}.badge-wait{background:$T_WAIT;}

/* ---------- accessibility ---------- */
:focus-visible{outline:2px solid var(--ink) !important;outline-offset:2px;border-radius:8px;}
@media (prefers-reduced-motion: reduce){*,*::before,*::after{animation:none !important;transition:none !important;scroll-behavior:auto !important;}}

/* ---------- responsive: laptop -> tablet -> narrow ---------- */
@media (max-width:1000px){
  [data-testid="stMainBlockContainer"]{padding:1.2rem 1.1rem 2.5rem;}
  [data-testid="stMainBlockContainer"] [data-testid="stHorizontalBlock"]{flex-wrap:wrap;gap:.9rem;}
  [data-testid="stMainBlockContainer"] [data-testid="stColumn"]{flex:1 1 calc(50% - .9rem) !important;min-width:calc(50% - .9rem) !important;}
}
@media (max-width:640px){
  .hdr h1{font-size:1.45rem;}
  [data-testid="stMetricValue"]{font-size:1.6rem;}
  [data-testid="stMainBlockContainer"] [data-testid="stColumn"]{flex-basis:100% !important;min-width:100% !important;}
  .feed-row{flex-wrap:wrap;}
}
""")


def css() -> str:
    t = dict(BG=BG, CARD=CARD, INK=INK, MUTED=MUTED, LINE=LINE, TEAL=TEAL, AQUA=AQUA, SAND=SAND, AMBER=AMBER, FONT=FONT,
             SIDE_TEXT=SIDE_TEXT, SIDE_MUTED=SIDE_MUTED, SIDE_HOVER=SIDE_HOVER, SIDE_CARD=SIDE_CARD)
    for k in TINTS:
        t["T_" + k.upper()] = TINTS[k]
        t["D_" + k.upper()] = DOTS[k]
    return _CSS.substitute(t)


def inject(st) -> None:
    st.markdown(f"<style>{css()}</style>", unsafe_allow_html=True)


# ----------------------------------------------------------------------------------------------- HTML helpers
def esc(v) -> str:
    return html.escape("" if v is None else str(v), quote=True)


BRAND_MARK = (f'<svg width="30" height="30" viewBox="0 0 32 32" aria-hidden="true" focusable="false">'
              f'<rect width="32" height="32" rx="10" fill="{AQUA}"/>'
              f'<path d="M8 23c0-9 5-14 16-14 0 10-5 15-14 15" fill="{CARD}"/>'
              f'<path d="M9 23c3-5 6-8 11-11" stroke="{INK}" stroke-width="1.6" stroke-linecap="round" fill="none"/></svg>')


def sidebar_brand() -> str:
    return f'<div class="sb-brand">{BRAND_MARK}<div><b>Supply Chain</b><span>Monitoring platform</span></div></div>'


def sidebar_footer(refresh: int, db: str) -> str:
    return (f'<div class="sb-foot"><b>Pipeline</b><br>Kafka → Spark Streaming → serving store<br>'
            f'Refreshes every {int(refresh)} s<br><span title="{esc(db)}">Source: {esc(db.replace(chr(92), "/").split("/")[-1])}</span></div>')


def section(title: str, caption: Optional[str] = None) -> str:
    cap = f"<p>{esc(caption)}</p>" if caption else ""
    return f'<div class="sec"><h3>{esc(title)}</h3>{cap}</div>'


def empty(message: str) -> str:
    return f'<div class="empty">{esc(message)}</div>'


STATE_LABEL = {"live": ("Live", "ok"), "idle": ("Idle", "wait"), "waiting": ("Waiting for stream", "wait"),
               "error": ("Store unreadable", "error")}


def human_age(seconds: Optional[float]) -> str:
    if seconds is None:
        return ""
    s = int(max(0, seconds))
    if s < 60:
        return f"{s} s ago"
    if s < 3600:
        return f"{s // 60} min ago"
    if s < 86400:
        return f"{s // 3600} h ago"
    return f"{s // 86400} d ago"


def header(state: str, updated_at, age_seconds, title: str, subtitle: str) -> str:
    label, sev = STATE_LABEL.get(state, STATE_LABEL["waiting"])
    stamp = ""
    if updated_at is not None:
        stamp = f'<span class="stamp">Updated {updated_at:%H:%M:%S} UTC · {esc(human_age(age_seconds))}</span>'
    return (f'<div class="hdr"><div><h1>{esc(title)}</h1><p>{esc(subtitle)}</p></div>'
            f'<div class="hdr-right">{stamp}<span class="pill pill-{sev}" role="status"><i></i>{esc(label)}</span></div></div>')


def feed(rows) -> str:
    """Recent orders as an activity feed. `rows`: iterable of dicts (order_id, event_time, order_status, is_late, delivery_days)."""
    items = []
    for r in rows:
        status = str(r.get("order_status") or "").lower()
        label = STATUS_LABEL.get(status, status.title() or "Unknown")
        color = STATUS_COLORS.get(status, SAND)
        late = bool(r.get("is_late")) and status == "delivered"
        error = status in ("canceled", "unavailable")
        badge = ""
        ring = ""
        if late:
            badge, ring = '<span class="badge badge-warn">Late</span>', " ring"
        elif error:
            badge = f'<span class="badge badge-error">{esc(label)}</span>'
        elif status == "delivered":
            badge = '<span class="badge badge-ok">On time</span>'
        dd = r.get("delivery_days")
        try:
            sub = f"{label} in {int(dd)} days" if status == "delivered" and dd is not None and dd == dd else label
        except (TypeError, ValueError):
            sub = label
        t = r.get("event_time")
        try:
            import pandas as pd
            when = pd.to_datetime(t).strftime("%d %b, %H:%M:%S")
        except Exception:  # noqa: BLE001 - unparsable timestamp: show it as-is, never crash the page
            when = str(t or "")
        oid = str(r.get("order_id") or "")[:8]
        items.append(
            f'<div class="feed-row"><span class="dot{ring}" style="background:{color}" aria-hidden="true"></span>'
            f'<div class="feed-main"><div class="feed-title">Order {esc(oid)}{badge}</div><div class="feed-sub">{esc(sub)}</div></div>'
            f'<div class="feed-time">{esc(when)}</div></div>')
    if not items:
        return empty("No recent orders yet.")
    return '<div class="feed" role="list">' + "".join(items) + "</div>"


# ----------------------------------------------------------------------------------------------- Plotly styling
PLOT_CONFIG = {"displayModeBar": False, "responsive": True}


def style(fig, title: str, height: int = 330, legend: bool = False):
    """Apply the shared look to a Plotly figure: soft card colours, quiet grid, rounded bars, no animation."""
    fig.update_layout(
        title=dict(text=f"<b>{esc(title)}</b>", x=0.02, xanchor="left", y=0.96, font=dict(size=15, color=INK)),
        font=dict(family=FONT, size=12, color=INK), paper_bgcolor=CARD, plot_bgcolor=CARD,
        margin=dict(l=14, r=22, t=58, b=14), height=height, showlegend=legend, colorway=CATEGORICAL,
        hoverlabel=dict(bgcolor=CARD, bordercolor=LINE, font=dict(family=FONT, color=INK, size=12)),
        legend=dict(orientation="h", yanchor="bottom", y=1.0, xanchor="right", x=1, title_text="", font=dict(color=INK)),
        transition=dict(duration=0), bargap=0.32)
    ax = dict(gridcolor=GRID, linecolor=LINE, zeroline=False, tickfont=dict(color=MUTED, size=11), title_font=dict(color=MUTED, size=11),
              automargin=True)
    fig.update_xaxes(**ax)
    fig.update_yaxes(**ax)
    fig.update_traces(selector=dict(type="bar"), marker_cornerradius=6)
    return fig


# ----------------------------------------------------------------------------------------------- Streamlit native theme
def streamlit_config() -> str:
    """Content of .streamlit/config.toml (generated from the same tokens; tests fail if the file is stale).

    The native theme colours Streamlit's own widgets (alerts, buttons, inputs, tooltips, dataframes); theme.css() adds the
    card/badge/feed details that the theme options cannot express.
    """
    q = lambda v: f'"{v}"'  # noqa: E731
    cat = "[" + ", ".join(q(c) for c in CATEGORICAL) + "]"
    return f"""# GENERATED by `python scripts/gen_dashboard_theme.py` from dashboard/theme.py - do not edit by hand.
[theme]
base = "light"
primaryColor = {q(TEAL)}
backgroundColor = {q(BG)}
secondaryBackgroundColor = {q(CARD)}
textColor = {q(INK)}
borderColor = {q(LINE)}
baseRadius = "0.75rem"
buttonRadius = "0.75rem"
showWidgetBorder = false
showSidebarBorder = false
font = "sans-serif"
chartCategoricalColors = {cat}
blueColor = {q(AQUA)}
blueBackgroundColor = {q(TINTS['info'])}
blueTextColor = {q(INK)}
greenColor = {q(TEAL)}
greenBackgroundColor = {q(TINTS['ok'])}
greenTextColor = {q(INK)}
redColor = {q(AMBER)}
redBackgroundColor = {q(TINTS['error'])}
redTextColor = {q(INK)}
yellowColor = {q(SAND)}
yellowBackgroundColor = {q(TINTS['wait'])}
yellowTextColor = {q(INK)}
orangeColor = {q(AMBER)}
orangeBackgroundColor = {q(TINTS['warn'])}
orangeTextColor = {q(INK)}
violetColor = {q(INDIGO)}
violetBackgroundColor = {q(soft(INDIGO, 0.45))}
violetTextColor = {q(INK)}
grayColor = {q(MUTED)}
grayBackgroundColor = {q(LINE)}
grayTextColor = {q(INK)}

[theme.sidebar]
backgroundColor = {q(INK)}
secondaryBackgroundColor = {q(SIDE_CARD)}
textColor = {q(SIDE_TEXT)}
primaryColor = {q(AQUA)}
borderColor = {q(SIDE_HOVER)}
"""
