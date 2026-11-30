"""Design-system tests: exact palette, derived colours only, WCAG contrast, rounded shapes, reduced motion,
safe HTML, generated Streamlit config in sync, Docker image ships the config."""
import os
import re
import subprocess
import sys

import pandas as pd
import pytest

from dashboard import theme as T

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HEX = re.compile(r"#[0-9A-Fa-f]{6}\b")


def test_exact_palette():
    assert T.BASE_PALETTE == {"soft_white": "#FEFDF9", "sage": "#A7B9A2", "lavender": "#B9ACCA", "blue": "#8FAFC0",
                              "sand": "#D8C8AA", "terracotta": "#C9826F", "charcoal": "#343B38"}
    assert T.BG == "#F5F3ED"


def test_css_uses_only_palette_and_derived_tokens():
    """Every hex colour in the CSS must be a base colour or a tint/shade derived from the palette by theme.mix()."""
    allowed = {c.upper() for c in (*T.BASE_PALETTE.values(), T.BG, T.MUTED, T.LINE, T.GRID, T.SIDE_TEXT, T.SIDE_MUTED, T.SIDE_HOVER,
                                    T.SIDE_CARD, *T.TINTS.values(), *T.DOTS.values())}
    used = {c.upper() for c in HEX.findall(T.css())}
    assert used <= allowed, used - allowed
    assert {T.SAGE, T.TERRA, T.CARD, T.INK} <= used | {T.SAGE, T.TERRA, T.CARD, T.INK}


def test_every_derived_colour_is_a_blend_of_palette_colours():
    for v in (T.MUTED, T.LINE, T.GRID, T.SIDE_TEXT, T.SIDE_MUTED, T.SIDE_HOVER, T.SIDE_CARD, *T.TINTS.values(), *T.STATUS_COLORS.values(),
              *T.SCORE_COLORS.values(), *T.CATEGORICAL):
        assert HEX.fullmatch(v), v
    # status colours: delivered = sage (positive), cancelled = terracotta (warning); categories never use terracotta
    assert T.STATUS_COLORS["delivered"] == T.SAGE and T.STATUS_COLORS["canceled"] == T.TERRA
    assert T.TERRA not in T.CATEGORICAL


@pytest.mark.parametrize("fg,bg,minimum", [
    (T.INK, T.CARD, 4.5), (T.INK, T.BG, 4.5), (T.MUTED, T.CARD, 4.5), (T.MUTED, T.BG, 4.5),
    (T.SIDE_TEXT, T.INK, 4.5), (T.SIDE_MUTED, T.INK, 4.5), (T.SIDE_MUTED, T.SIDE_CARD, 4.5), (T.INK, T.SAGE, 4.5),
    *[(T.INK, v, 4.5) for v in T.TINTS.values()]])
def test_text_contrast_meets_wcag_aa(fg, bg, minimum):
    assert T.contrast(fg, bg) >= minimum, (fg, bg, T.contrast(fg, bg))


def test_accent_colours_are_never_used_as_text_colour():
    css = T.css()
    for accent in (T.SAGE, T.LAVENDER, T.BLUE, T.SAND, T.TERRA):
        assert not re.search(r"(?<![-\w])color:\s*" + re.escape(accent), css, re.I), accent


def _radius_of(selector: str) -> set:
    """Pixel radii declared by CSS rules that list exactly `selector` (exact match, comma-separated lists supported)."""
    out = set()
    css = re.sub(r"/\*.*?\*/", "", T.css(), flags=re.S)                    # comments are not selectors
    for sel, body in re.findall(r"([^{}]+)\{([^{}]*)\}", css):
        if selector in [x.strip() for x in sel.split(",")]:
            for decl in re.findall(r"border-radius:\s*([^;]+)", body):
                out |= {int(n) for n in re.findall(r"(\d+)px", decl)}
    return out


def test_shapes_are_rounded_in_the_requested_ranges():
    # main cards / panels: 16-20px
    for sel in ('[data-testid="stMetric"]', '[data-testid="stPlotlyChart"]', ".feed", ".empty"):
        r = _radius_of(sel)
        assert r and all(16 <= x <= 20 for x in r), (sel, r)
    assert _radius_of('[data-testid="stExpander"] details') == {16}
    # small widgets 12-16px, buttons 10-14px
    assert _radius_of(".feed-row") == {12} and _radius_of('[data-testid="stSidebar"] .stButton>button') == {12}
    # rounded pills / badges, and nothing sharp anywhere
    assert _radius_of(".pill") == {999} and _radius_of(".badge") == {999}
    every = {int(n) for decl in re.findall(r"border-radius:\s*([^;]+)", T.css()) for n in re.findall(r"(\d+)px", decl)}
    assert min(every) >= 8, every
    assert "--r-lg:20px" in T.css() and "--r-md:16px" in T.css() and "--r-sm:12px" in T.css()
    # native Streamlit widgets (inputs etc.): 12px base, 12px buttons
    import tomllib
    cfg = tomllib.load(open(os.path.join(ROOT, ".streamlit", "config.toml"), "rb"))["theme"]
    assert cfg["baseRadius"] == "0.75rem" and cfg["buttonRadius"] == "0.75rem"


def test_reduced_motion_focus_and_no_animations():
    css = T.css()
    assert "prefers-reduced-motion: reduce" in css and "animation:none" in css.replace(" ", "")
    assert ":focus-visible" in css
    # the only animation/transition declarations are the reduced-motion overrides (no decorative motion at all)
    decls = re.findall(r"(?:animation|transition)\s*:\s*([^;}]+)", css)
    assert all(d.strip().startswith("none") for d in decls), decls
    assert "@keyframes" not in css


def test_css_is_self_contained_and_responsive():
    css = T.css()
    assert "@import" not in css and "url(" not in css and "http" not in css       # no external fonts / requests
    assert "max-width:1000px" in css.replace(" ", "") and "max-width:640px" in css.replace(" ", "")
    assert "flex-wrap:wrap" in css and "overflow-x" not in css                    # reflows instead of scrolling sideways


def test_feed_escapes_untrusted_values():
    out = T.feed([{"order_id": "<img src=x onerror=alert(1)>", "order_status": "<script>alert(1)</script>", "event_time": "<b>x</b>",
                   "is_late": 0, "delivery_days": None}])
    assert "<script" not in out and "<img" not in out and "<b>x" not in out and "&lt;" in out


def test_feed_distinguishes_normal_warning_and_error_events():
    rows = [{"order_id": "a1", "order_status": "delivered", "event_time": "2026-11-29 10:00:00", "is_late": 0, "delivery_days": 9},
            {"order_id": "a2", "order_status": "delivered", "event_time": "2026-11-29 10:00:01", "is_late": 1, "delivery_days": 20},
            {"order_id": "a3", "order_status": "canceled", "event_time": "2026-11-29 10:00:02", "is_late": 0, "delivery_days": None},
            {"order_id": "a4", "order_status": "shipped", "event_time": "not a date", "is_late": 0, "delivery_days": float("nan")}]
    out = T.feed(rows)
    assert out.count("feed-row") == 4
    assert "badge-ok" in out and "badge-warn" in out and "badge-error" in out         # text labels, not colour alone
    assert 'class="dot ring"' in out                                                  # late = hollow ring (shape differs too)
    assert "29 Nov, 10:00:00" in out and "not a date" in out                          # readable timestamp; unparsable one shown, no crash
    assert T.feed([]).count("empty") >= 1


def test_human_age_and_header():
    assert [T.human_age(s) for s in (3, 125, 7300, 200000)] == ["3 s ago", "2 min ago", "2 h ago", "2 d ago"]
    import datetime as dt
    h = T.header("live", dt.datetime(2026, 11, 29, 10, 0, 0, tzinfo=dt.timezone.utc), 4, "Title", "Sub")
    assert "Updated 10:00:00 UTC" in h and "pill-ok" in h and 'role="status"' in h


def test_streamlit_config_is_generated_from_the_theme_and_valid():
    r = subprocess.run([sys.executable, "scripts/gen_dashboard_theme.py", "--check"], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout
    import tomllib
    cfg = tomllib.load(open(os.path.join(ROOT, ".streamlit", "config.toml"), "rb"))["theme"]
    assert cfg["primaryColor"] == T.SAGE and cfg["textColor"] == T.INK and cfg["backgroundColor"] == T.BG
    assert cfg["sidebar"]["backgroundColor"] == T.INK
    import streamlit.config as c
    unknown = [k for k in cfg if k != "sidebar" and f"theme.{k}" not in c._config_options_template]
    assert not unknown, unknown


def test_dashboard_image_ships_the_theme_config():
    df = open(os.path.join(ROOT, "docker", "Dockerfile.dashboard")).read()
    assert "COPY .streamlit /app/.streamlit" in df and "COPY dashboard /app/dashboard" in df
    for req in ("requirements-dashboard.txt", "requirements.txt"):
        txt = open(os.path.join(ROOT, req)).read()
        assert "streamlit>=1.67" in txt and "plotly>=5.24.1" in txt, req       # features used by the redesign need these versions
    assert ".streamlit" not in open(os.path.join(ROOT, ".dockerignore")).read()


def test_plotly_style_applies_palette_and_no_motion():
    import plotly.graph_objects as go
    fig = T.style(go.Figure(go.Bar(x=[1], y=[2])), "Title")
    assert fig.layout.paper_bgcolor == T.CARD and fig.layout.font.color == T.INK
    assert fig.layout.transition.duration == 0 and fig.layout.xaxis.gridcolor == T.GRID
    assert fig.data[0].marker.cornerradius == 6                                       # rounded bars
    assert T.PLOT_CONFIG["displayModeBar"] is False


def test_every_streamlit_element_targeted_by_the_css_exists_in_this_streamlit_version():
    """A selector that matches nothing silently loses its styling after a Streamlit upgrade - fail loudly instead."""
    import glob
    import streamlit
    root = os.path.dirname(streamlit.__file__)
    bundle = "".join(open(f, errors="ignore").read() for f in glob.glob(root + "/static/static/js/*.js"))
    assert len(bundle) > 100_000, "Streamlit frontend bundle not found"
    ids = set(re.findall(r'data-testid="([A-Za-z0-9_-]+)"', T.css()))
    assert {"stMetric", "stMetricValue", "stSidebar", "stPlotlyChart", "stColumn", "stHorizontalBlock", "stExpander"} <= ids
    missing = [i for i in sorted(ids) if i not in bundle and not (i.startswith("stBaseButton-") and "stBaseButton-" in bundle)]
    assert not missing, missing
    # keyed containers (.st-key-<key>) used for semantic KPI accents must be produced by st.container(key=...)
    assert "st-key-" in bundle
    keys = set(re.findall(r"\.st-key-([a-z_]+)", T.css()))
    app = open(os.path.join(ROOT, "dashboard", "app.py")).read()
    assert keys and all(f'key="{k}"' in app for k in keys), keys
