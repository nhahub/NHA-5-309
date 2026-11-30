# Dashboard redesign – "Soft Botanical Intelligence"

Scope: UI/UX only. Kafka, Spark, HDFS, Snowflake, SQL/queries, KPI calculations, the serving store and its connection logic are **unchanged**.

## 1. What I inspected first
The dashboard was `dashboard/app.py` (UI) + `dashboard/queries.py` (all SQL/pandas) + `docker/Dockerfile.dashboard` + the `dashboard` service in `docker-compose.yml`. There was **no CSS, no `.streamlit/` config and no assets**. The original app calls 14 query-layer functions (`connect`, `kpi_summary` and the 12 data queries); the redesign calls exactly those plus one new read-only helper (`data_status`).

## 2. Old → new (nothing removed)
| Before | After |
|---|---|
| 6 KPI cards always visible | **4 essentials** (Orders, Revenue, On-time delivery, Late deliveries) + `More metrics` expander (Avg order value, Avg delivery time, Avg review) |
| 4 tabs | Same 4 sections as **sidebar navigation** (Operations, Sales, Customers & payments, Data quality) – only the active section renders (less noise) |
| 10 charts | The same 10 charts, same data and encodings, restyled; placeholders instead of silently missing charts |
| `Latest orders` table | **Activity feed** (8 newest, with status badges); full table in an expander |
| Query-progress table | Kept, inside an expander on the Data quality page |
| Caption line | **Header**: title, page description, *Updated hh:mm:ss UTC · n s ago*, **Live / Idle / Waiting / Store unreadable** pill |
| Auto-refresh (`st.fragment(run_every)`), `SERVING_DB_PATH`, `DASHBOARD_REFRESH_SECONDS`, waiting/empty messages | Preserved (new optional `DASHBOARD_LIVE_SECONDS`, default 30, defines "Live") |

### Deliberate decisions about the requested KPIs (nothing invented)
* *Total Shipments* → shown as **Orders** (the project's shipment unit is the order).
* *On-Time Delivery Rate* → **On-time delivery = 1 − the existing late rate** (labelled, with a tooltip). No new calculation in the backend.
* *Delayed Shipments* → the existing **Late deliveries** (rate, with the count underneath).
* *Shipments Requiring Attention* → **not added**: the backend has no such metric. The closest real signal, **Rejected (quarantined)** messages, is on the Data quality page.
* *Existing date filters*: the original dashboard had none, so none were added. A time filter would require query changes, which were out of scope.

## 3. Identity and colour logic
Only the 7 given colours (+ `#F5F3ED` page background). Every other colour is a **tint/shade computed from them** (`theme.mix`), and a test fails if any CSS colour is outside that set.

| Colour | Role in this dashboard (consistent everywhere) |
|---|---|
| Soft White `#FEFDF9` | cards, chart surfaces |
| Charcoal `#343B38` | sidebar, all text |
| Sage `#A7B9A2` | positive: delivered, on-time, valid messages, active nav item |
| Muted Terracotta `#C9826F` | warnings only: late, cancelled/unavailable, rejected, low review scores |
| Dusty Blue `#8FAFC0` | information: revenue, shipped, categories |
| Dusty Lavender `#B9ACCA` | secondary categories: sellers, processing |
| Warm Sand `#D8C8AA` | neutral: freight, approved/created, borders, grid |

Accents are **fills only**; text is always Charcoal (or a Charcoal tint), so contrast holds. Payment-type categories deliberately avoid terracotta so "warning" keeps one meaning. Status is never colour-only (badge text + dot shape: late = hollow ring).

Computed WCAG contrast (AA needs 4.5): Charcoal/card 11.3, Charcoal/page 10.4, muted text/card 5.2, muted/page 4.7, sidebar text/Charcoal 9.5, sidebar caption/Charcoal 5.9, Charcoal on Sage (active nav) 5.5, Charcoal on all badge tints 6.8–8.5.
The 40–45 / 15–20 / 10–12 … colour-share targets were **not measured** on the finished page (needs a rendered screenshot); the design follows them in intent: light surfaces dominate, Charcoal is limited to sidebar + text, Terracotta appears only on warning elements.

**Shapes:** cards/charts 18px, panels/expanders 16px, buttons/feed rows 12px, native inputs 12px, pills fully rounded, nothing below 8px. Shadows: one 4%-opacity hairline on KPI cards only; no gradients.
**ADHD-friendly:** one section at a time, 4 headline numbers, details behind expanders, no animation of any kind (CSS has none; Plotly transitions are 0; the "Running…" indicator is hidden so refreshes don't flicker), `prefers-reduced-motion` honoured anyway, visible keyboard focus, numbers use tabular figures.
**Responsive:** columns reflow 4→2→1 at ≤1000 px and ≤640 px, no horizontal scroll rules, charts use container width, header wraps.

## 4. Files (paths relative to the project root)
| File | Status | Why |
|---|---|---|
| `dashboard/app.py` | **replace** | new layout, navigation, header, KPI band, pages |
| `dashboard/theme.py` | **new** | palette, derived colours, CSS, HTML helpers, Plotly styling, Streamlit config generator |
| `dashboard/charts.py` | **new** | chart builders (same data/encodings, new look) |
| `dashboard/queries.py` | **replace** | *only addition:* `data_status()` (+ 1 import); every existing function is byte-identical |
| `.streamlit/config.toml` | **new** | native Streamlit theme (generated from `theme.py`) |
| `docker/Dockerfile.dashboard` | **replace** | one added line: `COPY .streamlit /app/.streamlit` (the image previously copied only `dashboard/`) |
| `requirements-dashboard.txt`, `requirements.txt` | **replace** | `streamlit>=1.67,<2`, `plotly>=5.24.1` (features used by the redesign; the old `>=1.40` would break) |
| `scripts/gen_dashboard_theme.py` | **new** | regenerates `.streamlit/config.toml` |
| `tests/test_dashboard.py` (replace), `tests/test_dashboard_theme.py` (new) | tests | |

Unchanged: `docker-compose.yml`, everything under `streaming/`, `spark/`, `ingestion/`, `snowflake/`.

## 5. Run
```
pip install -r requirements-dashboard.txt                 # needs Streamlit >= 1.67
streamlit run dashboard/app.py                            # reads SERVING_DB_PATH (default serving/serving.db)
docker compose --profile streaming up -d --build dashboard   # Docker: rebuild the dashboard image, then http://localhost:8501
```

## 6. Test report (what actually ran)
Environment: Linux sandbox, Python 3.12, Streamlit 1.67.0, Plotly 7.2, PySpark 4.3.0. **All data is synthetic** (real streaming output of the Spark job on generated Olist-shaped data).

| Check | Result |
|---|---|
| Whole project suite `pytest tests` | **96 passed, 1 skipped** (Airflow test, needs its own venv), 0 failed – no regression elsewhere |
| `test_dashboard.py` | 13 passed: KPI values equal the real queries; all 12 chart queries return data; each of the 4 pages renders without exception and shows exactly the charts the data supports; nav active-state follows clicks; header Live/Idle/Waiting/Error; **new rows written to the store appear on the next run**; waiting, empty and unreadable-store states (friendly message, no stack trace); charts handle empty data and a single time window |
| `test_dashboard_theme.py` | 27 passed: exact palette; CSS colours ⊆ palette + derived tints; 13 contrast pairs ≥ 4.5:1; accents never used as text colour; radii by component; no animation/transition/keyframes, reduced-motion + focus rules; no external requests; responsive breakpoints; HTML escaping of untrusted values; feed distinguishes normal/warning/error; config.toml in sync and valid for this Streamlit; **every Streamlit element targeted by the CSS exists in this Streamlit version**; Docker image ships the config; dependency pins |
| Real Streamlit server (`streamlit run`, headless) | started, `/_stcore/health` = ok, page served (HTTP 200), no config/theme warnings in the log |
| Visual check of charts | all 10 charts rendered to images and reviewed ([sheet 1](evidence/dashboard_charts_1.png), [sheet 2](evidence/dashboard_charts_2.png)). Review found and I fixed: single-window time series looked empty; tiny status bars unreadable; long category names; colliding donut labels |
| Against sample real output | header correctly showed *Idle · 20 h ago* for the 20-hour-old sample store; KPIs equal the earlier pipeline run (1,477 orders, R$ 196,297) |

### Not verified – please look at these yourself
* **The assembled page was never seen in a browser.** No browser is available in my environment. Layout, spacing, the sidebar styling, KPI card look, sidebar-to-main balance and the 1000/640 px reflow are implemented and the CSS selectors are verified to exist, but **not visually confirmed**. Only the chart images above are real renders. Expect to possibly adjust small spacing/CSS details after your first look.
* The actual timed auto-refresh in a browser (`run_every`) is unchanged from the original but not exercised; I tested the re-query on rerun.
* Docker image build of the dashboard (config copy and pinned versions are checked statically).
* Tablet/desktop rendering, high-DPI, dark-mode OS settings (the theme is light-only by design).
