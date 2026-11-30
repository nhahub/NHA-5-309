"""Render Docs/architecture.png / .svg (matplotlib only, no extra tooling).  python scripts/gen_architecture_diagram.py"""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "Docs")
C = {"src": "#E8EEF9", "kafka": "#FDE9D9", "spark": "#FFF2CC", "store": "#E2F0D9", "dwh": "#DDEBF7", "bi": "#EADCF4", "orch": "#F2F2F2"}

fig, ax = plt.subplots(figsize=(17, 9.6))
ax.set_xlim(0, 170); ax.set_ylim(0, 96); ax.axis("off")


def box(x, y, w, h, title, sub="", kind="src", fs=9.5):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.4", fc=C[kind], ec="#3B3B3B", lw=1.1))
    ax.text(x + w / 2, y + h - 2.3, title, ha="center", va="top", fontsize=fs, fontweight="bold")
    if sub:
        ax.text(x + w / 2, y + h - 6.2, sub, ha="center", va="top", fontsize=7.6, color="#333", linespacing=1.35)


def arrow(x1, y1, x2, y2, label="", dy=1.6, style="-|>"):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle=style, lw=1.5, color="#444"))
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, label, ha="center", fontsize=7.2, color="#222", style="italic")


ax.text(85, 94, "Real-Time Supply Chain Monitoring Platform - end-to-end architecture", ha="center", fontsize=15, fontweight="bold")

# ---------------- Phase A + Pipeline 1 (top)
ax.text(2, 88.5, "PHASE A + PIPELINE 1  -  real-time", fontsize=11, fontweight="bold", color="#9C4A00")
box(2, 66, 20, 18, "Olist CSV", "9 original files\n(raw / cleaned)", "src")
box(30, 66, 24, 18, "CSV -> JSON + Producer", "envelope + original fields\nchronological replay, idempotent\nretries, DLQ routing", "kafka")
box(62, 66, 26, 18, "Kafka (KRaft)", "orders - order_items\norder_payments - order_reviews\ndead_letter", "kafka")
box(96, 72, 26, 12, "Archive consumer", "validate - manual commit\n-> landing JSONL / DLQ", "kafka")
box(96, 52, 36, 16, "Spark Structured Streaming", "explicit schemas - validation/quarantine\ndedupe - windowed aggregations\nstream-static join (customers, products)\ncheckpoints - foreachBatch", "spark")
box(140, 66, 28, 18, "Serving store (SQLite)", "KPI aggregates, idempotent\nupserts per micro-batch", "store")
box(140, 44, 28, 16, "Streamlit dashboard", "orders, revenue, late %,\nquality, pipeline health", "bi")
box(96, 36, 36, 12, "HDFS (history)", "valid events + quarantine (Parquet)\naudit / replay", "store")
arrow(22, 75, 30, 75); arrow(54, 75, 62, 75, "JSON")
arrow(88, 78, 96, 78); arrow(88, 70, 96, 62, "subscribe")
arrow(132, 62, 140, 74, "upsert"); arrow(154, 66, 154, 60, "read")
arrow(114, 52, 114, 48.6)

# ---------------- Pipeline 2 (bottom)
ax.text(16, 31.2, "PIPELINE 2  -  batch + data warehouse", fontsize=11, fontweight="bold", color="#1F4E79")
box(2, 4.5, 22, 17, "HDFS data lake", "/supply-chain/raw\n/cleaned  /analytics\n(Bronze / Silver / Gold)", "store")
box(32, 4.5, 30, 17, "Spark batch", "triage + reject trail - star schema\nsurrogate keys - validation\nincremental slice (watermark)", "spark")
box(70, 4.5, 24, 17, "Staging layer", "validated Parquet on HDFS\n+ export manifest", "store")
box(102, 4.5, 30, 17, "Snowflake", "internal stage -> STAGING.STG_*\nMERGE (hash change detect)\n-> DWH star schema + validation", "dwh")
box(140, 4.5, 28, 17, "Power BI", "semantic model, DAX,\n4 report pages (Import)", "bi")
arrow(24, 13, 32, 13); arrow(62, 13, 70, 13); arrow(94, 13, 102, 13, "PUT/COPY"); arrow(132, 13, 140, 13)
box(32, 24.2, 100, 5.4, "Apache Airflow  -  qa_validate -> build_dwh -> load_snowflake  (+ gold_analytics)   orchestration only, no transformation logic", "", "orch", 8.4)
for x in (47, 82, 117):
    ax.annotate("", xy=(x, 22.4), xytext=(x, 24.0), arrowprops=dict(arrowstyle="-|>", lw=1.1, color="#777", linestyle="dashed"))
arrow(11, 66, 11, 22.6, "", style="-|>")
ax.text(12.2, 45, "same CSVs\nloaded to HDFS", fontsize=7.2, style="italic")

for i, (k, lab) in enumerate([("src", "source"), ("kafka", "messaging"), ("spark", "Spark processing"), ("store", "storage"), ("dwh", "warehouse"), ("bi", "consumption"), ("orch", "orchestration")]):
    ax.add_patch(FancyBboxPatch((2 + i * 22, 0.4), 3, 2, boxstyle="round,pad=0.1", fc=C[k], ec="#3B3B3B"))
    ax.text(6 + i * 22, 1.4, lab, fontsize=8, va="center")

os.makedirs(OUT, exist_ok=True)
for ext in ("png", "svg"):
    fig.savefig(os.path.join(OUT, f"architecture.{ext}"), dpi=130, bbox_inches="tight")
print("wrote Docs/architecture.png/.svg")
