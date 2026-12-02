"""Generate the Power BI semantic model (TMDL) from the dimensional-model registry.

    python scripts/gen_powerbi_model.py           # write powerbi/SupplyChain.SemanticModel + powerbi/measures.dax
    python scripts/gen_powerbi_model.py --check   # exit 1 if stale (used by tests)

Relationships mirror the warehouse foreign keys.  Role-playing dimensions (dates, geography) use ONE active
relationship per fact (purchase date / customer geography); the others are inactive and activated inside measures
with USERELATIONSHIP.  DIM_CUSTOMER/DIM_SELLER -> DIM_GEOGRAPHY are not modelled as relationships on purpose
(they would create ambiguous filter paths); the fact tables carry the geography keys directly.
"""
from __future__ import annotations

import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from src.sc import dwh_model as M  # noqa: E402

OUT = os.path.join(ROOT, "powerbi", "SupplyChain.SemanticModel")
TYPES = {"NUMBER(19,0)": "int64", "NUMBER(10,0)": "int64", "NUMBER(1,0)": "int64", "NUMBER(12,2)": "decimal",
         "FLOAT": "double", "TIMESTAMP_NTZ": "dateTime", "DATE": "dateTime", "BOOLEAN": "boolean"}
ACTIVE = {  # (fact, fk column) that is the ACTIVE relationship; every other date/geography FK is inactive
    ("FACT_SHIPMENTS", "PURCHASE_DATE_KEY"), ("FACT_ORDER_ITEMS", "PURCHASE_DATE_KEY"), ("FACT_PAYMENTS", "PURCHASE_DATE_KEY"),
    ("FACT_REVIEWS", "CREATION_DATE_KEY"), ("FACT_SHIPMENTS", "CUSTOMER_GEOGRAPHY_KEY"), ("FACT_ORDER_ITEMS", "CUSTOMER_GEOGRAPHY_KEY")}
SKIP_REL = {("FACT_ORDER_ITEMS", "SHIPMENT_KEY"), ("FACT_PAYMENTS", "SHIPMENT_KEY"), ("FACT_REVIEWS", "SHIPMENT_KEY"),
            ("DIM_CUSTOMER", "GEOGRAPHY_KEY"), ("DIM_SELLER", "GEOGRAPHY_KEY")}   # avoid fact-to-fact / ambiguous paths

# (table, name, DAX, format, folder)
MEASURES = [
    ("FACT_ORDER_ITEMS", "Revenue", "SUM(FACT_ORDER_ITEMS[PRICE])", "#,0.00", "Sales"),
    ("FACT_ORDER_ITEMS", "Freight", "SUM(FACT_ORDER_ITEMS[FREIGHT_VALUE])", "#,0.00", "Sales"),
    ("FACT_ORDER_ITEMS", "GMV", "SUM(FACT_ORDER_ITEMS[ITEM_TOTAL])", "#,0.00", "Sales"),
    ("FACT_ORDER_ITEMS", "Items Sold", "COUNTROWS(FACT_ORDER_ITEMS)", "#,0", "Sales"),
    ("FACT_ORDER_ITEMS", "Revenue PM", "CALCULATE([Revenue], DATEADD(DIM_DATE[FULL_DATE], -1, MONTH))", "#,0.00", "Sales"),
    ("FACT_ORDER_ITEMS", "Revenue MoM %", "DIVIDE([Revenue] - [Revenue PM], [Revenue PM])", "0.0%", "Sales"),
    ("FACT_ORDER_ITEMS", "Revenue YTD", "TOTALYTD([Revenue], DIM_DATE[FULL_DATE])", "#,0.00", "Sales"),
    ("FACT_ORDER_ITEMS", "Revenue by Delivery Date",
     "CALCULATE([Revenue], USERELATIONSHIP(FACT_ORDER_ITEMS[DELIVERED_DATE_KEY], DIM_DATE[DATE_KEY]))", "#,0.00", "Sales"),
    ("FACT_ORDER_ITEMS", "Revenue by Seller State",
     "CALCULATE([Revenue], USERELATIONSHIP(FACT_ORDER_ITEMS[SELLER_GEOGRAPHY_KEY], DIM_GEOGRAPHY[GEOGRAPHY_KEY]))", "#,0.00", "Sales"),
    ("FACT_ORDER_ITEMS", "Avg Item Price", "AVERAGE(FACT_ORDER_ITEMS[PRICE])", "#,0.00", "Sales"),
    ("FACT_SHIPMENTS", "Orders", "COUNTROWS(FACT_SHIPMENTS)", "#,0", "Orders"),
    ("FACT_SHIPMENTS", "Orders with Items", "CALCULATE(COUNTROWS(FACT_SHIPMENTS), FACT_SHIPMENTS[ITEM_COUNT] > 0)", "#,0", "Orders"),
    ("FACT_SHIPMENTS", "Avg Order Value", "DIVIDE(SUM(FACT_SHIPMENTS[ORDER_TOTAL]), [Orders with Items])", "#,0.00", "Orders"),
    ("FACT_SHIPMENTS", "Cancellation Rate",
     'DIVIDE(CALCULATE(COUNTROWS(FACT_SHIPMENTS), DIM_ORDER_STATUS[ORDER_STATUS] = "canceled"), COUNTROWS(FACT_SHIPMENTS))', "0.0%", "Orders"),
    ("FACT_SHIPMENTS", "Delivered Orders", "SUM(FACT_SHIPMENTS[IS_DELIVERED])", "#,0", "Delivery"),
    ("FACT_SHIPMENTS", "Late Orders", "SUM(FACT_SHIPMENTS[IS_LATE])", "#,0", "Delivery"),
    ("FACT_SHIPMENTS", "Late Delivery %", "DIVIDE([Late Orders], [Delivered Orders])", "0.0%", "Delivery"),
    ("FACT_SHIPMENTS", "On-Time Delivery %", "1 - [Late Delivery %]", "0.0%", "Delivery"),
    ("FACT_SHIPMENTS", "Avg Delivery Days", "AVERAGE(FACT_SHIPMENTS[DELIVERY_DAYS])", "0.0", "Delivery"),
    ("FACT_SHIPMENTS", "Avg Delay Days (late orders)", "CALCULATE(AVERAGE(FACT_SHIPMENTS[DELAY_DAYS]), FACT_SHIPMENTS[IS_LATE] = 1)", "0.0", "Delivery"),
    ("FACT_SHIPMENTS", "Avg Approval Hours", "AVERAGE(FACT_SHIPMENTS[APPROVAL_HOURS])", "0.0", "Delivery"),
    ("FACT_SHIPMENTS", "Avg Transit Days", "AVERAGE(FACT_SHIPMENTS[TRANSIT_DAYS])", "0.0", "Delivery"),
    ("FACT_PAYMENTS", "Payment Value", "SUM(FACT_PAYMENTS[PAYMENT_VALUE])", "#,0.00", "Payments"),
    ("FACT_PAYMENTS", "Avg Installments", "AVERAGE(FACT_PAYMENTS[INSTALLMENTS])", "0.0", "Payments"),
    ("FACT_REVIEWS", "Avg Review Score", "AVERAGE(FACT_REVIEWS[REVIEW_SCORE])", "0.00", "Customer"),
    ("FACT_REVIEWS", "Reviews", "COUNTROWS(FACT_REVIEWS)", "#,0", "Customer"),
    ("FACT_REVIEWS", "Detractor % (score 1-2)", "DIVIDE(CALCULATE(COUNTROWS(FACT_REVIEWS), FACT_REVIEWS[REVIEW_SCORE] <= 2), COUNTROWS(FACT_REVIEWS))", "0.0%", "Customer"),
]
HIDDEN_SUFFIX = ("_KEY", "ROW_HASH", "BATCH_ID")


def relationships():
    out = []
    for name in M.LOAD_ORDER:
        for col, parent, pcol in M.TABLES[name].fks:
            if (name, col) in SKIP_REL:
                continue
            is_date_or_geo = parent in ("DIM_DATE", "DIM_GEOGRAPHY")
            active = (not is_date_or_geo) or (name, col) in ACTIVE
            out.append((name, col, parent, pcol, active))
    return out


def _col(c) -> str:
    n = c.name
    lines = [f"\tcolumn {n}", f"\t\tdataType: {TYPES.get(c.sf_type, 'string')}"]
    if n.endswith(HIDDEN_SUFFIX) or n in ("ROW_HASH", "BATCH_ID"):
        lines.append("\t\tisHidden")
    lines.append(f"\t\tsourceColumn: {n}")
    lines.append("\t\tsummarizeBy: none")
    if n in ("MONTH_NAME",):
        lines.append("\t\tsortByColumn: MONTH_NUM")
    if n == "DAY_NAME":
        lines.append("\t\tsortByColumn: DAY_OF_WEEK")
    if n == "FULL_DATE":
        lines += ["\t\tisKey", "\t\tformatString: dd/MM/yyyy"]
    return "\n".join(lines)


def table_tmdl(name: str) -> str:
    T = M.TABLES[name]
    s = [f"table {name}"]
    if name == "DIM_DATE":
        s.append("\tdataCategory: Time")
    s.append(f"\tdescription: \"{T.grain}\"\n")
    for tbl, mname, dax, fmt, folder in MEASURES:
        if tbl == name:
            s.append(f"\tmeasure '{mname}' = {dax}\n\t\tformatString: {fmt}\n\t\tdisplayFolder: {folder}\n")
    s += [_col(c) + "\n" for c in T.columns]
    s.append(f"""\tpartition {name} = m
\t\tmode: import
\t\tsource =
\t\t\t\tlet
\t\t\t\t    Source = Snowflake.Databases(SnowflakeServer, SnowflakeWarehouse),
\t\t\t\t    Db = Source{{[Name = SnowflakeDatabase, Kind = "Database"]}}[Data],
\t\t\t\t    Sch = Db{{[Name = "DWH", Kind = "Schema"]}}[Data],
\t\t\t\t    Tbl = Sch{{[Name = "{name}", Kind = "Table"]}}[Data]
\t\t\t\tin
\t\t\t\t    Tbl
""")
    return "\n".join(s)


def files() -> dict:
    f = {
        "definition.pbism": '{\n  "version": "4.0",\n  "settings": {}\n}\n',
        "definition/model.tmdl": "model Model\n\tculture: en-US\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n\tdiscourageImplicitMeasures\n\n"
                                 + "".join(f"ref table {t}\n" for t in M.LOAD_ORDER) + "\nref expression SnowflakeServer\nref expression SnowflakeWarehouse\nref expression SnowflakeDatabase\n",
        "definition/expressions.tmdl": "\n".join(
            f'expression {n} = "{v}" meta [IsParameterQuery = true, Type = "Text", IsParameterQueryRequired = true]\n'
            for n, v in (("SnowflakeServer", "YOUR_ACCOUNT.snowflakecomputing.com"), ("SnowflakeWarehouse", "SUPPLY_CHAIN_WH"),
                         ("SnowflakeDatabase", "SUPPLY_CHAIN_DWH"))),
    }
    rel = []
    for fact, col, parent, pcol, active in relationships():
        rel.append(f"relationship {fact}_{col}_to_{parent}\n" + ("" if active else "\tisActive: false\n")
                   + f"\tfromColumn: {fact}.{col}\n\ttoColumn: {parent}.{pcol}\n")
    f["definition/relationships.tmdl"] = "\n".join(rel)
    for t in M.LOAD_ORDER:
        f[f"definition/tables/{t}.tmdl"] = table_tmdl(t)
    return f


def dax_doc() -> str:
    """Paste-ready for Power BI: Modeling > New measure, then paste ONE block (the line `Name = expression`)."""
    s = ("// GENERATED by scripts/gen_powerbi_model.py - the same measures are embedded in the semantic model.\n"
         "// In Power BI Desktop: select the table named in each header, Modeling > New measure, paste the block below it.\n"
         "// Create them in order (later measures reference earlier ones). Set the format shown in the header.\n\n")
    for tbl, name, dax, fmt, folder in MEASURES:
        s += f"// ---- table: {tbl} | folder: {folder} | format: {fmt}\n{name} = {dax}\n\n"
    return s


START_HERE = ["Revenue", "Orders", "Orders with Items", "Avg Order Value", "Delivered Orders", "Late Orders",
              "Late Delivery %", "On-Time Delivery %", "Avg Review Score"]


def dax_start_here() -> str:
    """The 9 measures behind the first report page (subset of measures.dax, same order, dependencies satisfied)."""
    s = ("// GENERATED. The 9 measures for the first page. Create them in THIS order.\n"
         "// For each block: click the table named in the header (right pane 'Data'), Home > New measure,\n"
         "// paste ONLY the line 'Name = formula', press Enter.\n\n")
    for tbl, name, dax, fmt, folder in MEASURES:
        if name in START_HERE:
            s += f"// ---- table: {tbl} | format: {fmt}\n{name} = {dax}\n\n"
    return s


def relationships_doc() -> str:
    s = ["# Power BI relationships checklist", "",
         "_Generated by `scripts/gen_powerbi_model.py` from the warehouse model. In Model view: drag the FROM column onto the TO column "
         "(or Manage relationships > New). Cardinality **Many to one**, cross-filter direction **Single**. "
         "For rows marked *No*, untick **Make this relationship active**._", "",
         "| # | From (many) | To (one) | Active |", "|---|---|---|---|"]
    for i, (fact, col, parent, pcol, active) in enumerate(relationships(), 1):
        s.append(f"| {i} | {fact}[{col}] | {parent}[{pcol}] | {'Yes' if active else 'No'} |")
    s += ["", "Then: select DIM_DATE > Table tools > **Mark as date table** (column FULL_DATE); "
          "select DIM_DATE[MONTH_NAME] > Column tools > **Sort by column** > MONTH_NUM, and DAY_NAME sorted by DAY_OF_WEEK.",
          "Hide the technical columns (all `*_KEY`, ROW_HASH, BATCH_ID, LOADED_AT, UPDATED_AT) from Report view.", ""]
    return "\n".join(s)


def parquet_queries() -> str:
    """Power Query (M) that loads the Spark batch output (Parquet) directly - no Snowflake needed."""
    head = ("// GENERATED by scripts/gen_powerbi_model.py. NOT tested in Power BI Desktop.\n"
            "// Use when Snowflake is not loaded yet: reads exports\\dwh\\<batch_id>\\<TABLE>\\*.parquet produced by dwh_build.py.\n"
            "//\n// 1) Home > Get data > Blank query > Advanced Editor, paste the 'ExportFolder' block, name the query ExportFolder.\n"
            "//    Edit the path to your latest batch folder (the one containing DIM_DATE, FACT_SHIPMENTS ...).\n"
            "// 2) For each table below: Get data > Blank query > Advanced Editor > paste the block > rename the query to the TABLE name\n"
            "//    (the names must match exactly: the DAX measures refer to them).\n\n"
            "// ===== ExportFolder =====\n"
            "\"D:\\Real-Time-Supply-Chain-Monitoring-Platform\\exports\\dwh\\REPLACE_WITH_BATCH_ID\"\n\n")
    body = ""
    for t in M.LOAD_ORDER:
        body += (f"// ===== {t} =====\nlet\n    Files = Folder.Files(ExportFolder & \"\\{t}\"),\n"
                 f"    Parquets = Table.SelectRows(Files, each Text.EndsWith([Name], \".parquet\")),\n"
                 f"    Source = Parquet.Document(Parquets{{0}}[Content])\nin\n    Source\n\n")
    return head + body


def main(argv=None) -> int:
    check = "--check" in (argv if argv is not None else sys.argv[1:])
    targets = {os.path.join(OUT, k): v for k, v in files().items()}
    targets[os.path.join(ROOT, "powerbi", "measures.dax")] = dax_doc()
    targets[os.path.join(ROOT, "powerbi", "RELATIONSHIPS.md")] = relationships_doc()
    targets[os.path.join(ROOT, "powerbi", "measures_start_here.dax")] = dax_start_here()
    targets[os.path.join(ROOT, "powerbi", "local_parquet_queries.pq")] = parquet_queries()
    stale = []
    for path, text in targets.items():
        if check:
            if not os.path.exists(path) or open(path, encoding="utf-8").read() != text:
                stale.append(os.path.relpath(path, ROOT))
        else:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8", newline="\n") as fh:
                fh.write(text)
    if check:
        print("stale: " + ", ".join(stale) if stale else "powerbi model files are up to date")
        return 1 if stale else 0
    print(f"wrote {len(targets)} files under powerbi/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
