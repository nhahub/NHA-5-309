"""Power BI artefact consistency checks (the files were not opened in Power BI Desktop - see powerbi/README.md)."""
import json
import os
import re
import subprocess
import sys

from scripts import gen_powerbi_model as G
from src.sc import dwh_model as M

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_generated_files_are_up_to_date():
    r = subprocess.run([sys.executable, "scripts/gen_powerbi_model.py", "--check"], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout


def test_relationships_reference_real_columns_and_every_fact_has_an_active_date_path():
    rels = G.relationships()
    for fact, col, parent, pcol, _ in rels:
        assert col in M.TABLES[fact].col_names and pcol in M.TABLES[parent].col_names
    for f in M.FACT_ORDER:
        active_dates = [r for r in rels if r[0] == f and r[2] == "DIM_DATE" and r[4]]
        assert len(active_dates) == 1, f                      # exactly one active date relationship per fact
        per_dim = {}
        for r in rels:
            if r[0] == f and r[4]:
                per_dim[r[2]] = per_dim.get(r[2], 0) + 1
        assert all(v == 1 for v in per_dim.values()), (f, per_dim)   # no ambiguous active paths
    # no fact-to-fact relationships
    assert not [r for r in rels if r[2] in M.FACT_ORDER]


def test_every_dax_reference_exists_in_the_warehouse_schema():
    names = {m[1] for m in G.MEASURES}
    assert len(names) == len(G.MEASURES)
    for tbl, name, dax, fmt, folder in G.MEASURES:
        assert tbl in M.TABLES
        for t, c in re.findall(r"\b([A-Z_]+)\[([A-Z_]+)\]", dax):
            assert t in M.TABLES and c in M.TABLES[t].col_names, (name, t, c)
        for m in re.findall(r"(?<![A-Z_])\[([^\]]+)\]", re.sub(r"\b[A-Z_]+\[[A-Z_]+\]", "", dax)):
            assert m in names, (name, m)                      # measure-to-measure references resolve
    # USERELATIONSHIP uses must correspond to an existing INACTIVE relationship
    inactive = {(f"{r[0]}[{r[1]}]", f"{r[2]}[{r[3]}]") for r in G.relationships() if not r[4]}
    for _, name, dax, _, _ in G.MEASURES:
        for a, b in re.findall(r"USERELATIONSHIP\(([A-Z_]+\[[A-Z_]+\]),\s*([A-Z_]+\[[A-Z_]+\])\)", dax):
            assert (a, b) in inactive, (name, a, b)


def test_tmdl_tables_and_partitions_match_snowflake_objects():
    for t in M.LOAD_ORDER:
        text = G.table_tmdl(t)
        assert f'Name = "{t}", Kind = "Table"' in text and 'Name = "DWH"' in text
        for c in M.TABLES[t].col_names:
            assert f"column {c}\n" in text
    assert "dataCategory: Time" in G.table_tmdl("DIM_DATE")


def test_json_artifacts_are_valid():
    for f in ("theme.json", "SupplyChainDWH.pbids", "SupplyChain.SemanticModel/definition.pbism"):
        json.load(open(os.path.join(ROOT, "powerbi", f)))
    assert json.load(open(os.path.join(ROOT, "powerbi", "theme.json")))["dataColors"]
