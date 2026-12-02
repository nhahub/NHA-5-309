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


# ---------------------------------------------------------------------------------------------- manual-setup helpers
def _measure_blocks():
    txt = open(os.path.join(ROOT, "powerbi", "measures.dax"), encoding="utf-8").read()
    return [m for m in re.findall(r"^(?!//)(\S.*?) = (.+)$", txt, re.M)]


def test_measures_dax_is_paste_ready_for_new_measure():
    blocks = _measure_blocks()
    assert len(blocks) == len(G.MEASURES)
    names = [n for n, _ in blocks]
    assert names == [m[1] for m in G.MEASURES] and len(set(names)) == len(names)
    for n, expr in blocks:
        assert not re.search(r"[=\[\]<>]", n), n                       # a name containing '=' or brackets breaks "Name = expr"
        assert expr.count("(") == expr.count(")"), n
    # a measure may only reference measures created BEFORE it (the user pastes them in file order)
    for i, (n, expr) in enumerate(blocks):
        refs = set(re.findall(r"(?<![A-Z_])\[([^\]]+)\]", re.sub(r"\b[A-Z_]+\[[A-Z_]+\]", "", expr)))
        assert refs <= set(names[:i]), (n, refs - set(names[:i]))


def test_relationships_checklist_lists_every_relationship():
    doc = open(os.path.join(ROOT, "powerbi", "RELATIONSHIPS.md"), encoding="utf-8").read()
    rels = G.relationships()
    rows = re.findall(r"^\| \d+ \| (\S+) \| (\S+) \| (Yes|No) \|$", doc, re.M)
    assert len(rows) == len(rels) == 24 and sum(r[2] == "No" for r in rows) == 9
    for (fact, col, parent, pcol, active), (a, b, act) in zip(rels, rows):
        assert (a, b, act) == (f"{fact}[{col}]", f"{parent}[{pcol}]", "Yes" if active else "No")


def test_local_parquet_queries_cover_every_table():
    txt = open(os.path.join(ROOT, "powerbi", "local_parquet_queries.pq"), encoding="utf-8").read()
    blocks = dict(re.findall(r"// ===== (\w+) =====\n(.*?)(?=\n// =====|\Z)", txt, re.S))
    assert set(blocks) == {"ExportFolder", *M.LOAD_ORDER}
    for t in M.LOAD_ORDER:
        b = blocks[t]
        assert f'"\\{t}"' in b and "Parquet.Document" in b and b.count("{") == b.count("}") and b.count("let") == 1 and "\nin\n" in b


# ---------------------------------------------------------------------------------------------- first-time-user helpers
def test_start_here_measures_are_a_dependency_safe_subset_of_the_full_list():
    txt = open(os.path.join(ROOT, "powerbi", "measures_start_here.dax"), encoding="utf-8").read()
    blocks = re.findall(r"^(?!//)(\S.*?) = (.+)$", txt, re.M)
    full = {m[1]: m[2] for m in G.MEASURES}
    assert [n for n, _ in blocks] == G.START_HERE and all(full[n] == e for n, e in blocks)
    names = [n for n, _ in blocks]
    for i, (n, e) in enumerate(blocks):
        refs = set(re.findall(r"(?<![A-Z_])\[([^\]]+)\]", re.sub(r"\b[A-Z_]+\[[A-Z_]+\]", "", e)))
        assert refs <= set(names[:i]), n                       # works when only these 9 exist, in this order


def test_make_powerbi_queries_writes_ready_to_paste_files_with_the_real_path(tmp_path, monkeypatch):
    import importlib
    import json
    mod = importlib.import_module("scripts.make_powerbi_queries")
    export = tmp_path / "exports" / "dwh"
    for t in M.LOAD_ORDER:
        d = export / "B1" / t
        d.mkdir(parents=True)
        (d / "part-0.snappy.parquet").write_bytes(b"x")
        (d / ".part-0.snappy.parquet.crc").write_bytes(b"x")
    (export / "latest.json").write_text(json.dumps({"batch_id": "B1"}))
    monkeypatch.setattr(mod, "ROOT", str(tmp_path))
    assert mod.main([str(export)]) == 0
    files = sorted(os.listdir(tmp_path / "powerbi" / "queries"))
    assert files == sorted(t + ".m" for t in M.LOAD_ORDER)
    body = (tmp_path / "powerbi" / "queries" / "FACT_SHIPMENTS.m").read_text()
    assert str(export / "B1" / "FACT_SHIPMENTS") in body and "Parquet.Document" in body and body.count("{") == body.count("}")
    assert mod.main([str(tmp_path / "nowhere")]) == 1                     # clear failure when the batch has not been run
