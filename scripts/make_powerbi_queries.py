"""Write one READY-TO-PASTE Power Query (M) file per warehouse table, with the real absolute path inside.

    python scripts\\make_powerbi_queries.py                 # uses exports\\dwh\\latest.json (the newest batch)
    python scripts\\make_powerbi_queries.py <export_dir> [batch_id]

Output: powerbi\\queries\\<TABLE>.m  (11 files).  In Power BI Desktop: Home > New source > Blank query > Advanced editor,
select all, paste the WHOLE content of one file, Done, rename the query to the table name.  No editing of paths needed.
Standard library only.
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = '''let
    Files = Folder.Files("{folder}"),
    Parquets = Table.SelectRows(Files, each Text.EndsWith([Name], ".parquet")),
    Source = Parquet.Document(Parquets{{0}}[Content])
in
    Source
'''


def main(argv) -> int:
    export_dir = os.path.abspath(argv[0] if argv else os.path.join(ROOT, "exports", "dwh"))
    if len(argv) > 1:
        batch = argv[1]
    else:
        try:
            with open(os.path.join(export_dir, "latest.json"), encoding="utf-8") as fh:
                batch = json.load(fh)["batch_id"]
        except OSError:
            print(f"ERROR: {os.path.join(export_dir, 'latest.json')} not found - run the batch first "
                  "(docker compose --profile batch run --rm batch-dwh).")
            return 1
    batch_dir = os.path.join(export_dir, batch)
    tables = sorted(d for d in os.listdir(batch_dir) if d.startswith(("DIM_", "FACT_")) and os.path.isdir(os.path.join(batch_dir, d)))
    if len(tables) != 11:
        print(f"WARNING: expected 11 tables in {batch_dir}, found {len(tables)}: {tables}")
    out = os.path.join(ROOT, "powerbi", "queries")
    os.makedirs(out, exist_ok=True)
    problems = 0
    for t in tables:
        folder = os.path.join(batch_dir, t)
        if not any(f.endswith(".parquet") for f in os.listdir(folder)):
            print(f"WARNING: no .parquet file in {folder}")
            problems += 1
        with open(os.path.join(out, t + ".m"), "w", encoding="utf-8", newline="\r\n") as fh:
            fh.write(TEMPLATE.format(folder=folder))
    print(f"batch {batch}: wrote {len(tables)} files to {out}")
    for t in tables:
        print("  ", t + ".m")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
