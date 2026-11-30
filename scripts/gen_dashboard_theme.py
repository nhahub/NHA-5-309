"""Write .streamlit/config.toml from dashboard/theme.py.   python scripts/gen_dashboard_theme.py   (--check: exit 1 if stale)"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from dashboard import theme  # noqa: E402

PATH = os.path.join(ROOT, ".streamlit", "config.toml")
text = theme.streamlit_config()
if "--check" in sys.argv:
    ok = os.path.exists(PATH) and open(PATH, encoding="utf-8").read() == text
    print("config.toml up to date" if ok else "config.toml is stale")
    sys.exit(0 if ok else 1)
os.makedirs(os.path.dirname(PATH), exist_ok=True)
open(PATH, "w", encoding="utf-8", newline="\n").write(text)
print("wrote", os.path.relpath(PATH, ROOT))
