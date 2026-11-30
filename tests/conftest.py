import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for p in (ROOT, os.path.join(ROOT, "spark"), os.path.join(ROOT, "streaming")):
    if p not in sys.path:
        sys.path.insert(0, p)
os.environ.setdefault("PYTHONHASHSEED", "0")

import pytest


@pytest.fixture(scope="session")
def olist_dir(tmp_path_factory):
    """Synthetic Olist data (raw + cleaned), generated once per test session."""
    from src.sc.datagen import generate
    out = tmp_path_factory.mktemp("Data")
    generate(str(out), n_orders=600, seed=11)
    return str(out)
