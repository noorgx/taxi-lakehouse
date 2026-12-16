import importlib
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@pytest.fixture(scope="session")
def lake(tmp_path_factory):
    root = tmp_path_factory.mktemp("lake")
    os.environ.update(
        LANDING=str(root / "landing"),
        LAKE=str(root / "lake"),
        SHUFFLE_PARTITIONS="4",
        SPARK_DRIVER_MEMORY="2g",
        WAREHOUSE=str(root / "wh"),
    )
    for kind in ("fhvhv", "yellow", "reference"):
        (root / "landing" / kind).mkdir(parents=True)
    import lakehouse.config

    importlib.reload(lakehouse.config)
    for mod in ("lakehouse.bronze", "lakehouse.silver", "lakehouse.gold", "lakehouse.expectations"):
        if mod in sys.modules:
            importlib.reload(sys.modules[mod])
    return root
