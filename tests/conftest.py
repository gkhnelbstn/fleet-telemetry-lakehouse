import os
import shutil
import tempfile

import pytest


@pytest.fixture(scope="session")
def spark():
    """A small local Spark session with Delta, in a throwaway warehouse."""
    pytest.importorskip("pyspark")
    if not (os.environ.get("JAVA_HOME") or shutil.which("java")):
        pytest.skip("Spark tests need Java")
    from fleet_lakehouse.config import Settings
    from fleet_lakehouse.spark import get_spark

    root = tempfile.mkdtemp(prefix="lakehouse-test-")
    os.environ["LAKEHOUSE_DATA_DIR"] = root
    os.environ.setdefault("SPARK_DRIVER_MEMORY", "1g")
    session = get_spark(Settings.from_env(), "tests")
    yield session
    session.stop()
    shutil.rmtree(root, ignore_errors=True)
