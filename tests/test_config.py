from fleet_lakehouse.config import Settings


def test_unity_catalog_names_and_managed_tables(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_CATALOG", "fleet")
    monkeypatch.setenv("LAKEHOUSE_ROOT", "")
    s = Settings.from_env()
    assert s.table("silver", "stop_events") == "fleet.silver.stop_events"
    assert s.location("silver", "stop_events") is None


def test_s3_root(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_CATALOG", raising=False)
    monkeypatch.setenv("LAKEHOUSE_ROOT", "s3a://lakehouse")
    s = Settings.from_env()
    assert s.uses_s3
    assert s.location("bronze", "hfp_raw") == "s3a://lakehouse/bronze/hfp_raw"
    assert s.table("bronze", "hfp_raw") == "bronze.hfp_raw"
