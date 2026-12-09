"""Runtime settings, read from environment variables.

The same code runs in three places, and only these settings change:

* ``local``      recorded HFP files in ./data/landing, Delta on the local disk (CI)
* ``docker``     live HFP via Kafka, Delta tables on S3 (SeaweedFS) via s3a
* ``databricks`` Unity Catalog managed tables: no root path, three-part table names
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

HFP_TOPIC = "hfp.raw"  # Kafka topic the MQTT bridge writes to

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _abs(path: str) -> str:
    """Make a local path absolute; leave URIs such as s3a://bucket alone."""
    if "://" in path:
        return path.rstrip("/")
    return Path(path).expanduser().resolve().as_posix()


@dataclass(frozen=True)
class Settings:
    source: str
    landing_dir: str
    kafka_bootstrap_servers: str
    lakehouse_root: str | None
    checkpoint_root: str
    metastore_dir: str
    catalog: str | None
    s3_endpoint: str | None
    s3_access_key: str | None
    s3_secret_key: str | None

    @classmethod
    def from_env(cls) -> Settings:
        data_dir = os.environ.get("LAKEHOUSE_DATA_DIR", str(PROJECT_ROOT / "data"))
        root = os.environ.get("LAKEHOUSE_ROOT", f"{data_dir}/lakehouse")
        lakehouse_root = _abs(root) if root else None
        default_ckpt = f"{lakehouse_root}/_checkpoints" if lakehouse_root else f"{data_dir}/_ckpt"
        return cls(
            source=os.environ.get("LAKEHOUSE_SOURCE", "files"),
            landing_dir=_abs(os.environ.get("LANDING_DIR", f"{data_dir}/landing")),
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            lakehouse_root=lakehouse_root,
            checkpoint_root=_abs(os.environ.get("CHECKPOINT_ROOT", default_ckpt)),
            metastore_dir=_abs(os.environ.get("METASTORE_DIR", f"{data_dir}/metastore")),
            catalog=os.environ.get("LAKEHOUSE_CATALOG") or None,
            s3_endpoint=os.environ.get("S3_ENDPOINT") or None,
            s3_access_key=os.environ.get("AWS_ACCESS_KEY_ID") or None,
            s3_secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY") or None,
        )

    @property
    def uses_s3(self) -> bool:
        return bool(self.lakehouse_root and self.lakehouse_root.startswith("s3"))

    def table(self, layer: str, name: str) -> str:
        """``bronze.hfp_raw`` locally, ``fleet.bronze.hfp_raw`` in Unity Catalog."""
        return ".".join(p for p in (self.catalog, layer, name) if p)

    def schema(self, layer: str) -> str:
        return ".".join(p for p in (self.catalog, layer) if p)

    def location(self, layer: str, name: str) -> str | None:
        """External table path, or None for managed tables (Unity Catalog)."""
        return f"{self.lakehouse_root}/{layer}/{name}" if self.lakehouse_root else None

    def checkpoint(self, job: str) -> str:
        return f"{self.checkpoint_root}/{job}"
