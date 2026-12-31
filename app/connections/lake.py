"""The lake: where the tables and files live, and how to open them. Settings come from .env.

Tools: DuckDB runs the SQL; DuckLake keeps the table catalog in Postgres and the data files in S3 (Garage).
"""

from __future__ import annotations

import logging
import os
import re

import duckdb
from pydantic import BaseModel, ConfigDict

log = logging.getLogger(__name__)


class LakeConfig(BaseModel):
    """No endpoint or credential defaults: they only come from the environment."""

    model_config = ConfigDict(frozen=True)

    catalog: str                # after "ducklake:", e.g. "postgres:host=... dbname=ducklake" or a local file path
    data_path: str              # "s3://f1-lake/" or a local directory
    inlining_row_limit: int     # batches up to this many rows stay in the catalog until a flush
    s3_endpoint: str | None     # None = AWS S3
    s3_region: str | None
    s3_key_id: str | None       # None = no S3 secret (local data_path)
    s3_secret: str | None
    s3_use_ssl: bool
    s3_url_style: str           # "path" for Garage, "vhost" for AWS

    @classmethod
    def from_env(cls) -> LakeConfig:
        return cls(
            catalog=os.environ["F1_LAKE_CATALOG"],
            data_path=os.environ["F1_LAKE_DATA_PATH"],
            inlining_row_limit=os.environ.get("F1_LAKE_INLINING_ROW_LIMIT", 5000),  # DuckLake's own default is 10
            s3_endpoint=os.environ.get("F1_S3_ENDPOINT"),
            s3_region=os.environ.get("F1_S3_REGION"),
            s3_key_id=os.environ.get("F1_S3_KEY_ID"),
            s3_secret=os.environ.get("F1_S3_SECRET"),
            s3_use_ssl=os.environ.get("F1_S3_USE_SSL", True),
            s3_url_style=os.environ.get("F1_S3_URL_STYLE", "vhost"),
        )

    def describe(self) -> str:
        """For logs: everything except the S3 secret and the catalog password."""
        catalog = re.sub(r"password=\S+", "password=***", self.catalog)
        return (f"catalog={catalog} data_path={self.data_path} inlining_row_limit={self.inlining_row_limit} "
                f"s3_endpoint={self.s3_endpoint} s3_key_id={self.s3_key_id}")


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def connect(lake_config: LakeConfig) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with the lake attached as `lake`."""
    log.debug("attaching lake: %s", lake_config.describe())
    db = duckdb.connect()
    db.execute("SET TimeZone = 'UTC'")  # partition days follow the session time zone; the lake's days are UTC
    if lake_config.s3_key_id:
        options = {"KEY_ID": lake_config.s3_key_id, "SECRET": lake_config.s3_secret, "REGION": lake_config.s3_region,
                   "ENDPOINT": lake_config.s3_endpoint, "URL_STYLE": lake_config.s3_url_style}
        settings = ", ".join(f"{k} {_quote(v)}" for k, v in options.items() if v is not None)
        db.execute(f"CREATE SECRET lake_s3 (TYPE s3, {settings}, USE_SSL {str(lake_config.s3_use_ssl).lower()})")
    # DuckDB repeats the catalog address in every connection error, also long after ATTACH. A secret is never repeated.
    catalog = lake_config.catalog
    if password := re.search(r"\s*\bpassword=(\S+)", catalog):
        db.execute(f"CREATE SECRET (TYPE postgres, PASSWORD {_quote(password[1])})")
        catalog = catalog.replace(password[0], "")
    db.execute(f"ATTACH {_quote('ducklake:' + catalog)} AS lake "
               f"(DATA_PATH {_quote(lake_config.data_path)}, DATA_INLINING_ROW_LIMIT {lake_config.inlining_row_limit})")
    return db
