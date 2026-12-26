"""Set up the dashboard tool (Metabase): admin login, connection to the lake, one dashboard on gold.

    uv run python -m services.dashboard.metabase_setup

Metabase keeps all of this in its own database, which `make reset` deletes, so this script can rebuild it.
Safe to rerun: it updates what already exists. The SQL behind each chart is in ./sql.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from pathlib import Path

URL = "http://localhost:3000"
LAKE_NAME = "FX lake"
DASHBOARD_NAME = "FX pairs by minute"
SQL = Path(__file__).parent / "sql"
PAIRS = ("AUD/USD", "EUR/USD", "GBP/USD", "USD/JPY", "USD/SGD", "USD/THB")

# (title, SQL file, chart type, chart settings, position on the 24-column grid)
# A text label only renders with "scalar.field" set to its column; without it Metabase shows an error icon.
CHARTS = (
    ("Gold refreshed at (the job ran)", "refreshed_at.sql", "scalar", {"scalar.field": "gold_refreshed_at"},
     {"row": 0, "col": 0, "size_x": 12, "size_y": 3}),
    ("Data through (latest trade minute)", "data_through.sql", "scalar", {"scalar.field": "data_through"},
     {"row": 0, "col": 12, "size_x": 12, "size_y": 3}),
    ("Close and VWAP", "price.sql", "line",
     {"graph.dimensions": ["minute"], "graph.metrics": ["close", "vwap"], "graph.y_axis.auto_range": True,
      "graph.y_axis.unpin_from_zero": True,
      "column_settings": {f'["name","{column}"]': {"decimals": 5} for column in ("close", "vwap")}},
     {"row": 3, "col": 0, "size_x": 24, "size_y": 7}),
    ("Volume (base currency)", "volume.sql", "bar",
     {"graph.dimensions": ["minute"], "graph.metrics": ["volume"]},
     {"row": 10, "col": 0, "size_x": 24, "size_y": 6}),
)


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def lake_connection() -> dict:
    """How Metabase opens the lake. It runs inside Docker, so it uses service names instead of localhost."""
    env = os.environ
    catalog = f"ducklake:postgres:host=postgres port=5432 dbname=ducklake user=f1 password={env['F1_PG_PASSWORD']}"
    init_sql = f"""
        INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres; INSTALL httpfs; LOAD httpfs;
        SET TimeZone = 'UTC';
        CREATE OR REPLACE SECRET lake_s3 (TYPE s3, KEY_ID {_quote(env['F1_S3_KEY_ID'])},
            SECRET {_quote(env['F1_S3_SECRET'])}, REGION {_quote(env['F1_S3_REGION'])},
            ENDPOINT 'garage:3900', URL_STYLE 'path', USE_SSL false);
        ATTACH IF NOT EXISTS {_quote(catalog)} AS lake (READ_ONLY);
        SET search_path = 'lake.main,main';
    """
    # Each pooled connection gets its own in-memory DuckDB and attaches the lake itself. Sharing one database file
    # made connections that open at the same moment block each other, and the dashboard hung.
    return {"database_file": ":memory:", "init_sql": init_sql}


class Metabase:
    def __init__(self) -> None:
        self.session: str | None = None

    def call(self, method: str, path: str, body: dict | None = None) -> dict | list:
        request = urllib.request.Request(f"{URL}/api/{path}", method=method,
                                         data=None if body is None else json.dumps(body).encode(),
                                         headers={"Content-Type": "application/json"})
        if self.session:
            request.add_header("X-Metabase-Session", self.session)
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                return json.loads(response.read() or "null")
        except urllib.error.HTTPError as error:
            # The body can echo the connection details, so keep secrets out of the terminal.
            message = error.read().decode()
            for name in ("F1_PG_PASSWORD", "F1_S3_SECRET", "F1_METABASE_PASSWORD"):
                message = message.replace(os.environ[name], "***")
            raise SystemExit(f"Metabase {method} {path} -> {error.code}: {message[:1000]}") from None


def log_in(metabase: Metabase) -> None:
    """First run creates the admin user; later runs log in as that user."""
    email, password = os.environ["F1_METABASE_EMAIL"], os.environ["F1_METABASE_PASSWORD"]
    properties = metabase.call("GET", "session/properties")
    if properties["has-user-setup"]:
        metabase.session = metabase.call("POST", "session", {"username": email, "password": password})["id"]
    else:
        metabase.session = metabase.call("POST", "setup", {
            "token": properties["setup-token"],
            "user": {"email": email, "password": password, "first_name": "Local", "last_name": "Admin"},
            "prefs": {"site_name": "FX analytics", "allow_tracking": False}})["id"]


def connect_lake(metabase: Metabase) -> int:
    body = {"name": LAKE_NAME, "engine": "duckdb", "details": lake_connection()}
    existing = [db["id"] for db in metabase.call("GET", "database")["data"] if db["name"] == LAKE_NAME]
    if existing:
        return metabase.call("PUT", f"database/{existing[0]}", body)["id"]
    return metabase.call("POST", "database", body)["id"]


def save_chart(metabase: Metabase, database_id: int, title: str, sql_file: str, display: str, settings: dict) -> int:
    query = (SQL / sql_file).read_text()
    tags = {"pair": {"id": "pair", "name": "pair", "display-name": "Pair", "type": "text", "required": True,
                     "default": "EUR/USD"}} if display != "scalar" else {}
    body = {"name": title, "display": display, "visualization_settings": settings,
            "dataset_query": {"type": "native", "database": database_id,
                              "native": {"query": query, "template-tags": tags}}}
    existing = [card["id"] for card in metabase.call("GET", "card") if card["name"] == title]
    if existing:
        return metabase.call("PUT", f"card/{existing[0]}", body)["id"]
    return metabase.call("POST", "card", body)["id"]


def save_dashboard(metabase: Metabase, database_id: int) -> int:
    existing = [board["id"] for board in metabase.call("GET", "dashboard") if board["name"] == DASHBOARD_NAME]
    dashboard_id = existing[0] if existing else metabase.call("POST", "dashboard", {"name": DASHBOARD_NAME})["id"]
    dashcards = []
    for number, (title, sql_file, display, settings, position) in enumerate(CHARTS, start=1):
        card_id = save_chart(metabase, database_id, title, sql_file, display, settings)
        mappings = ([{"parameter_id": "pair", "card_id": card_id, "target": ["variable", ["template-tag", "pair"]]}]
                    if display != "scalar" else [])
        # A negative id tells Metabase this is a new card on the dashboard; the ones left out are removed.
        dashcards.append({"id": -number, "card_id": card_id, "parameter_mappings": mappings, **position})
    metabase.call("PUT", f"dashboard/{dashboard_id}", {
        "dashcards": dashcards,
        "parameters": [{"id": "pair", "name": "Pair", "slug": "pair", "type": "string/=", "sectionId": "string",
                        "default": ["EUR/USD"], "isMultiSelect": False, "values_query_type": "list",
                        "values_source_type": "static-list", "values_source_config": {"values": list(PAIRS)}}]})
    return dashboard_id


def main() -> None:
    metabase = Metabase()
    log_in(metabase)
    database_id = connect_lake(metabase)
    dashboard_id = save_dashboard(metabase, database_id)
    print(f"dashboard ready, refreshes itself every minute: {URL}/dashboard/{dashboard_id}#refresh=60")
    print("log in with F1_METABASE_EMAIL and F1_METABASE_PASSWORD from .env")


if __name__ == "__main__":
    main()
