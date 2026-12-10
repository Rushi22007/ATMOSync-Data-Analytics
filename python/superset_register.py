"""Idempotently register Superset's read-only AtmoSync data sources.

Connection passwords arrive as JSON on stdin, never as command-line arguments.
This runs from the Superset container and expects a backend connection plus an
optional Snowflake source.
"""

from __future__ import annotations

import json
import re
import sys

from sqlalchemy import text
from sqlalchemy.engine import URL


payload = json.load(sys.stdin)
MARTS = [
    "MART_EXECUTIVE_OVERVIEW",
    "MART_CONTAINER_HEALTH",
    "MART_RISK_INTELLIGENCE",
    "MART_FINANCIAL_ARBITRAGE",
    "MART_FINANCIAL_ARBITRAGE_LATEST",
    "MART_FINANCIAL_ARBITRAGE_BRIDGE",
    "MART_LIVE_MONITORING",
    "MART_COMBINED_LOGISTICS",
]
SNOWFLAKE_VIEWS = [
    "CITY_WEATHER_SUMMARY",
    "COUNTRY_WEATHER_SUMMARY",
    "SHIPMENT_OVERVIEW",
    "SHIPMENT_RISK_SUMMARY",
    "SHIPMENT_ZONE_SUMMARY",
]
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def check_identifier(value: str, label: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Unsafe Snowflake {label} identifier")
    return value


required = {"username", "password", "host", "port", "database"}
missing = required.difference(payload)
if missing:
    raise SystemExit(f"Missing business database fields: {', '.join(sorted(missing))}")

backend_uri = URL.create(
    "postgresql+psycopg2",
    username=payload["username"],
    password=payload["password"],
    host=payload["host"],
    port=int(payload["port"]),
    database=payload["database"],
).render_as_string(hide_password=False)

snowflake_payload = payload.get("snowflake")
if snowflake_payload:
    required_snowflake = {
        "account", "username", "password", "role", "warehouse", "database", "schema"
    }
    missing_snowflake = required_snowflake.difference(snowflake_payload)
    if missing_snowflake:
        raise SystemExit(
            "Missing Snowflake fields: " + ", ".join(sorted(missing_snowflake))
        )
    check_identifier(snowflake_payload["database"], "database")
    check_identifier(snowflake_payload["schema"], "schema")
    for view in SNOWFLAKE_VIEWS:
        check_identifier(view, "view")
    from snowflake.sqlalchemy import URL as SnowflakeURL

    snowflake_uri = str(
        SnowflakeURL(
            account=snowflake_payload["account"],
            user=snowflake_payload["username"],
            password=snowflake_payload["password"],
            role=snowflake_payload["role"],
            warehouse=snowflake_payload["warehouse"],
            database=snowflake_payload["database"],
            schema=snowflake_payload["schema"],
        )
    )

from superset.app import create_app

app = create_app()

with app.app_context():
    from superset.connectors.sqla.models import SqlaTable
    from superset.extensions import db
    from superset.models.core import Database

    def register_database(
        name: str, uri: str, schema: str, tables: list[str]
    ) -> dict[str, list[str]]:
        database = (
            db.session.query(Database)
            .filter_by(database_name=name)
            .one_or_none()
        )
        if database is None and name == "AtmoSync External Data":
            database = (
                db.session.query(Database)
                .filter_by(database_name="AtmoSync Snowflake")
                .one_or_none()
            )
            if database is not None:
                database.database_name = name
        if database is None:
            database = Database(database_name=name, sqlalchemy_uri=uri)

        database.set_sqlalchemy_uri(uri)
        database.expose_in_sqllab = True
        database.allow_dml = False
        database.allow_ctas = False
        database.allow_cvas = False
        db.session.add(database)
        db.session.flush()

        # Check access before updating datasets or committing connection details.
        with database.get_sqla_engine(schema=schema, nullpool=True) as engine:
            with engine.connect() as conn:
                verified_objects = []
                for table in tables:
                    conn.execute(text(f'SELECT 1 FROM "{schema}"."{table}" LIMIT 1'))
                    verified_objects.append(table)

        refresh_existing = name == "AtmoSync IoT Marts"
        for table in tables:
            dataset = (
                db.session.query(SqlaTable)
                .filter_by(database_id=database.id, schema=schema, table_name=table)
                .one_or_none()
            )
            is_new = dataset is None
            if dataset is None:
                dataset = SqlaTable(
                    table_name=table,
                    schema=schema,
                    database=database,
                )
                db.session.add(dataset)
                db.session.flush()
            if is_new or refresh_existing:
                dataset.fetch_metadata()

        return {
            "database": name,
            "datasets": tables,
            "access_check": "passed",
            "verified_objects": verified_objects,
        }

    result = register_database(
        "AtmoSync IoT Marts", backend_uri, "public", MARTS
    )
    sources = [result]

    if snowflake_payload:
        sources.append(
            register_database(
                "AtmoSync External Data",
                snowflake_uri,
                snowflake_payload["schema"],
                SNOWFLAKE_VIEWS,
            )
        )

    db.session.commit()
    print(json.dumps({"sources": sources}, sort_keys=True))
