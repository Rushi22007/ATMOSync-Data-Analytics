"""Create/update the AtmoSync Superset dashboards from registered marts.

Run inside the Superset container. The script is idempotent: charts are keyed
by title and dashboards by slug, so rerunning it updates the same objects.
"""

from __future__ import annotations

import json
import os
import uuid
from copy import deepcopy

from sqlalchemy import text

from superset.app import create_app


app = create_app()


with app.app_context():
    from superset.connectors.sqla.models import SqlaTable
    from superset.extensions import db
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    database = db.session.query(Database).filter_by(database_name="AtmoSync IoT Marts").one()
    datasets = {
        row.table_name: row
        for row in db.session.query(SqlaTable)
        .filter(SqlaTable.database_id == database.id)
        .all()
    }

    required_datasets = {
        "MART_EXECUTIVE_OVERVIEW",
        "MART_CONTAINER_HEALTH",
        "MART_RISK_INTELLIGENCE",
        "MART_FINANCIAL_ARBITRAGE_LATEST",
        "MART_FINANCIAL_ARBITRAGE_BRIDGE",
        "MART_LIVE_MONITORING",
        "MART_COMBINED_LOGISTICS",
    }
    missing = required_datasets.difference(datasets)
    if missing:
        raise RuntimeError(f"Missing registered datasets: {', '.join(sorted(missing))}")

    external_database = (
        db.session.query(Database)
        .filter_by(database_name="AtmoSync External Data")
        .one_or_none()
    )
    if external_database is None:
        external_database = (
            db.session.query(Database)
            .filter_by(database_name="AtmoSync Snowflake")
            .one_or_none()
        )
        if external_database is not None:
            external_database.database_name = "AtmoSync External Data"
            db.session.flush()
    if external_database is None:
        raise RuntimeError("AtmoSync External Data is not registered in Superset")
    external_view_names = {
        "CITY_WEATHER_SUMMARY",
        "COUNTRY_WEATHER_SUMMARY",
        "SHIPMENT_OVERVIEW",
        "SHIPMENT_RISK_SUMMARY",
        "SHIPMENT_ZONE_SUMMARY",
    }
    external_datasets = {
        row.table_name: row
        for row in db.session.query(SqlaTable)
        .filter(SqlaTable.database_id == external_database.id)
        .all()
    }
    missing_external = external_view_names.difference(external_datasets)
    if missing_external:
        raise RuntimeError(
            "Missing registered external views: "
            + ", ".join(sorted(missing_external))
        )

    # Fail before creating charts if a registered mart is unreachable.
    with database.get_sqla_engine(schema="public", nullpool=True) as engine:
        with engine.connect() as connection:
            for name in sorted(required_datasets):
                connection.execute(text(f'SELECT 1 FROM public."{name}" LIMIT 1'))
            currencies = [
                row[0]
                for row in connection.execute(
                    text(
                        'SELECT DISTINCT currency '
                        'FROM public."MART_FINANCIAL_ARBITRAGE_LATEST" '
                        'WHERE currency IS NOT NULL ORDER BY currency'
                    )
                )
            ]

    external_schema = next(iter(external_datasets.values())).schema or "ANALYTICS"
    with external_database.get_sqla_engine(
        schema=external_schema, nullpool=True
    ) as engine:
        with engine.connect() as connection:
            for name in sorted(external_view_names):
                connection.execute(
                    text(f'SELECT 1 FROM "{external_schema}"."{name}" LIMIT 1')
                )

    # Existing registrations may predate external metadata introspection or have
    # been created without cached columns. Refresh before generating chart forms.
    for dataset in external_datasets.values():
        if not dataset.columns:
            dataset.fetch_metadata()
    db.session.flush()

    def register_virtual_dataset(name: str, description: str, sql: str) -> SqlaTable:
        """Create/update a read-only external SQL dataset used to reshape wide summaries."""
        dataset = (
            db.session.query(SqlaTable)
            .filter_by(
                database_id=external_database.id,
                schema=external_schema,
                table_name=name,
            )
            .one_or_none()
        )
        is_new = dataset is None
        if is_new:
            dataset = SqlaTable(
                table_name=name,
                schema=external_schema,
                database=external_database,
            )
        dataset.is_sqllab_view = True
        dataset.sql = sql
        dataset.description = description
        db.session.add(dataset)
        db.session.flush()
        if is_new or not dataset.columns:
            dataset.fetch_metadata()
        db.session.flush()
        return dataset

    risk_bands_sql = f"""
SELECT
    CASE
        WHEN risk_level IS NULL THEN 'Unscored / fail-safe'
        ELSE 'Risk level ' || TO_VARCHAR(risk_level)
    END AS risk_band,
    risk_level,
    total_records,
    percentage,
    fail_safe_count,
    guardrail_count
FROM {external_schema}.SHIPMENT_RISK_SUMMARY
""".strip()
    risk_bands = register_virtual_dataset(
        "VIZ_SHIPMENT_RISK_BANDS",
        "Risk summary with a readable label for the unscored fail-safe group.",
        risk_bands_sql,
    )

    zone_rows = [
        ("Front", "Top", "front_top_avg"),
        ("Front", "Middle", "front_middle_avg"),
        ("Front", "Bottom", "front_bottom_avg"),
        ("Middle", "Top", "middle_top_avg"),
        ("Middle", "Middle", "middle_middle_avg"),
        ("Middle", "Bottom", "middle_bottom_avg"),
        ("Rear", "Top", "rear_top_avg"),
        ("Rear", "Middle", "rear_middle_avg"),
        ("Rear", "Bottom", "rear_bottom_avg"),
    ]
    zone_readings_sql = "\nUNION ALL\n".join(
        f"SELECT '{zone}' AS zone, '{position}' AS position, {field} AS avg_reading "
        f"FROM {external_schema}.SHIPMENT_ZONE_SUMMARY"
        for zone, position, field in zone_rows
    )
    zone_readings = register_virtual_dataset(
        "VIZ_SHIPMENT_ZONE_READINGS",
        "Unpivots the nine position averages for a three-by-three zone heatmap.",
        zone_readings_sql,
    )

    overview_signals = [
        ("Total records", "total_records"),
        ("Trainable records", "trainable_records"),
        ("Incomplete records", "incomplete_records"),
        ("Fail-safe records", "fail_safe_records"),
        ("Guardrail records", "guardrail_records"),
    ]
    overview_signals_sql = "\nUNION ALL\n".join(
        f"SELECT '{label}' AS quality_signal, {field} AS record_count "
        f"FROM {external_schema}.SHIPMENT_OVERVIEW"
        for label, field in overview_signals
    )
    overview_quality = register_virtual_dataset(
        "VIZ_SHIPMENT_RECORD_SIGNALS",
        "Reshapes the shipment overview's quality counters. Counters are signals and may overlap; they are not mutually exclusive parts of total records.",
        overview_signals_sql,
    )

    overview_positions = [
        ("Front · Top", "avg_front_top"),
        ("Front · Middle", "avg_front_middle"),
        ("Middle · Top", "avg_middle_top"),
        ("Middle · Middle", "avg_middle_middle"),
        ("Rear · Top", "avg_rear_top"),
        ("Rear · Middle", "avg_rear_middle"),
    ]
    overview_positions_sql = "\nUNION ALL\n".join(
        f"SELECT '{label}' AS position, {field} AS avg_reading "
        f"FROM {external_schema}.SHIPMENT_OVERVIEW"
        for label, field in overview_positions
    )
    overview_position_profile = register_virtual_dataset(
        "VIZ_SHIPMENT_POSITION_PROFILE",
        "Reshapes six position averages from SHIPMENT_OVERVIEW. Measurement units are not defined by the source view.",
        overview_positions_sql,
    )

    datasets.update(external_datasets)
    datasets.update(
        {
            risk_bands.table_name: risk_bands,
            zone_readings.table_name: zone_readings,
            overview_quality.table_name: overview_quality,
            overview_position_profile.table_name: overview_position_profile,
        }
    )

    def resolve_column_name(dataset: SqlaTable, name: str) -> str:
        column = next(
            (
                item
                for item in dataset.columns
                if item.column_name.casefold() == name.casefold()
            ),
            None,
        )
        if column is None:
            raise RuntimeError(f"{dataset.table_name} does not have column {name}")
        return column.column_name

    def column_meta(dataset: SqlaTable, name: str) -> dict:
        name = resolve_column_name(dataset, name)
        column = next(item for item in dataset.columns if item.column_name == name)
        generic = getattr(column.type_generic, "value", column.type_generic)
        return {
            "advanced_data_type": column.advanced_data_type,
            "certification_details": column.certification_details,
            "certified_by": column.certified_by,
            "column_name": column.column_name,
            "description": column.description,
            "expression": column.expression,
            "filterable": bool(column.filterable),
            "groupby": bool(column.groupby),
            "id": int(column.id),
            "is_certified": bool(column.is_certified),
            "is_dttm": bool(column.is_dttm),
            "python_date_format": column.python_date_format,
            "type": column.type,
            "type_generic": generic,
            "uuid": str(column.uuid),
            "verbose_name": column.verbose_name,
            "warning_markdown": column.warning_markdown,
        }

    def metric(dataset_name: str, field: str, aggregate: str, label: str) -> dict:
        return {
            "expressionType": "SIMPLE",
            "column": column_meta(datasets[dataset_name], field),
            "aggregate": aggregate,
            "sqlExpression": None,
            "datasourceWarning": False,
            "hasCustomLabel": True,
            "label": label,
            "optionName": f"metric_{uuid.uuid4().hex[:16]}",
        }

    def ensure_bubble_metric(dataset_name: str, field: str) -> str:
        """Bubble v2 maps its numeric axes to saved metric names, not raw columns."""
        from superset.connectors.sqla.models import SqlMetric

        dataset = datasets[dataset_name]
        column_name = resolve_column_name(dataset, field)
        metric_name = f"ATMO_AVG_{column_name.upper()}"
        saved_metric = (
            db.session.query(SqlMetric)
            .filter_by(table_id=dataset.id, metric_name=metric_name)
            .one_or_none()
        )
        if saved_metric is None:
            saved_metric = SqlMetric(
                metric_name=metric_name,
                expression=f'AVG("{column_name}")',
                table=dataset,
                description=f"Average {column_name} for bubble chart positioning.",
            )
            db.session.add(saved_metric)
            db.session.flush()
        return metric_name

    def currency_filter(code: str) -> list[dict]:
        return [
            {
                "clause": "WHERE",
                "subject": "currency",
                "operator": "==",
                "comparator": code,
                "expressionType": "SIMPLE",
                "filterOptionName": f"currency_{uuid.uuid4().hex[:12]}",
            }
        ]

    def historical_observation_filter() -> list[dict]:
        return [{
            "clause": "WHERE",
            "subject": "record_type",
            "operator": "==",
            "comparator": "Historical observation",
            "expressionType": "SIMPLE",
            "filterOptionName": f"historical_rows_{uuid.uuid4().hex[:12]}",
        }]

    # Start from project-owned form defaults. A clean Superset metadata database
    # has no sample charts to copy as templates.
    big_template = {
        "adhoc_filters": [],
        "extra_form_data": {},
        "show_metric_name": False,
        "y_axis_format": "SMART_NUMBER",
    }
    bar_template = {
        "adhoc_filters": [],
        "extra_form_data": {},
        "groupby": [],
        "metrics": [],
        "order_desc": True,
        "row_limit": 1000,
        "show_legend": False,
        "time_range": "No filter",
    }
    table_template = {
        "adhoc_filters": [],
        "all_columns": [],
        "extra_form_data": {},
        "groupby": [],
        "metrics": [],
        "query_mode": "raw",
        "row_limit": 500,
    }

    dashboard_specs = {
        "executive": {
            "title": "AtmoSync | Executive Overview",
            "slug": "atmosync-executive-overview",
        "description": "Fleet health, container risk, alert volume and currency-aware financial exposure, combined with historical logistics observations.",
        },
        "health": {
            "title": "AtmoSync | Container Health Analytics",
            "slug": "atmosync-container-health-analytics",
        "description": "Current and historical temperature, humidity, vibration and sensor exception analysis.",
        },
        "risk": {
            "title": "AtmoSync | Risk Intelligence",
            "slug": "atmosync-risk-intelligence",
        "description": "Configured sensor risk classification with separately identified historical shipment delay indicators.",
        },
        "finance": {
            "title": "AtmoSync | Financial Arbitrage",
            "slug": "atmosync-financial-arbitrage",
        "description": "Current price-based opportunity estimates by currency plus historical transaction amounts in source units.",
        },
        "live": {
            "title": "AtmoSync | Live Container Monitoring",
            "slug": "atmosync-live-container-monitoring",
        "description": "Current container locations and sensor state with route details; historical observations remain identified separately.",
        },
        "insights": {
            "title": "AtmoSync | Weather & Shipment Insights",
            "slug": "atmosync-weather-shipment-insights",
            "description": "City and country weather coverage with shipment quality, risk and zone summaries.",
        },
    }

    specs: list[dict] = []

    def add_spec(
        dashboard: str,
        name: str,
        dataset_name: str,
        viz_type: str,
        form_data: dict,
        row: int,
        width: int,
        description: str | None = None,
        legacy_names: tuple[str, ...] = (),
    ) -> None:
        dataset = datasets[dataset_name]
        for key in (
            "x_axis",
            "y_axis",
            "entity",
            "series",
            "source",
            "target",
        ):
            if isinstance(form_data.get(key), str):
                form_data[key] = resolve_column_name(dataset, form_data[key])
        if viz_type != "bubble_v2":
            for key in ("x", "y", "size"):
                if isinstance(form_data.get(key), str):
                    form_data[key] = resolve_column_name(dataset, form_data[key])
        for key in ("groupby", "all_columns"):
            if isinstance(form_data.get(key), list):
                form_data[key] = [
                    resolve_column_name(dataset, name)
                    for name in form_data[key]
                ]
        for item in form_data.get("adhoc_filters", []):
            subject = item.get("subject")
            if isinstance(subject, str):
                item["subject"] = resolve_column_name(dataset, subject)
        form_data["datasource"] = f'{datasets[dataset_name].id}__table'
        form_data["viz_type"] = viz_type
        specs.append(
            {
                "dashboard": dashboard,
                "name": name,
                "dataset": dataset_name,
                "viz_type": viz_type,
                "form_data": form_data,
                "row": row,
                "width": width,
                "description": description or f"{name.split('|', 1)[-1].strip()} · source: {dataset_name}.",
                "legacy_names": legacy_names,
            }
        )

    def add_big_number(
        dashboard: str,
        name: str,
        dataset_name: str,
        field: str,
        aggregate: str,
        label: str,
        row: int,
        width: int = 3,
        filters: list[dict] | None = None,
        number_format: str = "SMART_NUMBER",
    ) -> None:
        form = deepcopy(big_template)
        form.update(
            {
                "metric": metric(dataset_name, field, aggregate, label),
                "adhoc_filters": filters or [],
                "y_axis_format": number_format,
                "show_metric_name": False,
                "extra_form_data": {},
            }
        )
        add_spec(dashboard, name, dataset_name, "big_number_total", form, row, width)

    def add_bar(
        dashboard: str,
        name: str,
        dataset_name: str,
        dimension: str,
        metrics: list[dict],
        row: int,
        width: int = 6,
        filters: list[dict] | None = None,
        horizontal: bool = True,
        description: str | None = None,
    ) -> None:
        form = deepcopy(bar_template)
        form.update(
            {
                "x_axis": dimension,
                "xAxisForceCategorical": True,
                "metrics": metrics,
                "groupby": [],
                "adhoc_filters": filters or [],
                "row_limit": 1000,
                "order_desc": True,
                "orientation": "horizontal" if horizontal else "vertical",
                "color_scheme": "supersetColors",
                "show_legend": len(metrics) > 1,
                "extra_form_data": {},
                "time_range": "No filter",
            }
        )
        add_spec(
            dashboard,
            name,
            dataset_name,
            "echarts_timeseries_bar",
            form,
            row,
            width,
            description,
        )

    def add_line(
        dashboard: str,
        name: str,
        dataset_name: str,
        time_column: str,
        metrics: list[dict],
        row: int,
        width: int = 6,
        time_range: str = "Last 30 days",
        series_by: list[str] | None = None,
        filters: list[dict] | None = None,
    ) -> None:
        form = deepcopy(bar_template)
        form.update(
            {
                "viz_type": "echarts_timeseries_line",
                "x_axis": time_column,
                "xAxisForceCategorical": False,
                "time_grain_sqla": "P1D",
                "metrics": metrics,
                "groupby": series_by or [],
                "adhoc_filters": filters or [],
                "row_limit": 5000,
                "order_desc": False,
                "color_scheme": "supersetColors",
                "show_legend": len(metrics) > 1 or bool(series_by),
                "extra_form_data": {},
                "time_range": time_range,
                "rich_tooltip": True,
            }
        )
        add_spec(dashboard, name, dataset_name, "echarts_timeseries_line", form, row, width)

    def add_pie(
        dashboard: str,
        name: str,
        dataset_name: str,
        dimension: str,
        metric_spec: dict,
        row: int,
        width: int = 6,
        filters: list[dict] | None = None,
    ) -> None:
        form = {
            "groupby": [dimension],
            "metric": metric_spec,
            "adhoc_filters": filters or [],
            "show_labels": True,
            "label_type": "key_percent",
            "show_legend": True,
            "legendType": "scroll",
            "legendOrientation": "right",
            "number_format": "SMART_NUMBER",
            "donut": True,
            "show_total": True,
            "color_scheme": "supersetColors",
            "extra_form_data": {},
        }
        add_spec(dashboard, name, dataset_name, "pie", form, row, width)

    def add_table(
        dashboard: str,
        name: str,
        dataset_name: str,
        fields: list[str],
        row: int,
        width: int = 12,
        filters: list[dict] | None = None,
        row_limit: int = 500,
    ) -> None:
        form = deepcopy(table_template)
        form.update(
            {
                "all_columns": fields,
                "groupby": [],
                "metrics": [],
                "adhoc_filters": filters or [],
                "query_mode": "raw",
                "row_limit": row_limit,
                "server_page_length": 25,
                "server_pagination": True,
                "include_search": True,
                "allow_render_html": False,
                "allow_rearrange_columns": True,
                "order_by_cols": [],
                "extra_form_data": {},
            }
        )
        add_spec(dashboard, name, dataset_name, "table", form, row, width)

    def add_live_world_map(row: int = 0) -> None:
        dataset_name = "MART_LIVE_MONITORING"
        dataset = datasets[dataset_name]
        latitude = resolve_column_name(dataset, "current_latitude")
        longitude = resolve_column_name(dataset, "current_longitude")
        form = {
            "spatial": {"latCol": latitude, "lonCol": longitude, "type": "latlong"},
            "point_radius_fixed": {"type": "fix", "value": 7},
            "point_radius_unit": "Pixels",
            "mapbox_style": "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
            "viewport": {"longitude": 48, "latitude": 28, "zoom": 2, "bearing": 0, "pitch": 0},
            "autozoom": True,
            "mapbox_label": ["container_id", "health_status"],
            "tooltip_contents": [
                "container_id",
                "product",
                "origin",
                "destination",
                "container_status",
                "health_status",
                "route_source",
                "route_progress_pct",
                "last_reading_at",
                "temperature_c",
                "humidity_pct",
                "vibration_g",
                "sensor_freshness_seconds",
                "latest_event_id",
                "latest_reading_source",
            ],
            "row_limit": 1000,
            "adhoc_filters": [
                {
                    "clause": "WHERE",
                    "subject": latitude,
                    "operator": "IS NOT NULL",
                    "comparator": "",
                    "expressionType": "SIMPLE",
                    "filterOptionName": f"gps_lat_{uuid.uuid4().hex[:12]}",
                },
                {
                    "clause": "WHERE",
                    "subject": longitude,
                    "operator": "IS NOT NULL",
                    "comparator": "",
                    "expressionType": "SIMPLE",
                    "filterOptionName": f"gps_lon_{uuid.uuid4().hex[:12]}",
                },
            ],
            "time_range": "No filter",
            "extra_form_data": {},
        }
        add_spec(
            "live",
            "Fleet | Container GPS Tracking",
            dataset_name,
            "deck_scatter",
            form,
            row,
            8,
            description="Select a marker to filter the tracking details beside the map. Review tracking ID, route source, origin, destination, route progress, shipment status, and the latest sensor reading. Demo routes are clearly labeled as illustrative.",
            legacy_names=(
                "Kaggle Sample | Reported GPS Locations (2024)",
                "History | Reported GPS Locations (2024)",
                "Live | Container GPS World Map",
                "Live | Container World Map",
            ),
        )

    def add_heatmap(
        dashboard: str,
        name: str,
        dataset_name: str,
        x_axis: str,
        y_axis: str,
        metric_spec: dict,
        row: int,
        width: int = 6,
        filters: list[dict] | None = None,
    ) -> None:
        form = {
            "x_axis": x_axis,
            "y_axis": y_axis,
            "metric": metric_spec,
            "adhoc_filters": filters or [],
            "row_limit": 5000,
            "time_grain_sqla": "P1D",
            "linear_color_scheme": "blue_white_yellow",
            "normalize_across": "heatmap",
            "show_legend": True,
            "extra_form_data": {},
        }
        add_spec(dashboard, name, dataset_name, "heatmap_v2", form, row, width)

    def add_treemap(
        dashboard: str,
        name: str,
        dataset_name: str,
        dimensions: list[str],
        metric_spec: dict,
        row: int,
        width: int = 6,
        filters: list[dict] | None = None,
        description: str | None = None,
        legacy_names: tuple[str, ...] = (),
    ) -> None:
        form = {
            "groupby": dimensions,
            "metric": metric_spec,
            "adhoc_filters": filters or [],
            "row_limit": 500,
            "sort_by_metric": True,
            "color_scheme": "supersetColors",
            "show_labels": True,
            "show_upper_labels": True,
            "label_type": "key_value",
            "number_format": "SMART_NUMBER",
            "date_format": "smart_date",
            "extra_form_data": {},
        }
        add_spec(
            dashboard,
            name,
            dataset_name,
            "treemap_v2",
            form,
            row,
            width,
            description,
            legacy_names,
        )

    def add_bubble(
        dashboard: str,
        name: str,
        dataset_name: str,
        x_field: str,
        y_field: str,
        size_field: str,
        entity_field: str,
        series_field: str,
        row: int,
        width: int = 6,
        description: str | None = None,
        legacy_names: tuple[str, ...] = (),
        filters: list[dict] | None = None,
    ) -> None:
        form = {
            "series": series_field,
            "entity": entity_field,
            "x": ensure_bubble_metric(dataset_name, x_field),
            "y": ensure_bubble_metric(dataset_name, y_field),
            "size": ensure_bubble_metric(dataset_name, size_field),
            "adhoc_filters": filters or [],
            "row_limit": 1000,
            "max_bubble_size": "25",
            "opacity": 0.72,
            "color_scheme": "supersetColors",
            "extra_form_data": {},
        }
        add_spec(
            dashboard,
            name,
            dataset_name,
            "bubble_v2",
            form,
            row,
            width,
            description,
            legacy_names,
        )

    def add_sankey(
        dashboard: str,
        name: str,
        dataset_name: str,
        source_field: str,
        target_field: str,
        metric_spec: dict,
        row: int,
        width: int = 6,
        description: str | None = None,
    ) -> None:
        form = {
            "source": source_field,
            "target": target_field,
            "metric": metric_spec,
            "adhoc_filters": [],
            "row_limit": 1000,
            "color_scheme": "supersetColors",
            "extra_form_data": {},
        }
        add_spec(
            dashboard,
            name,
            dataset_name,
            "sankey_v2",
            form,
            row,
            width,
            description,
        )

    def add_waterfall(
        dashboard: str,
        name: str,
        dataset_name: str,
        category_field: str,
        metric_spec: dict,
        row: int,
        width: int = 6,
        filters: list[dict] | None = None,
        description: str | None = None,
    ) -> None:
        form = {
            "x_axis": category_field,
            "metric": metric_spec,
            "groupby": [],
            "adhoc_filters": filters or [],
            "row_limit": 100,
            "show_legend": False,
            "show_total": True,
            "show_value": True,
            "total_label": "Net opportunity",
            "increase_label": "Value added",
            "decrease_label": "Value at risk / cost",
            "increase_color": {"r": 22, "g": 163, "b": 106, "a": 1},
            "decrease_color": {"r": 220, "g": 76, "b": 76, "a": 1},
            "total_color": {"r": 20, "g": 43, "b": 61, "a": 1},
            "y_axis_format": "SMART_NUMBER",
            "extra_form_data": {},
        }
        add_spec(
            dashboard,
            name,
            dataset_name,
            "waterfall",
            form,
            row,
            width,
            description,
        )

    # Executive overview: decision KPIs, current status and operational trend.
    add_big_number("executive", "Executive | Containers Monitored", "MART_EXECUTIVE_OVERVIEW", "total_containers", "SUM", "Containers", 0)
    add_big_number("executive", "Executive | Fleet Health Rate", "MART_EXECUTIVE_OVERVIEW", "health_rate_pct", "MAX", "Health rate %", 0, number_format=".1f")
    add_big_number("executive", "Executive | Open Alerts", "MART_EXECUTIVE_OVERVIEW", "open_alerts", "MAX", "Open alerts", 0)
    for index, code in enumerate(currencies):
        exposure_position = 3 + (index * 2)
        opportunity_position = exposure_position + 1
        add_big_number(
            "executive",
            f"Executive | Financial Exposure | {code}",
            "MART_LIVE_MONITORING",
            "shipment_value",
            "SUM",
            f"Financial exposure ({code})",
            exposure_position // 4,
            filters=currency_filter(code),
            number_format="$,.0f" if code == "USD" else "SMART_NUMBER",
        )
        add_big_number(
            "executive",
            f"Executive | Net Opportunity | {code}",
            "MART_FINANCIAL_ARBITRAGE_LATEST",
            "net_opportunity",
            "SUM",
            f"Net opportunity ({code})",
            opportunity_position // 4,
            filters=currency_filter(code),
            number_format="$,.0f" if code == "USD" else "SMART_NUMBER",
        )
    executive_kpi_count = 3 + (2 * len(currencies))
    executive_chart_row = max(1, (executive_kpi_count + 3) // 4)
    add_pie(
        "executive",
        "Executive | Fleet Health Mix",
        "MART_LIVE_MONITORING",
        "health_status",
        metric("MART_LIVE_MONITORING", "container_id", "COUNT_DISTINCT", "Containers"),
        executive_chart_row,
    )
    add_line(
        "executive",
        "Executive | Daily Risk Trend",
        "MART_CONTAINER_HEALTH",
        "event_time",
        [metric("MART_CONTAINER_HEALTH", "risk_score", "AVG", "Average risk score")],
        executive_chart_row,
    )
    add_bar(
        "executive",
        "Executive | Risk Score by Product",
        "MART_RISK_INTELLIGENCE",
        "product",
        [metric("MART_RISK_INTELLIGENCE", "risk_score", "AVG", "Average risk score")],
        executive_chart_row + 1,
    )
    add_table(
        "executive",
        "Executive | Live Shipment Snapshot",
        "MART_LIVE_MONITORING",
        ["container_id", "product", "origin", "destination", "temperature_c", "humidity_pct", "health_status", "risk_score", "sensor_freshness_seconds"],
        executive_chart_row + 2,
    )

    # Container health: separate engineering units and an exceptions view.
    health_start = 0
    for index, (field, label) in enumerate(
        [
            ("temperature_c", "Average temperature (°C)"),
            ("humidity_pct", "Average humidity (%)"),
            ("vibration_g", "Average vibration (g)"),
        ]
    ):
        add_line(
            "health",
            f"Health | {label}",
            "MART_CONTAINER_HEALTH",
            "event_time",
            [metric("MART_CONTAINER_HEALTH", field, "AVG", label)],
            health_start,
            width=4,
        )
    add_bubble(
        "health",
        "Health | Telemetry Freshness vs Risk Score",
        "MART_LIVE_MONITORING",
        "sensor_freshness_seconds",
        "risk_score",
        "sensor_freshness_seconds",
        "container_id",
        "health_status",
        1,
        description="Each container is a bubble: sensor age is plotted against risk, bubble area reflects telemetry age, and color identifies health state.",
        legacy_names=("Health | Freshness vs Risk Exposure", "Health | Risk Score by Container"),
    )
    add_heatmap(
        "health",
        "Health | Temperature Deviation by Container",
        "MART_RISK_INTELLIGENCE",
        "event_time",
        "container_id",
        metric("MART_RISK_INTELLIGENCE", "temperature_deviation_c", "MAX", "Temperature deviation (°C)"),
        2,
    )
    add_table(
        "health",
        "Health | Latest Sensor Readings",
        "MART_LIVE_MONITORING",
        ["container_id", "product", "temperature_c", "humidity_pct", "vibration_g", "health_status", "risk_score", "sensor_freshness_seconds", "last_reading_at"],
        2,
        width=6,
    )

    # Risk intelligence: current fleet classification plus event-level deviation.
    add_pie(
        "risk",
        "Risk | Classification Mix",
        "MART_LIVE_MONITORING",
        "health_status",
        metric("MART_LIVE_MONITORING", "container_id", "COUNT_DISTINCT", "Containers"),
        0,
    )
    add_treemap(
        "risk",
        "Risk | Container Concentration by Product and Health State",
        "MART_LIVE_MONITORING",
        ["product", "health_status"],
        metric("MART_LIVE_MONITORING", "container_id", "COUNT_DISTINCT", "Containers"),
        0,
        description="Rectangle area represents container count, grouped by product and health state, so concentrations of at-risk shipments stand out without combining currencies.",
        legacy_names=("Risk | Exposure by Product and Health State", "Risk | Average Score by Product"),
    )
    add_bubble(
        "risk",
        "Risk | Temperature Deviation vs Risk Score",
        "MART_RISK_INTELLIGENCE",
        "temperature_deviation_c",
        "risk_score",
        "risk_score",
        "container_id",
        "risk_classification",
        1,
        description="Each point is a container reading; temperature deviation is compared with risk score, bubble area emphasizes high scores, and color shows risk class.",
        legacy_names=("Risk | Temperature Deviation Matrix",),
    )
    add_bar(
        "risk",
        "Risk | Average Score by Destination",
        "MART_RISK_INTELLIGENCE",
        "destination",
        [metric("MART_RISK_INTELLIGENCE", "risk_score", "AVG", "Average risk score")],
        1,
    )
    add_table(
        "risk",
        "Risk | Priority Containers",
        "MART_LIVE_MONITORING",
        ["container_id", "product", "destination", "temperature_c", "risk_score", "health_status", "open_alert_count", "sensor_freshness_seconds"],
        2,
    )

    # Finance cards and comparisons are partitioned by currency; no FX conversion is assumed.
    # Currency-neutral shipment counts remain useful before price data arrives.
    add_big_number(
        "finance",
        "Finance | Matched Shipments",
        "MART_FINANCIAL_ARBITRAGE_LATEST",
        "container_id",
        "COUNT_DISTINCT",
        "Matched shipments",
        0,
    )
    add_pie(
        "finance",
        "Finance | Opportunity Status Mix",
        "MART_FINANCIAL_ARBITRAGE_LATEST",
        "opportunity_status",
        metric("MART_FINANCIAL_ARBITRAGE_LATEST", "container_id", "COUNT_DISTINCT", "Matched shipments"),
        0,
    )
    add_bar(
        "finance",
        "Finance | Matched Shipments by Product",
        "MART_FINANCIAL_ARBITRAGE_LATEST",
        "product",
        [metric("MART_FINANCIAL_ARBITRAGE_LATEST", "container_id", "COUNT_DISTINCT", "Matched shipments")],
        1,
    )
    finance_kpi_index = 0
    for code in currencies:
        row = finance_kpi_index // 4
        filters = currency_filter(code)
        for title, field, label in [
            ("Shipment Value", "potential_recovery_value", "Potential recovery value"),
            ("Expected Spoilage Loss", "expected_spoilage_loss", "Expected spoilage loss"),
            ("Net Opportunity", "net_opportunity", "Net opportunity"),
        ]:
            add_big_number(
                "finance",
                f"Finance | {title} | {code}",
                "MART_FINANCIAL_ARBITRAGE_LATEST",
                field,
                "SUM",
                f"{label} ({code})",
                row,
                filters=deepcopy(filters),
                number_format="$,.0f" if code == "USD" else "SMART_NUMBER",
            )
            finance_kpi_index += 1
    finance_chart_start = max(1, (finance_kpi_index + 3) // 4)
    for index, code in enumerate(currencies):
        filters = currency_filter(code)
        row = finance_chart_start + index
        add_bar(
            "finance",
            f"Finance | Contract vs Market Price | {code}",
            "MART_FINANCIAL_ARBITRAGE_LATEST",
            "product",
            [
                metric("MART_FINANCIAL_ARBITRAGE_LATEST", "contract_price_per_kg", "AVG", f"Contract price ({code}/kg)"),
                metric("MART_FINANCIAL_ARBITRAGE_LATEST", "destination_price_per_kg", "AVG", f"Destination quote ({code}/kg)"),
            ],
            row,
            filters=deepcopy(filters),
            horizontal=False,
        )
        add_treemap(
            "finance",
            f"Finance | Net Opportunity by Product | {code}",
            "MART_FINANCIAL_ARBITRAGE_LATEST",
            ["product"],
            metric("MART_FINANCIAL_ARBITRAGE_LATEST", "net_opportunity", "SUM", f"Net opportunity ({code})"),
            row,
            filters=deepcopy(filters),
            description=f"Rectangle area compares each product's latest net opportunity in {code}; currency values are kept separate.",
        )
        add_waterfall(
            "finance",
            f"Finance | Net Opportunity Bridge | {code}",
            "MART_FINANCIAL_ARBITRAGE_BRIDGE",
            "component",
            metric("MART_FINANCIAL_ARBITRAGE_BRIDGE", "amount", "SUM", f"Impact ({code})"),
            finance_chart_start + len(currencies) + index,
            filters=currency_filter(code),
            description=f"Starts with gross market spread, subtracts estimated spoilage and logistics cost, then displays net opportunity in {code}.",
        )
    add_table(
        "finance",
        "Finance | Latest Matched Opportunities",
        "MART_FINANCIAL_ARBITRAGE_LATEST",
        ["container_id", "product", "destination", "currency", "quantity_kg", "contract_price_per_kg", "destination_price_per_kg", "potential_recovery_value", "expected_spoilage_loss", "logistics_cost", "net_opportunity", "opportunity_status", "calculated_at"],
        finance_chart_start + max(1, len(currencies) * 2),
    )

    # Operations: native Superset map, status distribution and a searchable fleet table.
    add_live_world_map(0)
    add_table(
        "live",
        "Fleet | Tracking Details",
        "MART_LIVE_MONITORING",
        ["container_id", "product", "origin", "destination", "route_source", "container_status", "route_progress_pct", "current_latitude", "current_longitude", "health_status", "temperature_c", "humidity_pct", "vibration_g", "last_reading_at", "latest_event_id", "latest_reading_source"],
        0,
        width=4,
        row_limit=1000,
    )
    add_pie(
        "live",
        "Live | Container Status",
        "MART_LIVE_MONITORING",
        "health_status",
        metric("MART_LIVE_MONITORING", "container_id", "COUNT_DISTINCT", "Containers"),
        1,
        width=4,
    )
    add_bar(
        "live",
        "Live | Sensor Freshness by Container",
        "MART_LIVE_MONITORING",
        "container_id",
        [metric("MART_LIVE_MONITORING", "sensor_freshness_seconds", "MAX", "Sensor age (seconds)")],
        1,
        width=4,
    )
    add_bar(
        "live",
        "Live | Open Alerts by Container",
        "MART_LIVE_MONITORING",
        "container_id",
        [metric("MART_LIVE_MONITORING", "open_alert_count", "MAX", "Open alerts")],
        1,
        width=4,
    )
    add_sankey(
        "live",
        "Live | Shipment Route Flow",
        "MART_LIVE_MONITORING",
        "origin",
        "destination",
        metric("MART_LIVE_MONITORING", "container_id", "COUNT_DISTINCT", "Active containers"),
        2,
        description="Flow width represents the number of monitored containers moving from each origin to each destination.",
    )
    add_table(
        "live",
        "Live | Container Operations Board",
        "MART_LIVE_MONITORING",
        ["container_id", "product", "origin", "destination", "route_source", "route_progress_pct", "container_status", "temperature_c", "humidity_pct", "vibration_g", "health_status", "risk_score", "sensor_freshness_seconds", "open_alert_count", "last_reading_at", "latest_reading_source"],
        3,
        width=12,
    )

    # The combined mart includes current telemetry and the full historical event set.
    combined = "MART_COMBINED_LOGISTICS"
    combined_record_count = metric(combined, "record_id", "COUNT_DISTINCT", "Logistics events")

    add_big_number(
        "executive", "History | Logistics Events", combined,
        "record_id", "COUNT_DISTINCT", "Current and historical events", 5, width=3,
    )
    add_big_number(
        "executive", "History | Source Assets", combined,
        "source_asset_id", "COUNT_DISTINCT", "Source assets", 5, width=3,
        filters=historical_observation_filter(),
    )
    add_big_number(
        "executive", "History | Delay Flag Rate", combined,
        "delay_indicator_pct", "AVG", "Observed delay flag rate (%)", 5, width=3,
        number_format=".1f",
        filters=historical_observation_filter(),
    )
    add_big_number(
        "executive", "History | Transaction Amount", combined,
        "transaction_amount_source_units", "SUM", "Transaction amount (source units)", 5, width=3,
        filters=historical_observation_filter(),
    )
    add_line(
        "executive", "History | Daily Observations and Delay Flags", combined,
        "event_time",
        [
            combined_record_count,
            metric(combined, "logistics_delay_flag", "SUM", "Rows with source delay flag"),
        ],
        6, width=12, time_range="No filter",
    )
    add_bar(
        "executive", "History | Delay Flag Rate by Traffic", combined,
        "traffic_status",
        [metric(combined, "delay_indicator_pct", "AVG", "Observed delay flag rate (%)")],
        7, width=6, filters=historical_observation_filter(),
    )

    add_line(
        "health", "History | Reported Temperature Trend", combined,
        "event_time", [metric(combined, "temperature_c", "AVG", "Reported temperature (°C)")],
        3, width=6, time_range="No filter", series_by=["record_type"],
    )
    add_line(
        "health", "History | Reported Humidity Trend", combined,
        "event_time", [metric(combined, "humidity_pct", "AVG", "Reported humidity (%)")],
        3, width=6, time_range="No filter", series_by=["record_type"],
    )
    add_bubble(
        "health", "History | Temperature, Humidity and Wait Time", combined,
        "temperature_c", "humidity_pct", "waiting_time_minutes", "sample_id", "shipment_status",
        4, width=8,
        description="Each point is one historical observation. Axes show the source temperature and humidity; bubble size shows waiting time and color shows source shipment status. No cold-chain threshold is inferred.",
        filters=historical_observation_filter(),
    )
    add_table(
        "health", "History | Historical Environment Observations", combined,
        ["record_type", "container_id", "source_asset_id", "origin", "destination", "sample_id", "event_time", "temperature_c", "humidity_pct", "inventory_level", "shipment_status"],
        5, filters=historical_observation_filter(), row_limit=1000,
    )

    add_pie(
        "risk", "History | Observed Delay Flag Mix", combined,
        "delay_status", combined_record_count, 3,
        filters=historical_observation_filter(),
    )
    add_bar(
        "risk", "History | Delay-Flagged Rows by Source Reason", combined,
        "delay_reason_label",
        [metric(combined, "logistics_delay_flag", "SUM", "Rows with source delay flag")],
        3, filters=historical_observation_filter(),
    )
    add_heatmap(
        "risk", "History | Delay Flag Rate by Traffic and Reason", combined,
        "traffic_status", "delay_reason_label",
        metric(combined, "delay_indicator_pct", "AVG", "Observed delay flag rate (%)"),
        4, filters=historical_observation_filter(),
    )
    add_bubble(
        "risk", "History | Waiting Time vs Delay Flag", combined,
        "waiting_time_minutes", "delay_indicator_pct", "transaction_amount_source_units",
        "sample_id", "traffic_status", 5,
        description="Each point is one source observation. It compares waiting time with the source's binary delay flag; bubble size is transaction amount in unspecified source units. This is descriptive, not a predicted risk score.",
        filters=historical_observation_filter(),
    )
    add_table(
        "risk", "History | Rows with Source Delay Flag", combined,
        ["sample_id", "source_asset_id", "event_time", "shipment_status", "logistics_delay_flag", "delay_reason_label", "traffic_status", "waiting_time_minutes"],
        6,
        filters=[{
            "clause": "WHERE", "subject": "logistics_delay_flag", "operator": "==",
            "comparator": 1, "expressionType": "SIMPLE",
            "filterOptionName": f"history_delay_{uuid.uuid4().hex[:12]}",
        }],
        row_limit=1000,
    )

    add_big_number(
        "finance", "History | Transaction Amount Total", combined,
        "transaction_amount_source_units", "SUM", "Total transaction amount (source units)", 7, width=4,
        filters=historical_observation_filter(),
    )
    add_big_number(
        "finance", "History | Delay-Flagged Transaction Amount", combined,
        "delayed_transaction_amount_source_units", "SUM", "Amount on delay-flagged rows (source units)", 7, width=4,
        filters=historical_observation_filter(),
    )
    add_big_number(
        "finance", "History | Average Transaction Amount", combined,
        "transaction_amount_source_units", "AVG", "Average transaction amount (source units)", 7, width=4,
        filters=historical_observation_filter(),
    )
    add_bar(
        "finance", "History | Transaction Amount by Delay Flag", combined,
        "delay_status",
        [metric(combined, "transaction_amount_source_units", "SUM", "Transaction amount (source units)")],
        8, width=6, filters=historical_observation_filter(),
    )
    add_line(
        "finance", "History | Daily Transaction Amount", combined,
        "event_time",
        [
            metric(combined, "transaction_amount_source_units", "SUM", "All transaction amount (source units)"),
            metric(combined, "delayed_transaction_amount_source_units", "SUM", "Delay-flagged amount (source units)"),
        ],
        9, width=12, time_range="No filter", filters=historical_observation_filter(),
    )
    add_table(
        "finance", "History | Transaction Records", combined,
        ["sample_id", "event_time", "source_asset_id", "shipment_status", "delay_status", "transaction_amount_source_units", "delayed_transaction_amount_source_units", "delay_reason_label", "traffic_status"],
        10, filters=historical_observation_filter(), row_limit=1000,
    )

    add_pie(
        "live", "Logistics | Shipment Status Mix", combined,
        "shipment_status", combined_record_count, 4, width=6,
    )
    add_bar(
        "live", "History | Observations by Asset", combined,
        "source_asset_id", [combined_record_count], 4, width=6,
        filters=historical_observation_filter(),
    )
    add_line(
        "live", "Logistics | Combined Event Timeline", combined,
        "event_time", [combined_record_count], 5, width=12, time_range="No filter",
    )
    add_table(
        "live", "Logistics | Unified Event Log", combined,
        ["record_type", "container_id", "origin", "destination", "route_source", "sample_id", "event_time", "source_asset_id", "shipment_status", "logistics_delay_flag", "traffic_status", "latitude", "longitude", "temperature_c", "humidity_pct"],
        6, row_limit=2000,
    )

    # External weather and shipment summaries are snapshots, not time series.
    add_big_number("insights", "Shipment | Sensor Records", "SHIPMENT_OVERVIEW", "total_records", "MAX", "Sensor records", 0, width=3)
    add_big_number("insights", "Shipment | Unique Shipments", "SHIPMENT_OVERVIEW", "unique_shipments", "MAX", "Unique shipments", 0, width=3)
    add_big_number("insights", "Weather | Cities Covered", "CITY_WEATHER_SUMMARY", "city", "COUNT_DISTINCT", "Cities covered", 0, width=3)
    add_big_number("insights", "Weather | Countries Covered", "COUNTRY_WEATHER_SUMMARY", "country", "COUNT_DISTINCT", "Countries covered", 0, width=3)

    add_bar(
        "insights",
        "Weather | Average Temperature by City",
        "CITY_WEATHER_SUMMARY",
        "city",
        [metric("CITY_WEATHER_SUMMARY", "avg_temperature", "MAX", "Average temperature")],
        1,
        width=6,
        horizontal=True,
    )
    add_bubble(
        "insights",
        "Weather | Rainfall vs Wind by City",
        "CITY_WEATHER_SUMMARY",
        "avg_rainfall",
        "avg_wind_speed",
        "avg_temperature",
        "city",
        "country",
        2,
        width=6,
        description="Each point represents a city. Horizontal position is average rainfall, vertical position is average wind speed, bubble size reflects average temperature, and color groups cities by country.",
    )
    add_bar(
        "insights",
        "Weather | Temperature Range by Country",
        "COUNTRY_WEATHER_SUMMARY",
        "country",
        [
            metric("COUNTRY_WEATHER_SUMMARY", "avg_min_temp", "MAX", "Average minimum"),
            metric("COUNTRY_WEATHER_SUMMARY", "avg_temperature", "MAX", "Average temperature"),
            metric("COUNTRY_WEATHER_SUMMARY", "avg_max_temp", "MAX", "Average maximum"),
        ],
        1,
        width=6,
        horizontal=True,
    )
    add_table(
        "insights",
        "Weather | City Detail",
        "CITY_WEATHER_SUMMARY",
        ["city", "country", "total_records", "avg_temperature", "avg_min_temp", "avg_max_temp", "avg_rainfall", "avg_wind_speed"],
        5,
        width=12,
    )
    add_bar(
        "insights",
        "Shipment | Record Quality Signals",
        overview_quality.table_name,
        "quality_signal",
        [metric(overview_quality.table_name, "record_count", "MAX", "Records")],
        3,
        width=6,
        description="Compares the source view's total, trainable, incomplete, fail-safe and guardrail counters. Signals can overlap, so their bars should not be added together as a partition.",
    )
    add_pie(
        "insights",
        "Shipment | Risk Profile",
        risk_bands.table_name,
        "risk_band",
        metric(risk_bands.table_name, "percentage", "SUM", "Share of records (%)"),
        2,
        width=6,
    )
    add_heatmap(
        "insights",
        "Shipment | Zone Position Heatmap",
        zone_readings.table_name,
        "position",
        "zone",
        metric(zone_readings.table_name, "avg_reading", "MAX", "Average reading"),
        3,
        width=6,
    )
    add_bar(
        "insights",
        "Shipment | Average by Position",
        overview_position_profile.table_name,
        "position",
        [metric(overview_position_profile.table_name, "avg_reading", "MAX", "Average reading")],
        4,
        width=6,
        horizontal=True,
        description="Compares the six position averages exposed by SHIPMENT_OVERVIEW. The source view does not define measurement units, so values are shown without a unit label.",
    )
    color_map = {
        "healthy": "#16A36A",
        "warning": "#F2A93B",
        "critical": "#DC4C4C",
        "stale": "#8C9AA3",
        "no_data": "#637C8A",
        "unscored": "#637C8A",
        "risk level 0": "#3979D6",
        "risk level 1": "#F2A93B",
        "risk level 2": "#DC4C4C",
        "unscored / fail-safe": "#637C8A",
        "in_transit": "#3979D6",
        "delivered": "#16A36A",
        "delayed": "#DC4C4C",
    }
    dashboard_css = """
.dashboard { background: #F5F7FA; }
.dashboard-content { background: #F5F7FA; }
.dashboard-component-chart-holder { background: #FFFFFF; border: 1px solid #E4EAF0; border-radius: 12px; box-shadow: 0 2px 8px rgba(20,43,61,.06); overflow: hidden; }
.dashboard-header { background: #142B3D; color: #FFFFFF; }
"""

    admin = app.appbuilder.sm.find_user(
        username=os.getenv("SUPERSET_ADMIN_USERNAME", "admin")
    )
    built = []
    for key, metadata in dashboard_specs.items():
        dashboard = (
            db.session.query(Dashboard).filter_by(slug=metadata["slug"]).one_or_none()
            or db.session.query(Dashboard).filter_by(dashboard_title=metadata["title"]).one_or_none()
            or (
                db.session.query(Dashboard).filter_by(
                    slug="atmosync-snowflake-data-intelligence"
                ).one_or_none()
                if key == "insights"
                else None
            )
            or (
                db.session.query(Dashboard).filter_by(
                    dashboard_title="AtmoSync | Snowflake Data Intelligence"
                ).one_or_none()
                if key == "insights"
                else None
            )
        )
        if dashboard is None:
            dashboard = Dashboard(
                dashboard_title=metadata["title"],
                slug=metadata["slug"],
                published=True,
                description=metadata["description"],
            )
            if admin:
                dashboard.created_by_fk = admin.id
                dashboard.owners = [admin]
            db.session.add(dashboard)
            db.session.flush()
        else:
            dashboard.dashboard_title = metadata["title"]
            dashboard.slug = metadata["slug"]
            dashboard.description = metadata["description"]
            dashboard.published = True

        chart_nodes = []
        chart_ids = []
        chart_configuration = {}
        rows: dict[int, list[dict]] = {}
        charts_for_dashboard = []

        for spec in [item for item in specs if item["dashboard"] == key]:
            form = deepcopy(spec["form_data"])
            form["dashboards"] = [dashboard.id]
            chart = db.session.query(Slice).filter_by(slice_name=spec["name"]).one_or_none()
            if chart is None:
                legacy_names = list(spec["legacy_names"])
                if spec["name"].startswith("History | "):
                    legacy_names.append(
                        spec["name"].replace("History | ", "Kaggle Sample | ", 1)
                    )
                elif spec["name"].startswith(("Weather | ", "Shipment | ")):
                    legacy_names.append(
                        spec["name"].replace("Weather | ", "Snowflake | ", 1)
                        .replace("Shipment | ", "Snowflake | ", 1)
                    )
                for legacy_name in legacy_names:
                    chart = db.session.query(Slice).filter_by(slice_name=legacy_name).one_or_none()
                    if chart is not None:
                        chart.slice_name = spec["name"]
                        break
            if chart is None:
                chart = Slice(
                    slice_name=spec["name"],
                    datasource_id=datasets[spec["dataset"]].id,
                    datasource_type="table",
                    viz_type=spec["viz_type"],
                    uuid=uuid.uuid4(),
                )
                if admin:
                    chart.created_by_fk = admin.id
            chart.datasource_id = datasets[spec["dataset"]].id
            chart.datasource_type = "table"
            chart.datasource_name = spec["dataset"]
            chart.viz_type = spec["viz_type"]
            chart.params = json.dumps(form, separators=(",", ":"), default=str)
            chart.query_context = None
            chart.description = spec["description"]
            chart.table = datasets[spec["dataset"]]
            chart.dashboards = [dashboard]
            if admin:
                chart.owners = [admin]
            db.session.add(chart)
            db.session.flush()

            row_id = f"ROW-{uuid.uuid4().hex[:16]}"
            chart_id = f"CHART-{uuid.uuid4().hex[:16]}"
            rows.setdefault(spec["row"], []).append(
                {
                    "id": chart_id,
                    "row_id": row_id,
                    "chart": chart,
                    "width": spec["width"],
                }
            )
            chart_ids.append(chart.id)
            charts_for_dashboard.append(chart)
            chart_configuration[str(chart.id)] = {
                "id": chart.id,
                "crossFilters": {"scope": "global", "chartsInScope": []},
            }

        position = {
            "DASHBOARD_VERSION_KEY": "v2",
            "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
            "GRID_ID": {"children": [], "id": "GRID_ID", "parents": ["ROOT_ID"], "type": "GRID"},
            "HEADER_ID": {"id": "HEADER_ID", "meta": {"text": metadata["title"]}, "type": "HEADER"},
        }
        for row_number in sorted(rows):
            children = []
            row_id = f"ROW-{uuid.uuid4().hex[:16]}"
            for item in rows[row_number]:
                item["row_id"] = row_id
                children.append(item["id"])
                chart = item["chart"]
                position[item["id"]] = {
                    "children": [],
                    "id": item["id"],
                    "meta": {
                        "chartId": chart.id,
                        "height": 50,
                        "sliceName": chart.slice_name,
                        "uuid": str(chart.uuid),
                        "width": item["width"],
                    },
                    "parents": ["ROOT_ID", "GRID_ID", row_id],
                    "type": "CHART",
                }
            position["GRID_ID"]["children"].append(row_id)
            position[row_id] = {
                "children": children,
                "id": row_id,
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
                "parents": ["ROOT_ID", "GRID_ID"],
                "type": "ROW",
            }

        dashboard.slices = charts_for_dashboard
        dashboard.position_json = json.dumps(position, separators=(",", ":"))
        dashboard.css = dashboard_css
        dashboard.json_metadata = json.dumps(
            {
                "chart_configuration": chart_configuration,
                "global_chart_configuration": {
                    "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                    "chartsInScope": chart_ids,
                },
                "native_filter_configuration": [],
                "chart_customization_config": [],
                "map_label_colors": color_map,
                "color_scheme": "",
                "color_scheme_domain": [],
                "expanded_slices": {},
                "label_colors": {},
                "shared_label_colors": list(color_map),
                "timed_refresh_immune_slices": [],
                "cross_filters_enabled": True,
                "default_filters": "{}",
                "refresh_frequency": 60 if key == "live" else 0,
            },
            separators=(",", ":"),
        )
        db.session.add(dashboard)
        db.session.flush()
        built.append(
            {
                "title": dashboard.dashboard_title,
                "slug": dashboard.slug,
                "dashboard_id": dashboard.id,
                "chart_count": len(charts_for_dashboard),
            }
        )

    archived_legacy_charts = 0
    for chart in db.session.query(Slice).all():
        if chart.slice_name.startswith(("Snowflake | ", "Kaggle Sample | ")):
            clean_title = chart.slice_name.split("|", 1)[1].strip()
            chart.slice_name = f"Archive | {clean_title}"
            archived_legacy_charts += 1

    db.session.commit()
    print(json.dumps({
        "dashboards": built,
        "currency_count": len(currencies),
        "legacy_chart_titles_cleaned": archived_legacy_charts,
    }, indent=2))
