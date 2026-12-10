from __future__ import annotations

import json
import logging
import os
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from confluent_kafka import KafkaException, Producer
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from redis import Redis
from redis.exceptions import RedisError


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR.parent / ".env")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())
logger = logging.getLogger("atmosync.api")
MARTS = {
    "executive_overview": '"MART_EXECUTIVE_OVERVIEW"',
    "container_health": '"MART_CONTAINER_HEALTH"',
    "risk_intelligence": '"MART_RISK_INTELLIGENCE"',
    "financial_arbitrage": '"MART_FINANCIAL_ARBITRAGE"',
    "live_monitoring": '"MART_LIVE_MONITORING"',
    "combined_logistics": '"MART_COMBINED_LOGISTICS"',
}
security = HTTPBearer(auto_error=False)


class SensorReading(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="forbid", allow_inf_nan=False)

    event_id: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    container_id: str = Field(min_length=1, max_length=80)
    product: str | None = Field(default=None, max_length=120)
    timestamp: datetime
    temperature_c: float = Field(alias="temperature", ge=-80, le=100)
    humidity_pct: float = Field(alias="humidity", ge=0, le=100)
    vibration_g: float = Field(alias="vibration", ge=0, le=100)
    location: str | None = Field(default=None, max_length=160)
    latitude: float | None = Field(default=None, ge=-90, le=90)
    longitude: float | None = Field(default=None, ge=-180, le=180)
    source: Literal["device", "simulation", "manual"] = "device"

    @model_validator(mode="after")
    def coordinates_must_be_paired(self) -> "SensorReading":
        if (self.latitude is None) != (self.longitude is None):
            raise ValueError("latitude and longitude must be provided together")
        return self

    @field_validator("timestamp")
    @classmethod
    def timestamp_must_be_timezone_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone; send UTC using Z")
        normalized = value.astimezone(timezone.utc)
        if normalized > datetime.now(timezone.utc) + timedelta(minutes=5):
            raise ValueError("timestamp cannot be more than five minutes in the future")
        return normalized


class ContainerCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    container_id: str = Field(min_length=1, max_length=80)
    product: str = Field(min_length=1, max_length=120)
    quantity_kg: float = Field(gt=0, le=10_000_000)
    origin: str = Field(min_length=1, max_length=160)
    destination: str = Field(min_length=1, max_length=160)
    origin_latitude: float | None = Field(default=None, ge=-90, le=90)
    origin_longitude: float | None = Field(default=None, ge=-180, le=180)
    destination_latitude: float | None = Field(default=None, ge=-90, le=90)
    destination_longitude: float | None = Field(default=None, ge=-180, le=180)
    currency: str = Field(default="USD", pattern=r"^[A-Z]{3}$")
    min_temp_c: float = Field(ge=-80, le=100)
    max_temp_c: float = Field(ge=-80, le=100)
    max_humidity_pct: float = Field(gt=0, le=100)
    max_vibration_g: float = Field(gt=0, le=100)
    contract_price_per_kg: float = Field(ge=0, le=1_000_000)
    logistics_cost: float = Field(default=0, ge=0, le=100_000_000)

    @field_validator("max_temp_c")
    @classmethod
    def max_must_exceed_min(cls, value: float, info: Any) -> float:
        min_temp = info.data.get("min_temp_c")
        if min_temp is not None and value < min_temp:
            raise ValueError("max_temp_c must be greater than or equal to min_temp_c")
        return value

    @model_validator(mode="after")
    def route_coordinates_must_be_paired(self) -> "ContainerCreate":
        for label, latitude, longitude in (
            ("origin", self.origin_latitude, self.origin_longitude),
            ("destination", self.destination_latitude, self.destination_longitude),
        ):
            if (latitude is None) != (longitude is None):
                raise ValueError(f"{label} latitude and longitude must be provided together")
        return self


class ContainerStatusUpdate(BaseModel):
    status: Literal["in_transit", "delayed", "delivered", "exception"]
    note: str | None = Field(default=None, max_length=500)


class MarketPrice(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    event_id: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    product: str = Field(min_length=1, max_length=120)
    location: str = Field(min_length=1, max_length=160)
    price_per_kg: float = Field(ge=0, le=1_000_000)
    currency: str = Field(default="USD", pattern=r"^[A-Z]{3}$")
    observed_at: datetime
    source: str = Field(default="manual", max_length=80)

    @field_validator("observed_at")
    @classmethod
    def observed_at_must_be_timezone_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("observed_at must include a timezone; send UTC using Z")
        normalized = value.astimezone(timezone.utc)
        if normalized > datetime.now(timezone.utc) + timedelta(minutes=5):
            raise ValueError("observed_at cannot be more than five minutes in the future")
        return normalized


def database_conninfo() -> str:
    return make_conninfo(
        host=os.getenv("DATABASE_HOST", "postgres"),
        port=int(os.getenv("DATABASE_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "atmosync"),
        user=os.getenv("POSTGRES_USER", "atmosync_app"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def require_api_key(credentials: HTTPAuthorizationCredentials | None = Depends(security)) -> None:
    expected = os.getenv("ATMOSYNC_API_KEY", "")
    if not expected:
        raise HTTPException(status_code=503, detail="Protected endpoints are unavailable until ATMOSYNC_API_KEY is set.")
    if credentials is None or credentials.scheme.casefold() != "bearer" or not secrets.compare_digest(credentials.credentials, expected):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Valid bearer token required.")


def publish(producer: Producer, topic: str, key: str, payload: dict[str, Any]) -> None:
    failures: list[str] = []

    def delivered(error: Any, message: Any) -> None:
        if error is not None:
            failures.append(str(error))

    try:
        producer.produce(topic, key=key, value=json.dumps(payload, default=str), on_delivery=delivered)
        producer.poll(0)
        remaining = producer.flush(10)
    except KafkaException as error:
        logger.exception("Kafka publish failed for topic %s", topic)
        raise HTTPException(status_code=503, detail="Event broker is unavailable.") from error
    if remaining or failures:
        logger.error("Kafka delivery failed for topic %s", topic)
        raise HTTPException(status_code=503, detail="Event was not accepted by the broker; retry with the same event_id.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = ConnectionPool(conninfo=database_conninfo(), min_size=1, max_size=12, kwargs={"row_factory": dict_row}, open=False)
    pool.open(wait=True)
    app.state.db_pool = pool
    app.state.kafka = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "client.id": "atmosync-api",
        "acks": "all",
        "enable.idempotence": True,
    })
    app.state.redis = Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0"), decode_responses=True)
    try:
        yield
    finally:
        app.state.kafka.flush(5)
        app.state.redis.close()
        pool.close()


app = FastAPI(title="AtmoSync IoT Analytics API", version="1.0.0", docs_url="/api/docs", redoc_url=None, lifespan=lifespan)


def get_rows(request: Request, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with request.app.state.db_pool.connection() as connection:
        return [dict(row) for row in connection.execute(sql, params).fetchall()]


def cached_mart(request: Request, name: str, limit: int) -> list[dict[str, Any]]:
    view = MARTS[name]
    cache_key = f"atmosync:mart:v2:{name}:{limit}"
    try:
        cached = request.app.state.redis.get(cache_key)
        if cached:
            return json.loads(cached)
    except RedisError:
        logger.info("Redis cache unavailable; reading mart %s from PostgreSQL", name)
    ordering = {
        "container_health": " ORDER BY event_time DESC",
        "risk_intelligence": " ORDER BY risk_score DESC, event_time DESC",
        "financial_arbitrage": " ORDER BY net_opportunity DESC, calculated_at DESC",
        "live_monitoring": " ORDER BY risk_score DESC, sensor_freshness_seconds ASC NULLS LAST",
        "combined_logistics": " ORDER BY event_time DESC, record_type",
    }.get(name, "")
    rows = jsonable_encoder(get_rows(request, f"SELECT * FROM {view}{ordering} LIMIT %s", (limit,)))
    try:
        request.app.state.redis.setex(
            cache_key,
            int(os.getenv("CACHE_TTL_SECONDS", "15")),
            json.dumps(rows),
        )
    except RedisError:
        pass
    return rows


@app.get("/", include_in_schema=False)
def index() -> RedirectResponse:
    return RedirectResponse("/api/docs", status_code=307)


@app.get("/api/health")
def health(request: Request) -> JSONResponse:
    checks: dict[str, str] = {}
    try:
        get_rows(request, "SELECT 1 AS ok")
        checks["postgres"] = "ok"
    except Exception as error:
        logger.warning("PostgreSQL health check failed (%s)", type(error).__name__)
        checks["postgres"] = "unavailable"
    try:
        request.app.state.redis.ping()
        checks["redis"] = "ok"
    except RedisError:
        checks["redis"] = "unavailable"
    try:
        request.app.state.kafka.list_topics(timeout=4)
        checks["kafka"] = "ok"
    except Exception:
        checks["kafka"] = "unavailable"
    code = 200 if all(value == "ok" for value in checks.values()) else 503
    return JSONResponse(status_code=code, content={"status": "ok" if code == 200 else "degraded", "services": checks})


@app.post("/api/v1/sensors/readings", status_code=status.HTTP_202_ACCEPTED, dependencies=[Depends(require_api_key)])
def ingest_sensor_reading(reading: SensorReading, request: Request) -> dict[str, Any]:
    with request.app.state.db_pool.connection() as connection:
        exists = connection.execute("SELECT 1 FROM containers WHERE container_id = %s", (reading.container_id,)).fetchone()
    if not exists:
        raise HTTPException(status_code=404, detail="Register the container before sending sensor readings.")
    event = reading.model_dump(mode="json", by_alias=True)
    publish(request.app.state.kafka, "sensor.raw", reading.container_id, event)
    return {"accepted": True, "event_id": reading.event_id, "topic": "sensor.raw", "status": "queued"}


@app.post("/api/v1/containers", status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_api_key)])
def register_container(container: ContainerCreate, request: Request) -> dict[str, Any]:
    if container.max_temp_c < container.min_temp_c:
        raise HTTPException(status_code=422, detail="max_temp_c must be greater than or equal to min_temp_c")
    values = container.model_dump()
    try:
        with request.app.state.db_pool.connection() as connection:
            row = connection.execute(
                """INSERT INTO containers (
                    container_id, product, quantity_kg, origin, destination, currency,
                    min_temp_c, max_temp_c, max_humidity_pct, max_vibration_g,
                    contract_price_per_kg, logistics_cost, origin_latitude, origin_longitude,
                    destination_latitude, destination_longitude
                ) VALUES (%(container_id)s, %(product)s, %(quantity_kg)s, %(origin)s, %(destination)s, %(currency)s,
                    %(min_temp_c)s, %(max_temp_c)s, %(max_humidity_pct)s, %(max_vibration_g)s,
                    %(contract_price_per_kg)s, %(logistics_cost)s, %(origin_latitude)s, %(origin_longitude)s,
                    %(destination_latitude)s, %(destination_longitude)s)
                RETURNING container_id, product, status, origin_latitude, origin_longitude,
                    destination_latitude, destination_longitude, created_at""",
                values,
            ).fetchone()
    except Exception as error:
        if getattr(error, "sqlstate", None) == "23505":
            raise HTTPException(status_code=409, detail="Container already exists.") from error
        logger.exception("Container registration failed")
        raise HTTPException(status_code=500, detail="Container registration failed.") from error
    publish(request.app.state.kafka, "container.updates", container.container_id, {
        "event_id": "container-created:" + container.container_id,
        "container_id": container.container_id,
        "event_type": "registered",
        "status": "in_transit",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    })
    return dict(row)


@app.get("/api/v1/containers", dependencies=[Depends(require_api_key)])
def list_containers(request: Request, limit: int = Query(default=200, ge=1, le=1000)) -> list[dict[str, Any]]:
    return cached_mart(request, "live_monitoring", limit)


@app.get("/api/v1/logistics/events", dependencies=[Depends(require_api_key)])
def list_logistics_events(request: Request, limit: int = Query(default=200, ge=1, le=1000)) -> list[dict[str, Any]]:
    """Return current telemetry and historical shipment observations together."""
    return cached_mart(request, "combined_logistics", limit)


@app.get("/api/v1/containers/{container_id}", dependencies=[Depends(require_api_key)])
def get_container(container_id: str, request: Request) -> dict[str, Any]:
    with request.app.state.db_pool.connection() as connection:
        row = connection.execute(
            'SELECT * FROM "MART_LIVE_MONITORING" WHERE container_id = %s', (container_id,)
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Container not found.")
    return dict(row)


@app.patch("/api/v1/containers/{container_id}/status", dependencies=[Depends(require_api_key)])
def update_container_status(container_id: str, update: ContainerStatusUpdate, request: Request) -> dict[str, Any]:
    event_time = datetime.now(timezone.utc)
    event_id = "status:" + container_id + ":" + event_time.isoformat()
    with request.app.state.db_pool.connection() as connection:
        row = connection.execute(
            "UPDATE containers SET status = %s, updated_at = NOW() WHERE container_id = %s RETURNING container_id, status, updated_at",
            (update.status, container_id),
        ).fetchone()
        if row is not None:
            connection.execute(
                "INSERT INTO container_events (event_id, container_id, event_type, status, note, event_time) VALUES (%s, %s, 'status_changed', %s, %s, NOW()) ON CONFLICT (event_id) DO NOTHING",
                (event_id, container_id, update.status, update.note),
            )
    if row is None:
        raise HTTPException(status_code=404, detail="Container not found.")
    publish(request.app.state.kafka, "container.updates", container_id, {
        "event_id": event_id,
        "container_id": container_id,
        "event_type": "status_changed",
        "status": update.status,
        "note": update.note,
        "timestamp": event_time.isoformat(),
    })
    return dict(row)


@app.get("/api/v1/risk/containers", dependencies=[Depends(require_api_key)])
def list_container_risks(request: Request, limit: int = Query(default=200, ge=1, le=1000)) -> list[dict[str, Any]]:
    return cached_mart(request, "risk_intelligence", limit)


@app.get("/api/v1/finance/opportunities", dependencies=[Depends(require_api_key)])
def list_financial_opportunities(request: Request, limit: int = Query(default=200, ge=1, le=1000)) -> list[dict[str, Any]]:
    return cached_mart(request, "financial_arbitrage", limit)


@app.get("/api/v1/alerts", dependencies=[Depends(require_api_key)])
def list_alerts(request: Request, limit: int = Query(default=200, ge=1, le=1000), state: Literal["open", "acknowledged", "resolved"] | None = None) -> list[dict[str, Any]]:
    if state:
        return get_rows(request, "SELECT * FROM container_alerts WHERE state = %s ORDER BY created_at DESC LIMIT %s", (state, limit))
    return get_rows(request, "SELECT * FROM container_alerts ORDER BY created_at DESC LIMIT %s", (limit,))


@app.post("/api/v1/alerts/{alert_id}/acknowledge", dependencies=[Depends(require_api_key)])
def acknowledge_alert(alert_id: str, request: Request) -> dict[str, Any]:
    with request.app.state.db_pool.connection() as connection:
        row = connection.execute(
            "UPDATE container_alerts SET state = 'acknowledged', acknowledged_at = NOW() WHERE alert_id = %s AND state = 'open' RETURNING *",
            (alert_id,),
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Open alert not found.")
    return dict(row)


@app.post("/api/v1/market-prices", status_code=status.HTTP_202_ACCEPTED, dependencies=[Depends(require_api_key)])
def ingest_market_price(price: MarketPrice, request: Request) -> dict[str, Any]:
    event = price.model_dump(mode="json")
    publish(request.app.state.kafka, "market.prices", price.product, event)
    return {"accepted": True, "event_id": price.event_id, "topic": "market.prices", "status": "queued"}


@app.get("/api/v1/marts", dependencies=[Depends(require_api_key)])
def list_marts() -> list[str]:
    return list(MARTS)


@app.get("/api/v1/marts/{name}", dependencies=[Depends(require_api_key)])
def read_mart(name: str, request: Request, limit: int = Query(default=500, ge=1, le=5000)) -> list[dict[str, Any]]:
    if name not in MARTS:
        raise HTTPException(status_code=404, detail="Unknown mart name.")
    return cached_mart(request, name, limit)


@app.get("/api/v1/dashboard", dependencies=[Depends(require_api_key)])
def dashboard_payload(request: Request, limit: int = Query(default=500, ge=1, le=5000)) -> dict[str, Any]:
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "executive_overview": cached_mart(request, "executive_overview", 1),
        "container_health": cached_mart(request, "container_health", limit),
        "risk_intelligence": cached_mart(request, "risk_intelligence", limit),
        "financial_arbitrage": cached_mart(request, "financial_arbitrage", limit),
        "live_monitoring": cached_mart(request, "live_monitoring", limit),
    }
