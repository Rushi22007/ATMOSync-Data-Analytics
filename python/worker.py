from __future__ import annotations

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer
from dotenv import load_dotenv
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from redis import Redis
from redis.exceptions import RedisError

from finance import calculate_opportunity
from risk import assess_reading


load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper())
logger = logging.getLogger("atmosync.worker")
STOP = False


def database_conninfo() -> str:
    return make_conninfo(
        host=os.getenv("DATABASE_HOST", "postgres"),
        port=int(os.getenv("DATABASE_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "atmosync"),
        user=os.getenv("POSTGRES_USER", "atmosync_app"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
    )


def send_outputs(producer: Producer, events: list[tuple[str, str, dict[str, Any]]]) -> None:
    for topic, key, payload in events:
        producer.produce(topic, key=key, value=json.dumps(payload, default=str))
        producer.poll(0)
    if producer.flush(10):
        raise RuntimeError("Timed out publishing a processed event")


def upsert_opportunity(
    connection: Any, container: dict[str, Any], risk_score: float, sensor_event_id: str
) -> dict[str, Any] | None:
    market = connection.execute(
        """SELECT event_id, product, location, price_per_kg, currency, observed_at
           FROM market_prices
           WHERE LOWER(product) = LOWER(%s)
             AND LOWER(location) = LOWER(%s)
             AND currency = %s
           ORDER BY observed_at DESC
           LIMIT 1""",
        (container["product"], container["destination"], container["currency"]),
    ).fetchone()
    if market is None:
        return None
    figures = calculate_opportunity(container, market, risk_score)
    opportunity_id = str(market["event_id"]) + ":" + str(container["container_id"])
    row = connection.execute(
        """INSERT INTO arbitrage_opportunities (
               opportunity_id, container_id, market_price_event_id, sensor_event_id, risk_score,
               contract_price_per_kg, destination_price_per_kg, quantity_kg,
               gross_market_spread, expected_spoilage_loss, logistics_cost,
               net_opportunity, currency, calculated_at
           ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
           ON CONFLICT (opportunity_id) DO UPDATE SET
               sensor_event_id = EXCLUDED.sensor_event_id,
               risk_score = EXCLUDED.risk_score,
               gross_market_spread = EXCLUDED.gross_market_spread,
               expected_spoilage_loss = EXCLUDED.expected_spoilage_loss,
               logistics_cost = EXCLUDED.logistics_cost,
               net_opportunity = EXCLUDED.net_opportunity,
               calculated_at = NOW()
           RETURNING *""",
        (
            opportunity_id,
            container["container_id"],
            market["event_id"],
            sensor_event_id,
            risk_score,
            container["contract_price_per_kg"],
            market["price_per_kg"],
            container["quantity_kg"],
            figures["gross_market_spread"],
            figures["expected_spoilage_loss"],
            figures["logistics_cost"],
            figures["net_opportunity"],
            figures["currency"],
        ),
    ).fetchone()
    return dict(row)


def process_sensor(pool: ConnectionPool, event: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, Any] | None]:
    with pool.connection() as connection:
        with connection.transaction():
            container = connection.execute(
                "SELECT * FROM containers WHERE container_id = %s",
                (event["container_id"],),
            ).fetchone()
            if container is None:
                raise ValueError("reading references an unregistered container")

            inserted = connection.execute(
                """INSERT INTO sensor_readings (
                       event_id, container_id, product, event_time,
                       temperature_c, humidity_pct, vibration_g, location, latitude, longitude, source
                   ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (event_id) DO NOTHING
                   RETURNING event_id""",
                (
                    event["event_id"],
                    event["container_id"],
                    container["product"],
                    event["timestamp"],
                    event["temperature"],
                    event["humidity"],
                    event["vibration"],
                    event.get("location"),
                    event.get("latitude"),
                    event.get("longitude"),
                    event.get("source", "device"),
                ),
            ).fetchone()
            if inserted is None:
                risk_row = connection.execute(
                    "SELECT * FROM risk_assessments WHERE event_id = %s", (event["event_id"],)
                ).fetchone()
                if risk_row is None:
                    return None, None, None
                alert_row = connection.execute(
                    "SELECT * FROM container_alerts WHERE event_id = %s", (event["event_id"],)
                ).fetchone()
                opportunity_row = connection.execute(
                    """SELECT * FROM arbitrage_opportunities
                       WHERE container_id = %s AND sensor_event_id = %s
                       ORDER BY calculated_at DESC LIMIT 1""",
                    (event["container_id"], event["event_id"]),
                ).fetchone()
                return dict(risk_row), dict(alert_row) if alert_row else None, dict(opportunity_row) if opportunity_row else None

            assessment = assess_reading(event, container)
            assessment_time = datetime.now(timezone.utc)
            connection.execute(
                """INSERT INTO risk_assessments (
                       event_id, container_id, risk_score, risk_status,
                       temperature_component, humidity_component, vibration_component,
                       reasons, model_type, assessed_at
                   ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                (
                    event["event_id"],
                    event["container_id"],
                    assessment["risk_score"],
                    assessment["risk_status"],
                    assessment["temperature_component"],
                    assessment["humidity_component"],
                    assessment["vibration_component"],
                    assessment["reasons"],
                    assessment["model_type"],
                    assessment_time,
                ),
            )

            risk_event = {
                "event_id": event["event_id"],
                "container_id": event["container_id"],
                "product": container["product"],
                "timestamp": assessment_time.isoformat(),
                **assessment,
            }
            alert_event = None
            if assessment["risk_status"] in {"warning", "critical"}:
                alert_event = {
                    "alert_id": event["event_id"] + ":risk",
                    "event_id": event["event_id"],
                    "container_id": event["container_id"],
                    "severity": assessment["risk_status"],
                    "risk_score": assessment["risk_score"],
                    "message": "Environmental readings crossed configured limits.",
                    "reasons": assessment["reasons"],
                    "created_at": assessment_time.isoformat(),
                }
                connection.execute(
                    """INSERT INTO container_alerts (
                           alert_id, event_id, container_id, severity, risk_score, message, reasons
                       ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (alert_id) DO NOTHING""",
                    (
                        alert_event["alert_id"], event["event_id"], event["container_id"],
                        alert_event["severity"], alert_event["risk_score"], alert_event["message"],
                        assessment["reasons"],
                    ),
                )

            opportunity = upsert_opportunity(connection, container, assessment["risk_score"], event["event_id"])
    return risk_event, alert_event, dict(opportunity) if opportunity else None


def process_market_price(pool: ConnectionPool, event: dict[str, Any]) -> list[dict[str, Any]]:
    opportunities = []
    with pool.connection() as connection:
        with connection.transaction():
            inserted = connection.execute(
                """INSERT INTO market_prices (event_id, product, location, price_per_kg, currency, observed_at, source)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (event_id) DO NOTHING
                   RETURNING event_id""",
                (event["event_id"], event["product"], event["location"], event["price_per_kg"],
                 event["currency"], event["observed_at"], event.get("source", "manual")),
            ).fetchone()
            if inserted is None:
                previous = connection.execute(
                    "SELECT * FROM arbitrage_opportunities WHERE market_price_event_id = %s",
                    (event["event_id"],),
                ).fetchall()
                return [dict(row) for row in previous]
            containers = connection.execute(
                 """SELECT c.*, r.sensor_event_id, r.risk_score
                   FROM containers c
                   JOIN LATERAL (
                       SELECT a.event_id AS sensor_event_id, a.risk_score
                       FROM risk_assessments a
                       JOIN sensor_readings r USING (event_id)
                       WHERE a.container_id = c.container_id
                       ORDER BY r.event_time DESC, r.received_at DESC LIMIT 1
                   ) r ON TRUE
                   WHERE LOWER(c.product) = LOWER(%s)
                     AND LOWER(c.destination) = LOWER(%s)
                     AND c.currency = %s""",
                (event["product"], event["location"], event["currency"]),
            ).fetchall()
            for container in containers:
                opportunity = upsert_opportunity(
                    connection, container, float(container["risk_score"]), str(container["sensor_event_id"])
                )
                if opportunity:
                    opportunities.append(opportunity)
    return opportunities


def process_container_event(pool: ConnectionPool, event: dict[str, Any]) -> None:
    with pool.connection() as connection:
        connection.execute(
            """INSERT INTO container_events (event_id, container_id, event_type, status, note, event_time)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (event_id) DO NOTHING""",
            (event["event_id"], event["container_id"], event.get("event_type", "updated"),
             event.get("status"), event.get("note"), event.get("timestamp", datetime.now(timezone.utc))),
        )


def process_message(pool: ConnectionPool, producer: Producer, topic: str, value: dict[str, Any]) -> None:
    if topic == "sensor.raw":
        risk_event, alert_event, opportunity = process_sensor(pool, value)
        if risk_event is None:
            return
        output = [("sensor.validated", risk_event["container_id"], value),
                  ("risk.predictions", risk_event["container_id"], risk_event)]
        if alert_event and alert_event["severity"] == "critical":
            output.append(("alerts.critical", alert_event["container_id"], alert_event))
        if opportunity:
            output.append(("arbitrage.opportunities", opportunity["container_id"], opportunity))
        send_outputs(producer, output)
    elif topic == "market.prices":
        opportunities = process_market_price(pool, value)
        send_outputs(producer, [("arbitrage.opportunities", row["container_id"], row) for row in opportunities])
    elif topic == "container.updates":
        process_container_event(pool, value)


def publish_dead_letter(producer: Producer, topic: str, message: Any, error: Exception) -> None:
    payload = {
        "source_topic": topic,
        "key": message.key().decode("utf-8", errors="replace") if message.key() else None,
        "payload": message.value().decode("utf-8", errors="replace") if message.value() else None,
        "error_type": type(error).__name__,
        "error": str(error)[:500],
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    producer.produce("sensor.dead_letter", key=payload["key"] or "unknown", value=json.dumps(payload))
    if producer.flush(10):
        raise RuntimeError("Could not deliver event to dead-letter topic")


def stop_worker(*_: Any) -> None:
    global STOP
    STOP = True


def main() -> None:
    signal.signal(signal.SIGINT, stop_worker)
    signal.signal(signal.SIGTERM, stop_worker)
    pool = ConnectionPool(conninfo=database_conninfo(), min_size=1, max_size=6, kwargs={"row_factory": dict_row}, open=False)
    pool.open(wait=True)
    redis_client = Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0"), decode_responses=True)
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "group.id": "atmosync-processors-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "client.id": "atmosync-processor",
        "acks": "all",
        "enable.idempotence": True,
    })
    consumer.subscribe(["sensor.raw", "container.updates", "market.prices"])
    logger.info("AtmoSync processor is consuming sensor, container, and market events")
    try:
        while not STOP:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Kafka consumer error: %s", message.error())
                continue
            try:
                raw_value = message.value().decode("utf-8")
                value = json.loads(raw_value)
                if not isinstance(value, dict):
                    raise ValueError("Kafka event payload must be a JSON object")
                for attempt in range(3):
                    try:
                        process_message(pool, producer, message.topic(), value)
                        try:
                            for key in redis_client.scan_iter(match="atmosync:mart:*"):
                                redis_client.delete(key)
                        except RedisError:
                            logger.info("Redis unavailable while invalidating cached marts")
                        break
                    except Exception:
                        if attempt == 2:
                            raise
                        logger.exception("Event processing attempt %s failed; retrying", attempt + 1)
                        time.sleep(2**attempt)
            except Exception as error:
                logger.exception("Sending event from %s to dead-letter topic", message.topic())
                publish_dead_letter(producer, message.topic(), message, error)
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        producer.flush(10)
        redis_client.close()
        pool.close()


if __name__ == "__main__":
    main()
