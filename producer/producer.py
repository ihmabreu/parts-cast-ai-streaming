"""Produce synthetic demand and current inventory to Confluent Cloud."""

from __future__ import annotations

import argparse
import logging
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS = ROOT / "schemas"
WAREHOUSE_ID = "demo-warehouse"
PARTS = (
    {"part_id": "brake-pad-kit", "on_hand": 24, "lead_time_days": 3, "min_order_qty": 10, "unit_price": 42.50},
    {"part_id": "oil-filter", "on_hand": 35, "lead_time_days": 2, "min_order_qty": 12, "unit_price": 8.75},
    {"part_id": "wheel-speed-sensor", "on_hand": 12, "lead_time_days": 5, "min_order_qty": 4, "unit_price": 31.00},
)
LOG = logging.getLogger("partscast.producer")


def load_schema(name: str) -> str:
    """Load an Avro schema from the repository schema directory."""
    return (SCHEMAS / name).read_text(encoding="utf-8")


def apply_usage(stock: dict[str, int], record: dict[str, Any]) -> int:
    """Subtract one usage event from the stock of its part, never below zero, and return the new level."""
    part_id = record["part_id"]
    stock[part_id] = max(0, stock[part_id] - record["quantity"])
    return stock[part_id]


def historical_usage(history_buckets: int, now: datetime | None = None) -> Iterator[dict[str, Any]]:
    """Yield per-minute history in event-time order for each part."""
    current_time = now or datetime.now(timezone.utc)
    start = current_time - timedelta(minutes=history_buckets + 1)
    for bucket in range(history_buckets):
        event_time = start + timedelta(minutes=bucket)
        for part in PARTS:
            baseline = {"brake-pad-kit": 2, "oil-filter": 1, "wheel-speed-sensor": 1}[part["part_id"]]
            yield {
                "part_id": part["part_id"],
                "warehouse_id": WAREHOUSE_ID,
                "quantity": baseline + (1 if bucket % 7 == 0 else 0),
                "event_time": event_time,
            }


def live_usage(
    spike_after: int | None,
    interval_seconds: float,
    rng: random.Random,
    spike_count: int | None = None,
) -> Iterator[dict[str, Any]]:
    """Yield live usage, optionally injecting bounded demand spikes on randomly chosen parts.

    Spikes cycle through all parts in a shuffled order, so every part gets one
    spike before any part gets a second one.
    """
    counter = 0
    spikes = 0
    spike_order: list[str] = []
    spike_target: str | None = None
    while True:
        part = PARTS[counter % len(PARTS)]
        part_id = part["part_id"]
        baseline = {"brake-pad-kit": 2, "oil-filter": 1, "wheel-speed-sensor": 1}[part_id]
        quantity = baseline
        if (
            spike_after is not None
            and counter >= spike_after
            and (spike_count is None or spikes < spike_count)
        ):
            if spike_target is None:
                if not spike_order:
                    spike_order = rng.sample([p["part_id"] for p in PARTS], len(PARTS))
                spike_target = spike_order.pop(0)
            if part_id == spike_target:
                quantity += rng.randint(8, 14)
                spikes += 1
                spike_target = None
        yield {
            "part_id": part_id,
            "warehouse_id": WAREHOUSE_ID,
            "quantity": quantity,
            "event_time": datetime.now(timezone.utc),
        }
        counter += 1
        time.sleep(interval_seconds)


def _client_config() -> tuple[dict[str, str], dict[str, str]]:
    load_dotenv(ROOT / ".env")
    required = (
        "BOOTSTRAP_SERVERS",
        "KAFKA_API_KEY",
        "KAFKA_API_SECRET",
        "SCHEMA_REGISTRY_URL",
        "SCHEMA_REGISTRY_API_KEY",
        "SCHEMA_REGISTRY_API_SECRET",
    )
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise RuntimeError(f"Missing required .env settings: {', '.join(missing)}")
    kafka = {
        "bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
    }
    schema_registry = {
        "url": os.environ["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": (
            f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:"
            f"{os.environ['SCHEMA_REGISTRY_API_SECRET']}"
        ),
    }
    return kafka, schema_registry


def _deliver(err: Any, message: Any) -> None:
    if err is not None:
        LOG.error("Delivery failed for %s: %s", message.topic(), err)


def run(
    history_buckets: int,
    spike_after: int | None,
    interval_seconds: float,
    spike_count: int | None = None,
    seed: int | None = None,
) -> None:
    kafka_config, sr_config = _client_config()
    producer = Producer(kafka_config)
    registry = SchemaRegistryClient(sr_config)
    string_serializer = StringSerializer("utf_8")

    def avro_serializer(schema_name: str) -> AvroSerializer:
        return AvroSerializer(
            registry,
            load_schema(schema_name),
            to_dict=lambda record, _ctx: record,
        )

    inventory_serializer = avro_serializer("inventory.avsc")
    supplier_serializer = avro_serializer("suppliers.avsc")
    usage_serializer = avro_serializer("parts_usage.avsc")

    def produce_inventory(part_id: str, on_hand: int, updated_at: datetime) -> None:
        inventory = {
            "part_id": part_id,
            "warehouse_id": WAREHOUSE_ID,
            "on_hand": on_hand,
            "updated_at": updated_at,
        }
        producer.produce(
            "inventory",
            key=string_serializer(part_id),
            value=inventory_serializer(inventory, SerializationContext("inventory", MessageField.VALUE)),
            on_delivery=_deliver,
        )

    now = datetime.now(timezone.utc)
    stock = {part["part_id"]: part["on_hand"] for part in PARTS}
    for part in PARTS:
        produce_inventory(part["part_id"], part["on_hand"], now)
        supplier = {
            "part_id": part["part_id"],
            "supplier_id": f"supplier-{part['part_id']}",
            "lead_time_days": part["lead_time_days"],
            "min_order_qty": part["min_order_qty"],
            "unit_price": part["unit_price"],
        }
        producer.produce(
            "suppliers",
            key=string_serializer(part["part_id"]),
            value=supplier_serializer(supplier, SerializationContext("suppliers", MessageField.VALUE)),
            on_delivery=_deliver,
        )

    seeded = 0
    for record in historical_usage(history_buckets, now):
        producer.produce(
            "parts_usage",
            value=usage_serializer(record, SerializationContext("parts_usage", MessageField.VALUE)),
            on_delivery=_deliver,
        )
        seeded += 1
        producer.poll(0)
    producer.flush()
    LOG.info("Published %s inventory/supplier snapshots and %s historical usage events", len(PARTS), seeded)

    rng = random.Random(seed)
    for record in live_usage(spike_after, interval_seconds, rng, spike_count):
        # Publish the new stock level before the usage event, so an agent triggered by the event sees it.
        produce_inventory(record["part_id"], apply_usage(stock, record), record["event_time"])
        producer.produce(
            "parts_usage",
            value=usage_serializer(record, SerializationContext("parts_usage", MessageField.VALUE)),
            on_delivery=_deliver,
        )
        producer.poll(0)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history-buckets", type=int, default=30, help="Historical minute buckets per part.")
    parser.add_argument("--spike-after", type=int, default=None, help="Inject demand spikes on random parts after N live events.")
    parser.add_argument(
        "--spike-count",
        type=int,
        default=None,
        help="Limit the number of spiked events (each one triggers an agent call). Default: unlimited.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Random seed for spike parts and sizes. Default: a different order on each run.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=20.0,
        help="Delay between live events. The default sends one event per part per minute, matching the seeded history.",
    )
    args = parser.parse_args()
    if args.history_buckets < 10:
        parser.error("--history-buckets must be at least 10 for the forecast model.")
    if args.interval_seconds <= 0:
        parser.error("--interval-seconds must be greater than zero.")
    if args.spike_count is not None and args.spike_count < 1:
        parser.error("--spike-count must be at least 1.")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.history_buckets, args.spike_after, args.interval_seconds, args.spike_count, args.seed)


if __name__ == "__main__":
    main()
