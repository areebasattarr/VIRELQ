
import csv
import json
import time
import math
from datetime import datetime, timezone
from pathlib import Path

import pika
from sqlalchemy.dialects.postgresql import insert

from backend.config import settings
from backend.events import publish_batch_event
from backend.database import SessionLocal
from backend.models import (
    EnergyReading,
    SolarReading,
    WeatherReading,
    SolarReference,
    ProcessedBatch,
)
from backend.queue import (
    MAIN_QUEUE,
    RETRY_QUEUE,
    DLQ_QUEUE,
    DLX_EXCHANGE,
    get_connection,
)
from prometheus_client import start_http_server

from backend.metrics import (
    batches_processed_total,
    batches_failed_total,
    batch_processing_seconds,
    rows_written_total,
    worker_busy,
)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"

MAX_RETRIES = 2


def parse_timestamp(value):
    """Convert source timestamps into timezone-aware datetimes."""
    value = str(value).strip()

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        # PVGIS timestamps commonly look like 20230101:0010
        parsed = datetime.strptime(value, "%Y%m%d:%H%M")

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed




def require_text(value, field_name):
    if value is None or not str(value).strip():
        raise ValueError(f"Missing or empty field: {field_name}")

    return str(value).strip()


def require_number(value, field_name, minimum=None, maximum=None):
    if value is None or str(value).strip() == "":
        raise ValueError(f"Missing numeric field: {field_name}")

    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"Invalid numeric field: {field_name}")

    if not math.isfinite(number):
        raise ValueError(f"Non-finite value in {field_name}")

    if minimum is not None and number < minimum:
        raise ValueError(f"{field_name} cannot be below {minimum}")

    if maximum is not None and number > maximum:
        raise ValueError(f"{field_name} cannot exceed {maximum}")

    return number


def require_timestamp(value):
    if value is None or not str(value).strip():
        raise ValueError("Missing timestamp")

    return parse_timestamp(value)


def read_raw_file(metadata):
    raw_path = RAW_DIR / metadata["file_name"]

    if not raw_path.exists():
        raise FileNotFoundError(f"Raw file not found: {raw_path}")

    return raw_path.read_bytes()



def transform_csv(raw_bytes, data_type, batch_id, site_id):
    text = raw_bytes.decode("utf-8-sig")

    lines = [
        line for line in text.splitlines()
        if line.strip()
    ]

    reader = csv.DictReader(lines)

    if not reader.fieldnames:
        raise ValueError("CSV file has no headers")

    rows = []

    for row_number, item in enumerate(reader, start=2):

        if data_type == "energy":
            rows.append({
                "batch_id": batch_id,
                "site_id": site_id,
                "timestamp": require_timestamp(item.get("timestamp")),
                "meter_id": require_text(item.get("meter_id"), "meter_id"),
                "consumption_kw": require_number(
                    item.get("consumption_kw"), "consumption_kw", minimum=0
                ),
                "grid_import_kw": require_number(
                    item.get("grid_import_kw"), "grid_import_kw", minimum=0
                ),
                "grid_export_kw": require_number(
                    item.get("grid_export_kw"), "grid_export_kw", minimum=0
                ),
                "status": require_text(item.get("status"), "status"),
            })

        elif data_type == "solar":
            rows.append({
                "batch_id": batch_id,
                "site_id": site_id,
                "timestamp": require_timestamp(item.get("timestamp")),
                "inverter_id": require_text(
                    item.get("inverter_id"), "inverter_id"
                ),
                "power_kw": require_number(
                    item.get("power_kw"), "power_kw", minimum=0
                ),
                "energy_kwh": require_number(
                    item.get("energy_kwh"), "energy_kwh", minimum=0
                ),
                "irradiance_w_m2": require_number(
                    item.get("irradiance_w_m2"),
                    "irradiance_w_m2",
                    minimum=0,
                ),
                "inverter_status": require_text(
                    item.get("inverter_status"), "inverter_status"
                ),
            })

        else:
            raise ValueError(f"Unsupported CSV data type: {data_type}")

    if not rows:
        raise ValueError("CSV contains no data rows")

    return rows

   
def transform_open_meteo(raw_bytes, batch_id, site_id):
    payload = json.loads(raw_bytes.decode("utf-8"))
    hourly = payload["hourly"]

    required_fields = [
        "time",
        "temperature_2m",
        "relative_humidity_2m",
        "cloud_cover",
        "shortwave_radiation",
        "wind_speed_10m",
    ]

    for field in required_fields:
        if field not in hourly:
            raise ValueError(f"Missing Open-Meteo field: {field}")

    lengths = {len(hourly[field]) for field in required_fields}

    if len(lengths) != 1:
        raise ValueError("Open-Meteo arrays have inconsistent lengths")

    rows = []

    for index, timestamp in enumerate(hourly["time"]):
        rows.append({
            "batch_id": batch_id,
            "site_id": site_id,
            "timestamp": require_timestamp(timestamp),
            "temperature_c": require_number(
                hourly["temperature_2m"][index], "temperature_c"
            ),
            "humidity_pct": require_number(
                hourly["relative_humidity_2m"][index],
                "humidity_pct", minimum=0, maximum=100
            ),
            "cloud_cover_pct": require_number(
                hourly["cloud_cover"][index],
                "cloud_cover_pct", minimum=0, maximum=100
            ),
            "irradiance_w_m2": require_number(
                hourly["shortwave_radiation"][index],
                "irradiance_w_m2", minimum=0
            ),
            "wind_speed_kmh": require_number(
                hourly["wind_speed_10m"][index],
                "wind_speed_kmh", minimum=0
            ),
        })

    if not rows:
        raise ValueError("Open-Meteo contains no records")

    return rows

def transform_pvgis(raw_bytes, batch_id, site_id):
    payload = json.loads(raw_bytes.decode("utf-8"))

    hourly = payload.get("outputs", {}).get("hourly")

    if not isinstance(hourly, list) or not hourly:
        raise ValueError("PVGIS hourly data is missing or empty")

    rows = []

    required_fields = ["time", "P", "G(i)", "T2m", "WS10m"]

    for index, item in enumerate(hourly, start=1):

        for field in required_fields:
            if field not in item:
                raise ValueError(
                    f"Missing PVGIS field {field} at row {index}"
                )

        rows.append({
            "batch_id": batch_id,
            "site_id": site_id,
            "timestamp": require_timestamp(item["time"]),
            "power_kw": require_number(
                item["P"], "PVGIS power", minimum=0
            ) / 1000,
            "irradiance_w_m2": require_number(
                item["G(i)"], "PVGIS irradiance", minimum=0
            ),
            "temperature_c": require_number(
                item["T2m"], "PVGIS temperature"
            ),
            "wind_speed_ms": require_number(
                item["WS10m"], "PVGIS wind speed", minimum=0
            ),
        })

    return rows


def save_rows(model, rows, unique_columns):
    if not rows:
        return 0

    statement = (
        insert(model)
        .values(rows)
        .on_conflict_do_nothing(index_elements=unique_columns)
    )

    with SessionLocal() as db:
        result = db.execute(statement)
        db.commit()
        return result.rowcount


def update_batch_status(batch_id, status):
    with SessionLocal() as db:
        batch = db.get(ProcessedBatch, batch_id)

        if batch is not None:
            batch.status = status

            if status == "done":
                batch.processed_at = datetime.now(timezone.utc)

            db.commit()


def process_batch(metadata):
    batch_id = metadata["batch_id"]
    source = metadata["source"]
    data_type = metadata["data_type"]
    site_id = metadata["site_id"]

    raw_bytes = read_raw_file(metadata)

    if source == "open_meteo":
        rows = transform_open_meteo(raw_bytes, batch_id, site_id)
        model = WeatherReading
        unique_columns = ["site_id", "timestamp"]

    elif source == "pvgis":
        rows = transform_pvgis(raw_bytes, batch_id, site_id)
        model = SolarReference
        unique_columns = ["site_id", "timestamp"]

    elif data_type == "energy":
        rows = transform_csv(raw_bytes, data_type, batch_id, site_id)
        model = EnergyReading
        unique_columns = ["site_id", "meter_id", "timestamp"]

    elif data_type == "solar":
        rows = transform_csv(raw_bytes, data_type, batch_id, site_id)
        model = SolarReading
        unique_columns = ["site_id", "inverter_id", "timestamp"]

    else:
        raise ValueError(f"Unsupported batch source: {source}")

    inserted = save_rows(model, rows, unique_columns)

    with SessionLocal() as db:
        batch = db.get(ProcessedBatch, batch_id)

        if batch is not None:
            batch.status = "done"
            batch.record_count = len(rows)
            batch.processed_at = datetime.now(timezone.utc)
            db.commit()

    print(
        f"[DONE] {batch_id} | {data_type} | "
        f"Read: {len(rows)} | Inserted: {inserted}"
    )
    return inserted

def publish_retry(channel, body, properties, retry_count):
    headers = dict(properties.headers or {})
    headers["x-retry-count"] = retry_count

    retry_properties = pika.BasicProperties(
        delivery_mode=2,
        content_type="application/json",
        message_id=properties.message_id,
        headers=headers,
    )

    channel.basic_publish(
        exchange="",
        routing_key=RETRY_QUEUE,
        body=body,
        properties=retry_properties,
        mandatory=True,
    )


def publish_to_dlq(channel, body, properties):
    channel.basic_publish(
        exchange=DLX_EXCHANGE,
        routing_key=MAIN_QUEUE,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=2,
            content_type="application/json",
            message_id=properties.message_id,
            headers=properties.headers or {},
        ),
        mandatory=True,
    )



def on_message(channel, method, properties, body):
    start_time = time.perf_counter()
    worker_busy.inc()

    try:
        try:
            metadata = json.loads(body.decode("utf-8"))
            batch_id = metadata["batch_id"]

            update_batch_status(batch_id, "processing")
            publish_batch_event("batch.processing", batch_id)
            inserted = process_batch(metadata)

            channel.basic_ack(delivery_tag=method.delivery_tag)

            batches_processed_total.inc()
            rows_written_total.inc(inserted)
            publish_batch_event("batch.done", batch_id, {"rows_inserted": inserted})

        except Exception as error:
            headers = properties.headers or {}
            retry_count = int(headers.get("x-retry-count", 0))
            batch_id = properties.message_id or "unknown"

            print(f"[ERROR] Batch {batch_id}: {error}")

            if retry_count < MAX_RETRIES:
                try:
                    update_batch_status(batch_id, "pending")
                    publish_retry(
                        channel, body, properties, retry_count + 1
                    )
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                    print(f"[RETRY] {batch_id} | Attempt {retry_count + 1}")

                except Exception as retry_error:
                    print(f"[RETRY ERROR] {retry_error}")
                    channel.basic_nack(
                        delivery_tag=method.delivery_tag,
                        requeue=True,
                    )

            else:
                try:
                    update_batch_status(batch_id, "failed")
                    publish_to_dlq(channel, body, properties)
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                    batches_failed_total.inc()
                    print(f"[DLQ] {batch_id} moved to dead letter queue")

                    publish_batch_event("batch.failed", batch_id, {"error": str(error)})

                except Exception as dlq_error:
                    print(f"[DLQ ERROR] {dlq_error}")
                    channel.basic_nack(
                        delivery_tag=method.delivery_tag,
                        requeue=True,
                    )

    finally:
        batch_processing_seconds.observe(
            time.perf_counter() - start_time
        )
        worker_busy.dec()


def start_worker():
    start_http_server(8001)

    while True:
        connection = None

        try:
            print("[WORKER] Connecting to RabbitMQ...")

            connection = get_connection()
            channel = connection.channel()

            channel.confirm_delivery()
            channel.basic_qos(prefetch_count=1)

            channel.basic_consume(
                queue=MAIN_QUEUE,
                on_message_callback=on_message,
            )

            print("[WORKER] VIRELQ worker started.")
            print("[WORKER] Waiting for batches...")

            channel.start_consuming()

        except KeyboardInterrupt:
            print("\n[WORKER] Stopping...")
            break

        except (pika.exceptions.AMQPError, OSError) as error:
            print(f"[WORKER] RabbitMQ connection error: {error}")
            print("[WORKER] Retrying in 5 seconds...")
            time.sleep(5)

        finally:
            if connection is not None and connection.is_open:
                connection.close()


if __name__ == "__main__":
    start_worker()
