%pip install azure-eventhub fastavro faker --quiet

import uuid, random, io
from datetime import datetime, timezone
from faker import Faker
import fastavro
from azure.eventhub import EventHubProducerClient, EventData

fake = Faker()

# ── Config ──────────────────────────────────────────────────────────────────
CONNECTION_STR = "Endpoint=sb://<event-hubs-namespace>.servicebus.windows.net/;SharedAccessKeyName=<policy-name>;SharedAccessKey=<redacted>"

N_EVENTS = 200

SCHEMAS = {
    "eventos": {
        "eventhub":  "eventos",
        "schema_id": "b5c6de9ed5aa44f7854d5fd55cffeb2a",   # ← pega el GUID del portal
        "definition": {
            "type": "record", "name": "CustomerEvent", "namespace": "com.lakehouse.ntic",
            "fields": [
                {"name": "event_id",    "type": "string"},
                {"name": "event_type",  "type": "string"},
                {"name": "user_id",     "type": "string"},
                {"name": "timestamp",   "type": "string"},
                {"name": "device",      "type": "string"},
                {"name": "properties",  "type": {"type": "map", "values": "string"}, "default": {}}
            ]
        }
    },
    "sensores": {
        "eventhub":  "sensores",
        "schema_id": "dfa7d5abbed54548a3d50f2255740636",  # ← pega el GUID del portal
        "definition": {
            "type": "record", "name": "SensorReading", "namespace": "com.lakehouse.ntic",
            "fields": [
                {"name": "sensor_id",     "type": "string"},
                {"name": "timestamp",     "type": "string"},
                {"name": "temperature",   "type": "double"},
                {"name": "humidity",      "type": "double"},
                {"name": "soil_moisture", "type": "double"},
                {"name": "location",      "type": "string"}
            ]
        }
    }
}

# ── Encoder Avro compatible con Azure Schema Registry ───────────────────────
def avro_encode(record, schema_dict):
    parsed = fastavro.parse_schema(schema_dict)
    buf    = io.BytesIO()
    fastavro.schemaless_writer(buf, parsed, record)
    return buf.getvalue()

# ── Generadores ─────────────────────────────────────────────────────────────
def make_customer_event():
    return {
        "event_id":   str(uuid.uuid4()),
        "event_type": random.choice(["page_view", "add_to_cart", "purchase", "login", "logout", "search"]),
        "user_id":    f"user-{random.randint(1, 500):04d}",
        "timestamp":  datetime.now(timezone.utc).isoformat(),
        "device":     random.choice(["mobile", "desktop", "tablet"]),
        "properties": {
            "session_id":  str(uuid.uuid4())[:8],
            "country":     fake.country_code(),
            "app_version": random.choice(["2.1.0", "2.2.0", "3.0.0"]),
        }
    }

def make_sensor_reading():
    return {
        "sensor_id":     f"SNS-{random.randint(1, 50):03d}",
        "timestamp":     datetime.now(timezone.utc).isoformat(),
        "temperature":   round(random.uniform(15.0, 40.0), 2),
        "humidity":      round(random.uniform(30.0, 90.0), 2),
        "soil_moisture": round(random.uniform(10.0, 80.0), 2),
        "location":      random.choice(["Invernadero-A", "Invernadero-B", "Campo-Norte", "Campo-Sur", "Almacen-1"]),
    }

# ── Productor ────────────────────────────────────────────────────────────────
def send_events(topic_key, generate_fn):
    cfg      = SCHEMAS[topic_key]
    producer = EventHubProducerClient.from_connection_string(
        conn_str      = CONNECTION_STR,
        eventhub_name = cfg["eventhub"],
    )

    with producer:
        batch = producer.create_batch()
        for _ in range(N_EVENTS):
            event              = EventData(body=avro_encode(generate_fn(), cfg["definition"]))
            event.content_type = f"avro/binary+{cfg['schema_id']}"   # ← clave para deserializar
            try:
                batch.add(event)
            except ValueError:
                producer.send_batch(batch)
                batch = producer.create_batch()
                batch.add(event)
        producer.send_batch(batch)

    print(f"[{cfg['eventhub']}] {N_EVENTS} eventos enviados ✓")

# ── Main ─────────────────────────────────────────────────────────────────────
send_events("eventos",  make_customer_event)
send_events("sensores", make_sensor_reading)
