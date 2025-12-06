import json
import random
import uuid
import time
from datetime import datetime
from kafka import KafkaProducer

# ---------------------------------------------
# Event Hubs Kafka Configuration 🛠️
# ---------------------------------------------
EVENTHUBS_NAMESPACE = "ecommerce-analytics-namespace.servicebus.windows.net"  # Example: myhubnamespace.servicebus.windows.net
EVENT_HUB_NAME = "ecommerce-eh"
CONNECTION_STRING = "Endpoint=sb://ecommerce-analytics-namespace.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=RKBX402JTcb/NBNp4MHNrLBzE5482MPLO+AEhHBOCJs="

# Initialize Kafka Producer for Event Hubs
producer = KafkaProducer(
    bootstrap_servers=[f"{EVENTHUBS_NAMESPACE}:9093"],
    security_protocol="SASL_SSL",
    sasl_mechanism="PLAIN",
    sasl_plain_username="$ConnectionString",
    sasl_plain_password=CONNECTION_STRING,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# ---------------------------------------------
# Reference Data
# ---------------------------------------------
manufacturers = ["TI", "NXP", "ST", "ADI", "MICROCHIP", "INFINEON"]
regions = ["US", "EU", "APAC", "LATAM"]
customer_types = ["INDIVIDUAL", "SMB", "ENTERPRISE"]

parts = [
    {"part_number": "TPS7A1633", "manufacturer": "TI", "category": "LDO"},
    {"part_number": "TPS54202", "manufacturer": "TI", "category": "DC-DC"},
    {"part_number": "LM358", "manufacturer": "TI", "category": "OPAMP"},
    {"part_number": "STM32F103", "manufacturer": "ST", "category": "MCU"},
    {"part_number": "LPC1768", "manufacturer": "NXP", "category": "MCU"},
    {"part_number": "ADXL345", "manufacturer": "ADI", "category": "SENSOR"},
    {"part_number": "ATSAMD21G18", "manufacturer": "MICROCHIP", "category": "MCU"},
    {"part_number": "IRF540N", "manufacturer": "INFINEON", "category": "MOSFET"},
]

# ---------------------------------------------
# Helper Functions
# ---------------------------------------------
def now_iso():
    return datetime.utcnow().isoformat(timespec="milliseconds") + "Z"

def random_session():
    return f"sess_{uuid.uuid4().hex[:16]}"

def inject_dirty_data(event):
    # ~20% chance to make dirty
    if random.random() < 0.20:
        dirty_type = random.choice(["missing_field", "bad_timestamp", "wrong_type"])

        if dirty_type == "missing_field":
            drop_candidates = [k for k in event.keys() if k not in ("event_id", "event_type")]
            if drop_candidates:
                event.pop(random.choice(drop_candidates), None)

        elif dirty_type == "bad_timestamp":
            event["timestamp"] = "not-a-valid-timestamp"

        elif dirty_type == "wrong_type":
            if "quantity" in event:
                event["quantity"] = "INVALID"

        event["_is_dirty_simulated"] = True
    else:
        event["_is_dirty_simulated"] = False

    return event

def generate_event():
    part = random.choice(parts)
    event_type = random.choice(["product_view", "add_to_cart", "order_placed"])

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": now_iso(),
        "user_id": f"user_{random.randint(1, 2000)}",
        "session_id": random_session(),
        "region": random.choice(regions),
        "customer_type": random.choice(customer_types),
        "part_number": part["part_number"],
        "manufacturer": part["manufacturer"],
        "category": part["category"]
    }

    if event_type == "add_to_cart":
        event["quantity"] = random.randint(1, 10)

    if event_type == "order_placed":
        qty = random.randint(1, 100)
        price = round(random.uniform(0.1, 50.0), 2)
        event["order_id"] = f"ORD-{random.randint(100000,999999)}"
        event["quantity"] = qty
        event["price_per_unit"] = price
        event["total_amount"] = qty * price

    return inject_dirty_data(event)

# ---------------------------------------------
# Streaming Loop
# ---------------------------------------------
if __name__ == "__main__":
    print("🚀 Event streaming started...")
    while True:
        e = generate_event()
        producer.send(EVENT_HUB_NAME, e)
        print(f"Sent event → {e}")
        time.sleep(1)
