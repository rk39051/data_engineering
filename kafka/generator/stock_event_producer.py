import json
import time
import random
from kafka import KafkaProducer
from stock_event_generator import generate_stock_event

# ─────────────────────────────────────────────
# Kafka Producer Setup
# ─────────────────────────────────────────────
producer = KafkaProducer(
    bootstrap_servers=["localhost:29092", "localhost:29093", "localhost:29094"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

TOPIC = "stock-events"

# ─────────────────────────────────────────────
# Main — Produce One Record Per Second
# ─────────────────────────────────────────────
if __name__ == "__main__":
    print(f"Starting Kafka producer → topic: {TOPIC}")
    print("Producing stock market events... (Ctrl+C to stop)\n")

    delayed_events = []

    try:
        while True:
            # Generate a new event
            record = generate_stock_event()
            
            # Decide if this event should be held back (simulate processing/network delay)
            # This makes it reach Kafka LATER than events with a more recent timestamp
            if record["metadata"]["is_late"]:
                print(f"🕒 Holding back event for {record['symbol']} (EventTime: {record['event_time']})")
                delayed_events.append(record)
            else:
                # Send live event
                key = record["symbol"]
                producer.send(TOPIC, key=key, value=record)
                print(f"✅ Sent LIVE | Symbol: {record['symbol']:<10} | Price: {record['trade_details']['price']:>8.2f} | EventTime: {record['event_time']}")

            # Periodically release delayed events to simulate them arriving out of order
            if len(delayed_events) > 0 and random.random() < 0.3:
                late_record = delayed_events.pop(0)
                key = late_record["symbol"]
                producer.send(TOPIC, key=key, value=late_record)
                print(f"⚠️ Sent LATE | Symbol: {late_record['symbol']:<10} | Price: {late_record['trade_details']['price']:>8.2f} | EventTime: {late_record['event_time']} (Arrived late!)")

            time.sleep(5)

    except KeyboardInterrupt:
        print("\n⛔ Producer stopped.")
    finally:
        # Send any remaining delayed events
        for record in delayed_events:
            producer.send(TOPIC, key=record["symbol"], value=record)
        producer.flush()
        producer.close()
