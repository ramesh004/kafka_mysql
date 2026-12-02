import json
import time

from kafka import KafkaConsumer

from config import BOOTSTRAP_SERVERS, TOPIC
from db import create_table, get_connection, insert_message

MAX_ATTEMPTS = 5   # kafka-python-ng sometimes crashes on Windows while joining the group


def deserialize(raw):
    """Decode JSON when possible; keep plain text (e.g. from the console producer) as a string.

    Without this, one non-JSON message makes json.loads raise ValueError every time it is
    read, and the consumer keeps retrying on the same message without ever getting past it.
    """
    text = raw.decode("utf-8", errors="replace")
    try:
        return json.loads(text)
    except ValueError:
        return text


def make_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="demo-group",
        auto_offset_reset="earliest",   # read from the start if no committed offset exists
        enable_auto_commit=True,
        value_deserializer=deserialize,
        consumer_timeout_ms=10_000,     # stop iterating after 10 s with no new messages
    )


def close_quietly(consumer):
    try:
        consumer.close()
    except Exception:
        pass  # the connection may already be broken after a crash


def handle(msg, conn):
    print(
        f"Received: '{msg.value}' <- topic={msg.topic} "
        f"partition={msg.partition} offset={msg.offset} "
        f"key={msg.key.decode() if msg.key else None}",
        flush=True,
    )
    if insert_message(conn, msg):
        print("  saved to MySQL", flush=True)
    else:
        print("  already in MySQL, skipped", flush=True)


def main():
    conn = get_connection()
    try:
        create_table(conn)
        for attempt in range(1, MAX_ATTEMPTS + 1):
            consumer = make_consumer()
            print(f"Listening on '{TOPIC}' (Ctrl+C to stop)...", flush=True)
            try:
                for msg in consumer:
                    handle(msg, conn)
                close_quietly(consumer)
                print("Consumer closed.", flush=True)
                return
            except KeyboardInterrupt:
                close_quietly(consumer)
                print("Consumer closed.", flush=True)
                return
            except ValueError as exc:
                close_quietly(consumer)
                if attempt == MAX_ATTEMPTS:
                    print(f"Giving up after {MAX_ATTEMPTS} attempts: {exc}", flush=True)
                    return
                print(f"Connection glitch ({exc}); retrying {attempt + 1}/{MAX_ATTEMPTS}...", flush=True)
                time.sleep(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
