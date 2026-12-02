import json
from pathlib import Path

from kafka import KafkaProducer

from config import BOOTSTRAP_SERVERS, TOPIC

BATCH_SIZE = 100
COUNTER_FILE = Path(__file__).with_name("producer_counter.txt")  # remembers the last number sent


def load_last_number() -> int:
    if COUNTER_FILE.exists():
        return int(COUNTER_FILE.read_text().strip())
    return 0


def save_last_number(number: int) -> None:
    COUNTER_FILE.write_text(str(number))


def on_send_success(metadata, text):
    print(
        f"Sent: '{text}' -> topic={metadata.topic} "
        f"partition={metadata.partition} offset={metadata.offset}",
        flush=True,
    )


def on_send_error(exc):
    print(f"Delivery failed: {exc}", flush=True)


def main():
    start = load_last_number() + 1
    numbers = range(start, start + BATCH_SIZE)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
    )

    errors = []

    def record_error(exc):
        errors.append(exc)
        on_send_error(exc)

    for n in numbers:
        text = f"message from producer {n}-ram"
        future = producer.send(TOPIC, key=str(n), value=text)
        future.add_callback(lambda metadata, text=text: on_send_success(metadata, text))
        future.add_errback(record_error)

    producer.flush()   # block until every message is acknowledged
    producer.close()

    if errors:
        # Don't advance the counter, so the failed numbers are sent again next run.
        print(f"{len(errors)} message(s) failed; counter not updated.")
    else:
        save_last_number(numbers[-1])
        print(f"Sent {BATCH_SIZE} messages to '{TOPIC}' ({numbers[0]} to {numbers[-1]})")


if __name__ == "__main__":
    main()
