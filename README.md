# Kafka → MySQL Demo

A producer sends messages to a Kafka topic, and a consumer reads them and writes each one into a MySQL table.

```
producer.py  ──►  Kafka topic "demo-events"  ──►  consumer.py  ──►  MySQL  ramesh.kafka_messages
```

## Files

| File | Purpose |
|---|---|
| `producer.py` | Sends 100 messages per run (`message from producer N-ram`). Each run continues from the last number sent. |
| `consumer.py` | Reads new messages from the topic, prints each one, and saves it to MySQL. |
| `db.py` | MySQL connection, table creation, and insert logic. |
| `config.py` | Kafka and MySQL settings. Reads the MySQL username and password from environment variables. |
| `docker-compose.yml` | Starts a local Kafka broker on `localhost:9092`. |
| `requirements.txt` | Python dependencies. |

## Prerequisites

- Python 3.10+
- Docker Desktop
- A running MySQL server on `localhost:3306` with a database named `ramesh`

## Setup

1. **Start Kafka**
   ```
   docker compose up -d
   ```

2. **Install Python packages**
   ```
   python -m venv .venv
   .venv\Scripts\activate
   pip install -r requirements.txt
   ```

3. **Set the MySQL login** in the same terminal you'll run the scripts from. These variables are not saved, so set them again in each new terminal:
   ```
   $env:MYSQL_USER="your_user"
   $env:MYSQL_PASSWORD="your_password"
   ```
   Optional: `MYSQL_HOST` (default `localhost`), `MYSQL_PORT` (default `3306`), `MYSQL_DB` (default `ramesh`).

## Running the demo

Run the consumer first so it's listening, then run the producer:

```
python consumer.py
python producer.py
```

- `producer.py` sends 100 messages per run. The first run sends numbers 1–100, the next run sends 101–200, and so on. The last number sent is saved in `producer_counter.txt`. Delete that file to start over at 1.
- `consumer.py` prints each message and inserts it into MySQL. A message that is already stored is skipped, so each Kafka message is saved only once.

## Checking the table

```sql
use ramesh;
select * from kafka_messages;
```

The table is created automatically the first time `consumer.py` connects. Its columns are `id`, `topic`, `partition_id`, `kafka_offset`, `message_key`, `message`, and `received_at`.

## Troubleshooting

- **`NoBrokersAvailable`** from the producer: Kafka isn't running. Run `docker compose up -d` and wait a few seconds.
- **`Access denied for user`**: `MYSQL_USER` or `MYSQL_PASSWORD` isn't set in this terminal. Set them again as shown in step 3.
- **`ValueError: Invalid file descriptor: -1`** from the consumer: a Windows socket issue in `kafka-python-ng`. `consumer.py` retries up to 5 times automatically.
- **Consumer prints nothing**: `demo-group` has already read every message in the topic. Only new messages are shown, unless the group is changed.

## Notes from earlier

Earlier note in this repo (kept for reference; the setup steps above now cover it):

- Add the MySQL user name and password (this project reads them from environment variables, see Setup step 3).
- The producer produces the data and the consumer writes it into a MySQL table.
- Check the data with:

  ```sql
  use ramesh;
  select * from kafka_messages;
  ```
