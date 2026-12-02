import json

import pymysql

from config import MYSQL_DB, MYSQL_HOST, MYSQL_PASSWORD, MYSQL_PORT, MYSQL_USER

TABLE = "kafka_messages"

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    id           INT AUTO_INCREMENT PRIMARY KEY,
    topic        VARCHAR(255)  NOT NULL,
    partition_id INT           NOT NULL,
    kafka_offset BIGINT        NOT NULL,
    message_key  VARCHAR(255),
    message      TEXT,
    received_at  TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uq_topic_partition_offset (topic, partition_id, kafka_offset)
)
"""

# INSERT IGNORE skips a row that already exists for the same topic, partition and offset,
# so each Kafka message is stored only once.
INSERT_SQL = f"""
INSERT IGNORE INTO {TABLE} (topic, partition_id, kafka_offset, message_key, message)
VALUES (%s, %s, %s, %s, %s)
"""


def get_connection():
    return pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
        autocommit=True,
    )


def create_table(conn):
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)


def insert_message(conn, msg):
    """Store one Kafka record. Returns True if a new row was inserted."""
    text = msg.value if isinstance(msg.value, str) else json.dumps(msg.value)
    key = msg.key.decode() if msg.key else None
    with conn.cursor() as cur:
        cur.execute(INSERT_SQL, (msg.topic, msg.partition, msg.offset, key, text))
        return cur.rowcount == 1
