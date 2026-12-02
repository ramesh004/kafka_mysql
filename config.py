import os

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "demo-events"

# MySQL settings. Set MYSQL_USER and MYSQL_PASSWORD as environment variables.
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "NewPassword123!")
MYSQL_DB = os.getenv("MYSQL_DB", "ramesh")
