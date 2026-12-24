"""Settings. Every value can be overridden with an environment variable."""

import os
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

PG_DSN = os.getenv("LEDGER_PG_DSN", "host=localhost port=5433 dbname=ledger user=ledger password=ledger")
KAFKA_BOOTSTRAP = os.getenv("LEDGER_KAFKA", "localhost:9092")
CONNECT_URL = os.getenv("LEDGER_CONNECT", "http://localhost:8083")

# "jdbc" keeps the Iceberg catalog in Postgres. Tests use "hadoop", which needs no server.
CATALOG_TYPE = os.getenv("LEDGER_CATALOG", "jdbc")
CATALOG_URI = os.getenv("LEDGER_CATALOG_URI", "jdbc:postgresql://localhost:5433/iceberg_catalog")
CATALOG_USER = os.getenv("LEDGER_CATALOG_USER", "ledger")
CATALOG_PASSWORD = os.getenv("LEDGER_CATALOG_PASSWORD", "ledger")
WAREHOUSE = os.getenv("LEDGER_WAREHOUSE", str(ROOT / "lake" / "warehouse"))

# Most messages to take in one batch, so that the backlog after an outage does not arrive all at once.
MAX_BATCH = int(os.getenv("LEDGER_MAX_BATCH", "200000"))

TOPIC_PREFIX = "ledger"
TRANSACTION_TOPIC = f"{TOPIC_PREFIX}.transaction"
NOTIFICATION_TOPIC = f"{TOPIC_PREFIX}.notifications"

CONTRACTS_DIR = ROOT / "contracts"
DBT_DIR = ROOT / "dbt"
CONNECTOR_FILE = ROOT / "connectors" / "ledger.json"


_visits: Counter = Counter()


def failpoint(name: str) -> None:
    """Die on the spot, like `kill -9`, when a drill asks for a crash at this line.

    LEDGER_FAILPOINT=<name>:<n> means: die the n-th time this line is reached.
    """
    _visits[name] += 1
    if os.getenv("LEDGER_FAILPOINT") == f"{name}:{_visits[name]}":
        print(f"FAILPOINT {name}: process killed", flush=True)
        os._exit(137)
