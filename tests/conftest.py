import json
import os
import shutil
import tempfile

# Set before anything imports ledger_cdc.config: a file-based catalog, so tests need no servers.
os.environ["LEDGER_CATALOG"] = "hadoop"
os.environ["LEDGER_WAREHOUSE"] = tempfile.mkdtemp(prefix="ledger-test-")

import pytest

from ledger_cdc import bronze, config
from ledger_cdc.config import NOTIFICATION_TOPIC, TRANSACTION_TOPIC
from ledger_cdc.spark import get_spark
from ledger_cdc.tables import create_tables

KEYS = {"customers": "customer_id", "accounts": "account_id", "transfers": "transfer_id"}
TS = "2026-12-01T10:00:00Z"


@pytest.fixture(scope="session")
def session():
    spark = get_spark(
        "tests",
        # Tables here have a handful of rows, so skip work that only pays off on big ones.
        {
            "spark.sql.shuffle.partitions": "1",
            "spark.sql.codegen.wholeStage": "false",
            "spark.driver.extraJavaOptions": "-XX:TieredStopAtLevel=1",
        },
    )
    create_tables(spark)
    yield spark
    spark.stop()


@pytest.fixture(scope="session")
def empty_lake(session, tmp_path_factory):
    return shutil.copytree(config.WAREHOUSE, tmp_path_factory.mktemp("lake") / "empty")


@pytest.fixture
def spark(session, empty_lake):
    """Empty tables for every test. The catalog is a folder, so copying it back is a reset."""
    shutil.rmtree(config.WAREHOUSE)
    shutil.copytree(empty_lake, config.WAREHOUSE)
    return session


def account(account_id, balance, opening=1000):
    return {
        "account_id": account_id, "customer_id": account_id, "status": "active",
        "opening_balance_paise": opening, "balance_paise": balance, "updated_at": TS,
    }  # fmt: skip


def customer(customer_id, city="Pune", tier="low"):
    return {
        "customer_id": customer_id, "full_name": "hash", "email": "hash",
        "city": city, "risk_tier": tier, "updated_at": TS,
    }  # fmt: skip


def transfer(transfer_id, payer, payee, amount, status="settled"):
    return {
        "transfer_id": transfer_id, "from_account_id": payer, "to_account_id": payee,
        "amount_paise": amount, "status": status, "created_at": TS, "updated_at": TS,
    }  # fmt: skip


class Stream:
    """Writes the messages Debezium would send, and lands chosen ones in bronze as batches."""

    def __init__(self, spark):
        self.spark = spark
        self.batch_id = 0
        self.offsets = {}

    def message(self, topic, body, key=None):
        return {"topic": topic, "key": key, "body": body}

    def change(self, op, table, row, lsn, xid):
        source = {"table": table, "lsn": lsn, "txId": xid, "ts_us": 1_790_000_000_000_000 + lsn}
        after = None if op == "d" else row
        key = json.dumps({KEYS[table]: row[KEYS[table]]})
        return self.message(f"ledger.public.{table}", {"after": after, "source": source, "op": op}, key)

    def end(self, xid, commit_lsn, count):
        return self.message(
            TRANSACTION_TOPIC, {"status": "END", "id": f"{xid}:{commit_lsn}", "event_count": count}
        )

    def snapshot(self, lsn=100, **tables):
        """Messages for a complete initial snapshot."""
        rows = [self.change("r", t, r, lsn, 1) for t, rs in tables.items() for r in rs]
        notes = [
            {
                "type": "TABLE_SCAN_COMPLETED", "aggregate_type": "Initial Snapshot", "timestamp": 1,
                "additional_data": {
                    "scanned_collection": f"public.{t}", "total_rows_scanned": str(len(tables.get(t, []))),
                },
            }
            for t in KEYS
        ]  # fmt: skip
        notes.append({"type": "COMPLETED", "aggregate_type": "Initial Snapshot", "timestamp": 2})
        return rows + [self.message(NOTIFICATION_TOPIC, n) for n in notes]

    def land(self, *messages):
        """Append messages to bronze as one batch, through the same parser as the real thing."""
        self.batch_id += 1
        rows = []
        for m in messages:
            offset = self.offsets.get(m["topic"], 0)
            self.offsets[m["topic"]] = offset + 1
            rows.append((m["topic"], 0, offset, m["key"], json.dumps(m["body"])))
        frame = self.spark.createDataFrame(
            rows, "topic STRING, partition INT, offset BIGINT, key STRING, value STRING"
        )
        bronze.append(
            bronze.parse(frame, self.batch_id), self.batch_id, {t: {"0": n} for t, n in self.offsets.items()}
        )


@pytest.fixture
def stream(spark):
    return Stream(spark)
