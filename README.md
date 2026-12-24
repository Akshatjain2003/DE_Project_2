# Payments CDC lakehouse

[![ci](https://github.com/Akshatjain2003/payments-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Akshatjain2003/payments-cdc-lakehouse/actions/workflows/ci.yml)

A live copy of a payments database in a lakehouse, **where the money adds up in every version a reader can see**, even while the pipeline is being killed.

Postgres → Debezium → Kafka → Spark → Apache Iceberg → dbt. Everything runs on a laptop with Docker.

## The problem

A payment is one transaction in the bank's database: debit one account, credit another, record the transfer. Change data capture turns it into separate messages in separate Kafka topics. Merge them as they arrive, and a dashboard can show money that has left one account and not reached the other.

This pipeline publishes a transaction only when all of it has arrived, and publishes all tables at the same moment.

## The proof

[`drills/run.py`](drills/run.py) runs a small bank with six busy clients. Meanwhile it kills the pipeline at its four worst moments, kills Kafka Connect, restarts Kafka and adds a column to a source table. Then it reopens **every version that was ever published** and audits it.

| Result of the [latest full run](docs/drill_report.json) | |
|---|---|
| Transactions captured | 55,514 (277,016 change events) |
| Transactions that arrived in pieces, in different batches | 2,519 |
| Transactions that overlapped another one | 17,951 |
| Duplicate events received | 3,700 |
| Published versions where the books did not balance | **0 of 28** |
| The same batches, merged as they arrived | 30 of 34 wrong, up to 817 accounts at once |
| Final state compared with Postgres | 110,033 rows, 0 differences |
| Customer history compared with a trigger log in Postgres | 5,145 versions, 0 differences |

The drill keeps batches small on purpose, so the pipeline runs behind and batches keep ending in the middle of payments. Up to 1,508 transactions were held back at once. When the pipeline keeps up, few batches are torn (1 of 22 in an earlier run) and a payment is published about 20 seconds after it commits, on 4 cores shared with Postgres, Kafka and the workload.

The data is synthetic. The failures are real: containers and processes are killed with `SIGKILL`. CI runs a shorter drill on every push.

## How it works

```mermaid
flowchart LR
  PG[(Postgres<br/>customers, accounts,<br/>transfers)] -->|WAL| D[Debezium]
  D -->|changes| K[[Kafka]]
  D -->|end-of-transaction<br/>markers| K
  K --> B[bronze.changes<br/>append-only log<br/>+ Kafka offsets]
  B --> C{{consistent cut:<br/>is every transaction<br/>complete?}}
  C -->|complete| S[silver<br/>current state + history]
  C -->|not yet| B
  S --> P[control.publications<br/>one row = one version<br/>of all tables]
  P --> G[gold<br/>dbt models and tests]
```

1. **Bronze** is an append-only log of every message. The Kafka offsets are saved in the same Iceberg commit as the rows, so a crash cannot separate them.
2. **The cut.** Debezium says how many changes each transaction made. The pipeline counts what has arrived and stops before the first incomplete transaction, in commit order.
3. **Silver** holds the current state of each table and the full history of customers (SCD type 2). Changes are merged so that repeating them does no harm.
4. **Publishing.** Iceberg commits one table at a time, so readers use the snapshot ids listed in one row of `control.publications`. That row is written last.
5. **Gold** is built by dbt from those snapshots. Each payment carries the payer's risk tier *at the time of the payment*. Tests check that no money appears or disappears.

[Design notes](docs/DESIGN.md) explain each decision, what was rejected and the limits.

## Run it

Needs Docker, Python 3.11 or 3.12, and Java 17 or 21.

```bash
make install
make demo      # a minute of payments, then sync, compare with Postgres, build gold
make drill     # break everything on purpose (about 13 minutes)
make test      # the tests need no Docker
```

## What is where

| Path | |
|---|---|
| [`src/ledger_cdc/cut.py`](src/ledger_cdc/cut.py) | Finds the point up to which everything is complete. Start here. |
| [`src/ledger_cdc/bronze.py`](src/ledger_cdc/bronze.py), [`silver.py`](src/ledger_cdc/silver.py) | Ingest; merge and publish |
| [`src/ledger_cdc/verify.py`](src/ledger_cdc/verify.py) | The audits behind the table above |
| [`contracts/`](contracts) | The columns each source table promises |
| [`dbt/`](dbt) | Gold models, with enforced contracts, tests and a unit test |
| [`tests/`](tests) | One test per promise, and random histories delivered in random pieces |
| [`connectors/ledger.json`](connectors/ledger.json) | Debezium settings; names and emails are hashed here, before Kafka |

**Stack:** Postgres 17 · Debezium 3.8 · Kafka 4.1 · Spark 4.1 · Iceberg 1.12 · dbt 1.12 · Docker Compose · GitHub Actions
