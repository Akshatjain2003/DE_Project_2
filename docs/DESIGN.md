# Design notes

Why the pipeline is built the way it is, what was rejected, and where it stops working.

## The problem

Change data capture tools deliver every change at least once, in order *within a Kafka partition*. A payment is one transaction in Postgres but three messages in two topics. Nothing in Kafka says that they belong together. A pipeline that merges whatever has arrived will, sooner or later, show an account that has been debited while the other one has not been credited yet. The numbers fix themselves a few seconds later, which makes the fault hard to find and easy to deny.

## 1. The consistent cut

Debezium can publish a marker when a transaction ends, with the number of changes it made (`provide.transaction.metadata`). [`cut.py`](../src/ledger_cdc/cut.py) counts the distinct changes that have arrived for each transaction. The cut is placed just before the first transaction, in commit order, that is not complete. Everything up to the cut is applied and nothing after it is.

**Why not the highest LSN seen?** Because write order is not commit order. A salary run writes its first row early and commits late. Its LSN is lower than that of payments that committed before it, so "everything up to LSN x" would include half of an open transaction. The `END` marker carries the position of the *commit*, and that is the order used everywhere: for the cut, for customer history and for the join in gold.

**Why not wait a few seconds?** A delay makes the fault rarer and does not remove it. Counting is exact.

**When does it matter?** Mostly when the pipeline is behind: after an outage, or whenever batches have a size limit (`LEDGER_MAX_BATCH`, like Spark's `maxOffsetsPerTrigger`). Each partition then stops at a different point in time. When everything is level, Debezium's messages arrive in short bursts and most batches happen to end cleanly, which is why this fault passes normal testing and shows up on a bad day. The drill keeps batches small to provoke it.

**The price.** One missing message stops publication. That is deliberate. Readers keep a slightly old, correct version, and `held_back` in `control.publications` shows that something is stuck.

## 2. Exactly-once without a streaming checkpoint

The usual approach keeps offsets in a checkpoint directory and data in a table: two writes, so a crash can fall between them. Here the Kafka offsets are properties of the same Iceberg snapshot that adds the rows ([`bronze.py`](../src/ledger_cdc/bronze.py)). One commit, so there is no "between". If snapshot expiry removes the property, the offsets are recomputed from the rows.

That covers our side. Kafka Connect can still send a change twice after its own crash, under new Kafka offsets. So a change is identified by its place in the Postgres WAL, not by its place in Kafka.

*Rejected: Structured Streaming's Iceberg sink.* It is good, but its state lives outside the table, and the cut needs to look back across batches anyway.

## 3. Publishing several tables at once

Iceberg commits are atomic for one table. Updating three takes three commits. The pipeline writes one more row, last: `control.publications` lists the snapshot id of every silver table. dbt reads those ids with `VERSION AS OF`, so all models in a run see the same moment, however long the run takes and whatever is written meanwhile.

A crash halfway leaves some tables ahead, and no reader can tell. The next run applies the same changes again. Each `MERGE` skips changes older than the row it would replace, so the repeat is harmless.

## 4. Fail closed on bad data

In a trip-records pipeline it is right to set a bad row aside and carry on. In a ledger it is not: without that row, the balance is wrong. So a missing required value or a wrong type stops the pipeline before anything is changed. A *new* column is different, since everything already promised is still correct. It is recorded in `control.schema_drift` and ignored until someone adds it to the contract.

## 5. Deletes and personal data

- Names and emails are hashed **in the connector**, so they never reach Kafka or the lake. A salted hash is pseudonymous, not anonymous: whoever has the salt can test a guess.
- A delete leaves a tombstone with only the key. If the row were removed, a late duplicate could bring it back.

## 6. History and point-in-time joins

`customers_history` is built from the change log, so it has versions that a nightly snapshot would miss. If a transaction changes a customer twice, only the last state was ever visible, and only that one is kept. `fct_transfers` joins on commit position, not on timestamps, because two commits can share a timestamp but not a position.

## Limits

- **One writer.** Two copies of `sync` could race for the same publication number. In production, run one instance and let the orchestrator enforce it.
- **One source database.** Commit positions order one Postgres server. Two servers have no common order.
- **New snapshots.** If the connector takes a second full snapshot, the pipeline stops and asks for a rebuild.
- **A failover** to a Postgres replica needs a failover-enabled replication slot. This is not tested here.
- **Transaction ids wrap** after about 4 billion transactions. Only unapplied batches are scanned, so a clash needs two equal ids in that window.
- **A stopped pipeline fills the source's disk**, because Postgres keeps WAL for the slot. `max_slot_wal_keep_size` caps that. Past the cap the slot is lost, and a new snapshot is needed.
- **Latency.** Each cycle has a fixed cost of several seconds on a laptop, mostly Spark planning. For sub-second needs, use Flink, or read from Postgres.

## Moving it to AWS

| Here | There |
|---|---|
| Postgres in Docker | RDS or Aurora with logical replication |
| Kafka and Connect in Docker | MSK and MSK Connect |
| JDBC catalog, local folder | Glue Data Catalog, S3 |
| `ledger-cdc sync` in a terminal | EMR Serverless or a Glue job, one instance |
| `ledger-cdc gold`, `maintain` | an Airflow DAG |

The code that finds the cut and publishes does not change. The connection settings and the catalog configuration in `spark.py` do.
