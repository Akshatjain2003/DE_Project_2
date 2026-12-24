"""Break everything while the bank is busy, then check the books.

    python drills/run.py            # about 8 minutes; needs a fresh `docker compose up`
    python drills/run.py --quick    # the shorter version CI runs

During the run the pipeline is killed at its four worst moments, Kafka Connect is killed, Kafka is
restarted and a column is added to a source table. Batches are kept small, so that they often end in
the middle of a payment. Afterwards every version readers were ever
given is opened again and audited, and the final state is compared with Postgres row by row.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time

import psycopg

# Where the pipeline is killed, and how many times that line is reached in one batch.
CRASHES = {"after_bronze_commit": 1, "between_merges": 3, "before_publish": 1, "before_bronze_commit": 1}


# Small batches keep the pipeline a little behind, so batches keep ending in the middle of payments.
os.environ.setdefault("LEDGER_MAX_BATCH", "12000")

from ledger_cdc import cli, config, connector, gold, verify, workload  # noqa: E402
from ledger_cdc.spark import get_spark  # noqa: E402
from ledger_cdc.tables import BRONZE, DRIFT  # noqa: E402


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], cwd=config.ROOT, check=True, capture_output=True)


def kill_connect() -> None:
    log("killing Kafka Connect")
    compose("kill", "-s", "SIGKILL", "connect")
    time.sleep(3)
    compose("up", "-d", "connect")


def restart_kafka() -> None:
    log("restarting Kafka")
    compose("restart", "kafka")


def add_column() -> None:
    log("adding a column to accounts")
    with psycopg.connect(config.PG_DSN) as conn:
        conn.execute("ALTER TABLE accounts ADD COLUMN branch_code TEXT DEFAULT 'HQ'")


def run_pipeline(env: dict[str, str], seconds: float | None = None) -> str:
    """Run the pipeline until it dies, or for `seconds`. Returns why it ended."""
    process = subprocess.Popen(
        [sys.executable, "-m", "ledger_cdc.cli", "sync", "--interval", "2"],
        env=dict(os.environ) | env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )  # fmt: skip
    tail: list[str] = []
    reader = threading.Thread(target=follow, args=(process.stdout, tail))
    reader.start()
    try:
        process.wait(seconds)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        return "stopped"
    finally:
        reader.join()
    return "failpoint" if process.returncode == 137 else f"error: {tail[-1] if tail else process.returncode}"


def crash_everything(good_batches: int, exits: list[str]) -> None:
    """Kill the pipeline at each failpoint, start it again each time, and break other things in between."""
    faults = iter([kill_connect, add_column, restart_kafka])
    for name, visits_per_batch in CRASHES.items():
        env = {"LEDGER_FAILPOINT": f"{name}:{good_batches * visits_per_batch + 1}"}
        while (reason := run_pipeline(env)) != "failpoint":
            log(f"the pipeline stopped ({reason}); starting it again")
            exits.append(reason)
        log(f"the pipeline was killed at {name}; starting it again")
        exits.append(name)
        next(faults, lambda: None)()
    run_pipeline({}, seconds=60)


def follow(stream, tail: list[str]) -> None:
    for line in stream:
        line = line.rstrip()
        if line.strip():
            tail[:] = [*tail[-4:], line]
        if line.startswith(("batch", "FAILPOINT", "schema drift")):
            log(f"  {line}")


def summarise(spark, counts, exits) -> dict:
    log("auditing every published version")
    published = verify.audit_publications(spark)
    log("replaying the same batches without the consistent cut")
    naive = verify.audit_naive(spark)
    log("comparing with Postgres")
    current, history = verify.compare_current(spark), verify.compare_history(spark)

    steady = sorted(p["lag_seconds"] for p in published[1:])
    unbalanced = [n for n in naive if n["total_off_by_paise"] or n["accounts_wrong"]]
    return {
        "source_transactions": dict(counts),
        "stream": verify.stream_stats(spark),
        "pipeline_deaths": exits,
        "other_faults": ["Kafka Connect killed", "Kafka restarted", "column added to accounts"],
        "schema_drift_recorded": [f"{r.source_table}.{r.column_name}" for r in spark.table(DRIFT).collect()],
        "publications": {
            "count": len(published),
            "with_wrong_totals": sum(p["total_off_by_paise"] != 0 for p in published),
            "with_wrong_accounts": sum(p["accounts_wrong"] > 0 for p in published),
            "that_held_transactions_back": sum(p["held_back"] > 0 for p in published),
            "most_transactions_held_back": max(p["held_back"] for p in published),
            "lag_seconds_median": round(statistics.median(steady), 1),
            "lag_seconds_max": round(steady[-1], 1),
        },
        "same_batches_without_the_cut": {
            "count": len(naive),
            "with_wrong_books": len(unbalanced),
            "largest_total_error_paise": max((abs(n["total_off_by_paise"]) for n in naive), default=0),
            "most_accounts_wrong": max((n["accounts_wrong"] for n in naive), default=0),
        },
        "compared_with_postgres": {"tables": current, "customer_history": history},
    }


def passed(report: dict) -> bool:
    compared = report["compared_with_postgres"]
    differences = [*compared["tables"].values(), compared["customer_history"]]
    return (
        report["publications"]["with_wrong_totals"] == 0
        and report["publications"]["with_wrong_accounts"] == 0
        and not any(d["missing_or_different"] or d["extra_or_different"] for d in differences)
        and set(CRASHES) <= set(report["pipeline_deaths"])
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--report", default=str(config.ROOT / "docs" / "drill_report.json"))
    args = parser.parse_args()

    workload.seed()
    connector.register()
    stop, exits, counts = threading.Event(), [], {}
    bank = threading.Thread(target=lambda: counts.update(workload.run(stop=stop)))
    bank.start()
    try:
        crash_everything(good_batches=1 if args.quick else 4, exits=exits)
    finally:
        stop.set()
        bank.join()

    spark = get_spark("drill")
    log("catching up")
    cli.catch_up(spark)
    report = summarise(spark, counts, exits)
    log("building gold")
    gold.build(spark)
    report["bronze_rows"] = spark.table(BRONZE).count()
    print(json.dumps(report, indent=2))
    with open(args.report, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    if not passed(report):
        raise SystemExit("DRILL FAILED")
    log("DRILL PASSED")


if __name__ == "__main__":
    main()
