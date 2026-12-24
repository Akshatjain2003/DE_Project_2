"""Command line: `ledger-cdc <command>`."""

import argparse
import json
import time

from . import bronze, connector, gold, silver, workload


def sync(spark, seconds: float | None, interval: float) -> None:
    """Ingest and publish in a loop, for `seconds` or until stopped."""
    deadline = None if seconds is None else time.monotonic() + seconds
    while deadline is None or time.monotonic() < deadline:
        started = time.monotonic()
        batch = bronze.ingest(spark)
        published = silver.apply(spark) if batch else None
        if published:
            print(
                f"batch {batch} -> publication {published.publication_id}: "
                f"{published.transactions} transactions, {published.held_back} held back, "
                f"{time.monotonic() - started:.1f}s",
                flush=True,
            )
        elif batch:
            print(f"batch {batch} -> nothing complete yet", flush=True)
        time.sleep(max(0.0, interval - (time.monotonic() - started)))


def catch_up(spark, timeout: float = 300) -> None:
    """Sync until everything committed in Postgres before this call is published."""
    target = workload.mark_end()
    deadline = time.monotonic() + timeout
    while (silver.latest_publication(spark).cut_lsn or 0) < target:
        if time.monotonic() > deadline:
            raise TimeoutError(f"the published cut did not reach {target}")
        if bronze.ingest(spark) is None:
            time.sleep(1)
        silver.apply(spark)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="ledger-cdc", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("setup", help="seed the bank and start change capture")
    p = commands.add_parser("workload", help="make payments")
    p.add_argument("--seconds", type=float, default=60)
    p.add_argument("--clients", type=int, default=6)
    p.add_argument("--rate", type=float, default=20, help="transactions per second and client")
    p = commands.add_parser("sync", help="keep the lakehouse up to date")
    p.add_argument("--seconds", type=float, help="stop after this long (default: run until stopped)")
    p.add_argument("--interval", type=float, default=5, help="shortest time between batches")
    p.add_argument("--catch-up", action="store_true", help="stop once level with Postgres")
    commands.add_parser("gold", help="build and test the dbt models")
    commands.add_parser("verify", help="compare the lakehouse with Postgres (stop the workload first)")
    commands.add_parser("maintain", help="merge small files and drop old snapshots")
    args = parser.parse_args(argv)

    if args.command == "setup":
        workload.seed()
        connector.register()
        return
    if args.command == "workload":
        print(dict(workload.run(args.seconds, args.clients, args.rate)))
        return

    from . import maintain, verify
    from .spark import get_spark
    from .tables import create_tables

    spark = get_spark()
    create_tables(spark)
    if args.command == "sync":
        catch_up(spark) if args.catch_up else sync(spark, args.seconds, args.interval)
    elif args.command == "gold":
        gold.build(spark)
    elif args.command == "maintain":
        print(json.dumps(maintain.maintain(spark), indent=2))
    elif args.command == "verify":
        tables, history = verify.compare_current(spark), verify.compare_history(spark)
        print(json.dumps({"tables": tables, "customer_history": history}, indent=2))
        if any(r["missing_or_different"] or r["extra_or_different"] for r in [*tables.values(), history]):
            raise SystemExit("the lakehouse does not match the source")


if __name__ == "__main__":
    main()
