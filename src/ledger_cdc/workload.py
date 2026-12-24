"""A small bank that is always busy.

Several clients move money at the same time, so transactions overlap, which is what makes change
capture hard. Money only moves between accounts. It is never created or destroyed, so the sum of
all balances never changes, and that gives every later check something exact to compare with.
"""

import random
import threading
import time
from collections import Counter

import psycopg

from . import config

CITIES = ["Mumbai", "Delhi", "Bengaluru", "Pune", "Chennai", "Hyderabad", "Kolkata", "Jaipur"]
TIERS = ["low", "medium", "high"]

# The answer key for customer history. A trigger logs every version, and the table is not in the
# publication, so the pipeline never sees it. Only `verify` reads it.
ANSWER_KEY = """
CREATE TABLE IF NOT EXISTS customer_audit (
    seq BIGINT GENERATED ALWAYS AS IDENTITY, xid BIGINT, op TEXT,
    customer_id BIGINT, city TEXT, risk_tier TEXT);
CREATE OR REPLACE FUNCTION log_customer() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE r customers := CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
BEGIN
    INSERT INTO customer_audit (xid, op, customer_id, city, risk_tier)
    VALUES (txid_current(), TG_OP, r.customer_id, r.city, r.risk_tier);
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER customer_audit AFTER INSERT OR UPDATE OR DELETE ON customers
    FOR EACH ROW EXECUTE FUNCTION log_customer();
"""


def seed(accounts: int = 2000, opening_paise: int = 10_000_000) -> None:
    """Create one customer per account. Does nothing if the bank already has customers."""
    rng = random.Random(7)
    with psycopg.connect(config.PG_DSN) as conn, conn.cursor() as cur:
        if cur.execute("SELECT EXISTS (SELECT 1 FROM customers)").fetchone()[0]:
            return
        cur.execute(ANSWER_KEY)
        cur.executemany(
            "INSERT INTO customers (customer_id, full_name, email, city, risk_tier) VALUES (%s,%s,%s,%s,%s)",
            [
                (i, f"Customer {i}", f"c{i}@example.com", rng.choice(CITIES), rng.choice(TIERS))
                for i in range(1, accounts + 1)
            ],
        )
        cur.execute(
            "INSERT INTO accounts (account_id, customer_id, opening_balance_paise, balance_paise) "
            "SELECT g, g, %s, %s FROM generate_series(1, %s) g",
            (opening_paise, opening_paise, accounts),
        )


def pay(cur, payer: int, payees: list[int], amount: int) -> None:
    """One payer, one or many payees (a salary run), all in one transaction."""
    total = amount * len(payees)
    # Lock in id order so that two clients can never wait for each other.
    cur.execute(
        "SELECT account_id, balance_paise FROM accounts WHERE account_id = ANY(%s) "
        "ORDER BY account_id FOR UPDATE",
        ([payer, *payees],),
    )
    if dict(cur.fetchall())[payer] < total:
        return
    cur.execute(
        "UPDATE accounts SET balance_paise = balance_paise - %s, updated_at = now() WHERE account_id = %s",
        (total, payer),
    )
    cur.execute(
        "UPDATE accounts SET balance_paise = balance_paise + %s, updated_at = now() "
        "WHERE account_id = ANY(%s)",
        (amount, payees),
    )
    cur.execute(
        "INSERT INTO transfers (from_account_id, to_account_id, amount_paise, status) "
        "SELECT %s, unnest(%s::bigint[]), %s, 'settled'",
        (payer, payees, amount),
    )


def reverse(cur, accounts: int, rng: random.Random) -> None:
    """Send a recent payment back, if the receiver still has the money."""
    row = cur.execute(
        "SELECT transfer_id, from_account_id, to_account_id, amount_paise FROM transfers "
        "WHERE status = 'settled' ORDER BY transfer_id DESC OFFSET %s LIMIT 1",
        (rng.randrange(50),),
    ).fetchone()
    if row is None:
        return
    transfer_id, payer, payee, amount = row
    balances = dict(
        cur.execute(
            "SELECT account_id, balance_paise FROM accounts WHERE account_id = ANY(%s) "
            "ORDER BY account_id FOR UPDATE",
            ([payer, payee],),
        ).fetchall()
    )
    if balances[payee] < amount:
        return
    changed = cur.execute(
        "UPDATE transfers SET status = 'reversed', updated_at = now() "
        "WHERE transfer_id = %s AND status = 'settled'",
        (transfer_id,),
    ).rowcount
    if changed:
        cur.execute(
            "UPDATE accounts SET updated_at = now(), balance_paise = balance_paise + "
            "CASE WHEN account_id = %(payer)s THEN %(amount)s ELSE -%(amount)s END "
            "WHERE account_id IN (%(payer)s, %(payee)s)",
            {"payer": payer, "payee": payee, "amount": amount},
        )


def change_customer(cur, customers: int, rng: random.Random) -> None:
    """Change the city or risk tier, sometimes twice in one transaction. Now and then, delete."""
    customer = rng.randint(1, customers)
    if rng.random() < 0.05:
        cur.execute("DELETE FROM customers WHERE customer_id = %s", (customer,))
        return
    for _ in range(rng.choice([1, 1, 2])):
        column, value = rng.choice([("city", rng.choice(CITIES)), ("risk_tier", rng.choice(TIERS))])
        cur.execute(
            f"UPDATE customers SET {column} = %s, updated_at = now() WHERE customer_id = %s",
            (value, customer),
        )


def client(number: int, accounts: int, rate: float, stop: threading.Event, done: Counter) -> None:
    rng = random.Random(100 + number)
    with psycopg.connect(config.PG_DSN) as conn:
        while not stop.is_set():
            started = time.monotonic()
            roll = rng.random()
            with conn.transaction(), conn.cursor() as cur:
                if roll < 0.06:
                    kind = "customer change"
                    change_customer(cur, accounts, rng)
                elif roll < 0.10:
                    kind = "reversal"
                    reverse(cur, accounts, rng)
                elif roll < 0.11:
                    kind = "salary run"
                    payer, *payees = rng.sample(range(1, accounts + 1), 101)
                    pay(cur, payer, payees, rng.randint(100, 5_000))
                    time.sleep(rng.uniform(0.1, 0.5))  # writes early, commits late
                else:
                    kind = "payment"
                    payer, payee = rng.sample(range(1, accounts + 1), 2)
                    pay(cur, payer, [payee], rng.randint(100, 500_000))
            done[kind] += 1
            time.sleep(max(0.0, 1 / rate - (time.monotonic() - started)))


def run(
    seconds: float | None = None,
    clients: int = 6,
    rate: float = 20,
    accounts: int = 2000,
    stop: threading.Event | None = None,
) -> Counter:
    """Run `clients` connections, each at up to `rate` transactions per second, for a time or until `stop`."""
    stop, counts = stop or threading.Event(), [Counter() for _ in range(clients)]
    threads = [
        threading.Thread(target=client, args=(i, accounts, rate, stop, counts[i])) for i in range(clients)
    ]
    for t in threads:
        t.start()
    stop.wait(seconds)
    stop.set()
    for t in threads:
        t.join()
    return sum(counts, Counter())


def mark_end() -> int:
    """Commit one last change and return a WAL position that only its own commit is past.

    Once the published cut is beyond this position, everything before it has been published too.
    """
    with psycopg.connect(config.PG_DSN) as conn:
        conn.execute(
            "UPDATE customers SET updated_at = now() "
            "WHERE customer_id = (SELECT min(customer_id) FROM customers)"
        )
        return conn.execute("SELECT (pg_current_wal_insert_lsn() - '0/0')::bigint").fetchone()[0]
