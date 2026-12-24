"""The promises the pipeline makes, one test each."""

import random

import pytest
from conftest import account, customer, transfer

from ledger_cdc import bronze, silver
from ledger_cdc.config import NOTIFICATION_TOPIC, TRANSACTION_TOPIC
from ledger_cdc.contracts import ContractViolation
from ledger_cdc.cut import ProtocolError
from ledger_cdc.maintain import maintain
from ledger_cdc.tables import BRONZE, DRIFT, PUBLICATIONS
from ledger_cdc.verify import money_errors


def balances(spark):
    return {r.account_id: r.balance_paise for r in silver.read_published(spark, "accounts").collect()}


def books_balance(spark):
    return money_errors(
        silver.read_published(spark, "accounts"), silver.read_published(spark, "transfers")
    ) == (0, 0)


def payment(stream, xid, commit_lsn, before, transfer_id, amount, lsns=None):
    """A payment from account 1 to account 2: three changes and an END marker."""
    a, b, c = lsns or (commit_lsn - 3, commit_lsn - 2, commit_lsn - 1)
    return [
        stream.change("u", "accounts", account(1, before[0] - amount), a, xid),
        stream.change("u", "accounts", account(2, before[1] + amount), b, xid),
        stream.change("c", "transfers", transfer(transfer_id, 1, 2, amount), c, xid),
        stream.end(xid, commit_lsn, 3),
    ]


@pytest.fixture
def bank(spark, stream):
    """Two accounts with 1000 paise each, already published."""
    stream.land(*stream.snapshot(accounts=[account(1, 1000), account(2, 1000)], customers=[customer(1)]))
    assert silver.apply(spark).cut_lsn == 100
    return stream


def test_half_a_payment_is_held_back(spark, bank):
    debit, credit, record, end = payment(bank, 10, 200, (1000, 1000), 1, 300)
    bank.land(debit, end)
    assert silver.apply(spark) is None
    assert balances(spark) == {1: 1000, 2: 1000}

    bank.land(credit, record)
    assert silver.apply(spark).transactions == 1
    assert balances(spark) == {1: 700, 2: 1300}
    assert books_balance(spark)


def test_nothing_is_published_past_an_incomplete_transaction(spark, bank):
    first = payment(bank, 10, 200, (1000, 1000), 1, 300)
    second = payment(bank, 11, 300, (700, 1300), 2, 100)
    bank.land(*first[1:], *second)  # the first debit is still on its way
    assert silver.apply(spark) is None
    bank.land(first[0])
    assert silver.apply(spark).transactions == 2
    assert balances(spark) == {1: 600, 2: 1400}


def test_order_is_commit_order_not_write_order(spark, bank):
    """Transaction 10 writes first (LSN 110) but commits last (LSN 400)."""
    late = [
        bank.change("u", "customers", customer(1, "Delhi"), 110, 10),
        bank.change("c", "customers", customer(5, "Agra"), 390, 10),
        bank.end(10, 400, 2),
    ]
    bank.land(late[0], *payment(bank, 11, 200, (1000, 1000), 1, 300))
    published = silver.apply(spark)
    assert published.cut_lsn == 200
    cities = {r.customer_id: r.city for r in silver.read_published(spark, "customers").collect()}
    assert cities == {1: "Pune"}  # not committed at this point, so not visible

    bank.land(*late[1:])  # the early change must still be found, although the cut is past its LSN
    assert silver.apply(spark).cut_lsn == 400
    cities = {r.customer_id: r.city for r in silver.read_published(spark, "customers").collect()}
    assert cities == {1: "Delhi", 5: "Agra"}


def test_redelivered_changes_have_no_effect(spark, bank):
    first = payment(bank, 10, 200, (1000, 1000), 1, 300)
    second = payment(bank, 11, 300, (700, 1300), 2, 100)
    bank.land(*first, *first[:2])
    silver.apply(spark)
    bank.land(*first, *second)  # Connect restarted and sent the first payment again
    assert silver.apply(spark).transactions == 1
    assert balances(spark) == {1: 600, 2: 1400}
    assert books_balance(spark)


def test_duplicates_do_not_make_a_transaction_look_complete(spark, bank):
    debit, _, record, end = payment(bank, 10, 200, (1000, 1000), 1, 300)
    bank.land(debit, debit, record, end)  # three messages, but only two distinct changes
    assert silver.apply(spark) is None


@pytest.mark.parametrize("crash", ["between_merges", "before_publish"])
def test_a_crash_while_applying_is_invisible_and_repairs_itself(spark, bank, monkeypatch, crash):
    bank.land(*payment(bank, 10, 200, (1000, 1000), 1, 300))
    calls = []

    def failpoint(name):
        calls.append(name)
        if name == crash and calls.count(name) == 1:
            raise KeyboardInterrupt

    with monkeypatch.context() as m:
        m.setattr(silver, "failpoint", failpoint)
        with pytest.raises(KeyboardInterrupt):
            silver.apply(spark)
    assert balances(spark) == {1: 1000, 2: 1000}
    assert books_balance(spark)

    bank.land(*payment(bank, 11, 300, (700, 1300), 2, 100))
    assert silver.apply(spark).transactions == 2
    assert balances(spark) == {1: 600, 2: 1400}
    assert books_balance(spark)


def test_other_messages_do_not_upset_marker_parsing(spark, bank):
    """Notifications have ids of another shape. Spark may parse them before it filters them out."""
    note = {"id": "ab-12", "type": "STREAMING", "aggregate_type": "Connector"}
    bank.land(bank.message(NOTIFICATION_TOPIC, note), *payment(bank, 10, 200, (1000, 1000), 1, 300))
    assert silver.apply(spark).transactions == 1


def test_unreadable_marker_stops_the_pipeline(spark, bank):
    marker = {"status": "END", "id": "no-position", "event_count": 1}
    bank.land(bank.message(TRANSACTION_TOPIC, marker))
    with pytest.raises(ProtocolError):
        silver.apply(spark)


def test_deleted_customer_keeps_history_but_no_details(spark, bank):
    bank.land(bank.change("d", "customers", customer(1), 199, 10), bank.end(10, 200, 1))
    silver.apply(spark)
    row = silver.read_published(spark, "customers").first()
    assert row._is_deleted and row.email is None and row.city is None


def test_history_keeps_every_version(spark, bank):
    bank.land(
        bank.change("u", "customers", customer(1, "Delhi"), 197, 10),
        bank.change("u", "customers", customer(1, "Agra"), 198, 10),  # same transaction: only this one counts
        bank.end(10, 200, 2),
        bank.change("u", "customers", customer(1, "Jaipur"), 299, 11),
        bank.end(11, 300, 1),
    )
    silver.apply(spark)
    bank.land(bank.change("d", "customers", customer(1), 399, 12), bank.end(12, 400, 1))
    silver.apply(spark)
    history = silver.read_published(spark, "customers_history").orderBy("valid_from_lsn").collect()
    assert [(r.city, r.valid_from_lsn, r.valid_to_lsn) for r in history] == [
        ("Pune", 100, 200), ("Agra", 200, 300), ("Jaipur", 300, 400), (None, 400, None),
    ]  # fmt: skip


def test_incomplete_snapshot_is_not_published(spark, stream):
    messages = stream.snapshot(accounts=[account(1, 1000), account(2, 1000)])
    stream.land(*messages[1:])  # says two accounts, only one has arrived
    assert silver.apply(spark) is None
    stream.land(messages[0])
    assert silver.apply(spark).cut_lsn == 100


def test_new_source_column_is_recorded_and_ignored(spark, bank):
    row = account(1, 1000) | {"branch_code": "BLR01"}
    bank.land(bank.change("u", "accounts", row, 199, 10), bank.end(10, 200, 1))
    assert silver.apply(spark) is not None
    assert [(r.source_table, r.column_name) for r in spark.table(DRIFT).collect()] == [
        ("accounts", "branch_code")
    ]


@pytest.mark.parametrize("broken", [{"balance_paise": "lots"}, {"balance_paise": None}])
def test_broken_contract_stops_before_publishing(spark, bank, broken):
    bank.land(bank.change("u", "accounts", account(1, 1) | broken, 199, 10), bank.end(10, 200, 1))
    with pytest.raises(ContractViolation, match="balance_paise"):
        silver.apply(spark)
    assert balances(spark) == {1: 1000, 2: 1000}


def test_offsets_live_in_the_table(spark, bank):
    expected = {t: {"0": n} for t, n in bank.offsets.items()}
    assert bronze.committed_state(spark) == (expected, 1)


def test_a_large_backlog_is_taken_in_equal_shares():
    start = {"a": {"0": 100, "1": 0}, "b": {"0": 50}}
    end = {"a": {"0": 1100, "1": 0}, "b": {"0": 3050}}
    assert bronze.limit(start, end, 5000) == end
    assert bronze.limit(start, end, 400) == {"a": {"0": 200, "1": 0}, "b": {"0": 350}}
    assert bronze.limit(end, end, 1) == end


def test_offsets_survive_maintenance(spark, bank):
    for i in range(5):
        bank.land(bank.change("u", "customers", customer(1, "Delhi"), 199 + 10 * i, 10 + i),
                  bank.end(10 + i, 200 + 10 * i, 1))  # fmt: skip
        silver.apply(spark)
    before, rows = bronze.committed_state(spark), spark.table(BRONZE).count()
    maintain(spark, keep_days=0)
    assert bronze.committed_state(spark) == before
    assert spark.table(BRONZE).count() == rows
    assert silver.read_published(spark, "customers").first().city == "Delhi"


@pytest.mark.parametrize("seed", range(3))
def test_random_histories_always_balance(spark, stream, seed):
    """Overlapping payments, delivered in random pieces, with random duplicates."""
    rng = random.Random(seed)
    n = 6
    money = dict.fromkeys(range(1, n + 1), 1000)
    stream.land(*stream.snapshot(accounts=[account(i, 1000) for i in money]))
    silver.apply(spark)

    lsn, queues = 1000, {"accounts": [], "transfers": [], "end": []}
    for number in range(1, 21):
        payer, payee = rng.sample(range(1, n + 1), 2)
        amount = rng.randint(1, 100)
        if money[payer] < amount:
            continue
        money[payer] -= amount
        money[payee] += amount
        xid, commit = 100 + number, lsn + 100
        # The transfer is written before earlier transactions commit, so write order is not commit order.
        early = lsn - rng.randint(1, 90) * 2 + 1
        queues["transfers"].append(
            stream.change("c", "transfers", transfer(number, payer, payee, amount), early, xid)
        )
        queues["accounts"] += [
            stream.change("u", "accounts", account(payer, money[payer]), lsn + 50, xid),
            stream.change("u", "accounts", account(payee, money[payee]), lsn + 60, xid),
        ]
        queues["end"].append(stream.end(xid, commit, 3))
        lsn += 100

    sent = []
    while any(queues.values()):
        batch = []
        for queue in queues.values():  # each topic keeps its order, but they do not move together
            take = rng.randint(0, 20)
            batch += queue[:take]
            del queue[:take]
        batch += rng.sample(sent, min(len(sent), rng.randint(0, 5)))
        sent += batch
        if batch:
            stream.land(*batch)
            silver.apply(spark)
            assert books_balance(spark)

    assert balances(spark) == money
    assert spark.table(PUBLICATIONS).count() > 1
