from concurrent.futures import ThreadPoolExecutor

import pytest

from src.database import get_connection
from src.operations import create_account, create_customer, deposit, transfer, withdraw


@pytest.fixture
def accounts():
    """Committed data: separate connections need to see it. Removed at the end."""
    conn = get_connection()
    with conn:
        customer = create_customer(conn, "Concurrent Customer", "99999999901", "lock@test.com")
        ids = [create_account(conn, customer, "checking") for _ in range(2)]
        for account_id in ids:
            deposit(conn, account_id, 100)
    yield ids
    with conn, conn.cursor() as cursor:
        cursor.execute("DELETE FROM transactions WHERE account_id::text = ANY(%s)", (ids,))
        cursor.execute("DELETE FROM accounts WHERE customer_id = %s", (customer,))
        cursor.execute("DELETE FROM customers WHERE id = %s", (customer,))
    conn.close()


def run(operation, *args):
    conn = get_connection()
    try:
        with conn:
            operation(conn, *args)
        return "ok"
    except ValueError as error:
        return str(error)
    finally:
        conn.close()


def balance(account_id):
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("SELECT balance FROM accounts WHERE id = %s", (account_id,))
            return cursor.fetchone()[0]
    finally:
        conn.close()


def test_concurrent_withdrawals_never_overdraw(accounts):
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda _: run(withdraw, accounts[0], 30), range(8)))

    assert results.count("ok") == 3
    assert results.count("Insufficient funds.") == 5
    assert balance(accounts[0]) == 10


def test_opposite_transfers_do_not_deadlock(accounts):
    a, b = accounts
    pairs = [(a, b), (b, a)] * 10

    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda pair: run(transfer, *pair, 1), pairs))

    assert results == ["ok"] * len(pairs)
    assert balance(a) == balance(b) == 100
