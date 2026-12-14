import logging
from unittest.mock import patch

import pytest

from tap_postgres._wal_helpers import (
    advance_slot,
    build_add_tables_option,
    escape_for_add_tables,
    int_to_lsn_str,
    lsn_str_to_int,
    normalize_fqn,
)


@pytest.mark.parametrize(
    ["schema", "table", "expected"],
    [
        ("public", "users", "public.users"),
        ("Public", "MyTable", "Public.MyTable"),
        ("weird.schema", "t", "weird.schema.t"),
    ],
    ids=["basic", "preserve-case", "schema-with-dot"],
)
def test_normalize_fqn(schema, table, expected):
    assert normalize_fqn(schema, table) == expected


@pytest.mark.parametrize(
    ["identifier", "expected"],
    [
        ("users", "users"),
        ("a,b", "a\\,b"),
        ("a.b", "a\\.b"),
        ("a\\b", "a\\\\b"),
        ("a\\,b", "a\\\\\\,b"),
    ],
    ids=["basic", "comma", "dot", "backslash", "escaping-order"],
)
def test_escape_for_add_tables(identifier, expected):
    assert escape_for_add_tables(identifier) == expected


@pytest.mark.parametrize(
    ["fqn_pairs", "expected"],
    [
        ([("public", "users")], "public.users"),
        ([("public", "users"), ("app", "orders")], "public.users,app.orders"),
        ([("my,schema", "tbl.name")], "my\\,schema.tbl\\.name"),
    ],
    ids=["single", "multiple", "special-chars"],
)
def test_build_add_tables_option(fqn_pairs, expected):
    assert build_add_tables_option(fqn_pairs) == expected


class _FakeCursor:
    def __init__(self, confirmed: str | None, fail_on: str | None = None) -> None:
        self.confirmed = confirmed
        self.fail_on = fail_on
        self.executed: list[tuple[str, tuple]] = []
        self._row: tuple | None = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql: str, params: tuple) -> None:
        self.executed.append((sql, params))
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("cannot advance replication slot: boom")
        self._row = None if self.confirmed is None else (self.confirmed,)

    def fetchone(self):
        return self._row


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor
        self.autocommit = False
        self.closed = False

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


def _advance(cursor: _FakeCursor, target: int, caplog):
    conn = _FakeConn(cursor)
    with (
        patch("tap_postgres._wal_helpers.psycopg2.connect", return_value=conn),
        caplog.at_level(logging.INFO),
    ):
        moved = advance_slot("dsn", "myslot", target, logging.getLogger("t"))
    return moved, conn


def test_advance_slot_moves_forward_on_a_regular_connection(caplog):
    cursor = _FakeCursor(confirmed="0/100")
    moved, conn = _advance(cursor, 0x200, caplog)
    assert moved is True
    assert conn.autocommit is True
    assert conn.closed is True
    assert cursor.executed[-1] == (
        "SELECT pg_replication_slot_advance(%s, %s::pg_lsn)",
        ("myslot", "0/200"),
    )


@pytest.mark.parametrize("target", [0x100, 0x50], ids=["equal", "behind"])
def test_advance_slot_never_moves_backward(caplog, target):
    """Postgres raises for a target below confirmed_flush_lsn; the call is skipped."""
    cursor = _FakeCursor(confirmed="0/100")
    moved, _ = _advance(cursor, target, caplog)
    assert moved is False
    assert not any("pg_replication_slot_advance" in sql for sql, _ in cursor.executed)


def test_advance_slot_warns_when_slot_is_ahead_of_the_bookmark(caplog):
    """An older tap may have confirmed past the saved state: say so, do not move."""
    cursor = _FakeCursor(confirmed="0/100")
    moved, _ = _advance(cursor, 0x50, caplog)
    assert moved is False
    assert "already at 0/100, ahead of the saved bookmark 0/50" in caplog.text


def test_advance_slot_at_the_bookmark_is_silent(caplog):
    cursor = _FakeCursor(confirmed="0/100")
    moved, _ = _advance(cursor, 0x100, caplog)
    assert moved is False
    assert "ahead of the saved bookmark" not in caplog.text


def test_advance_slot_failure_logs_warning_and_returns_false(caplog):
    cursor = _FakeCursor(confirmed="0/100", fail_on="pg_replication_slot_advance")
    moved, conn = _advance(cursor, 0x1_0000_0200, caplog)
    assert moved is False
    assert conn.closed is True
    warning = next(r for r in caplog.records if r.levelno == logging.WARNING)
    assert "myslot" in warning.getMessage()
    assert "1/200" in warning.getMessage()
    assert "boom" in warning.getMessage()


def test_advance_slot_missing_slot_logs_warning(caplog):
    moved, _ = _advance(_FakeCursor(confirmed=None), 0x200, caplog)
    assert moved is False
    assert any("slot not found" in r.getMessage() for r in caplog.records)


def test_advance_slot_connection_error_logs_warning(caplog):
    with (
        patch("tap_postgres._wal_helpers.psycopg2.connect", side_effect=OSError("refused")),
        caplog.at_level(logging.WARNING),
    ):
        assert advance_slot("dsn", "myslot", 0x200, logging.getLogger("t")) is False
    assert any("refused" in r.getMessage() for r in caplog.records)


@pytest.mark.parametrize("lsn", [0, 0x200, 0x6_4A3B_2C10, 0xFFFF_FFFF_FFFF_FFFF])
def test_lsn_text_round_trip(lsn):
    assert lsn_str_to_int(int_to_lsn_str(lsn)) == lsn
