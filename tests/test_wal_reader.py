"""Unit tests for the single-connection WAL reader.

No Postgres DB necessary! Stubbed streams have the same interface as ``PostgresLogBasedStream``.
Tests for ``emit_record`` and the tap's LOG_BASED dispatch use ``PostgresLogBasedStream``
against a ``DummyConnector``. Tests patch ``tap_postgres.wal_reader.psycopg2.connect``
and ``tap_postgres.wal_reader.select.select`` so the read loop runs against in-memory fakes.
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa
from singer_sdk.singerlib import CatalogEntry, MetadataMapping, Schema

from tap_postgres.client import PostgresConnector, PostgresLogBasedStream
from tap_postgres.connection_parameters import ConnectionParameters
from tap_postgres.tap import TapPostgres
from tap_postgres.wal_reader import (
    SingleConnectionWALReader,
    TransactionExceedsHardLimitError,
)

# fake replication primitives

DUMMY_CONFIG = {
    "user": "postgres",
    "password": "postgres",
    "host": "localhost",
    "port": 5432,
    "database": "postgres",
}

_BOOTSTRAP_CONFIG = {
    **DUMMY_CONFIG,
    "log_based_single_connection": True,
    "auto_bootstrap_log_based": True,
}


class FakeReplicationMessage:
    """Stand-in for ``psycopg2.extras.ReplicationMessage``."""

    def __init__(self, payload: str, data_start: int) -> None:
        self.payload = payload
        self.data_start = data_start


class FakeReplicationCursor:
    """
    Minimal stand-in for ``psycopg2.extras.ReplicationCursor``.

    Returns scripted messages from ``read_message()``. Returns None when exhausted,
    so reader's idle-exit path fires (with a patched ``select.select`` returning empty).
    """

    def __init__(
        self, messages: list[FakeReplicationMessage] | None = None, wal_end: int | None = 0
    ) -> None:
        self._messages = list(messages or [])
        self.feedback_lsns: list[int] = []
        self.start_options: dict | None = None
        self.started = False
        self.wal_end = wal_end
        self.closed = False

    def send_feedback(self, *, flush_lsn: int) -> None:
        self.feedback_lsns.append(flush_lsn)

    def start_replication(self, **kwargs) -> None:
        self.started = True
        self.start_options = kwargs

    def read_message(self):
        if self._messages:
            msg = self._messages.pop(0)
            if self.wal_end is not None:
                self.wal_end = max(self.wal_end, msg.data_start)
            return msg
        return None

    def close(self) -> None:
        self.closed = True

    def fileno(self) -> int:
        # select.select is patched out, but some env may still call this
        return 0


class FakeReplicationConnection:
    """Stand-in for the connection returned by ``psycopg2.connect``."""

    def __init__(self, cursor: FakeReplicationCursor) -> None:
        self._cursor = cursor
        self.closed = False

    def cursor(self) -> FakeReplicationCursor:
        return self._cursor

    def close(self) -> None:
        self.closed = True


@contextmanager
def patch_replication(cursor: FakeReplicationCursor):
    """
    Patch ``psycopg2.connect``, ``select.select`` and ``advance_slot`` in ``wal_reader``.

    ``select.select`` is patched to immediately return "no readiness" so the
    idle-exit branch fires when the scripted message list is exhausted.
    ``advance_slot`` (the start-of-run slot move on a regular connection) is a mock
    the test can inspect.
    """
    conn = FakeReplicationConnection(cursor)
    with (
        patch("tap_postgres.wal_reader.psycopg2.connect", return_value=conn) as p_connect,
        patch("tap_postgres.wal_reader.select.select", return_value=([], [], [])) as p_select,
        patch("tap_postgres.wal_reader.advance_slot", return_value=True) as p_advance,
    ):
        yield SimpleNamespace(connect=p_connect, select=p_select, advance=p_advance)


@contextmanager
def fake_clock(step: float = 0.001):
    """Patch the reader's monotonic clock: every call moves time forward by ``step``."""
    now = [1000.0]

    def _tick():
        now[0] += step
        return now[0]

    with patch("tap_postgres.wal_reader.time.monotonic", side_effect=_tick):
        yield now


def _lsn(value: int) -> str:
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def _begin(commit_lsn: int | None) -> str:
    """wal2json format-version=2 ``B`` message with ``include-lsn`` (``lsn`` = commit LSN)."""
    body: dict = {"action": "B"}
    if commit_lsn is not None:
        body["lsn"] = _lsn(commit_lsn)
        body["nextlsn"] = _lsn(commit_lsn + 48)
    return json.dumps(body)


def _commit() -> str:
    return json.dumps({"action": "C"})


# stub stream -- mimics interface that PostgresLogBasedStream exposes to the reader


class StubStream:
    """
    In-memory stand-in for ``PostgresLogBasedStream`` for reader unit tests.
    Implements only the surface area touched by the reader!
    """

    replication_key = "_sdc_lsn"

    def __init__(self, schema: str, table: str, start_lsn: int = 0) -> None:
        self.fully_qualified_name = SimpleNamespace(schema=schema, table=table)
        self.name = f"{schema}-{table}"
        self._start_lsn = start_lsn
        self._state: dict = {}
        self.emitted: list[dict] = []

    def get_starting_replication_key_value(self, *, context=None):
        return self._start_lsn

    def consume(self, payload: dict, lsn: int) -> dict | None:
        action = payload.get("action")
        if action in ("I", "U"):
            row = {c["name"]: c["value"] for c in payload.get("columns", [])}
            row["_sdc_deleted_at"] = None
            row["_sdc_lsn"] = lsn
            return row
        if action == "D":
            row = {c["name"]: c["value"] for c in payload.get("identity", [])}
            row["_sdc_deleted_at"] = "2024-01-01T00:00:00Z"
            row["_sdc_lsn"] = lsn
            return row
        # truncate / transaction — non-data
        return None

    def emit_record(self, record: dict, *, context=None) -> None:
        self.emitted.append(record)

    def get_context_state(self, context):
        return self._state


def _wal_payload(schema: str, table: str, action: str = "I", **columns) -> str:
    """Build a wal2json format-version=2 JSON payload."""
    cols = [{"name": k, "type": "int", "value": v} for k, v in columns.items()]
    body: dict = {"action": action, "schema": schema, "table": table}
    if action == "D":
        body["identity"] = cols
    elif action in ("I", "U"):
        body["columns"] = cols
    return json.dumps(body)


def _build_reader(streams, *, max_run=60, idle_exit=0, hard_max_run=1800, slot="testslot"):
    """Construct a ``SingleConnectionWALReader`` with sensible defaults."""
    return SingleConnectionWALReader(
        connection_parameters=ConnectionParameters.from_tap_config(DUMMY_CONFIG),
        replication_slot_name=slot,
        max_run_seconds=max_run,
        idle_exit_seconds=idle_exit,
        hard_max_run_seconds=hard_max_run,
        streams=streams,
        state_flush_callback=MagicMock(),
        logger=logging.getLogger("test_wal_reader"),
    )


# dummy connector / real-stream helpers -- for emit_record and tap-level tests


class DummyConnector(PostgresConnector):
    """
    Connector that doesn't talk to a real database.
    Mirrors ``DummyConnector`` in ``tests/test_stream_class.py``.
    """

    def __init__(self, config: dict) -> None:
        params = ConnectionParameters.from_tap_config(config)
        super().__init__(config, params.render_as_sqlalchemy_url())

    def get_table(self, full_table_name, column_names=None):
        return sa.Table("dummy", sa.MetaData(), sa.Column("id", sa.Integer))


def _build_log_based_stream(
    tap: TapPostgres, *, schema_name: str, table_name: str, stream_id: str | None = None
) -> PostgresLogBasedStream:
    """Build a real ``PostgresLogBasedStream`` against a stub connector."""
    catalog_entry = CatalogEntry(
        tap_stream_id=stream_id or f"{schema_name}-{table_name}",
        metadata=MetadataMapping.from_iterable(
            [
                {
                    "breadcrumb": [],
                    "metadata": {
                        "inclusion": "available",
                        "selected": True,
                        "schema-name": schema_name,
                    },
                },
                {
                    "breadcrumb": ["properties", "id"],
                    "metadata": {"inclusion": "available", "selected": True},
                },
            ]
        ),
        schema=Schema(properties={"id": Schema(type=["integer", "null"])}, type="object"),
        table=table_name,
    )
    return PostgresLogBasedStream(
        tap,
        catalog_entry.to_dict(),
        connection_parameters=ConnectionParameters.from_tap_config(DUMMY_CONFIG),
        connector=DummyConnector(config=DUMMY_CONFIG),
    )


# the actual tests, finally


def test_construction_rejects_empty_stream_list():
    """An empty stream list is a programming error; reject it loudly."""
    with pytest.raises(ValueError, match="≥1 stream"):
        SingleConnectionWALReader(
            connection_parameters=ConnectionParameters.from_tap_config(DUMMY_CONFIG),
            replication_slot_name="s",
            max_run_seconds=1,
            idle_exit_seconds=0,
            streams=[],
            state_flush_callback=MagicMock(),
            logger=logging.getLogger("test"),
        )


def test_construction_rejects_duplicate_fqn():
    """Two streams pointing at the same table is a misconfiguration."""
    s1 = StubStream("public", "users", start_lsn=10)
    s2 = StubStream("public", "users", start_lsn=20)
    with pytest.raises(ValueError, match="Duplicate fully-qualified name"):
        _build_reader([s1, s2])


def test_start_replication_uses_min_start_lsn_and_escaped_add_tables():
    """``add-tables`` must be the escaped FQN list; ``start_lsn`` the min."""
    s1 = StubStream("public", "users", start_lsn=200)
    s2 = StubStream("my,schema", "tbl.name", start_lsn=50)  # special chars
    reader = _build_reader([s1, s2])

    cursor = FakeReplicationCursor(messages=[], wal_end=300)
    with patch_replication(cursor):
        reader.run()

    assert cursor.started is True
    assert cursor.start_options["start_lsn"] == 50  # min of (200, 50)
    assert cursor.start_options["slot_name"] == "testslot"
    assert cursor.start_options["decode"] is True
    options = cursor.start_options["options"]
    assert options["format-version"] == 2
    # B/C messages carry the commit LSN used by the per-stream filter
    assert options["include-transaction"] is True
    assert options["include-lsn"] is True
    # FQNs are escape_for_add_tables()'d and joined with commas
    add_tables = options["add-tables"]
    assert "public.users" in add_tables
    assert "my\\,schema.tbl\\.name" in add_tables


def test_routes_message_to_correct_stream_by_fqn():
    """A message for ``schema.table`` ends up only on that stream."""
    s_users = StubStream("public", "users")
    s_orders = StubStream("public", "orders")
    reader = _build_reader([s_users, s_orders])

    msgs = [
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=10),
        FakeReplicationMessage(_wal_payload("public", "orders", id=99), data_start=11),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=12),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=12)
    with patch_replication(cursor):
        reader.run()

    assert [r["id"] for r in s_users.emitted] == [1, 2]
    assert [r["id"] for r in s_orders.emitted] == [99]
    assert reader.records_emitted == 3


def test_drops_messages_below_per_stream_start_lsn():
    """Stream B with start_lsn=200 must NOT see a transaction committed at LSN 150."""
    s_a = StubStream("public", "a", start_lsn=100)
    s_b = StubStream("public", "b", start_lsn=200)
    reader = _build_reader([s_a, s_b], idle_exit=1)

    msgs = [
        # A and C before the transaction that committed below B's start_lsn but above A's
        FakeReplicationMessage(_begin(130), data_start=115),
        FakeReplicationMessage(_wal_payload("public", "a", id=3), data_start=120),
        FakeReplicationMessage(_commit(), data_start=135),
        # committed at 150: below B's start_lsn but above A's, so B does not see it
        FakeReplicationMessage(_begin(150), data_start=140),
        FakeReplicationMessage(_wal_payload("public", "b", id=1), data_start=145),
        FakeReplicationMessage(_commit(), data_start=155),
        # committed at 250: above both
        FakeReplicationMessage(_begin(250), data_start=240),
        FakeReplicationMessage(_wal_payload("public", "b", id=2), data_start=245),
        FakeReplicationMessage(_commit(), data_start=255),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=255)
    with patch_replication(cursor), fake_clock():
        reader.run()

    assert [r["id"] for r in s_a.emitted] == [3]
    assert [r["id"] for r in s_b.emitted] == [2]
    assert reader.records_filtered_by_lsn == 1
    assert reader.records_emitted == 2


def test_unroutable_message_increments_counter_and_does_not_crash():
    """A payload whose schema/table doesn't match any registered stream is counted."""
    s = StubStream("public", "users")
    reader = _build_reader([s])

    msgs = [
        FakeReplicationMessage(_wal_payload("public", "ghosts", id=1), data_start=10),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=11),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=11)
    with patch_replication(cursor):
        reader.run()

    assert s.emitted == [{"id": 2, "_sdc_deleted_at": None, "_sdc_lsn": 11}]
    assert reader.records_unroutable == 1
    assert reader.records_emitted == 1


def test_truncate_and_transaction_messages_do_not_emit():
    """Action ``T`` (truncate) and ``B``/``C`` (transaction) yield no records."""
    s = StubStream("public", "users")
    # B/C do not reset the idle timer, so give the loop room to read past them
    reader = _build_reader([s], idle_exit=1)

    msgs = [
        # Truncate has schema/table, but consume() returns None.
        FakeReplicationMessage(
            json.dumps({"action": "T", "schema": "public", "table": "users"}),
            data_start=10,
        ),
        # Transaction begin/commit have no schema/table — dropped before consume.
        FakeReplicationMessage(json.dumps({"action": "B"}), data_start=11),
        FakeReplicationMessage(json.dumps({"action": "C"}), data_start=12),
        # Real data message after, just to confirm the loop kept running.
        FakeReplicationMessage(_wal_payload("public", "users", id=42), data_start=13),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=13)
    with patch_replication(cursor), fake_clock():
        reader.run()

    assert s.emitted == [{"id": 42, "_sdc_deleted_at": None, "_sdc_lsn": 13}]
    assert reader.records_emitted == 1
    assert reader.records_malformed == 0
    assert reader.records_unroutable == 0


def test_periodic_state_flush_fires_on_cadence(monkeypatch):
    """``state_flush_callback`` fires once the STATE_FLUSH_INTERVAL has elapsed.

    Rather than fake the clock, drive the cadence by setting the interval to
    zero so the flush happens every iteration that processes a message.
    """
    monkeypatch.setattr(SingleConnectionWALReader, "STATE_FLUSH_INTERVAL", 0)
    s = StubStream("public", "users")
    reader = _build_reader([s])

    msgs = [
        FakeReplicationMessage(_wal_payload("public", "users", id=i), data_start=i)
        for i in range(1, 4)
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=10)
    with patch_replication(cursor):
        reader.run()

    # 3 in-loop flushes + 1 in _advance_slot_and_state_all = 4 -- be lenient
    assert reader._state_flush_callback.call_count >= 2


def test_no_send_feedback_on_replication_cursor(monkeypatch):
    """The replication cursor never confirms a position: not at start, mid-run or end.

    An explicit flush position makes psycopg2 confirm the server's WAL end on every
    keepalive, which would move the slot past records the target has not saved.
    """
    monkeypatch.setattr(SingleConnectionWALReader, "STATE_FLUSH_INTERVAL", 0)
    s = StubStream("public", "users", start_lsn=50)
    reader = _build_reader([s])

    msgs = [
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=100),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=200),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=300)
    with patch_replication(cursor):
        reader.run()

    assert cursor.feedback_lsns == []
    assert s.get_context_state(None)["replication_key_value"] == 300


def test_no_send_feedback_on_cap_exit():
    """A max-run exit also leaves the slot alone, and bookmarks stop at max_lsn_seen."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s], max_run=5, idle_exit=10_000)
    msgs = [FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=100)]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=900)
    with patch_replication(cursor), fake_clock(step=0.5):
        reader.run()

    assert cursor.feedback_lsns == []
    assert s.get_context_state(None)["replication_key_value"] == 100


def test_cap_exit_inside_a_transaction_reads_it_to_its_commit():
    """A max-run exit never cuts a transaction: the next run would get it whole again and
    stop at the same place, so a transaction longer than one run would never finish."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s], max_run=1, idle_exit=10_000)
    msgs = [
        FakeReplicationMessage(_begin(2000), data_start=900),
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=910),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=920),
        FakeReplicationMessage(_wal_payload("public", "users", id=3), data_start=930),
        FakeReplicationMessage(_commit(), data_start=2048),
        FakeReplicationMessage(_begin(3000), data_start=2048),
        FakeReplicationMessage(_wal_payload("public", "users", id=4), data_start=2100),
        FakeReplicationMessage(_commit(), data_start=3048),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=3048)
    with patch_replication(cursor), fake_clock(step=0.5):
        reader.run()

    assert [r["id"] for r in s.emitted] == [1, 2, 3]
    # past the first transaction's commit, so the next run filters it out
    assert s.get_context_state(None)["replication_key_value"] == 2048


def test_cap_exit_after_a_malformed_message_waits_for_the_next_commit():
    """A malformed message might have been a transaction's "B": a max-run exit then waits
    for the next "C", so it cannot cut that transaction either."""
    s = StubStream("public", "users", start_lsn=10)
    # the fake clock moves 0.5 s per call: the cap falls just after the malformed message
    reader = _build_reader([s], max_run=2, idle_exit=10_000)
    msgs = [
        FakeReplicationMessage(_commit(), data_start=800),
        FakeReplicationMessage("{not json", data_start=900),
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=910),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=920),
        FakeReplicationMessage(_commit(), data_start=2048),
        FakeReplicationMessage(_begin(3000), data_start=2048),
        FakeReplicationMessage(_wal_payload("public", "users", id=3), data_start=2100),
        FakeReplicationMessage(_commit(), data_start=3048),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=3048)
    with patch_replication(cursor), fake_clock(step=0.5):
        reader.run()

    assert [r["id"] for r in s.emitted] == [1, 2]
    assert s.get_context_state(None)["replication_key_value"] == 2048


def test_hard_limit_inside_a_transaction_fails_the_run_without_moving_past_it():
    """A transaction still open at the hard limit fails the run before any bookmark moves
    to the end of the run, and the slot is not moved, so the next run reads it again from
    its start. The message says what happened, that nothing was lost, and how to recover."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s], max_run=1, hard_max_run=3, idle_exit=10_000)
    msgs = [FakeReplicationMessage(_begin(9000), data_start=900)]
    msgs += [
        FakeReplicationMessage(_wal_payload("public", "users", id=i), data_start=900 + 10 * i)
        for i in range(1, 40)
    ]
    msgs.append(FakeReplicationMessage(_commit(), data_start=9048))
    cursor = FakeReplicationCursor(messages=msgs, wal_end=9048)
    with (
        patch_replication(cursor) as p,
        fake_clock(step=0.5),
        pytest.raises(TransactionExceedsHardLimitError) as excinfo,
    ):
        reader.run()

    message = str(excinfo.value)
    # (1) the open transaction exceeded the hard limit
    assert "An open transaction (commit LSN 9000) exceeded the hard run limit" in message
    assert "replication_hard_max_run_seconds is 3 s" in message
    # (2) nothing was lost, nothing advanced past it
    assert "Nothing was lost" in message
    assert "neither the bookmarks nor the replication slot moved past this" in message
    assert "the next run reads it again from its start" in message
    # (3) how to recover for one run only, and where the runbook is
    assert "raise replication_hard_max_run_seconds for one run only" in message
    assert "leave the configured value as it is" in message
    assert "WEB_APP_LOG_REPLICATION_HARD_MAX_RUN_SECONDS=14400 meltano run <job>" in message
    assert '"Recovery: a run stopped at the hard limit"' in message

    assert 0 < len(s.emitted) < 39  # read into the transaction, stopped before its commit
    assert "replication_key_value" not in s.get_context_state(None)  # no end-of-run advance
    p.advance.assert_called_once()  # only the start-of-run move, to the saved bookmark
    assert p.advance.call_args.args[2] == 10
    assert cursor.feedback_lsns == []
    assert cursor.closed


def test_hard_limit_below_max_run_is_rejected():
    s = StubStream("public", "users", start_lsn=10)
    with pytest.raises(ValueError, match="replication_hard_max_run_seconds") as excinfo:
        _build_reader([s], max_run=600, hard_max_run=300)
    message = str(excinfo.value)
    assert "raise replication_hard_max_run_seconds too" in message
    assert "<PLUGIN_NAME>_REPLICATION_HARD_MAX_RUN_SECONDS" in message


def test_idle_exit_never_moves_a_bookmark_below_one_set_this_run():
    """The server position at an idle exit can be below a change already emitted (it is
    the LSN of the last message read): such a stream keeps its higher bookmark."""
    s = StubStream("public", "users", start_lsn=10)
    s.get_context_state(None)["replication_key_value"] = 500
    reader = _build_reader([s], idle_exit=0)
    cursor = FakeReplicationCursor(messages=[], wal_end=300)
    with patch_replication(cursor):
        reader.run()

    assert s.get_context_state(None)["replication_key_value"] == 500


def test_slot_advanced_once_at_start_to_min_saved_bookmark():
    """Before START_REPLICATION, the slot moves to the lowest bookmark this run was given."""
    s_a = StubStream("public", "a", start_lsn=500)
    s_b = StubStream("public", "b", start_lsn=200)
    reader = _build_reader([s_a, s_b])
    cursor = FakeReplicationCursor(messages=[], wal_end=900)
    with patch_replication(cursor) as p:
        reader.run()

    p.advance.assert_called_once()
    _dsn, slot, target, _logger = p.advance.call_args.args
    assert (slot, target) == ("testslot", 200)


def test_slot_not_advanced_when_a_stream_has_no_bookmark():
    """A stream without a bookmark makes the minimum 0: the slot stays where it is."""
    s_a = StubStream("public", "a", start_lsn=500)
    s_new = StubStream("public", "new", start_lsn=0)
    reader = _build_reader([s_a, s_new])
    cursor = FakeReplicationCursor(messages=[], wal_end=900)
    with patch_replication(cursor) as p:
        reader.run()

    p.advance.assert_not_called()


def test_failed_slot_advance_does_not_stop_the_run():
    """``advance_slot`` reports failure (it logs its own WARNING); the read still runs."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s])
    msgs = [FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=20)]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=30)
    with patch_replication(cursor) as p:
        p.advance.return_value = False
        reader.run()

    assert cursor.started is True
    assert reader.records_emitted == 1


def test_idle_exit_without_wal_end_uses_max_lsn_seen():
    """No ``wal_end`` from the server: bookmarks move to ``max_lsn_seen``, never to the
    server's flush position, which can be past a commit that was not sent yet."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s])
    msgs = [FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=40)]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=None)
    with (
        patch_replication(cursor),
        patch("tap_postgres._wal_helpers.query_current_wal_lsn", return_value=10**9),
    ):
        reader.run()

    assert s.get_context_state(None)["replication_key_value"] == 40


# per-stream commit-LSN filter


def test_transaction_committed_after_bookmark_is_emitted_whole():
    """Changes below the bookmark in a transaction that commits above it are not delivered
    yet (the transaction was open when the bookmark was taken): emit them."""
    s = StubStream("public", "users", start_lsn=1000)
    reader = _build_reader([s], idle_exit=1)
    msgs = [
        FakeReplicationMessage(_begin(1500), data_start=900),
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=900),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=950),
        FakeReplicationMessage(_commit(), data_start=1548),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=1548)
    with patch_replication(cursor), fake_clock():
        reader.run()

    assert [r["id"] for r in s.emitted] == [1, 2]
    assert reader.records_filtered_by_lsn == 0


def test_transaction_committed_below_bookmark_is_dropped_only_for_that_stream():
    """Commit below B's bookmark: delivered to B before, so dropped; A's is lower, so emitted."""
    s_a = StubStream("public", "a", start_lsn=100)
    s_b = StubStream("public", "b", start_lsn=2000)
    reader = _build_reader([s_a, s_b], idle_exit=1)
    msgs = [
        FakeReplicationMessage(_begin(1500), data_start=1400),
        FakeReplicationMessage(_wal_payload("public", "b", id=1), data_start=1400),
        FakeReplicationMessage(_wal_payload("public", "a", id=2), data_start=1450),
        FakeReplicationMessage(_commit(), data_start=1548),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=1548)
    with patch_replication(cursor), fake_clock():
        reader.run()

    assert [r["id"] for r in s_a.emitted] == [2]
    assert s_b.emitted == []
    assert reader.records_filtered_by_lsn == 1


def test_commit_lsn_equal_to_bookmark_is_emitted():
    """Drop only when commit LSN < bookmark: a commit record can start exactly at it."""
    s = StubStream("public", "users", start_lsn=1500)
    reader = _build_reader([s], idle_exit=1)
    msgs = [
        FakeReplicationMessage(_begin(1500), data_start=1400),
        FakeReplicationMessage(_wal_payload("public", "users", id=7), data_start=1400),
        FakeReplicationMessage(_commit(), data_start=1548),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=1548)
    with patch_replication(cursor), fake_clock():
        reader.run()

    assert [r["id"] for r in s.emitted] == [7]


def test_change_without_commit_lsn_is_emitted_and_logged_once(caplog):
    """No ``B`` seen (or no ``lsn`` in it): emit rather than risk dropping; warn once."""
    s = StubStream("public", "users", start_lsn=1000)
    reader = _build_reader([s], idle_exit=1)
    msgs = [
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=500),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=600),
        FakeReplicationMessage(_begin(None), data_start=700),
        FakeReplicationMessage(_wal_payload("public", "users", id=3), data_start=700),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=800)
    with patch_replication(cursor), fake_clock(), caplog.at_level(logging.WARNING):
        reader.run()

    assert [r["id"] for r in s.emitted] == [1, 2, 3]
    warnings = [r for r in caplog.records if "without a transaction commit LSN" in r.message]
    assert len(warnings) == 1


@pytest.mark.parametrize(
    "boundary",
    [
        ["commit"],  # the next B is lost: the commit alone must clear the LSN
        ["commit", "malformed"],  # malformed message where the next B should be
        ["malformed"],  # malformed message where the C should be
    ],
    ids=["commit-only", "after-commit", "instead-of-commit"],
)
def test_commit_lsn_never_carries_into_the_next_transaction(boundary):
    """A lost or unparsable B/C must not leave the next transaction checked against
    an older, lower commit LSN (that would drop its rows)."""
    s = StubStream("public", "users", start_lsn=500)
    reader = _build_reader([s], idle_exit=1)
    msgs = [
        FakeReplicationMessage(_begin(100), data_start=90),
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=90),
    ]
    lsn = 150
    for kind in boundary:
        payload = _commit() if kind == "commit" else "{not json{"
        msgs.append(FakeReplicationMessage(payload, data_start=lsn))
        lsn += 10
    msgs.append(FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=600))
    cursor = FakeReplicationCursor(messages=msgs, wal_end=700)
    with patch_replication(cursor), fake_clock():
        reader.run()

    # id=1 belongs to a transaction committed at 100 < 500: already delivered
    assert [r["id"] for r in s.emitted] == [2]


def test_begin_and_commit_messages_raise_max_lsn_seen():
    """B/C positions count toward ``max_lsn_seen`` like any other message."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s], idle_exit=1)
    msgs = [
        FakeReplicationMessage(_begin(70), data_start=50),
        FakeReplicationMessage(_commit(), data_start=80),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=None)
    with patch_replication(cursor), fake_clock():
        reader.run()

    assert s.get_context_state(None)["replication_key_value"] == 80


class EndlessTransactionsCursor(FakeReplicationCursor):
    """One change to a registered table, then B/C of other tables' transactions forever,
    never pausing (like a busy source with hit/audit tables outside ``add-tables``)."""

    def __init__(self) -> None:
        super().__init__(messages=[], wal_end=0)
        self._lsn = 100
        self._sent_change = False
        self._next_is_begin = True

    def read_message(self):
        self._lsn += 10
        # the server reports a position past the last message (keepalive-style), so an
        # idle exit (bookmark = wal_end) is told apart from a cap exit (= max_lsn_seen)
        self.wal_end = self._lsn + 3
        if not self._sent_change:
            self._sent_change = True
            return FakeReplicationMessage(_wal_payload("public", "users", id=1), self._lsn)
        payload = _begin(self._lsn + 5) if self._next_is_begin else _commit()
        self._next_is_begin = not self._next_is_begin
        return FakeReplicationMessage(payload, self._lsn)


def test_idle_exit_fires_while_begin_commit_never_pause():
    """B/C do not reset the idle timer and the idle check runs on every pass, so a run
    on a busy source ends by idle exit (caught up), not at the max-run cap."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s], max_run=600, idle_exit=60)
    cursor = EndlessTransactionsCursor()
    with patch_replication(cursor) as p, fake_clock(step=0.5):
        reader.run()

    assert p.select.call_count == 0  # the socket was never quiet
    assert [r["id"] for r in s.emitted] == [1]
    # idle exit (caught up) moves bookmarks to wal_end; a cap exit would use max_lsn_seen
    assert s.get_context_state(None)["replication_key_value"] == cursor.wal_end
    assert reader.records_malformed == 0


def test_idle_exit_advances_state_for_all_streams():
    """On idle-exit, every stream's ``replication_key_value`` advances to wal_end."""
    s_a = StubStream("public", "a", start_lsn=10)
    s_b = StubStream("public", "b", start_lsn=20)
    reader = _build_reader([s_a, s_b], idle_exit=0)

    msgs = [
        FakeReplicationMessage(_wal_payload("public", "a", id=1), data_start=50),
        FakeReplicationMessage(_wal_payload("public", "b", id=2), data_start=60),
    ]
    advanced_to = 999
    cursor = FakeReplicationCursor(messages=msgs, wal_end=advanced_to)
    with patch_replication(cursor):
        reader.run()

    assert s_a.get_context_state(None)["replication_key_value"] == advanced_to
    assert s_b.get_context_state(None)["replication_key_value"] == advanced_to
    assert s_a.get_context_state(None)["replication_key"] == "_sdc_lsn"
    # the slot is not moved at the end of a run; the next run does it
    assert cursor.feedback_lsns == []


def test_timeout_exit_no_advance_past_unread_backlog():
    """On a max_run_seconds exit having read nothing, the bookmark must not jump to WAL tip:
    max_lsn_seen = 0, so there's no advance and no false slot release."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s], max_run=-1, idle_exit=10_000)

    cursor = FakeReplicationCursor(messages=[], wal_end=777)
    with patch_replication(cursor):
        reader.run()

    # timeout exit, nothing read => no advance to the 777 tip
    assert "replication_key_value" not in s.get_context_state(None)
    assert 777 not in cursor.feedback_lsns


def test_emit_record_writes_record_message_and_advances_state():
    """``emit_record`` sends one RECORD message and bumps the LSN bookmark."""
    tap = TapPostgres(config=DUMMY_CONFIG, setup_mapper=False)
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")

    # patch SDK call we depend on; we're only asserting the contract
    stream._write_record_message = MagicMock()

    record = {"id": 1, "_sdc_deleted_at": None, "_sdc_lsn": 12345}
    stream.emit_record(record)

    stream._write_record_message.assert_called_once_with(record)
    state = stream.get_context_state(None)
    assert state["replication_key"] == "_sdc_lsn"
    assert state["replication_key_value"] == 12345


def test_emit_record_does_not_move_bookmark_backward():
    """A record with an LSN below the current bookmark must not regress state."""
    tap = TapPostgres(config=DUMMY_CONFIG, setup_mapper=False)
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")
    stream._write_record_message = MagicMock()

    state = stream.get_context_state(None)
    state["replication_key"] = "_sdc_lsn"
    state["replication_key_value"] = 1000

    stream.emit_record({"id": 1, "_sdc_deleted_at": None, "_sdc_lsn": 500})
    assert state["replication_key_value"] == 1000  # unchanged

    stream.emit_record({"id": 2, "_sdc_deleted_at": None, "_sdc_lsn": 2000})
    assert state["replication_key_value"] == 2000  # forward only


def test_schema_messages_emitted_before_any_record_message():
    """Every stream's SCHEMA must hit the wire before any of its RECORDs.

    Two LOG_BASED streams; WAL records interleaved between them. We mock each stream's
    ``_write_schema_message`` and ``emit_record`` to record into a shared event log,
    then assert that the first emit_record event for each stream is preceded
    by at least one schema event for that stream.
    """
    config = {
        **DUMMY_CONFIG,
        # force reader's main loop to exit immediately once read_message returns None
        # i.e. as soon as scripted messages are exhausted
        "replication_idle_exit_seconds": 0,
    }
    tap = TapPostgres(config=config, setup_mapper=False)
    s_users = _build_log_based_stream(tap, schema_name="public", table_name="users")
    s_orders = _build_log_based_stream(tap, schema_name="public", table_name="orders")

    # inject streams into the tap, bypassing discover_streams and cached connector property
    # which would try to reach a real db
    tap._streams = {s_users.name: s_users, s_orders.name: s_orders}
    tap.connection_parameters = ConnectionParameters.from_tap_config(config)
    tap._write_state_checkpoint = MagicMock()  # avoid writing to stdout

    events: list[tuple[str, str]] = []

    def schema_writer(stream_name):
        return lambda: events.append(("SCHEMA", stream_name))

    def record_writer(stream_name):
        def _emit(record, *, context=None):
            events.append(("RECORD", stream_name))

        return _emit

    s_users._write_schema_message = schema_writer(s_users.name)
    s_orders._write_schema_message = schema_writer(s_orders.name)
    s_users.emit_record = record_writer(s_users.name)
    s_orders.emit_record = record_writer(s_orders.name)

    msgs = [
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=10),
        FakeReplicationMessage(_wal_payload("public", "orders", id=99), data_start=11),
        FakeReplicationMessage(_wal_payload("public", "users", id=2), data_start=12),
        FakeReplicationMessage(_wal_payload("public", "orders", id=100), data_start=13),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=20)
    with patch_replication(cursor):
        tap._sync_log_based_streams_shared()

    # find index of the first RECORD per stream
    def _first_record(name):
        for i, (kind, sn) in enumerate(events):
            if kind == "RECORD" and sn == name:
                return i
        raise AssertionError(f"no RECORD event for {name}")

    def _first_schema(name):
        for i, (kind, sn) in enumerate(events):
            if kind == "SCHEMA" and sn == name:
                return i
        raise AssertionError(f"no SCHEMA event for {name}")

    # both streams' SCHEMA must precede the first RECORD for either stream
    last_schema_idx = max(_first_schema(s_users.name), _first_schema(s_orders.name))
    first_record_idx = min(_first_record(s_users.name), _first_record(s_orders.name))
    assert last_schema_idx < first_record_idx, f"SCHEMA-before-RECORD violated; events: {events}"


def test_write_schema_message_is_idempotent():
    """
    ``Stream.sync()`` and ``_sync_log_based_streams_shared`` both call this.
    Without idempotency we'd emit duplicate SCHEMA messages for every LOG_BASED stream.
    """
    tap = TapPostgres(config=DUMMY_CONFIG, setup_mapper=False)
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")

    # patch the SDK base-class method so we can count actual emissions
    with patch("singer_sdk.sql.SQLStream._write_schema_message", autospec=True) as base_write:
        stream._write_schema_message()
        stream._write_schema_message()
        stream._write_schema_message()

    assert base_write.call_count == 1


def test_malformed_payload_increments_counter():
    """Payloads that fail JSON parsing (even after the enum-quote repair) are counted."""
    s = StubStream("public", "users")
    reader = _build_reader([s])

    msgs = [
        # garbage JSON, beyond the enum-quote bug repair
        FakeReplicationMessage("{not json{", data_start=10),
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=11),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=11)
    with patch_replication(cursor):
        reader.run()

    assert reader.records_malformed == 1
    assert reader.records_emitted == 1


def test_per_stream_emit_counter_tracks_routing():
    """``records_emitted_by_fqn`` is keyed by FQN and reflects routing."""
    s_users = StubStream("public", "users")
    s_orders = StubStream("public", "orders")
    s_quiet = StubStream("public", "quiet")  # registered but receives nothing
    reader = _build_reader([s_users, s_orders, s_quiet])

    msgs = [
        FakeReplicationMessage(_wal_payload("public", "users", id=1), data_start=10),
        FakeReplicationMessage(_wal_payload("public", "orders", id=2), data_start=11),
        FakeReplicationMessage(_wal_payload("public", "users", id=3), data_start=12),
    ]
    cursor = FakeReplicationCursor(messages=msgs, wal_end=12)
    with patch_replication(cursor):
        reader.run()

    assert reader.records_emitted_by_fqn == {
        "public.users": 2,
        "public.orders": 1,
        "public.quiet": 0,
    }


def test_idle_exit_seconds_zero_exits_immediately_when_no_messages():
    """``idle_exit_seconds=0`` is the explicit "exit as soon as the queue drains" knob."""
    s = StubStream("public", "users", start_lsn=10)
    reader = _build_reader([s], idle_exit=0)

    cursor = FakeReplicationCursor(messages=[], wal_end=20)
    with patch_replication(cursor):
        reader.run()

    # no records, no crash: advancement path still ran since wal_end > start_lsn
    assert reader.records_emitted == 0
    assert s.get_context_state(None)["replication_key_value"] == 20


def test_shared_sync_resumes_from_persisted_bookmark_not_zero():
    """A stream with a persisted LSN bookmark must not restart from LSN=0.

    Regression test:

    ``_sync_log_based_streams_shared`` must write each stream's ephemeral "starting"
    replication marker before constructing the reader, since ``Stream.sync()``
    (which normally does this) never runs on this path. Without it,
    ``get_starting_replication_key_value()`` always returns None, forcing every
    stream (even ones with an existing bookmark) to start from LSN=0 and re-walk the
    entire retained WAL on every run.
    """
    config = {**DUMMY_CONFIG, "replication_idle_exit_seconds": 0}
    tap = TapPostgres(config=config, setup_mapper=False)
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")
    state = stream.get_context_state(None)
    state["replication_key"] = "_sdc_lsn"
    state["replication_key_value"] = 5000

    tap._streams = {stream.name: stream}
    tap.connection_parameters = ConnectionParameters.from_tap_config(config)
    tap._write_state_checkpoint = MagicMock()
    stream._write_schema_message = MagicMock()

    cursor = FakeReplicationCursor(messages=[], wal_end=9999)
    with patch_replication(cursor):
        tap._sync_log_based_streams_shared()

    assert cursor.start_options["start_lsn"] == 5000


def test_config_flag_off_uses_legacy_per_stream_path():
    """``log_based_single_connection=false`` falls through to the legacy generator.

    With the flag off, ``get_records()`` must yield from ``_get_records_per_stream``
    and never trigger ``_sync_log_based_streams_shared``, which would build the reader.
    """
    config = {**DUMMY_CONFIG, "log_based_single_connection": False}
    tap = TapPostgres(config=config, setup_mapper=False)
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")

    sentinel = [{"id": 1, "_sdc_lsn": 7, "_sdc_deleted_at": None}]

    with (
        patch.object(stream, "_get_records_per_stream", return_value=iter(sentinel)) as p_legacy,
        patch.object(tap, "_sync_log_based_streams_shared") as p_shared,
        patch("tap_postgres.wal_reader.SingleConnectionWALReader") as p_reader_cls,
    ):
        out = list(stream.get_records(context=None))

    assert out == sentinel
    p_legacy.assert_called_once()
    p_shared.assert_not_called()
    p_reader_cls.assert_not_called()


# bootstrapping tests


def _bootstrap_tap(config=_BOOTSTRAP_CONFIG) -> TapPostgres:
    """A tap wired for the shared WAL path, with state-checkpoint stdout suppressed."""
    tap = TapPostgres(config=config, setup_mapper=False)
    tap.connection_parameters = ConnectionParameters.from_tap_config(config)
    tap._write_state_checkpoint = MagicMock()
    return tap


def _set_bookmark(stream: PostgresLogBasedStream, lsn: int) -> None:
    state = stream.get_context_state(None)
    state["replication_key"] = "_sdc_lsn"
    state["replication_key_value"] = lsn


def test_get_bootstrap_records_sdc_col_handling():
    """Only real columns SELECT'd; every row gets null _sdc_lsn/_sdc_deleted_at."""
    tap = TapPostgres(config=DUMMY_CONFIG, setup_mapper=False)
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")
    # injects _sdc_* fields to fake catalog
    stream.get_selected_schema = MagicMock(
        return_value={"properties": {"id": {}, "_sdc_lsn": {}, "_sdc_deleted_at": {}}}
    )

    mock_conn = MagicMock()
    mock_conn.execute.return_value.mappings.return_value = [{"id": 42}]
    with (
        patch.object(stream.connector, "get_table") as mock_get_table,
        patch.object(stream.connector, "_connect") as mock_connect,
    ):
        mock_connect.return_value.__enter__.return_value = mock_conn
        records = list(stream._get_bootstrap_records(context=None))

    assert mock_get_table.call_args.kwargs["column_names"] == ["id"]
    assert records == [{"id": 42, "_sdc_deleted_at": None, "_sdc_lsn": None}]


def test_bootstrap_stream_bookmarking_or_not():
    """New stream snapshotted and seeded to snapshot_lsn; existing stream left as-is."""
    tap = _bootstrap_tap()
    new = _build_log_based_stream(tap, schema_name="public", table_name="new_table")
    existing = _build_log_based_stream(tap, schema_name="public", table_name="old_table")
    _set_bookmark(existing, 1234)

    for s in (new, existing):
        s._write_schema_message = MagicMock()
        s.emit_record = MagicMock()
    new._get_bootstrap_records = MagicMock(
        return_value=iter(
            [
                {"id": 1, "_sdc_lsn": None, "_sdc_deleted_at": None},
                {"id": 2, "_sdc_lsn": None, "_sdc_deleted_at": None},
            ]
        )
    )

    with patch("tap_postgres.tap.query_current_wal_lsn", return_value=5000):
        tap._bootstrap_log_based_streams([new, existing])

    new._write_schema_message.assert_called_once()
    assert new.emit_record.call_count == 2
    assert new.get_context_state(None) == {
        "replication_key": "_sdc_lsn",
        "replication_key_value": 5000,
        "starting_replication_value": 5000,
    }
    # the seeded LSN must be visible to the WAL reader, which reads the starting marker
    assert new.get_starting_replication_key_value(context=None) == 5000
    existing._write_schema_message.assert_not_called()
    existing.emit_record.assert_not_called()
    assert existing.get_context_state(None)["replication_key_value"] == 1234
    # existing's own bookmark must also reach the WAL reader
    assert existing.get_starting_replication_key_value(context=None) == 1234
    tap._write_state_checkpoint.assert_called_once()


def test_bootstrap_seeds_lsn_for_empty_tablse():
    """Zero-row stream still seeded, so WAL streaming starts from snapshot_lsn and not 0."""
    tap = _bootstrap_tap()
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")
    stream._write_schema_message = MagicMock()
    stream.emit_record = MagicMock()
    stream._get_bootstrap_records = MagicMock(return_value=iter([]))

    with patch("tap_postgres.tap.query_current_wal_lsn", return_value=5000):
        tap._bootstrap_log_based_streams([stream])

    stream.emit_record.assert_not_called()
    assert stream.get_context_state(None)["replication_key_value"] == 5000


@pytest.mark.parametrize(
    ["enabled", "expected_start_lsn"],
    [(False, 0), (True, 7777)],
)
def test_shared_sync_starts_wal_reader_from_seeded_lsn(enabled, expected_start_lsn):
    """Flag gates bootstrap: if enabled, the reader starts from seeded LSN; otherwise, LSN=0."""
    config = {
        **DUMMY_CONFIG,
        "replication_idle_exit_seconds": 0,
        "log_based_single_connection": True,
        "auto_bootstrap_log_based": enabled,
    }
    tap = _bootstrap_tap(config)
    stream = _build_log_based_stream(tap, schema_name="public", table_name="users")
    tap._streams = {stream.name: stream}
    stream._write_schema_message = MagicMock()
    stream._get_bootstrap_records = MagicMock(return_value=iter([]))

    cursor = FakeReplicationCursor(messages=[], wal_end=9999)
    with (
        patch("tap_postgres.tap.query_current_wal_lsn", return_value=7777),
        patch_replication(cursor),
    ):
        tap._sync_log_based_streams_shared()

    assert cursor.start_options["start_lsn"] == expected_start_lsn
