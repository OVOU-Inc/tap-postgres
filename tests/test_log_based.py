import copy
import logging
import time

import pytest
import sqlalchemy as sa
from singer_sdk.singerlib import Catalog, StreamMetadata
from sqlalchemy.dialects.postgresql import ARRAY, BIGINT, TEXT

from tap_postgres.client import PostgresLogBasedStream
from tap_postgres.tap import TapPostgres
from tap_postgres.wal_reader import SingleConnectionWALReader, TransactionExceedsHardLimitError
from tests.test_core import PostgresTestRunner

LOG_BASED_CONFIG = {
    "host": "localhost",
    "port": 5434,
    "user": "postgres",
    "password": "postgres",
    "database": "postgres",
}


def test_null_append():
    """LOG_BASED syncs failed with string property types. (issue #294).

    This test checks that even when a catalog contains properties with types represented
    as strings (ex: "object") instead of arrays (ex: ["object"] or ["object", "null"]),
    LOG_BASED replication can still append the "null" option to a property's type.
    """
    table_name = "test_null_append"
    engine = sa.create_engine("postgresql://postgres:postgres@localhost:5434/postgres")

    metadata_obj = sa.MetaData()
    table = sa.Table(
        table_name,
        metadata_obj,
        sa.Column("id", BIGINT, primary_key=True),
        sa.Column("data", TEXT, nullable=True),
    )
    with engine.begin() as conn:
        table.drop(conn, checkfirst=True)
        metadata_obj.create_all(conn)
        insert = table.insert().values(id=123, data="hello world")
        conn.execute(insert)

    tap = TapPostgres(config=LOG_BASED_CONFIG)
    tap_catalog = Catalog.from_dict(tap.catalog_dict)
    altered_table_name = f"public-{table_name}"

    for stream in tap_catalog.streams:
        if stream.stream and altered_table_name not in stream.stream:
            for metadata in stream.metadata.values():
                metadata.selected = False
        else:
            stream.replication_method = "LOG_BASED"
            stream.replication_key = "_sdc_lsn"

            assert stream.schema.properties
            stream.schema.properties["data"].type = "string"

            for metadata in stream.metadata.values():
                metadata.selected = True
                if isinstance(metadata, StreamMetadata):
                    metadata.forced_replication_method = "LOG_BASED"

    test_runner = PostgresTestRunner(
        tap_class=TapPostgres, config=LOG_BASED_CONFIG, catalog=tap_catalog
    )
    test_runner.sync_all()


def test_string_array_column():
    """LOG_BASED syncs failed with array columns.

    This test checks that even when a catalog contains properties with types represented
    as arrays (ex: "text[]") LOG_BASED replication can properly decode their value.
    """
    table_name = "test_array_column"
    engine = sa.create_engine("postgresql://postgres:postgres@localhost:5434/postgres", future=True)

    metadata_obj = sa.MetaData()
    table = sa.Table(
        table_name,
        metadata_obj,
        sa.Column("id", BIGINT, primary_key=True),
        sa.Column("data", ARRAY(TEXT), nullable=True),
    )
    with engine.begin() as conn:
        table.drop(conn, checkfirst=True)
        metadata_obj.create_all(conn)
        insert = table.insert().values(id=123, data=["1", "2"])
        conn.execute(insert)
        insert = table.insert().values(id=321, data=['This is a "test"', "2"])
        conn.execute(insert)

    tap = TapPostgres(config=LOG_BASED_CONFIG)
    tap_catalog = Catalog.from_dict(tap.catalog_dict)
    altered_table_name = f"public-{table_name}"

    for stream in tap_catalog.streams:
        if stream.stream and altered_table_name not in stream.stream:
            for metadata in stream.metadata.values():
                metadata.selected = False
        else:
            stream.replication_method = "LOG_BASED"
            stream.replication_key = "_sdc_lsn"

            for metadata in stream.metadata.values():
                metadata.selected = True
                if isinstance(metadata, StreamMetadata):
                    metadata.forced_replication_method = "LOG_BASED"

    test_runner = PostgresTestRunner(
        tap_class=TapPostgres, config=LOG_BASED_CONFIG, catalog=tap_catalog
    )
    test_runner.sync_all()
    assert test_runner.record_messages[0]["record"]["data"] == ["1", "2"]
    assert test_runner.record_messages[1]["record"]["data"] == ['This is a "test"', "2"]


def _single_pass_catalog(tap: TapPostgres, table_name: str) -> Catalog:
    tap_catalog = Catalog.from_dict(tap.catalog_dict)
    for stream in tap_catalog.streams:
        selected = stream.stream == f"public-{table_name}"
        if selected:
            stream.replication_method = "LOG_BASED"
            stream.replication_key = "_sdc_lsn"
        for metadata in stream.metadata.values():
            metadata.selected = selected
            if selected and isinstance(metadata, StreamMetadata):
                metadata.forced_replication_method = "LOG_BASED"
    return tap_catalog


def _single_pass_sync(config: dict, catalog: Catalog, state: dict | None) -> PostgresTestRunner:
    runner = PostgresTestRunner(
        tap_class=TapPostgres, config=config, catalog=catalog, state=state or {}
    )
    runner.sync_all()
    return runner


def test_single_pass_emits_transaction_committed_after_bookmark(caplog):
    """A transaction open across a run boundary is delivered by the next run.

    Run 2 ends (idle exit) while the transaction is open, with its bookmark past the
    transaction's insert. The transaction then commits, Postgres sends it whole in run
    3, and its insert must be emitted although its LSN is below run 3's bookmark.

    The reader also emits every change whose transaction has no commit LSN, so the
    test checks that real wal2json sent one: otherwise it would pass without the
    commit-LSN filter ever running.
    """
    table_name = "test_straddling_txn"
    engine = sa.create_engine(
        sa.engine.URL.create(
            "postgresql",
            username=LOG_BASED_CONFIG["user"],
            password=LOG_BASED_CONFIG["password"],
            host=LOG_BASED_CONFIG["host"],
            port=LOG_BASED_CONFIG["port"],
            database=LOG_BASED_CONFIG["database"],
        ),
        future=True,
    )
    metadata_obj = sa.MetaData()
    table = sa.Table(
        table_name,
        metadata_obj,
        sa.Column("id", BIGINT, primary_key=True),
        sa.Column("data", TEXT, nullable=True),
    )
    with engine.begin() as conn:
        table.drop(conn, checkfirst=True)
        metadata_obj.create_all(conn)
        conn.execute(table.insert().values(id=1, data="before"))

    config = {
        **LOG_BASED_CONFIG,
        "log_based_single_connection": True,
        "replication_idle_exit_seconds": 3,
        "replication_max_run_seconds": 60,
    }
    catalog = _single_pass_catalog(TapPostgres(config=config), table_name)

    run_1 = _single_pass_sync(config, catalog, None)
    state = run_1.state_messages[-1]["value"]

    open_txn = engine.connect()
    open_txn.execute(table.insert().values(id=2, data="open across runs"))
    try:
        with engine.begin() as conn:
            conn.execute(table.insert().values(id=3, data="committed during run 2"))

        run_2 = _single_pass_sync(config, catalog, state)
        state = run_2.state_messages[-1]["value"]
        ids_2 = {m["record"]["id"] for m in run_2.record_messages}
        assert 3 in ids_2
        assert 2 not in ids_2
        bookmark = state["bookmarks"][f"public-{table_name}"]["replication_key_value"]
        open_txn.commit()
    finally:
        open_txn.close()

    caplog.clear()
    caplog.set_level(logging.INFO)
    run_3 = _single_pass_sync(config, catalog, state)
    lsn_by_id = {m["record"]["id"]: m["record"]["_sdc_lsn"] for m in run_3.record_messages}
    assert 2 in lsn_by_id
    # the insert's LSN is below the bookmark: only the commit LSN decides delivery
    assert lsn_by_id[2] < bookmark
    messages = [r.getMessage() for r in caplog.records]
    # the reader's own summary line proves its log records reach caplog
    assert any(m.startswith("WAL read complete") for m in messages)
    assert not any("without a transaction commit LSN" in m for m in messages)


def test_single_pass_transaction_longer_than_one_run_still_completes(monkeypatch):
    """A transaction that takes longer than one run to emit must still complete.

    Each run stops at ``replication_max_run_seconds``. When that cut lands inside a
    transaction, the next run gets the whole transaction again (its commit is past the
    bookmark), so a run that stops at the cap again at the same row would never reach
    the commit, and no later change would ever be read.
    """
    table_name = "test_txn_longer_than_run"
    engine = sa.create_engine(
        sa.engine.URL.create(
            "postgresql",
            username=LOG_BASED_CONFIG["user"],
            password=LOG_BASED_CONFIG["password"],
            host=LOG_BASED_CONFIG["host"],
            port=LOG_BASED_CONFIG["port"],
            database=LOG_BASED_CONFIG["database"],
        ),
        future=True,
    )
    metadata_obj = sa.MetaData()
    table = sa.Table(
        table_name,
        metadata_obj,
        sa.Column("id", BIGINT, primary_key=True),
        sa.Column("data", TEXT, nullable=True),
    )
    with engine.begin() as conn:
        table.drop(conn, checkfirst=True)
        metadata_obj.create_all(conn)
        conn.execute(table.insert().values(id=0, data="before"))

    config = {
        **LOG_BASED_CONFIG,
        "log_based_single_connection": True,
        "replication_idle_exit_seconds": 2,
        "replication_max_run_seconds": 1,
    }
    catalog = _single_pass_catalog(TapPostgres(config=config), table_name)
    # the first run reads whatever the shared slot still holds, so give it room
    setup_config = {**config, "replication_max_run_seconds": 60}
    state = _single_pass_sync(setup_config, catalog, None).state_messages[-1]["value"]

    big_txn_ids = set(range(1, 201))
    with engine.begin() as conn:
        conn.execute(table.insert(), [{"id": i, "data": "big"} for i in big_txn_ids])
    with engine.begin() as conn:
        conn.execute(table.insert().values(id=1000, data="after the big transaction"))

    # each record takes 20 ms, so the 200-row transaction needs about 4 s: four runs
    original_emit = PostgresLogBasedStream.emit_record

    def slow_emit(self, record, *, context=None):
        time.sleep(0.02)
        original_emit(self, record, context=context)

    monkeypatch.setattr(PostgresLogBasedStream, "emit_record", slow_emit)

    seen: set[int] = set()
    for _ in range(4):
        runner = _single_pass_sync(config, catalog, state)
        state = runner.state_messages[-1]["value"]
        seen |= {m["record"]["id"] for m in runner.record_messages}
        if 1000 in seen:
            break

    assert big_txn_ids <= seen
    assert 1000 in seen
    # the transaction was read past its commit, so the next run does not send it again
    runner = _single_pass_sync(config, catalog, state)
    assert not {m["record"]["id"] for m in runner.record_messages} & big_txn_ids


def test_single_pass_transaction_past_the_hard_limit_fails_then_recovers(monkeypatch):
    """A transaction still open at ``replication_hard_max_run_seconds`` fails the run.

    The failed run must not move the slot or any bookmark past that transaction, so one
    later run with a raised hard limit reads all of it, plus the changes after it.
    """
    table_name = "test_txn_past_hard_limit"
    engine = sa.create_engine(
        sa.engine.URL.create(
            "postgresql",
            username=LOG_BASED_CONFIG["user"],
            password=LOG_BASED_CONFIG["password"],
            host=LOG_BASED_CONFIG["host"],
            port=LOG_BASED_CONFIG["port"],
            database=LOG_BASED_CONFIG["database"],
        ),
        future=True,
    )
    metadata_obj = sa.MetaData()
    table = sa.Table(
        table_name,
        metadata_obj,
        sa.Column("id", BIGINT, primary_key=True),
        sa.Column("data", TEXT, nullable=True),
    )
    with engine.begin() as conn:
        table.drop(conn, checkfirst=True)
        metadata_obj.create_all(conn)
        conn.execute(table.insert().values(id=0, data="before"))

    config = {
        **LOG_BASED_CONFIG,
        "log_based_single_connection": True,
        "replication_idle_exit_seconds": 2,
        "replication_max_run_seconds": 1,
        "replication_hard_max_run_seconds": 2,
    }
    catalog = _single_pass_catalog(TapPostgres(config=config), table_name)
    setup_config = {
        **config,
        "replication_max_run_seconds": 60,
        "replication_hard_max_run_seconds": 60,
    }
    state = _single_pass_sync(setup_config, catalog, None).state_messages[-1]["value"]

    big_txn_ids = set(range(1, 201))
    with engine.begin() as conn:
        lsn_before_big_txn = conn.execute(sa.text("SELECT pg_current_wal_lsn() - '0/0'")).scalar()
        conn.execute(table.insert(), [{"id": i, "data": "big"} for i in big_txn_ids])
    with engine.begin() as conn:
        conn.execute(table.insert().values(id=1000, data="after the big transaction"))

    # each record takes 20 ms, so the 200-row transaction needs about 4 s: past the 2 s
    # hard limit
    original_emit = PostgresLogBasedStream.emit_record

    def slow_emit(self, record, *, context=None):
        time.sleep(0.02)
        original_emit(self, record, context=context)

    monkeypatch.setattr(PostgresLogBasedStream, "emit_record", slow_emit)

    # Meltano keeps the last STATE a failed run sent, so flush STATE often during the
    # failing run and retry from the last one it sent, not from the state saved before it
    monkeypatch.setattr(SingleConnectionWALReader, "STATE_FLUSH_INTERVAL", 0.2)
    sent_states: list[dict] = []
    original_checkpoint = TapPostgres._write_state_checkpoint

    def recording_checkpoint(self):
        sent_states.append(copy.deepcopy(self.state))
        original_checkpoint(self)

    monkeypatch.setattr(TapPostgres, "_write_state_checkpoint", recording_checkpoint)

    failed = PostgresTestRunner(tap_class=TapPostgres, config=config, catalog=catalog, state=state)
    with pytest.raises(TransactionExceedsHardLimitError, match="exceeded the hard run limit"):
        failed.sync_all()
    # the last STATE sent holds a bookmark inside the transaction, past the saved one
    before, last_sent = (
        s["bookmarks"][f"public-{table_name}"]["replication_key_value"]
        for s in (state, sent_states[-1])
    )
    assert last_sent > before

    with engine.connect() as conn:
        confirmed_flush = conn.execute(
            sa.text(
                "SELECT confirmed_flush_lsn - '0/0' FROM pg_replication_slots "
                "WHERE slot_name = :slot"
            ),
            {"slot": "tappostgres"},
        ).scalar()
    assert confirmed_flush <= lsn_before_big_txn

    # recovery: one run with a raised hard limit, from the last STATE the failed run sent
    state = sent_states[-1]
    raised = {**config, "replication_hard_max_run_seconds": 60}
    seen: set[int] = set()
    for _ in range(2):
        runner = _single_pass_sync(raised, catalog, state)
        state = runner.state_messages[-1]["value"]
        seen |= {m["record"]["id"] for m in runner.record_messages}
        if 1000 in seen:
            break

    assert big_txn_ids <= seen
    assert 1000 in seen
