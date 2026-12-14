"""Single-connection WAL reader for LOG_BASED streams.

One ``SingleConnectionWALReader`` replaces N per-stream replication connections.
It opens one ``LogicalReplicationConnection``, starts replication with ``add-tables``
listing every LOG_BASED stream's table, and dispatches each incoming wal2json message
to the owning stream's ``emit_record()`` method for immediate emission as a Singer RECORD.
"""

import contextlib
import logging
import select
import time
import typing as t
from collections.abc import Callable

import psycopg2
from psycopg2 import extras

from tap_postgres._wal_helpers import (
    advance_slot,
    build_add_tables_option,
    lsn_str_to_int,
    normalize_fqn,
    parse_wal_message,
)

if t.TYPE_CHECKING:
    from tap_postgres.client import PostgresLogBasedStream
    from tap_postgres.connection_parameters import ConnectionParameters

HARD_LIMIT_SETTING = "replication_hard_max_run_seconds"
HARD_LIMIT_RUNBOOK = (
    "apps/data-engineering/docs/postgres.md in ovou-platform, "
    '"Recovery: a run stopped at the hard limit"'
)


class TransactionExceedsHardLimitError(RuntimeError):
    """A transaction open at ``max_run_seconds`` did not commit within the hard limit.

    The run stops without moving any bookmark past that transaction, so the next run
    reads it again from its start. It needs one run with a higher hard limit.
    """


class SingleConnectionWALReader:
    """Reads the WAL once and emits records from all LOG_BASED streams inline.

    Initialize one instance, and call ``run()`` once per tap run. Responsible for:

    - moving the replication slot forward to the lowest saved bookmark, once, before
      reading (on a regular connection, see "Slot position" below)
    - opening one ``LogicalReplicationConnection``
    - starting replication with ``start_lsn = min(bookmark for all streams)``
      and ``add-tables`` listing every registered table
    - reading wal2json messages in a loop, bounded by ``replication_max_run_seconds``
      (a transaction open at that point is read to its end first, see "Run limit"
      below) and exiting early after ``replication_idle_exit_seconds`` without a change
      to a registered table
    - parsing each message, dispatching to the correct stream via ``normalize_fqn()``,
      and calling ``stream.emit_record(row)`` for records that pass the per-stream
      commit-LSN filter
    - emitting STATE messages on a 30s cadence via ``state_flush_callback``
    - moving every stream's bookmark forward on exit: to the server's WAL position
      after an idle exit, to the last read commit after a max-run exit, and not at all
      when the hard limit fails the run

    Slot position: the reader never calls ``send_feedback``, so it never confirms a
    position past a change it has read. (Before the first data message psycopg2 still
    reports the keepalive's WAL end, which is safe: nothing read precedes it.) Records it
    emits are only safe once the target has loaded them and Meltano has saved the STATE
    that follows, which happens after this process is done. So the slot is
    moved at the *start* of the next run, to the lowest bookmark that run was given
    (the saved one; for a stream bootstrapped in that run, its snapshot LSN, which a
    crash simply re-bootstraps). A run killed at any point leaves the slot at or below the
    saved state, and the next run reads the same changes again.

    Per-stream filtering: when ``min(start_lsn)`` is used to open the connection,
    some transactions are already delivered for streams with a higher bookmark.
    Postgres sends transactions whole, in commit order, so a transaction whose commit
    LSN is below a stream's bookmark was delivered to it before; one that commits at
    or after the bookmark was not, even if some of its changes are below it (a
    transaction that was still open when the bookmark was taken). The commit LSN comes
    from the wal2json ``B`` message (``include-transaction`` + ``include-lsn``).

    Run limit: the filter above re-sends a transaction whole until a run reads past its
    commit. So when ``max_run_seconds`` is reached inside a transaction, the reader
    keeps going to that transaction's ``C`` message before it stops. Otherwise a
    transaction that takes longer than one run to emit would be cut at the same place
    every run and never complete. A run can therefore last longer than
    ``max_run_seconds`` by the time it takes to finish that one transaction, up to
    ``hard_max_run_seconds``. Past that, the run fails with
    ``TransactionExceedsHardLimitError`` before it moves any bookmark, so the
    transaction is not lost: every later run reads it again from its start, and fails
    the same way until one run gets a higher hard limit.
    """

    STATUS_INTERVAL = 10  # seconds between server keep-alives
    SELECT_TIMEOUT = 1.0  # seconds to block in select() when no message
    STATE_FLUSH_INTERVAL = 30  # seconds between STATE message emissions

    def __init__(  # noqa: PLR0913
        self,
        *,
        connection_parameters: "ConnectionParameters",
        replication_slot_name: str,
        max_run_seconds: int,
        idle_exit_seconds: int,
        hard_max_run_seconds: int = 1800,
        streams: list["PostgresLogBasedStream"],
        state_flush_callback: Callable[[], None],
        logger: logging.Logger,
    ) -> None:
        """Initialize WAL reader.

        Args:
            connection_parameters: Database connection parameters (shared with the tap)
            replication_slot_name: Name of the wal2json replication slot
            max_run_seconds: Run length after which the reader stops at the next
                transaction boundary
            idle_exit_seconds: Exit if no change to a registered table arrives for this long
            hard_max_run_seconds: Run length after which a transaction still open at
                ``max_run_seconds`` fails the run instead of being read further
            streams: All selected LOG_BASED streams. Must be non-empty.
            state_flush_callback: Called every ``STATE_FLUSH_INTERVAL`` seconds to emit
                a Singer STATE message. The callback reads the tap's current state dict
                and writes the message.
            logger: Logger for progress and slot-advancement messages.
        """
        if not streams:
            raise ValueError("SingleConnectionWALReader requires ≥1 stream")
        if hard_max_run_seconds < max_run_seconds:
            raise ValueError(
                f"{HARD_LIMIT_SETTING} ({hard_max_run_seconds}) must be at least "
                f"replication_max_run_seconds ({max_run_seconds}). When you raise "
                f"replication_max_run_seconds, raise {HARD_LIMIT_SETTING} too (with "
                "Meltano, <PLUGIN_NAME>_REPLICATION_HARD_MAX_RUN_SECONDS on the same "
                "command); its default is 1800."
            )

        self._connection_parameters = connection_parameters
        self._replication_slot_name = replication_slot_name
        self._max_run_seconds = max_run_seconds
        self._idle_exit_seconds = idle_exit_seconds
        self._hard_max_run_seconds = hard_max_run_seconds
        self._state_flush_callback = state_flush_callback
        self._logger = logger

        # dispatch mapping: normalized FQN => (stream, start_lsn)
        # start_lsn is captured at construction so filtering is cheap
        # and doesn't re-read state mid-run
        self._streams_by_fqn: dict[str, tuple[PostgresLogBasedStream, int]] = {}
        for stream in streams:
            fqn_obj = stream.fully_qualified_name
            if fqn_obj.schema is None:
                raise ValueError(
                    f"Stream {stream.name!r} has no schema in its fully-qualified name; "
                    f"cannot register with the single-connection WAL reader"
                )
            fqn = normalize_fqn(fqn_obj.schema, fqn_obj.table)
            bookmark = stream.get_starting_replication_key_value(context=None)
            start_lsn = bookmark if bookmark is not None else 0
            if fqn in self._streams_by_fqn:
                raise ValueError(
                    f"Duplicate fully-qualified name {fqn!r} among LOG_BASED "
                    f"streams; each table may be selected only once."
                )
            self._streams_by_fqn[fqn] = (stream, start_lsn)

        # commit LSN of the transaction being read, from its wal2json "B" message;
        # None outside a transaction or when the "B" message was not seen
        self._current_commit_lsn: int | None = None
        self._warned_missing_commit_lsn = False
        # True between a "B" and its "C": a run never stops there on max_run_seconds
        self._in_transaction = False

        self.records_emitted = 0
        self.records_filtered_by_lsn = 0
        self.records_unroutable = 0
        self.records_malformed = 0
        # per-FQN counters, useful for "is stream X actually getting any data?" debugging
        # initialized for every registered stream so the dict is complete even if zero records
        self.records_emitted_by_fqn: dict[str, int] = dict.fromkeys(self._streams_by_fqn, 0)

    def run(self) -> None:
        """Execute single-connection WAL read loop.

        This is synchronous and blocks until either: no change to a registered table
        has arrived for ``idle_exit_seconds`` OR ``max_run_seconds`` has elapsed. On
        exit, moves the streams' bookmarks (not the slot). On idle exit (backlog
        drained), the target is the WAL position the server last reported; on
        ``max_run_seconds`` exit it is the max LSN actually read, so unread backlog
        messages aren't skipped over.
        """
        global_start_lsn = min(start_lsn for _, start_lsn in self._streams_by_fqn.values())
        add_tables = build_add_tables_option(
            [
                (
                    t.cast("str", stream.fully_qualified_name.schema),
                    stream.fully_qualified_name.table,
                )
                for stream, _ in self._streams_by_fqn.values()
            ]
        )
        self._logger.info(
            "Starting single-connection WAL read for %d stream(s) from LSN %d",
            len(self._streams_by_fqn),
            global_start_lsn,
        )

        # release WAL up to the saved state, before START_REPLICATION takes the slot;
        # a stream without a bookmark (0) keeps the slot where it is
        if global_start_lsn > 0:
            advance_slot(
                self._connection_parameters.render_as_psycopg2_dsn(),
                self._replication_slot_name,
                global_start_lsn,
                self._logger,
            )

        conn = psycopg2.connect(
            self._connection_parameters.render_as_psycopg2_dsn(),
            connection_factory=extras.LogicalReplicationConnection,
        )
        cursor = conn.cursor()
        try:
            # no send_feedback() on this cursor, ever: once a flush position is set
            # explicitly, psycopg2 confirms the server's WAL end on every keepalive,
            # which would move the slot past records the target has not saved yet
            cursor.start_replication(
                slot_name=self._replication_slot_name,
                decode=True,
                start_lsn=global_start_lsn,
                status_interval=self.STATUS_INTERVAL,
                options={
                    "format-version": 2,
                    "include-transaction": True,
                    "include-lsn": True,
                    "add-tables": add_tables,
                },
            )
            max_lsn_seen, caught_up = self._run_loop(cursor)
            # how far is it safe to move bookmarks?
            # if "caught up": every message up to the server's reported position has
            # been read, so move to that position
            # if not "caught up": unread matching records may sit between max_lsn_seen
            # and the WAL tip, so cap at max_lsn_seen to avoid skipping them on next run
            advance_to_lsn = (
                self._current_wal_tip(cursor, global_start_lsn, max_lsn_seen)
                if caught_up
                else max_lsn_seen
            )
            self._advance_state_all(global_start_lsn, advance_to_lsn)
        finally:
            cursor.close()
            conn.close()

        self._logger.info(
            "WAL read complete: %d records emitted, %d filtered by per-stream LSN, "
            "%d unroutable, %d malformed",
            self.records_emitted,
            self.records_filtered_by_lsn,
            self.records_unroutable,
            self.records_malformed,
        )
        self._logger.info(
            "Per-stream record counts: %s",
            {fqn: self.records_emitted_by_fqn[fqn] for fqn in self._streams_by_fqn},
        )

    def _run_loop(self, cursor: extras.ReplicationCursor) -> tuple[int, bool]:
        """Inner read / dispatch / periodic-flush loop.

        The idle check runs on every pass, not only when the socket is quiet: wal2json
        sends a ``B``/``C`` pair for every transaction in the database, so on a busy
        source the socket is never quiet even when no registered table changes.

        Returns:
            (max_lsn_seen, caught_up), where ``max_lsn_seen`` is the highest WAL LSN
            actually read -- over *all* messages, including ``B``/``C``, before
            per-stream filtering -- and ``caught_up`` is True iff the run loop exited
            because no registered table changed for ``idle_exit_seconds`` and False if
            it exited because ``max_run_seconds`` budget was hit with WAL possibly
            still unread.
        """
        run_start = time.monotonic()
        last_data_message = run_start
        last_state_flush = run_start
        max_lsn_seen = 0
        finishing_transaction = False

        while True:
            now = time.monotonic()
            # total time budget check; a transaction already started is read to its
            # end first, or the next run would re-send it whole and stop in it again
            if now - run_start > self._max_run_seconds:
                if not self._in_transaction:
                    self._logger.info(
                        "Reached max run time of %d seconds (%d records emitted)",
                        self._max_run_seconds,
                        self.records_emitted,
                    )
                    return (max_lsn_seen, False)  # timeout exit: backlog may remain unread
                if now - run_start > self._hard_max_run_seconds:
                    raise self._hard_limit_error(now - run_start)
                if not finishing_transaction:
                    self._logger.info(
                        "Reached max run time of %d seconds inside a transaction; "
                        "reading it to its commit before stopping",
                        self._max_run_seconds,
                    )
                    finishing_transaction = True

            # periodic STATE emission
            if now - last_state_flush >= self.STATE_FLUSH_INTERVAL:
                self._state_flush_callback()
                last_state_flush = now

            # read the next WAL message
            message = cursor.read_message()
            if message is not None:
                max_lsn_seen = max(max_lsn_seen, message.data_start)
                if self._dispatch(cursor, message):
                    last_data_message = time.monotonic()
                    continue  # a change was just read; keep draining
            else:
                # no message available -- block briefly
                with contextlib.suppress(InterruptedError):
                    select.select([cursor], [], [], self.SELECT_TIMEOUT)

            data_idle = time.monotonic() - last_data_message
            if data_idle >= self._idle_exit_seconds:
                self._logger.info(
                    "No data for %.0f s, ending WAL read (%d records emitted in %.0f s)",
                    data_idle,
                    self.records_emitted,
                    time.monotonic() - run_start,
                )
                return (max_lsn_seen, True)  # idle exit: backlog drained

    def _hard_limit_error(self, elapsed: float) -> TransactionExceedsHardLimitError:
        commit = (
            f"commit LSN {self._current_commit_lsn}"
            if self._current_commit_lsn is not None
            else "commit LSN unknown"
        )
        return TransactionExceedsHardLimitError(
            f"An open transaction ({commit}) exceeded the hard run limit: "
            f"{HARD_LIMIT_SETTING} is {self._hard_max_run_seconds} s and the run "
            f"stopped after {elapsed:.0f} s without reaching its commit. "
            "Nothing was lost: neither the bookmarks nor the replication slot moved "
            "past this transaction, so the next run reads it again from its start "
            "(rows already sent for it are sent again). Every run will stop here "
            "the same way until the limit is raised. To recover, raise "
            f"{HARD_LIMIT_SETTING} for one run only and leave the configured value "
            "as it is: with Meltano, set the environment variable "
            "<PLUGIN_NAME>_REPLICATION_HARD_MAX_RUN_SECONDS on that one command "
            "(for example WEB_APP_LOG_REPLICATION_HARD_MAX_RUN_SECONDS=14400 "
            "meltano run <job>), and let that run read the transaction to its "
            f"commit. Runbook: {HARD_LIMIT_RUNBOOK}."
        )

    def _dispatch(
        self, cursor: extras.ReplicationCursor, message: extras.ReplicationMessage
    ) -> bool:
        """Parse one WAL message and hand it to the owning stream.

        Returns:
            True when the message is about a registered table (or could not be parsed,
            so might be), which resets the idle-exit timer. ``B``/``C`` messages return
            False: they arrive for every transaction in the database.
        """
        # parse (+pre-parse text[] values) while the cursor is alive
        payload = parse_wal_message(message.payload, cursor)
        if payload is None:
            self._logger.warning(
                "A message payload of %s could not be converted to JSON",
                message.payload,
            )
            self.records_malformed += 1
            # this could have been a "B" or "C": never check later changes against
            # the commit LSN of an earlier transaction, and treat the run as inside a
            # transaction until the next "C", so a max-run exit cannot cut one
            self._current_commit_lsn = None
            self._in_transaction = True
            return True

        action = payload.get("action")
        if action in ("B", "C"):
            self._in_transaction = action == "B"
            commit_lsn = payload.get("lsn") if action == "B" else None
            self._current_commit_lsn = (
                lsn_str_to_int(commit_lsn) if isinstance(commit_lsn, str) else None
            )
            return False

        # other non-data messages (e.g. messages without a table) have no schema/table
        schema_name = payload.get("schema")
        table_name = payload.get("table")
        if schema_name is None or table_name is None:
            return False

        fqn = normalize_fqn(schema_name, table_name)
        routed = self._streams_by_fqn.get(fqn)
        if routed is None:
            # this should never happen: add-tables filters at the server, so we only receive
            # messages for registered tables... count it and move on; a non-zero counter
            # in logs is a signal to investigate (e.g. a normalize_fqn format mismatch)
            self.records_unroutable += 1
            self._logger.warning("Received message for unregistered table %s; dropping", fqn)
            return True

        stream, stream_start_lsn = routed

        # per-stream commit-LSN filter: because start_replication was opened at
        # min(start_lsn), streams with higher bookmarks will see transactions that were
        # already delivered to them (commit LSN below their bookmark); drop those.
        # A transaction that commits at or after the bookmark was not delivered yet,
        # even when some of its changes have lower LSNs, so it is emitted whole.
        commit_lsn = self._current_commit_lsn
        if commit_lsn is None:
            if not self._warned_missing_commit_lsn:
                self._logger.warning(
                    "Change for %s arrived without a transaction commit LSN; emitting it "
                    "(it may be a duplicate). Logged once per run.",
                    fqn,
                )
                self._warned_missing_commit_lsn = True
        elif commit_lsn < stream_start_lsn:
            self.records_filtered_by_lsn += 1
            return True

        row = stream.consume(payload, message.data_start)
        if row:
            stream.emit_record(row)
            self.records_emitted += 1
            self.records_emitted_by_fqn[fqn] += 1
        return True

    def _advance_state_all(self, start_lsn: int, flush_lsn: int | None) -> None:
        """Move every stream's bookmark to ``flush_lsn``; the slot is not touched.

        ``flush_lsn`` is the already-resolved safe target chosen by ``run()``, which is
        the server's reported WAL position on idle exit or the max LSN actually read.
        The slot follows at the start of the next run, once Meltano has saved this
        state. A no-op if ``flush_lsn`` is not ahead of ``start_lsn``.
        """
        if flush_lsn is None or flush_lsn <= start_lsn:
            return

        self._logger.info(
            "Advanced bookmarks from %d to %d (delta %.2f MB); the replication slot "
            "follows at the start of the next run",
            start_lsn,
            flush_lsn,
            (flush_lsn - start_lsn) / (1024 * 1024),
        )

        # update every stream's bookmark to the advanced LSN
        # for streams whose bookmark (from the start, or moved by records emitted this
        # run) is already at or above this value, skip -- don't move bookmarks backward!
        for stream, stream_start_lsn in self._streams_by_fqn.values():
            state = stream.get_context_state(context=None)
            live_bookmark = state.get("replication_key_value")
            current = (
                max(stream_start_lsn, live_bookmark)
                if isinstance(live_bookmark, int)
                else stream_start_lsn
            )
            if flush_lsn <= current:
                continue
            state["replication_key"] = stream.replication_key
            state["replication_key_value"] = flush_lsn

        # one final STATE emission so the next run picks up the advance
        self._state_flush_callback()

    def _current_wal_tip(
        self, cursor: extras.ReplicationCursor, start_lsn: int, max_lsn_seen: int
    ) -> int:
        """WAL position up to which every message has been read.

        Uses ``wal_end`` on the replication cursor: the position the server reported
        with the last message or keepalive read, so every message before it has been
        read. Never the server's current flush position, which can be past a commit
        that was not sent yet. Falls back to ``max_lsn_seen`` when ``wal_end`` is
        missing or not ahead of ``start_lsn``. Only safe when the read loop caught up.
        """
        wal_end = getattr(cursor, "wal_end", None)
        if isinstance(wal_end, int) and wal_end > start_lsn:
            return wal_end
        return max_lsn_seen
