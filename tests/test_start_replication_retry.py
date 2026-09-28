"""Tests for retrying START_REPLICATION while the slot is still held."""

import logging
from unittest import mock

import psycopg2.errors
import pytest

from tap_postgres import client
from tap_postgres.client import start_replication_with_retry

SLOT_ERROR = 'replication slot "tappostgres" is active for PID 4242'


@pytest.fixture(autouse=True)
def no_sleep():
    with mock.patch.object(client.time, "sleep") as sleep:
        yield sleep


def test_retries_until_slot_is_free(caplog: pytest.LogCaptureFixture, no_sleep: mock.Mock):
    cursor = mock.Mock()
    cursor.start_replication.side_effect = [
        psycopg2.errors.ObjectInUse(SLOT_ERROR),
        psycopg2.errors.ObjectInUse(SLOT_ERROR),
        None,
    ]

    with caplog.at_level(logging.WARNING):
        start_replication_with_retry(
            cursor, logging.getLogger("test"), slot_name="tappostgres", decode=True
        )

    assert cursor.start_replication.call_count == 3
    cursor.start_replication.assert_called_with(slot_name="tappostgres", decode=True)
    assert no_sleep.call_args_list == [mock.call(0.5), mock.call(0.5)]
    retries = [r for r in caplog.records if "START_REPLICATION attempt" in r.getMessage()]
    assert len(retries) == 2
    assert "PID 4242" in retries[0].getMessage()


def test_reraises_after_last_attempt(no_sleep: mock.Mock):
    cursor = mock.Mock()
    cursor.start_replication.side_effect = psycopg2.errors.ObjectInUse(SLOT_ERROR)

    with pytest.raises(psycopg2.errors.ObjectInUse):
        start_replication_with_retry(cursor, logging.getLogger("test"), slot_name="tappostgres")

    assert cursor.start_replication.call_count == client.START_REPLICATION_ATTEMPTS
    assert no_sleep.call_count == client.START_REPLICATION_ATTEMPTS - 1


def test_other_errors_are_not_retried(no_sleep: mock.Mock):
    cursor = mock.Mock()
    cursor.start_replication.side_effect = psycopg2.errors.UndefinedObject(
        'replication slot "tappostgres" does not exist'
    )

    with pytest.raises(psycopg2.errors.UndefinedObject):
        start_replication_with_retry(cursor, logging.getLogger("test"), slot_name="tappostgres")

    assert cursor.start_replication.call_count == 1
    no_sleep.assert_not_called()
