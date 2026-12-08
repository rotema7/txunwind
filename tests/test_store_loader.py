"""Tests for pluggable WALStore URI / module:Class / entry-point loader."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from typer.testing import CliRunner

from txunwind import SQLiteWALStore, Transaction, open_wal_store
from txunwind.cli.app import app
from txunwind.errors import TxUnwindError

if TYPE_CHECKING:
    from pathlib import Path

runner = CliRunner()


class CustomInMemoryStore(SQLiteWALStore):
    """Example custom organization WALStore subclass."""

    def __init__(self) -> None:
        super().__init__(":memory:")


def make_custom_store() -> CustomInMemoryStore:
    """Factory returning a custom WALStore."""
    return CustomInMemoryStore()


def not_a_store() -> str:
    return "nope"


def test_open_wal_store_sqlite_default_and_uris(tmp_path: Path) -> None:
    db_file = tmp_path / "custom.db"

    s_default = open_wal_store(None, db_path=db_file)
    try:
        assert isinstance(s_default, SQLiteWALStore)
        tx = s_default.create_transaction(Transaction(label="default"))
        assert s_default.get_transaction(tx.tx_id) is not None
    finally:
        s_default.close()

    s_uri = open_wal_store(f"sqlite:///{db_file}")
    try:
        assert isinstance(s_uri, SQLiteWALStore)
        assert len(s_uri.list_transactions()) == 1
    finally:
        s_uri.close()

    s_mem = open_wal_store("sqlite:///:memory:")
    try:
        assert isinstance(s_mem, SQLiteWALStore)
    finally:
        s_mem.close()


def test_open_wal_store_module_class_and_factory() -> None:
    s1 = open_wal_store(f"{__name__}:CustomInMemoryStore")
    try:
        assert isinstance(s1, CustomInMemoryStore)
    finally:
        s1.close()

    s2 = open_wal_store(f"{__name__}:make_custom_store")
    try:
        assert isinstance(s2, CustomInMemoryStore)
    finally:
        s2.close()


def test_open_wal_store_errors_on_invalid_specs() -> None:
    with pytest.raises(TxUnwindError, match="Unsupported store URI scheme"):
        open_wal_store("redis://localhost:6379/0")

    with pytest.raises(TxUnwindError, match="expected a WALStore instance"):
        open_wal_store(f"{__name__}:not_a_store")

    with pytest.raises(TxUnwindError, match="Failed to import store module"):
        open_wal_store("nonexistent_pkg_xyz:Store")


def test_cli_status_supports_store_uri_flag(tmp_path: Path) -> None:
    db_file = tmp_path / "cli_store.db"
    with SQLiteWALStore(db_file) as store:
        store.create_transaction(Transaction(label="via-store-uri"))

    res = runner.invoke(app, ["status", "--store", f"sqlite:///{db_file}", "--json"])
    assert res.exit_code == 0, res.output
    assert "via-store-uri" in res.output
