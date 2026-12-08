"""Pluggable WALStore loader supporting SQLite, PostgreSQL, entry points, and module:Class specs."""

from __future__ import annotations

import importlib
import importlib.metadata as importlib_metadata
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

from txunwind.errors import TxUnwindError
from txunwind.store.base import WALStore
from txunwind.store.postgres import PostgresWALStore
from txunwind.store.sqlite import SQLiteWALStore

if TYPE_CHECKING:
    from pathlib import Path

STORE_ENTRY_POINT_GROUP = "txunwind.stores"


def _load_from_entry_point(scheme: str, spec: str) -> WALStore | None:
    eps = importlib_metadata.entry_points(group=STORE_ENTRY_POINT_GROUP)
    for ep in eps:
        if ep.name.lower() == scheme.lower():
            factory = ep.load()
            instance = factory(spec)
            if not isinstance(instance, WALStore):
                raise TxUnwindError(
                    f"Store plugin '{ep.name}' returned {type(instance).__name__}, "
                    "expected a WALStore subclass."
                )
            return instance
    return None


def _load_from_module_attr(spec: str) -> WALStore:
    module_name, sep, attr_path = spec.partition(":")
    if not sep or not module_name.strip() or not attr_path.strip():
        raise TxUnwindError(
            f"Invalid --store specification {spec!r}. Expected a URI "
            "(sqlite:///..., postgresql://...) or Python path 'package.module:StoreClass'."
        )
    try:
        module: Any = importlib.import_module(module_name.strip())
    except Exception as exc:
        raise TxUnwindError(f"Failed to import store module '{module_name}': {exc}") from exc

    target: Any = module
    for part in attr_path.strip().split("."):
        if not hasattr(target, part):
            raise TxUnwindError(
                f"Store attribute '{attr_path}' not found in module '{module_name}'."
            )
        target = getattr(target, part)

    if isinstance(target, WALStore):
        return target
    if callable(target):
        try:
            instance = target()
        except Exception as exc:
            raise TxUnwindError(f"Failed to instantiate custom WALStore '{spec}': {exc}") from exc
        if not isinstance(instance, WALStore):
            raise TxUnwindError(
                f"Custom store factory '{spec}' returned {type(instance).__name__}, "
                "expected a WALStore instance."
            )
        return instance

    raise TxUnwindError(
        f"Custom store target '{spec}' must be a WALStore instance or zero-arg callable."
    )


def open_wal_store(
    store_spec: str | None = None,
    *,
    db_path: str | Path = ".txunwind/txunwind.db",
) -> WALStore:
    """Open a WALStore from a URI, entry-point plugin, `module:Class` path, or local SQLite path.

    Supported formats for ``store_spec``:
      - ``None``: defaults to ``SQLiteWALStore(db_path)``
      - ``":memory:"`` or ``"sqlite:///:memory:"``: in-memory SQLite WALStore
      - ``"sqlite:///path/to/file.db"``: local SQLite WALStore
      - ``"postgresql://..."`` / ``"postgres://..."``: ``PostgresWALStore(dsn=store_spec)``
      - ``"<scheme>://..."``: resolved via ``txunwind.stores`` Python entry points
      - ``"my_org.wal:CustomWALStore"``: dynamic Python import of any ``WALStore`` subclass/factory
    """
    if store_spec is None or not store_spec.strip():
        return SQLiteWALStore(db_path)

    raw = store_spec.strip()
    if raw == ":memory:":
        return SQLiteWALStore(":memory:")

    if "://" in raw:
        parsed = urlparse(raw)
        scheme = parsed.scheme.lower()
        if scheme == "sqlite":
            if raw in ("sqlite:///:memory:", "sqlite://:memory:"):
                return SQLiteWALStore(":memory:")
            # Handle sqlite:///relative.db and sqlite:////abs/path.db
            path_part = raw.removeprefix("sqlite:///")
            if not path_part:
                raise TxUnwindError("Empty SQLite path in --store URI.")
            return SQLiteWALStore(path_part)
        if scheme in ("postgresql", "postgres"):
            return PostgresWALStore(dsn=raw)

        plugin_store = _load_from_entry_point(scheme, raw)
        if plugin_store is not None:
            return plugin_store
        raise TxUnwindError(
            f"Unsupported store URI scheme '{scheme}://'. Built-in schemes: sqlite://, "
            "postgresql://. For custom backends, pass 'package.module:StoreClass' or "
            "register a 'txunwind.stores' entry point."
        )

    if ":" in raw:
        return _load_from_module_attr(raw)

    # Plain filesystem path -> SQLiteWALStore
    return SQLiteWALStore(raw)
