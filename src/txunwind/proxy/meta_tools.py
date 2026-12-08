"""Injected MCP control meta-tools (tx_begin, tx_commit, tx_rollback, tx_diff, tx_status)."""

from __future__ import annotations

from typing import Any

META_TOOL_NAMES: frozenset[str] = frozenset(
    {
        "tx_begin",
        "tx_commit",
        "tx_rollback",
        "tx_diff",
        "tx_status",
    }
)


def get_meta_tool_definitions(*, dry_run_default: bool = False) -> list[dict[str, Any]]:
    """Return MCP tool definitions for transaction lifecycle control."""
    return [
        {
            "name": "tx_begin",
            "description": (
                "Begin a new txunwind Saga transaction for the current session. "
                "Supports dry_run mode to stage irreversible actions for approval before commit."
            ),
            "annotations": {
                "readOnlyHint": False,
                "destructiveHint": False,
                "idempotentHint": False,
                "openWorldHint": False,
            },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "label": {
                        "type": "string",
                        "description": "Optional human-readable label for the transaction.",
                    },
                    "dry_run": {
                        "type": "boolean",
                        "default": dry_run_default,
                        "description": "When true, hold irreversible actions until explicit commit.",
                    },
                    "max_steps": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Optional guardrail cap on total steps in this transaction.",
                    },
                    "max_mutations": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Optional guardrail cap on mutating tool calls.",
                    },
                },
            },
        },
        {
            "name": "tx_diff",
            "description": (
                "Preview executed mutations, planned rollback actions, and staged irreversible "
                "Outbox calls before committing a transaction."
            ),
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
                "openWorldHint": False,
            },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tx_id": {
                        "type": "string",
                        "description": "Transaction ID (defaults to active session transaction).",
                    },
                },
            },
        },
        {
            "name": "tx_commit",
            "description": (
                "Commit a transaction and flush all staged irreversible Outbox actions."
            ),
            "annotations": {
                "readOnlyHint": False,
                "destructiveHint": True,
                "idempotentHint": False,
                "openWorldHint": True,
            },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tx_id": {
                        "type": "string",
                        "description": "Transaction ID (defaults to active session transaction).",
                    },
                    "retry_failed": {
                        "type": "boolean",
                        "default": False,
                        "description": "Retry previously failed Outbox items from a COMMIT_FAILED tx.",
                    },
                },
            },
        },
        {
            "name": "tx_rollback",
            "description": (
                "Discard all staged irreversible Outbox actions and execute LIFO compensating "
                "actions for completed reversible/compensatable steps."
            ),
            "annotations": {
                "readOnlyHint": False,
                "destructiveHint": True,
                "idempotentHint": True,
                "openWorldHint": True,
            },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tx_id": {
                        "type": "string",
                        "description": "Transaction ID (defaults to active session transaction).",
                    },
                    "reason": {
                        "type": "string",
                        "description": "Optional rollback reason stored in the WAL audit log.",
                    },
                },
            },
        },
        {
            "name": "tx_status",
            "description": (
                "Inspect a transaction's current status, WAL steps, Outbox items, and DLQ entries."
            ),
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
                "openWorldHint": False,
            },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tx_id": {
                        "type": "string",
                        "description": "Transaction ID (defaults to active session transaction).",
                    },
                },
            },
        },
    ]
