# Changelog

All notable changes to `txunwind` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-08

Initial public release of `txunwind` — transactions, dry-run Outbox staging, and automatic LIFO rollback (Saga pattern) for AI agents and MCP servers.

### Added

- **Core Saga Engine & 4-Tier Reversibility Classifier:**
  - `read_only`, `reversible` (with optional `pre_fetch` pre-state snapshots), `compensatable`, and `irreversible` (deferred to a transactional Outbox with synthetic `stg_...` receipts until commit).
  - Automatic LIFO rollback engine with exponential backoff retries, Dead Letter Queue (DLQ) persistence, and structured alert callbacks.
  - Guardrails (`max_steps`, `max_mutations`, `max_staged_outbox`, `timeout_seconds`), deterministic idempotency keys, within-transaction deduplication (`return_cached`, `reject`), fail-closed `unclassified_policy: deny`, and eval-free bounded JSONPath argument mapping.
  - Built-in secret & PII redaction before WAL writes and CLI rendering (`block_outbox_if_redacted: true` by default).
- **Pluggable WAL Storage Backends:**
  - Zero-config `SQLiteWALStore` (SQLite WAL mode, schema migrations, thread-safe locking, startup crash recovery).
  - Optional production `PostgresWALStore` (`pip install "txunwind[postgres]"`, permissive BSD-3-Clause `pg8000` driver or custom DB-API 2.0 `connection` / `connection_factory`).
- **Transparent MCP Proxy:**
  - Drop-in `stdio` proxy (for Claude Desktop, Cursor, and any MCP client) and localhost-bound (`127.0.0.1`) Streamable HTTP/SSE proxy.
  - Built-in transaction meta-tools (`tx_begin`, `tx_diff`, `tx_commit`, `tx_rollback`, `tx_status`), toggleable via `--meta-tools/--no-meta-tools`.
  - Automatic startup crash recovery for interrupted transactions.
- **Thin Python SDK:**
  - `Saga` client and `@saga_tool` decorator with synchronous (`with saga.transaction():`) and asynchronous (`async with saga.atransaction():`) context managers plus `dry_run=True` approval flows.
- **Declarative YAML Manifests, Aliases, Globs & 8 Built-In Presets:**
  - Composable `extends: [preset:<name>]` manifests with server-prefixed tool `aliases` and glob pattern matching (`fnmatch`) with deterministic specificity precedence.
  - 8 clean-room community starter presets: `github`, `linear`, `stripe`, `slack`, `gmail`, `notion`, `jira`, and `hubspot`.
- **Developer CLI & Zero-API-Key Demo:**
  - `txunwind demo [--dry-run]`, `presets`, `init`, `validate`, `proxy`, `status`, `diff`, `commit`, `rollback`, and `dlq` (with `--latest`, short ID prefix matching, and `--json`).
- **Launch Kit & Examples:**
  - Animated SVG terminal demo (`assets/demo.svg`), runnable examples for LangGraph, OpenAI/OpenRouter HTTP MCP, PostgreSQL WAL, Claude Desktop, and Cursor (`examples/`), plus GitHub Actions CI and PyPI OIDC Trusted Publishing workflows.
