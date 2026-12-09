# Changelog

All notable changes to `txunwind` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.1] - 2026-12-09

Docs-only release. No behavior changes.

### Added

- README link to the write-up [What happens after an agent gets halfway through a task and fails](https://rotem.si/writing/what-happens-after-an-agent-gets-halfway-through-a-task-and-fails).
- Official MCP Registry ownership marker in `README.md`: `mcp-name: io.github.rotema7/txunwind`. `pyproject.toml` sets `readme = "README.md"`, which is the PyPI long description.
- `server.json` for the Official MCP Registry (`io.github.rotema7/txunwind`, PyPI package `txunwind` 0.1.1, stdio transport, website `https://txunwind.dev`).
- `docs/releases/v0.1.1.md`.
- `examples/filesystem_mcp.yaml` for `@modelcontextprotocol/server-filesystem`.
- `docs/assets/demo.cast`, `docs/assets/demo.gif`, and a draft `docs/assets/social-preview.png`.
- `.github/good-first-issues.md` and `docs/releases/v0.1.0.md`.

### Changed

- Replaced `LICENSE` with the canonical Apache-2.0 text. The only edit is the appendix copyright line, `Copyright 2026 txunwind contributors`, matching `NOTICE`.
- Rewrote the README for the alpha: demo command, filesystem MCP quickstart, and a comparison limited to what other projects' READMEs say.
- The README names this release as an alpha, matching the `Development Status :: 3 - Alpha` classifier.

## [0.1.0] - 2026-12-08

Initial alpha release of `txunwind` (0.1.0, PyPI classifier `Development Status :: 3 - Alpha`): transactions, dry-run Outbox staging, and automatic LIFO rollback (Saga pattern) for AI agents and MCP servers.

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
