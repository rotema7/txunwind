# txunwind

[![CI](https://github.com/rotema7/txunwind/actions/workflows/ci.yml/badge.svg)](https://github.com/rotema7/txunwind/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/txunwind)](https://pypi.org/project/txunwind/)
[![Python](https://img.shields.io/pypi/pyversions/txunwind)](https://pypi.org/project/txunwind/)
[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

txunwind is for people running AI agents that call tools with side effects. It is an MCP proxy, and a set of Python decorators, that record those calls and roll the reversible ones back when a later step fails.

0.1.1 is an alpha on [PyPI](https://pypi.org/project/txunwind/). Project site: [txunwind.dev](https://txunwind.dev).

Write-up: [What happens after an agent gets halfway through a task and fails](https://rotem.si/writing/what-happens-after-an-agent-gets-halfway-through-a-task-and-fails).

```bash
uvx txunwind demo
```

That command needs no API keys. It runs a local fake CRM, invoice, ticket, and email flow, fails on a bad payment account, leaves the email unsent, and unwinds the earlier steps. From a checkout: `uv run txunwind demo`.

To pause for review instead of rolling back automatically:

```bash
uvx txunwind demo --dry-run
uvx txunwind diff --latest --db .txunwind/demo.db
uvx txunwind commit --latest --demo
```

`rollback --latest --demo` discards the run instead of committing it.

![txunwind demo: a failed payment rolls back the earlier CRM, invoice, and ticket steps, and the email is never sent](docs/assets/demo.gif)

The same run is recorded at [docs/assets/demo.cast](docs/assets/demo.cast). A static sketch is still in [assets/demo.svg](assets/demo.svg). Asset notes: [docs/assets/README.md](docs/assets/README.md).

## One-minute quickstart

### Python decorators

```python
import txunwind

def delete_issue(id: str) -> dict[str, str]:
    return {"deleted": id}

@txunwind.undo(delete_issue)  # maps id from output["id"]
def create_issue(title: str) -> dict[str, str]:
    return {"id": "ISS-1", "title": title}

@txunwind.defer  # held until commit
def send_email(to: str, subject: str) -> dict[str, str]:
    return {"sent_to": to, "subject": subject}

with txunwind.transaction(label="onboard-customer"):
    create_issue(title="Provision tenant")
    send_email(to="cfo@acme.test", subject="Welcome!")
    # An exception discards the email and calls delete_issue(id="ISS-1").
```

The same decorators work in `async with txunwind.atransaction():`. `dry_run=True` on `Saga.transaction` stops in `awaiting_approval` until you commit or roll back. A zero-key script is in [`examples/langgraph_agent.py`](examples/langgraph_agent.py).

### In front of a real MCP server

The [filesystem server](https://github.com/modelcontextprotocol/servers/tree/main/src/filesystem) published as `@modelcontextprotocol/server-filesystem` is a common local MCP server. [`examples/filesystem_mcp.yaml`](examples/filesystem_mcp.yaml) classifies the tool names from that server's README as of 2026-12-08.

That server's README requires Node.js 24 or later for `npx`. This repository's CI does not start the Node process.

```bash
uvx txunwind proxy --config examples/filesystem_mcp.yaml -- \
  npx -y @modelcontextprotocol/server-filesystem /absolute/path/you/allow
```

HTTP is the same manifest pointed at the server's streamable HTTP endpoint (its README uses `127.0.0.1:3001` unless `PORT` is set):

```bash
npx -y @modelcontextprotocol/server-filesystem --transport streamable-http /absolute/path/you/allow
uvx txunwind proxy --config examples/filesystem_mcp.yaml --transport http \
  --upstream-url http://127.0.0.1:3001/mcp
```

What the example manifest does:

- Read tools (`read_text_file`, `list_directory`, and the other getters in that file) run immediately.
- `write_file` on a file that already exists is reversible. The proxy reads the file first. A plain-text MCP result is stored as `pre_state.text`, and rollback calls `write_file` with that text.
- If the file is missing, the pre-read fails and the write is aborted. The manifest does not delete new files.
- `edit_file`, `append_file`, `move_file`, `copy_file`, and `create_directory` are irreversible, so they are held until `txunwind commit`. The server README does not list a delete tool, so the manifest does not invent one.

Desktop clients do not start in your project directory. Use absolute paths. Templates: [`examples/claude_desktop_config.json`](examples/claude_desktop_config.json), [`examples/cursor_mcp_config.json`](examples/cursor_mcp_config.json).

```json
{
  "mcpServers": {
    "filesystem-safe": {
      "command": "uvx",
      "args": [
        "txunwind", "proxy",
        "--config", "/ABS/PATH/TO/filesystem_mcp.yaml",
        "--db", "/ABS/PATH/TO/.txunwind/txunwind.db",
        "--",
        "npx", "-y", "@modelcontextprotocol/server-filesystem",
        "/ABS/PATH/TO/allowed-dir"
      ]
    }
  }
}
```

The proxy exposes `tx_begin`, `tx_diff`, `tx_commit`, `tx_rollback`, and `tx_status` unless you pass `--no-meta-tools`.

The eight built-in presets (`github`, `linear`, `stripe`, `slack`, `gmail`, `notion`, `jira`, `hubspot`) are starter classifications with prefixed names such as `github.create_issue`. They are not a drop-in map of the official GitHub MCP server, which currently uses `issue_read` and `issue_write`. Run `tools/list` on the server you wrap, then `txunwind validate`.

```bash
uvx txunwind init --preset github,linear
uvx txunwind validate txunwind.yaml
```

## How is this different?

Several projects record MCP tool calls so a failed multi-step run can be compensated. The notes below are from each project's public README as checked on 2026-12-08, plus what this repository implements. They are not a benchmark, and they are not a claim about unstated features.

| Project | What it documents | Where the policy lives | Irreversible calls |
| :--- | :--- | :--- | :--- |
| **txunwind** (this repo) | Python MCP proxy (stdio and localhost HTTP) and in-process decorators. SQLite WAL, optional Postgres, dead-letter queue. | YAML manifest, or `@txunwind.undo` / `@txunwind.defer` | Held in an outbox and not sent until commit |
| [SagaGate](https://github.com/ravizikrillah/sagagate) | Python proxy for stdio and Streamable HTTP, CLI commit/rollback, filesystem before-images, a native dry-run flag | YAML tool contracts | README describes an SQLite outbox flushed on commit |
| [ChronoMCP](https://github.com/chronomcp/chronomcp) | MCP proxy with an approval gate and a hash-chained JSONL audit. Compensation is not described as undo. | On the tool, under `_meta["dev.chronomcp/compensate"]`. Missing metadata stays unknown. | Flagged before approval. The README does not describe holding them unsent in an outbox. |
| [mcp-saga](https://github.com/hochart/mcp-saga) | JSON-RPC proxy that captures a pre-image and rolls back in LIFO order. The README emphasizes reverse SQL. | Described as proxy logic, including synthesized reverse statements | README describes automatic LIFO rollback. It says this implements SEP-0142; that proposal was not checked against the MCP spec for this document. |
| [agent-saga](https://github.com/thomasjgeorge23/agent-saga) | In-process wrappers and an MCP proxy mode, plus a recovery daemon if the process dies. Another repo also uses the name agent-saga; this row is only that one. | `REVERSIBLE` / `COMPENSABLE` / `IRREVERSIBLE` on each call | README says irreversible work requires a human |
| [mcp-compensator](https://github.com/mohithhhh/mcp-compensator) | Python proxy. Checkpoints and `undo_to`. The README says this is not a transaction and not a write-ahead log. | YAML compensators | Undo is best-effort LIFO. Compensating calls are not themselves journaled. |

txunwind does not make separate SaaS APIs ACID. A compensation is another tool call. If it fails, the dead-letter queue keeps the record.

## Architecture

```mermaid
flowchart LR
    Agent["AI Agent / MCP Client"] --> Entry["txunwind Proxy (stdio / HTTP)<br/>or Python SDK"]
    Entry --> Guard["Guardrails and redaction"]
    Guard --> Router{"Classifier<br/>(txunwind.yaml)"}

    Router -->|"read_only"| Direct["Pass through"]
    Router -->|"reversible / compensatable"| PreFetch["Optional pre_fetch"]
    PreFetch --> WAL[("WAL store<br/>(SQLite / PostgreSQL)")]
    WAL --> Upstream["Upstream MCP server"]
    Direct --> Upstream

    Router -->|"irreversible"| Outbox[("Outbox until commit")]
    Outbox -->|"Synthetic receipt"| Agent

    Outbox -->|"on commit"| Upstream
    Outbox -->|"on rollback"| Discard["Discard"]

    WAL -->|"on failure or rollback"| LIFO["LIFO compensations"]
    LIFO --> Upstream
    LIFO -->|"retries exhausted"| DLQ[("Dead letter queue")]
```

## The four tiers

| Tier | When it runs | On rollback |
| :--- | :--- | :--- |
| `read_only` | Immediately | Skipped |
| `reversible` | Immediately. Optional `pre_fetch` stores the prior result. | Inverse tool, LIFO |
| `compensatable` | Immediately | Compensating tool, LIFO |
| `irreversible` | Not sent. The agent gets a synthetic `stg_...` receipt. | Discarded, so the upstream tool is not called |

Unknown tools are denied when `unclassified_policy` is `deny` (the default).

## Manifest

```yaml
version: "1"
extends:
  - preset:linear
unclassified_policy: deny

tools:
  "crm.get_*":
    tier: read_only

  crm.update_deal:
    tier: reversible
    aliases:
      - crm_update_deal
    pre_fetch:
      tool: crm.get_deal
      arg_mapping:
        deal_id: "$.input.deal_id"
    compensate_with: crm.update_deal
    arg_mapping:
      deal_id: "$.input.deal_id"
      stage: "$.pre_state.stage"
```

`resolve_tool` checks an exact key, then an alias, then the most specific glob.

`txunwind presets` lists the eight starter presets. They classify common shapes (create, update with `pre_fetch`, deferred send). Read the YAML before you point them at a live server. Names in those files are not a promise that a vendor's MCP server uses the same strings.

## Storage

SQLite is the default (`SQLiteWALStore`, WAL mode). Postgres is optional:

```bash
uv add "txunwind[postgres]"
```

```python
from txunwind import PostgresWALStore, Saga

with PostgresWALStore(dsn="postgresql://user:pass@127.0.0.1:5432/txunwind") as store:
    with Saga(store=store) as saga:
        with saga.transaction(label="onboard-customer"):
            ...
```

See [`examples/postgres_store.py`](examples/postgres_store.py).

## CLI

| Command | What it does |
| :--- | :--- |
| `txunwind demo [--dry-run]` | Zero-key local demo |
| `txunwind presets [<name>]` | List presets or show one |
| `txunwind init [--preset ...]` | Write a starter `txunwind.yaml` |
| `txunwind validate [<manifest>]` | Check YAML, presets, aliases, globs, JSONPath |
| `txunwind proxy --config ... -- <cmd>` | stdio proxy in front of an MCP server |
| `txunwind proxy --transport http --upstream-url ...` | HTTP proxy, bound to `127.0.0.1` by default |
| `txunwind status [<tx_id> \| --latest]` | Transactions, steps, outbox, dead letters |
| `txunwind diff <tx_id \| --latest>` | Mutations, rollback plan, staged calls |
| `txunwind commit <tx_id \| --latest> --demo\|--upstream-cmd\|--upstream-url` | Send staged calls |
| `txunwind rollback <tx_id \| --latest> ...` | Drop the outbox and run compensations |
| `txunwind dlq` | List or retry dead-letter items |

IDs accept a unique prefix. `--latest` and `--json` work on the inspection commands. `TXUNWIND_DB` selects the SQLite file.

## Examples

| File | What it is |
| :--- | :--- |
| [`examples/filesystem_mcp.yaml`](examples/filesystem_mcp.yaml) | Manifest for `@modelcontextprotocol/server-filesystem` |
| [`examples/langgraph_agent.py`](examples/langgraph_agent.py) | Zero-key decorator script, plus a commented LangGraph snippet |
| [`examples/openai_mcp_agent.py`](examples/openai_mcp_agent.py) | OpenAI-compatible client talking to the HTTP proxy |
| [`examples/postgres_store.py`](examples/postgres_store.py) | Postgres store and a dead-letter callback |
| [`examples/claude_desktop_config.json`](examples/claude_desktop_config.json) | Claude Desktop config, including the zero-key demo server |
| [`examples/cursor_mcp_config.json`](examples/cursor_mcp_config.json) | Cursor MCP config |

## Limits

- Compensation is best-effort. It is another call to the upstream tool, not a database rollback.
- After commit, a sent irreversible call (an email, a chat message) is not undone.
- Redaction strips common secret keys and token shapes before the WAL and the CLI. It is not a full DLP product.
- The HTTP proxy binds to `127.0.0.1` unless you change `--host`.
- JSONPath in manifests is a small resolver (property access and indexes). It does not call `eval`.

More of the threat model is in [SECURITY.md](SECURITY.md).

## Install and develop

```bash
uv add txunwind
pip install txunwind

uv sync --dev
uv run pytest
uv run ruff format --check src tests
uv run ruff check src tests
uv run mypy src tests
```

Contributing: [CONTRIBUTING.md](CONTRIBUTING.md). Issue ideas that are not filed yet: [.github/good-first-issues.md](.github/good-first-issues.md). Release draft: [docs/releases/v0.1.1.md](docs/releases/v0.1.1.md). History: [CHANGELOG.md](CHANGELOG.md).

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

This software is provided as is, without warranty. You are responsible for the manifest, for trying rollback outside production, and for watching the dead-letter queue.

Starter presets and examples use third-party names so the tool strings are recognizable. txunwind is not affiliated with, endorsed by, or sponsored by those providers.

<!-- mcp-name: io.github.rotema7/txunwind -->
