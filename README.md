# txunwind

**Transactions, dry-run staging, and automatic LIFO rollback (Saga pattern) for AI agents and MCP servers.**

[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](pyproject.toml)
[![Storage](https://img.shields.io/badge/WAL-SQLite%20%2F%20Pluggable-003B57.svg)](src/txunwind/store/base.py)
[![Protocol](https://img.shields.io/badge/MCP-stdio%20%26%20HTTP%2FSSE-brightgreen.svg)](src/txunwind/proxy/protocol.py)

---

### The Problem

In classical distributed systems, we have ACID transactions, idempotency keys, and Saga orchestration. In AI agent systems, an agent can update a CRM deal, generate an invoice, create an onboarding ticket, send a customer email — and then hallucinate or hit a 500 error on step 5.

Without a transaction layer, your external APIs are left half-mutated and the customer email is already in their inbox.

**`txunwind`** drops between your agent and external tools — either as a **transparent MCP Proxy** or a **thin Python SDK** — with zero framework lock-in (works with Claude Desktop, Cursor, LangGraph, CrewAI, or plain Python loops).

---

## 30-Second Zero-API-Key Demo

See a 5-step multi-service agent workflow execute steps 1–3, **defer an irreversible email to the Outbox on step 4**, fail on step 5, discard the email, and **automatically unwind steps 3 → 2 → 1** restoring exact pre-mutation state:

```bash
uvx txunwind demo
# or from a local checkout: uv run txunwind demo
```

```text
▶ Transaction started: tx_01a25451d76ac84c6c825817

  ✓ Step 1 crm.update_deal (reversible + pre_fetch)
           deal_acme_42: stage='proposal' → 'closed_won' (pre_state captured)
  ✓ Step 2 billing.create_invoice (compensatable)
           created invoice_id=inv_0001 ($24,000)
  ✓ Step 3 tickets.create_issue (reversible)
           created ticket=ONBOARD-101
  ⏸ Step 4 email.send_email (irreversible → DEFERRED TO OUTBOX)
           synthetic receipt=stg_01a25451d773ebc0a0819d8a (actual emails sent so far: 0)

  ✗ Step 5 billing.capture_payment FAILED (Agent hallucinated account_id)

⏪ Triggering automatic Outbox discard & LIFO rollback...

  🗑 Discarded Outbox  email.send_email (stg_...) — customer email was NEVER sent
  ↩ Unwound Step 3   tickets.delete_issue({'issue_id': 'ONBOARD-101'})
  ↩ Unwound Step 2   billing.void_invoice({'invoice_id': 'inv_0001'})
  ↩ Unwound Step 1   crm.update_deal({'deal_id': 'deal_acme_42', 'stage': 'proposal'})

╭─────────────────────────────┬─────────────┬──────────────────┬───────────────╮
│ Service Metric              │  Before Tx  │  Peak (Step 4)   │ After Unwind  │
├─────────────────────────────┼─────────────┼──────────────────┼───────────────┤
│ CRM deal_acme_42 stage      │  proposal   │    closed_won    │   proposal    │
│ Billing active invoices     │      0      │        1         │       0       │
│ Billing voided invoices     │      0      │        0         │       1       │
│ Onboarding open tickets     │      0      │        1         │       0       │
│ External emails sent        │      0      │        0         │       0       │
╰─────────────────────────────┴─────────────┴──────────────────┴───────────────╯
```

Want to preview **Dry-Run Staging + Human Approval** instead?

```bash
uvx txunwind demo --dry-run
uvx txunwind diff --latest --db .txunwind/demo.db   # inspect changes & staged email
uvx txunwind commit --latest --demo                 # approve & flush Outbox (or: rollback --latest --demo)
```

---

## Architecture

```mermaid
flowchart LR
    Agent["AI Agent / MCP Client"] --> Entry["txunwind Proxy (stdio / HTTP)<br/>or Python SDK"]
    Entry --> Guard["Guardrails & Redaction<br/>(Limits, Idempotency, Secret Masking)"]
    Guard --> Router{"4-Tier Classifier<br/>(txunwind.yaml)"}

    Router -->|"read_only"| Direct["Pass Through"]
    Router -->|"reversible / compensatable"| PreFetch["Optional pre_fetch<br/>(Capture Pre-State)"]
    PreFetch --> WAL[("SQLite WAL<br/>(Pluggable Store)")]
    WAL --> Upstream["Upstream MCP Server / APIs"]
    Direct --> Upstream

    Router -->|"irreversible"| Outbox[("Transactional Outbox<br/>(Deferred Until Commit)")]
    Outbox -->|"Synthetic Receipt"| Agent

    Outbox -->|"on tx.commit()"| Upstream
    Outbox -->|"on tx.rollback()"| Discard["Discard (Zero Side Effects)"]

    WAL -->|"on Failure / Manual Rollback"| LIFO["LIFO Rollback Engine<br/>(Retry + Exponential Backoff)"]
    LIFO --> Upstream
    LIFO -->|"Retries Exhausted"| DLQ[("Dead Letter Queue<br/>+ Structured JSON Alert")]
```

---

## 5-Line Quickstarts

### Option A: Transparent MCP Proxy (Zero Agent Code Changes)

1. Generate and validate a manifest from built-in presets (or inspect presets first with `txunwind presets`):
```bash
uvx txunwind init --preset linear,stripe,gmail,slack,github
uvx txunwind validate txunwind.yaml
```

2. Wrap any upstream stdio MCP server (or point at an HTTP MCP server — or try locally with the built-in zero-API-key mock server):
```bash
# Try locally with zero API keys using the built-in demo manifest + mock MCP server
uvx txunwind proxy --demo -- python -m txunwind.demo.mock_mcp_server

# stdio proxy (drop-in for Claude Desktop / Cursor / MCP clients)
uvx txunwind proxy --config txunwind.yaml -- python -m your_mcp_server

# Streamable HTTP/SSE proxy (bound strictly to 127.0.0.1 by default)
uvx txunwind proxy --config txunwind.yaml --transport http --upstream-url http://127.0.0.1:9000/mcp
```

Drop-in MCP client config example (use **absolute paths** for `--config` and `--db` because desktop MCP clients do not launch from your project directory):
```json
{
  "mcpServers": {
    "linear-safe": {
      "command": "uvx",
      "args": [
        "txunwind", "proxy",
        "--config", "/abs/path/to/txunwind.yaml",
        "--db", "/abs/path/to/txunwind.db",
        "--", "npx", "-y", "your-upstream-mcp-server"
      ]
    }
  }
}
```

The proxy intercepts `tools/call`, injects deterministic `tx_id` + `idempotency_key` metadata, enforces your manifest tiers, and exposes `tx_begin`, `tx_diff`, `tx_commit`, `tx_rollback`, and `tx_status` meta-tools directly to the agent by default (pass `--no-meta-tools` to disable).

### Option B: Thin Python SDK

```python
from txunwind import Saga, saga_tool

def delete_issue(issue_id: str) -> dict[str, str]:
    return {"deleted": issue_id}

@saga_tool(tier="reversible", compensate_with=delete_issue, arg_mapping={"issue_id": "$.output.id"})
def create_issue(title: str) -> dict[str, str]:
    return {"id": "ISS-1", "title": title}

@saga_tool(tier="irreversible")
def send_email(to: str, subject: str) -> dict[str, str]:
    return {"sent_to": to, "subject": subject}

with Saga() as saga:
    with saga.transaction(label="onboard-customer") as tx:
        create_issue(title="Provision tenant")
        send_email(to="cfo@acme.test", subject="Welcome!")  # Staged in Outbox — not sent yet
        # Any uncaught exception discards the Outbox and executes delete_issue() automatically.
```

Supports both synchronous (`with saga.transaction():`) and asynchronous (`async with saga.atransaction():`) workflows, plus `dry_run=True` to pause in `awaiting_approval` until reviewed and committed inside the open `Saga` context:

```python
with Saga() as saga:
    with saga.transaction(label="onboard-customer", dry_run=True) as tx:
        create_issue(title="Provision tenant")
        send_email(to="cfo@acme.test", subject="Welcome!")
    diff = tx.diff()  # Inspect mutations & staged Outbox while Saga store is open
    tx.commit()       # Flush staged Outbox (or tx.rollback() to unwind)
```

---

## The 4 Reversibility Tiers

| Tier | Side Effects | Runtime Behavior | Rollback Behavior |
| :--- | :--- | :--- | :--- |
| **`read_only`** | None | Executes immediately; logged in WAL | Skipped |
| **`reversible`** | Direct inverse exists | Optional `pre_fetch` captures prior state; executes immediately | Runs inverse tool in LIFO order (e.g., `delete_issue` or restore prior fields) |
| **`compensatable`** | Business compensation exists | Executes immediately; WAL records compensation args | Runs compensating action in LIFO order (e.g., `void_invoice`, `create_refund`) |
| **`irreversible`** | External / real-world effect | **Deferred to Outbox**; returns synthetic `stg_...` receipt to agent | **Discarded cleanly** — external API is never called |

---

## Declarative Saga Manifest (`txunwind.yaml`)

Define tiers, `pre_fetch` hooks, loop deduplication (`dedupe_within_tx`), and JSONPath compensation mappings in clean YAML:

```yaml
version: "1"
extends:
  - preset:linear
  - preset:gmail

unclassified_policy: deny   # Fail-closed default: unknown tools cannot silently mutate state

tools:
  crm.get_deal:
    tier: read_only

  crm.update_deal:
    tier: reversible
    pre_fetch:
      tool: crm.get_deal
      arg_mapping:
        deal_id: "$.input.deal_id"
    compensate_with: crm.update_deal
    arg_mapping:
      deal_id: "$.input.deal_id"
      stage: "$.pre_state.stage"

  # Override or add custom irreversible actions alongside extended presets
  billing.trigger_wire_transfer:
    tier: irreversible
    execution_mode: defer_until_commit
```

### Built-In Starter Presets

Ship with `txunwind` out of the box (inspect via `txunwind presets [name]`, compose via `extends: [preset:<name>]` or `txunwind init --preset ...`):

- `github` — issues, branches, PRs (create & update with `pre_fetch`), comments, deferred merges & releases
- `linear` — issues (with `pre_fetch` update restoration), comments, symmetric label add/remove
- `stripe` — customers, draft invoices (deleted on rollback), subscriptions, payment intents, charges (`reject` dedupe), deferred invoice finalization/void & payouts
- `slack` — symmetric reactions, channel topic restoration, deferred messages & invites
- `gmail` — drafts (create & update with `pre_fetch`), symmetric labels, deferred email delivery

---

## CLI Reference

All transaction/DLQ inspection and control commands accept **unique short ID prefixes** or **`--latest` / `latest`**, respect `TXUNWIND_DB`, and support `--json`.

| Command | Description |
| :--- | :--- |
| `txunwind demo [--dry-run]` | Run the zero-API-key interactive CRM/Billing/Tickets/Email demo |
| `txunwind presets [<name>] [--raw]` | List built-in presets or inspect all tools classified in a preset |
| `txunwind init [--preset ...]` | Generate a starter `txunwind.yaml` from built-in presets (or `--preset none`) |
| `txunwind validate [<manifest>]` | Validate manifest YAML, `extends`, tool policies, and JSONPath mappings |
| `txunwind proxy --config ... -- <cmd>` | Start transparent stdio MCP proxy (or `--demo -- python -m txunwind.demo.mock_mcp_server`) |
| `txunwind proxy --transport http --upstream-url ...` | Start localhost (`127.0.0.1`) Streamable HTTP/SSE MCP proxy |
| `txunwind status [<tx_id> \| --latest]` | List transactions (`--status`) or inspect WAL steps, Outbox, DLQ, and `--events` |
| `txunwind diff <tx_id \| --latest>` | Preview executed mutations, failed steps, rollback plan, and staged Outbox calls |
| `txunwind commit <tx_id \| --latest> (--demo \| --upstream-cmd \| --upstream-url)` | Flush staged Outbox actions and finalize a transaction (`--json` supported) |
| `txunwind rollback <tx_id \| --latest> (--demo \| --upstream-cmd \| --upstream-url)` | Discard Outbox and execute LIFO compensations (`--json` supported; exits 1 on partial rollback) |
| `txunwind dlq [--tx <id>] [--retry <dlq_id>]` | Inspect or replay Dead Letter Queue items (requires `--demo`/`--upstream-cmd`/`--upstream-url` with `--retry`) |

---

## What `txunwind` Does vs. What It Doesn't Do

| What `txunwind` Does | What `txunwind` Does **Not** Do |
| :--- | :--- |
| Enforces 4-tier reversibility policies across any MCP server or Python API | Guarantee database-level ACID isolation across independent third-party SaaS APIs |
| Defers irreversible actions (emails, Slack posts, deploys) into a transactional Outbox until commit | Undo an irreversible side effect once a transaction has already been committed |
| Captures pre-mutation snapshots (`pre_fetch`) and executes LIFO compensations with backoff + DLQ | Replace idempotency or authorization controls on upstream APIs |
| Prevents runaway loops via step/mutation/timeout guardrails and deterministic idempotency keys | Act as an LLM orchestration framework (pairs *with* LangGraph, CrewAI, Claude, or custom loops) |
| Redacts secrets/PII before writing to SQLite WAL or CLI output | Store or manage your upstream API credentials (keep secrets in server env/headers) |

---

## Security & Privacy by Default

- **Secret & PII Redaction:** Built-in redaction filter strips sensitive keys (`password`, `api_key`, `authorization`, `token`, `private_key`, etc.) and common token/JWT/key regex patterns before writing to SQLite or CLI output (while preserving benign LLM fields like `prompt_tokens`).
- **Secret-Safe Outbox:** By default (`block_outbox_if_redacted: true`), `txunwind` refuses to stage an irreversible payload if its arguments match secret redaction rules.
- **Localhost Only:** The HTTP MCP proxy binds strictly to `127.0.0.1` by default.
- **Fail-Closed Classification:** Unlisted tools are denied by default (`unclassified_policy: deny`).
- **Eval-Free JSONPath:** Manifest argument mappings use a clean-room bounded path resolver — never `eval`.

See [SECURITY.md](SECURITY.md) for the full threat model.

---

## Installation & Development

```bash
# Run without installing
uvx txunwind demo

# Install as a dependency
uv add txunwind
# or: pip install txunwind

# Local development
uv sync --dev
uv run pytest
uv run ruff check src tests
uv run mypy src tests
```

See [CONTRIBUTING.md](CONTRIBUTING.md) to add new YAML tool presets or contribute code.

---

## License & Disclaimer

Licensed under the **Apache License, Version 2.0** — see [LICENSE](LICENSE) and [NOTICE](NOTICE).

> **DISCLAIMER:** This software is provided **"AS IS"**, without warranty of any kind, express or implied, including without limitation warranties of merchantability, fitness for a particular purpose, or non-infringement. Automated compensating transactions and rollbacks against third-party APIs and MCP servers are inherently **best-effort** and depend on upstream API behavior, network availability, permissions, and your configured compensation mappings. You bear sole responsibility for reviewing manifests, testing rollback and dry-run flows in non-production environments, monitoring Dead Letter Queue (DLQ) alerts, and operating `txunwind` in production.
>
> **Non-Affiliation:** Starter YAML presets reference common tool naming conventions solely for developer convenience and interoperability. `txunwind` is an independent open-source project and is not affiliated with, endorsed by, or sponsored by GitHub, Linear, Stripe, Slack, Google, Anthropic, or any other third-party provider.
