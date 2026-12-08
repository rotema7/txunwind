# Contributing to `txunwind`

Contributions are warmly welcomed — especially **new community YAML tool presets**!

Every tool preset you contribute helps developers safely wrap another API or MCP server with transactions, Outbox staging, and automatic LIFO rollback in seconds.

---

## Quickest Contribution: Adding a YAML Tool Preset (3 Minutes)

1. Create a new file under `src/txunwind/presets/<service>.yaml` (lowercase, alphanumeric + hyphens/underscores).
2. Classify each tool into one of the four reversibility tiers:
   - `read_only`: Queries / getters with zero side effects.
   - `reversible`: Direct inverse exists (`create_*` → `delete_*`, or `update_*` with `pre_fetch` restoring prior fields).
   - `compensatable`: Business compensation exists (`create_invoice` → `void_invoice`, `create_charge` → `create_refund`).
   - `irreversible`: External side effects that cannot be undone (`send_email`, `post_message`, `trigger_deploy`) — always set `execution_mode: defer_until_commit`.
3. Follow the preset template:

```yaml
# Community starter preset for <Service>-style MCP tools.
# Independent open-source template — not affiliated with or endorsed by <Service>.
version: "1"
tools:
  myservice.get_record:
    tier: read_only
    description: Fetch a record for inspection or pre-state capture.

  myservice.create_record:
    tier: reversible
    dedupe_within_tx: return_cached
    description: Create a record (deleted on rollback).
    compensate_with: myservice.delete_record
    arg_mapping:
      record_id: "$.output.id"

  myservice.update_record:
    tier: reversible
    description: Update a record with automatic pre-state restoration.
    pre_fetch:
      tool: myservice.get_record
      arg_mapping:
        record_id: "$.input.record_id"
    compensate_with: myservice.update_record
    arg_mapping:
      record_id: "$.input.record_id"
      status: "$.pre_state.status"

  myservice.notify_customer:
    tier: irreversible
    execution_mode: defer_until_commit
    description: Send an external notification (deferred in Outbox until commit).
```

4. Validate your preset locally:

```bash
uv run txunwind validate src/txunwind/presets/<service>.yaml
uv run pytest tests/test_presets.py
```

Our preset test suite automatically loads every `.yaml` file in `src/txunwind/presets/` and validates schema rules, required `compensate_with` fields, and every JSONPath expression. Note: destructive rollback-only tools (such as `delete_record`) do not need to be declared in `tools` unless agents should call them directly (rollback invokes `compensate_with` directly via the upstream executor, while omitting them keeps direct agent calls fail-closed under `unclassified_policy: deny`). Symmetric reversible pairs (like `add_label` / `remove_label`) and `read_only` getters used by `pre_fetch` should be declared.

---

## Local Development Setup

Requirements: Python 3.11+ and [`uv`](https://docs.astral.sh/uv/).

```bash
git clone <your-fork-url>
cd txunwind
uv sync --dev
```

Run the full quality gate before opening a PR:

```bash
uv run pytest
uv run ruff check src tests
uv run ruff format --check src tests
uv run mypy src tests
```

---

## Code, IP, and Legal Guidelines

- **Clean-Room Original Code:** All contributions must be original work licensed under **Apache-2.0**. Do not copy code from proprietary sources or copyleft (GPL/AGPL) projects.
- **Permissive Dependencies Only:** Any new dependency must use a permissive license (MIT, Apache-2.0, BSD-2/3-Clause, ISC).
- **No Trademarks or Logos:** Do not include third-party company logos, brand imagery, or language implying official endorsement by external API vendors.
- **Security First:** Never log raw credentials, Bearer tokens, or secrets into the WAL or stdout. Ensure new CLI/proxy features respect `RedactionPolicy` and localhost-only binding defaults.

Thank you for helping make AI agents safer to run in production!
