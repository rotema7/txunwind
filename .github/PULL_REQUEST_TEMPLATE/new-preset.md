## New Community YAML Preset

- **Preset name:** `<service>` (file: `src/txunwind/presets/<service>.yaml`)
- **Target API / MCP server style:** <!-- e.g. Notion-style MCP tools -->

## Tool Classification Summary

| Tool | Tier | Pre-Fetch / Compensation | Notes |
| :--- | :--- | :--- | :--- |
| `<service>.get_*` | `read_only` | — | |
| `<service>.create_*` | `reversible` | `<service>.delete_*` | `dedupe_within_tx: return_cached` |
| `<service>.update_*` | `reversible` | `pre_fetch` + restore | |
| `<service>.send_*` | `irreversible` | `defer_until_commit` | Staged in Outbox |

## Preset Checklist

- [ ] Includes the clean-room non-affiliation comment header (no third-party logos or implied endorsement)
- [ ] Every `reversible` / `compensatable` tool defines `compensate_with` and valid JSONPath `arg_mapping`
- [ ] Update tools use `pre_fetch` where feasible to restore prior fields on rollback
- [ ] Irreversible external actions use `tier: irreversible` with `execution_mode: defer_until_commit`
- [ ] Tool `aliases` are server-prefixed (e.g. `<service>_create_*`) with zero cross-preset collisions
- [ ] `uv run txunwind validate src/txunwind/presets/<service>.yaml` passes
- [ ] `uv run pytest -v tests/test_presets.py` passes
- [ ] Updated preset list in `README.md` (and non-affiliation notice if adding a new vendor name)
