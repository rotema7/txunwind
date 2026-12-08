---
name: Preset request
about: Request a new community YAML tool preset for an API or MCP server
title: "[preset]: "
labels: ["preset", "enhancement"]
assignees: []
---

## Service / MCP Server

- **Name:** <!-- e.g. Zendesk, Salesforce, AWS S3, Shopify -->
- **Common MCP server or tool naming convention (optional link):**

## Key Tools & Suggested Reversibility Tiers

| Tool name (and common aliases) | Suggested tier | Inverse / compensation / notes |
| :--- | :--- | :--- |
| e.g. `zendesk.get_ticket` | `read_only` | Used for `pre_fetch` |
| e.g. `zendesk.create_ticket` | `reversible` | `zendesk.delete_ticket` |
| e.g. `zendesk.update_ticket` | `reversible` | `pre_fetch` prior status/assignee |
| e.g. `zendesk.send_reply` | `irreversible` | Defer to Outbox until commit |

## Notes on API Quirks

<!-- e.g. nested JSON response keys, non-deletable resources, rate limits, or idempotency semantics -->

## Want to contribute this preset?

- [ ] I'd be happy to open a PR adding `src/txunwind/presets/<service>.yaml` (see `CONTRIBUTING.md`)
