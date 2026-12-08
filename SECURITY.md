# Security Policy

## Secure-by-Default Posture

`txunwind` is designed for high-trust execution boundaries between AI agents and external APIs:

1. **Localhost Binding Only (Default):** `txunwind proxy --transport http` binds strictly to `127.0.0.1` by default. Exposing the proxy on a non-loopback interface requires explicitly overriding `--host` and should only be done behind authenticated TLS termination.
2. **Fail-Closed Tool Classification:** Tools absent from your manifest are denied by default (`unclassified_policy: deny`) so unexpected write tools cannot silently mutate external state.
3. **Secret & PII Redaction Before Persistence:** Before writing step inputs, pre-states, outputs, errors, or audit events to the SQLite Write-Ahead Log (WAL) or printing them in CLI output, `txunwind` passes all payloads through a configurable redaction pipeline (`RedactionPolicy`) that strips sensitive keys (`password`, `token`, `secret`, `api_key`, `authorization`, `cookie`, `private_key`, etc.) and common credential formats (Bearer tokens, JWTs, API key prefixes).
4. **Secret-Safe Outbox Staging:** By default (`block_outbox_if_redacted: true`), `txunwind` refuses to stage an `irreversible` tool call in the Outbox if its arguments match secret redaction rules. Credentials should be supplied via upstream MCP server environment variables or transport headers, never inside tool call arguments.
5. **No Code Evaluation in Manifests:** Manifest `arg_mapping` JSONPath expressions are resolved by a clean-room parser that performs strictly bounded dictionary/list traversal — never `eval` or arbitrary code execution.

## Operational Recommendations

- Restrict file permissions (`chmod 600`) on your local WAL database (`txunwind.db`, `txunwind.db-wal`, `txunwind.db-shm`).
- Add organization-specific PII/secret regex patterns to `redaction.redact_patterns` and `redaction.redact_keys` in your `txunwind.yaml`.
- Run new agent workflows with `--dry-run` first and inspect staged mutations via `txunwind diff <tx_id>` before committing.

## Reporting a Vulnerability

If you discover a security vulnerability in `txunwind`, please report it privately via GitHub Security Advisories rather than opening a public issue. Include reproduction steps, impact assessment, and any suggested remediation.
