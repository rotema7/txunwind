## Summary

<!-- Briefly describe what this PR changes and why. If you are adding a community YAML preset, you can use `?template=new-preset.md`. -->

-

## Related Issues

<!-- e.g. Closes #123 -->

## Verification

- [ ] `uv run pytest -v` passes
- [ ] `uv run ruff format --check src tests` passes
- [ ] `uv run ruff check src tests` passes
- [ ] `uv run mypy src tests` passes

## Licensing & Security Checklist

- [ ] Clean-room original work under **Apache-2.0**
- [ ] Any new dependency uses a permissive license (MIT, Apache-2.0, BSD-2/3-Clause, ISC) — no GPL/AGPL/LGPL
- [ ] No third-party logos, trademarks, or implied vendor endorsement
- [ ] No raw secrets, tokens, or credentials logged to WAL or stdout
