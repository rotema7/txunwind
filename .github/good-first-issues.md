# Good first issues

These are candidates, not live GitHub issues. Open the ones you want from this list. Titles are ready to paste.

Preset work should follow `CONTRIBUTING.md` and `.github/PULL_REQUEST_TEMPLATE/new-preset.md`. Built-in preset tests require every alias to start with `<preset>_` or `mcp__<preset>__`, so a real upstream tool name usually belongs in the `tools:` key, not in `aliases`, unless that alias is already prefixed.

## 1. Promote the filesystem example to a built-in preset

**Title:** Add a `filesystem` preset for `@modelcontextprotocol/server-filesystem`

**Body:**

`examples/filesystem_mcp.yaml` classifies the tool names from the official filesystem server README (checked 2026-12-08): reads are `read_only`, `write_file` restores previous text via `pre_state.text`, and `edit_file`, `append_file`, `move_file`, `copy_file`, and `create_directory` are `irreversible` because that README does not list a delete tool.

Move that policy into `src/txunwind/presets/filesystem.yaml` (adjust aliases so `tests/test_presets.py` accepts them), keep the non-affiliation header, and make `txunwind init --preset filesystem` and `txunwind presets filesystem` work. Re-read the server README before copying names; they change.

Do not claim rollback deletes a file that `write_file` created. The pre-read aborts when the path is missing.

## 2. Preset for the official GitHub MCP issue tools

**Title:** Add a preset whose keys match `github/github-mcp-server` issue tools

**Body:**

The built-in `github` preset uses starter names such as `github.create_issue` and aliases such as `mcp__github__create_issue`. The official GitHub MCP server docs (checked 2026-12-08) expose `issue_read`, `issue_write`, and `add_issue_comment`. `create_issue` / `update_issue` were folded into `issue_write` with a `method` argument.

Add a separate preset file for that issue toolset only. Re-check the live tool schemas first. A create is probably compensated by `issue_write` with `method: update` and `state: closed`, but confirm the result shape before mapping `issue_number`. Do not add the unprefixed names as aliases on the existing `github.*` tools; the preset tests reject aliases that are not `github_` or `mcp__github__` prefixed.

Leave pulls, files, and releases for a follow-up.

## 3. Lock plain-text compensation in a unit test

**Title:** Test that a plain-text MCP result becomes `pre_state.text` for `write_file`

**Body:**

`examples/filesystem_mcp.yaml` maps rollback `content` from `$.pre_state.text`. That relies on `extract_mcp_tool_output` in `src/txunwind/proxy/protocol.py`: a non-JSON text content block is returned as `{"text": "..."}`.

Add a unit test that runs a reversible `write_file` policy through the engine with a fake executor (or through `extract_mcp_tool_output` plus argument mapping) and asserts the compensation args contain the original text. The example manifest is loaded in `tests/test_presets.py`, but nothing yet executes this mapping.

## 4. Run the zero-key LangGraph example in CI

**Title:** Run `examples/langgraph_agent.py` in CI

**Body:**

`examples/langgraph_agent.py` documents a zero-key rollback and a dry-run commit. CI currently runs `pytest`, ruff, and mypy on `src` and `tests` only. The example is not imported by the test suite.

Add a pytest or a workflow step that runs the script and fails if it errors. Keep it free of API keys and extra packages. The script's own docstring says `uv run python examples/langgraph_agent.py` is enough.

## 5. Record the dry-run demo

**Title:** Record `docs/assets/demo-dry-run.cast` from `txunwind demo --dry-run`

**Body:**

`docs/assets/demo.cast` and `docs/assets/demo.gif` show the automatic rollback path only. Record `uvx txunwind demo --dry-run` the same way (asciinema, then agg if you want a GIF). The dry-run command stops for `txunwind diff` and `txunwind commit` or `rollback`. Do not put API keys in the recording. The demo does not need any.

## 6. Replace the draft social preview

**Title:** Replace the draft `docs/assets/social-preview.png`

**Body:**

`docs/assets/social-preview.png` is a plain 1280x640 card (name, one sentence, `0.1.0 alpha`, `uvx txunwind demo`, `txunwind.dev`). Replace it with a card you would actually upload in GitHub Settings under Social preview. Keep it 1280x640 PNG. No third-party logos, and no claims that are not already in the README. The settings page does not pick the file up from the repo; say that in the pull request.

## 7. Alias `read_file` is documented; cover one more filesystem write only if it has an inverse

**Title:** Re-check filesystem write tools before marking any of them reversible

**Body:**

`read_file` is already an alias of `read_text_file` in `examples/filesystem_mcp.yaml`, matching the deprecated name in the server README.

`edit_file`, `append_file`, `move_file`, `copy_file`, and `create_directory` are `irreversible` on purpose. Change one of them to `reversible` or `compensatable` only after you can name the inverse tool from the current server README or `tools/list`. If the server still has no delete tool, leave creates and renames deferred.

## 8. One new preset from a server you can actually list

**Title:** Add a starter preset for one official MCP server after running `tools/list`

**Body:**

The eight built-in presets use starter names (`slack.add_reaction`, `linear.create_issue`, and so on). Pick one official server you can run, record `tools/list`, and add a small preset: a few `read_only` tools plus one mutation whose compensation you can explain.

Use the preset issue template. Include the non-affiliation header. Do not copy tool names from the existing YAML unless `tools/list` still shows those names.

Suggested direction, not a requirement: a small slice of Slack, Linear, or Notion. Skip any tool you cannot compensate or defer.
