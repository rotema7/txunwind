# `txunwind` Examples

Copy-pasteable integrations for Python agent frameworks, MCP desktop clients, and production PostgreSQL storage.

| File | What it demonstrates | Requirements |
| :--- | :--- | :--- |
| [`langgraph_agent.py`](langgraph_agent.py) | Wrapping agent tools with `@saga_tool` and `with saga.transaction():` (automatic rollback + dry-run commit, plus a drop-in LangGraph `StateGraph`/`ToolNode` snippet) | **Zero API keys.** `txunwind` only |
| [`openai_mcp_agent.py`](openai_mcp_agent.py) | OpenAI / OpenRouter tool-calling client talking to `txunwind proxy --transport http` with human approval before commit | `pip install openai httpx`, `OPENAI_API_KEY` |
| [`postgres_store.py`](postgres_store.py) | Production `PostgresWALStore` + `Saga` setup with DLQ structured alerting and transaction guardrails | `pip install "txunwind[postgres]"`, PostgreSQL DSN |
| [`claude_desktop_config.json`](claude_desktop_config.json) | Drop-in Claude Desktop MCP server config with a zero-API-key `txunwind-demo` entry and a `--dry-run` template | Claude Desktop + `uvx` |
| [`filesystem_mcp.yaml`](filesystem_mcp.yaml) | Manifest for `@modelcontextprotocol/server-filesystem` (tool names from that server's README) | Node.js 24+ and `npx` to actually run the server |
| [`cursor_mcp_config.json`](cursor_mcp_config.json) | Drop-in Cursor `.cursor/mcp.json` config covering stdio (`txunwind-demo`, `filesystem-safe`) and localhost HTTP proxy | Cursor + `uvx` |

---

## Quick Run Commands

### 1. LangGraph-Style Python SDK Example (Zero API Keys)

Runs end-to-end locally with no external services or API keys:

```bash
uv run python examples/langgraph_agent.py
# or with an existing virtualenv:
.venv/bin/python examples/langgraph_agent.py
```

### 2. OpenAI / OpenRouter Client over `txunwind proxy --transport http`

Start the official filesystem MCP server, then the localhost HTTP proxy in front of it. The filesystem README uses `127.0.0.1:3001` unless `PORT` is set, and it asks for Node.js 24 or later:

```bash
npx -y @modelcontextprotocol/server-filesystem --transport streamable-http /ABS/PATH/TO/allowed-dir
uvx txunwind proxy \
  --config examples/filesystem_mcp.yaml \
  --dry-run \
  --transport http \
  --upstream-url http://127.0.0.1:3001/mcp \
  --port 8765
```

Then run the tool-calling loop:

```bash
pip install openai httpx
export OPENAI_API_KEY="sk-..."
python examples/openai_mcp_agent.py "List the allowed directory and do not modify files."
```

For OpenRouter (or any OpenAI-compatible gateway), also set `OPENAI_BASE_URL=https://openrouter.ai/api/v1` and `TXUNWIND_MODEL=openai/gpt-4o-mini`.

### 3. Production PostgreSQL WAL Store

```bash
pip install "txunwind[postgres]"
export TXUNWIND_POSTGRES_DSN="postgresql://postgres:postgres@127.0.0.1:5432/txunwind"
python examples/postgres_store.py
```

### 4. Claude Desktop & Cursor MCP Configs

Desktop MCP clients do not launch from your project directory, so always replace `/ABS/PATH/TO/...` with **absolute paths**:

- **Claude Desktop:** merge [`claude_desktop_config.json`](claude_desktop_config.json) into your `claude_desktop_config.json` (on macOS: `~/Library/Application Support/Claude/claude_desktop_config.json`).
- **Cursor:** copy [`cursor_mcp_config.json`](cursor_mcp_config.json) into `.cursor/mcp.json` (project) or `~/.cursor/mcp.json` (global).

> **Tip:** Both configs include a `txunwind-demo` entry backed by the built-in zero-API-key mock server (`txunwind.demo.mock_mcp_server`) so you can test `tx_diff`, `tx_commit`, and `tx_rollback` in chat immediately without configuring any external API tokens. If running from a local checkout, point `python` to your checkout's `.venv/bin/python`.
