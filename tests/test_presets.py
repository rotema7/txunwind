"""Validation tests for packaged starter YAML presets, `txunwind init`, `presets`, and `validate`."""

from __future__ import annotations

import json
from pathlib import Path

from typer.testing import CliRunner

from txunwind.cli.app import app
from txunwind.manifest import load_manifest, load_manifest_from_yaml
from txunwind.models import (
    DedupePolicy,
    ExecutionMode,
    ReversibilityTier,
    UnclassifiedToolPolicy,
)
from txunwind.presets import list_presets, read_preset_text

runner = CliRunner()

CORE_PRESETS = {"github", "gmail", "linear", "slack", "stripe"}
COMMUNITY_PRESETS = {"hubspot", "jira", "notion"}
ALL_PRESETS = CORE_PRESETS | COMMUNITY_PRESETS


def test_all_builtin_presets_load_and_validate() -> None:
    names = list_presets()
    assert ALL_PRESETS.issubset(set(names))
    for name in names:
        raw_text = read_preset_text(name)
        assert "not affiliated with or endorsed by" in raw_text, (
            f"Preset '{name}' is missing required non-affiliation header comment"
        )
        manifest = load_manifest_from_yaml(raw_text)
        assert len(manifest.tools) >= 4
        for tool_name, policy in manifest.tools.items():
            assert policy.aliases, (
                f"Preset '{name}' tool '{tool_name}' should declare server-prefixed MCP aliases"
            )
            for alias in policy.aliases:
                assert alias.startswith((f"{name}_", f"mcp__{name}__")), (
                    f"Preset '{name}' tool '{tool_name}' has non-prefixed/ambiguous alias '{alias}'"
                )
            if policy.pre_fetch is not None:
                assert policy.pre_fetch.tool in manifest.tools, (
                    f"Preset '{name}' tool '{tool_name}' references undeclared pre_fetch tool "
                    f"'{policy.pre_fetch.tool}'"
                )


def test_preset_semantics_and_companion_tools() -> None:
    stripe = load_manifest_from_yaml(read_preset_text("stripe"))
    assert stripe.tools["stripe.create_invoice"].tier == ReversibilityTier.REVERSIBLE
    assert stripe.tools["stripe.create_invoice"].compensate_with == "stripe.delete_invoice"
    assert stripe.tools["stripe.void_invoice"].tier == ReversibilityTier.IRREVERSIBLE
    assert stripe.tools["stripe.void_invoice"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
    assert "stripe.get_subscription" in stripe.tools
    assert stripe.tools["stripe.create_payment_intent"].compensate_with == (
        "stripe.cancel_payment_intent"
    )

    github = load_manifest_from_yaml(read_preset_text("github"))
    assert "github.update_pull_request" in github.tools
    assert github.tools["github.update_pull_request"].pre_fetch is not None
    assert github.tools["github.update_pull_request"].pre_fetch.tool == "github.get_pull_request"
    assert github.tools["github.add_issue_comment"].dedupe_within_tx == DedupePolicy.RETURN_CACHED

    linear = load_manifest_from_yaml(read_preset_text("linear"))
    assert linear.tools["linear.remove_issue_label"].compensate_with == "linear.add_issue_label"
    assert linear.tools["linear.create_comment"].dedupe_within_tx == DedupePolicy.RETURN_CACHED

    slack = load_manifest_from_yaml(read_preset_text("slack"))
    assert slack.tools["slack.remove_reaction"].compensate_with == "slack.add_reaction"
    assert slack.tools["slack.add_reaction"].dedupe_within_tx == DedupePolicy.RETURN_CACHED

    gmail = load_manifest_from_yaml(read_preset_text("gmail"))
    assert gmail.tools["gmail.remove_label"].compensate_with == "gmail.add_label"
    assert gmail.tools["gmail.update_draft"].pre_fetch is not None
    assert gmail.tools["gmail.update_draft"].pre_fetch.tool == "gmail.get_draft"

    notion = load_manifest_from_yaml(read_preset_text("notion"))
    assert notion.tools["notion.create_page"].tier == ReversibilityTier.COMPENSATABLE
    assert notion.tools["notion.create_page"].compensate_with == "notion.update_page"
    assert notion.tools["notion.create_page"].dedupe_within_tx == DedupePolicy.RETURN_CACHED
    assert notion.tools["notion.update_page"].pre_fetch is not None
    assert notion.tools["notion.update_page"].pre_fetch.tool == "notion.get_page"
    assert notion.tools["notion.update_database"].pre_fetch is not None
    assert notion.tools["notion.update_database"].pre_fetch.tool == "notion.get_database"
    assert notion.tools["notion.append_block_children"].compensate_with == "notion.delete_block"
    assert notion.tools["notion.create_comment"].tier == ReversibilityTier.IRREVERSIBLE
    assert notion.tools["notion.create_comment"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
    assert notion.tools["notion.delete_block"].tier == ReversibilityTier.IRREVERSIBLE
    assert notion.tools["notion.delete_block"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT

    jira = load_manifest_from_yaml(read_preset_text("jira"))
    assert jira.tools["jira.create_issue"].tier == ReversibilityTier.REVERSIBLE
    assert jira.tools["jira.create_issue"].compensate_with == "jira.delete_issue"
    assert jira.tools["jira.create_issue"].dedupe_within_tx == DedupePolicy.RETURN_CACHED
    assert jira.tools["jira.update_issue"].pre_fetch is not None
    assert jira.tools["jira.update_issue"].pre_fetch.tool == "jira.get_issue"
    assert jira.tools["jira.transition_issue"].pre_fetch is not None
    assert jira.tools["jira.transition_issue"].pre_fetch.tool == "jira.get_issue"
    assert jira.tools["jira.add_comment"].dedupe_within_tx == DedupePolicy.RETURN_CACHED
    assert jira.tools["jira.add_watcher"].compensate_with == "jira.remove_watcher"
    assert jira.tools["jira.remove_watcher"].compensate_with == "jira.add_watcher"
    assert jira.tools["jira.delete_issue"].tier == ReversibilityTier.IRREVERSIBLE
    assert jira.tools["jira.delete_issue"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
    assert jira.tools["jira.notify_watchers"].tier == ReversibilityTier.IRREVERSIBLE
    assert jira.tools["jira.notify_watchers"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT

    hubspot = load_manifest_from_yaml(read_preset_text("hubspot"))
    assert hubspot.tools["hubspot.create_contact"].compensate_with == "hubspot.delete_contact"
    assert hubspot.tools["hubspot.update_contact"].pre_fetch is not None
    assert hubspot.tools["hubspot.update_contact"].pre_fetch.tool == "hubspot.get_contact"
    assert hubspot.tools["hubspot.create_deal"].compensate_with == "hubspot.delete_deal"
    assert hubspot.tools["hubspot.update_deal"].pre_fetch is not None
    assert hubspot.tools["hubspot.update_deal"].pre_fetch.tool == "hubspot.get_deal"
    assert hubspot.tools["hubspot.update_deal"].arg_mapping["dealstage"] == (
        "$.pre_state.properties.dealstage"
    )
    assert hubspot.tools["hubspot.create_note"].dedupe_within_tx == DedupePolicy.RETURN_CACHED
    assert hubspot.tools["hubspot.send_marketing_email"].tier == ReversibilityTier.IRREVERSIBLE
    assert (
        hubspot.tools["hubspot.send_marketing_email"].execution_mode
        == ExecutionMode.DEFER_UNTIL_COMMIT
    )
    assert (
        hubspot.tools["hubspot.delete_contact"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
    )
    assert hubspot.tools["hubspot.delete_deal"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT


def test_all_eight_presets_compose_without_alias_collisions(tmp_path: Path) -> None:
    preset_csv = ",".join(sorted(ALL_PRESETS))
    out_file = tmp_path / "all_presets.yaml"
    res = runner.invoke(
        app,
        ["init", "--preset", preset_csv, "--output", str(out_file)],
    )
    assert res.exit_code == 0, res.output

    manifest = load_manifest(out_file)

    # Every alias across all 8 presets resolves cleanly to its declaring tool with zero collisions
    seen_aliases: dict[str, str] = {}
    for tool_name, policy in manifest.tools.items():
        assert manifest.resolve_tool(tool_name) is policy
        for alias in policy.aliases:
            assert alias not in seen_aliases, (
                f"Alias collision on '{alias}' between '{seen_aliases[alias]}' and '{tool_name}'"
            )
            seen_aliases[alias] = tool_name
            assert manifest.resolve_tool(alias) is policy

    # Spot-check real-world MCP server aliases across all 8 presets
    expected_aliases = {
        "github_create_issue": "github.create_issue",
        "mcp__github__create_issue": "github.create_issue",
        "mcp__github__issue_read": "github.get_issue",
        "linear_create_issue": "linear.create_issue",
        "mcp__linear__update_issue": "linear.update_issue",
        "stripe_create_invoice": "stripe.create_invoice",
        "mcp__stripe__retrieve_customer": "stripe.get_customer",
        "slack_post_message": "slack.post_message",
        "mcp__slack__slack_post_message": "slack.post_message",
        "gmail_send_email": "gmail.send_email",
        "mcp__gmail__send_email": "gmail.send_email",
        "notion_create_page": "notion.create_page",
        "mcp__notion__patch_page": "notion.update_page",
        "jira_transition_issue": "jira.transition_issue",
        "mcp__jira__update_issue": "jira.update_issue",
        "hubspot_update_deal": "hubspot.update_deal",
        "mcp__hubspot__send_marketing_email": "hubspot.send_marketing_email",
    }
    for alias, canonical in expected_aliases.items():
        assert manifest.resolve_tool(alias) is manifest.tools[canonical]

    # Bare colliding names must NOT match any preset tool
    for bare_name in ("create_issue", "get_issue", "update_issue", "create_comment", "send_email"):
        assert manifest.resolve_tool(bare_name) is None


def test_extends_preset_composition_and_cli_init(tmp_path: Path) -> None:
    out_file = tmp_path / "txunwind.yaml"
    res = runner.invoke(
        app,
        ["init", "--preset", "github,linear,stripe,slack,gmail", "--output", str(out_file)],
    )
    assert res.exit_code == 0, res.output
    assert out_file.is_file()

    manifest = load_manifest(out_file)
    assert "linear.create_issue" in manifest.tools
    assert "stripe.create_charge" in manifest.tools
    assert "github.update_issue" in manifest.tools
    assert manifest.tools["gmail.send_email"].tier == ReversibilityTier.IRREVERSIBLE
    assert manifest.tools["gmail.send_email"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
    assert manifest.tools["slack.post_message"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT


def test_cli_init_none_and_invalid_empty_preset(tmp_path: Path) -> None:
    bare_file = tmp_path / "bare.yaml"
    res_none = runner.invoke(app, ["init", "--preset", "none", "--output", str(bare_file)])
    assert res_none.exit_code == 0, res_none.output
    loaded = load_manifest(bare_file)
    assert loaded.tools == {}

    res_empty = runner.invoke(app, ["init", "--preset", ",", "--output", str(tmp_path / "x.yaml")])
    assert res_empty.exit_code == 2


def test_cli_presets_command() -> None:
    res_list = runner.invoke(app, ["presets", "--json"])
    assert res_list.exit_code == 0, res_list.output
    items = json.loads(res_list.output)
    names = {item["name"] for item in items}
    assert ALL_PRESETS.issubset(names)

    res_table = runner.invoke(app, ["presets", "github"])
    assert res_table.exit_code == 0, res_table.output
    assert "github.update_pull_request" in res_table.output

    for new_preset, expected_tool in (
        ("notion", "notion.update_page"),
        ("jira", "jira.transition_issue"),
        ("hubspot", "hubspot.update_deal"),
    ):
        res_new = runner.invoke(app, ["presets", new_preset])
        assert res_new.exit_code == 0, res_new.output
        assert expected_tool in res_new.output

    res_raw = runner.invoke(app, ["presets", "stripe", "--raw"])
    assert res_raw.exit_code == 0, res_raw.output
    assert "stripe.delete_invoice" in res_raw.output

    res_unknown = runner.invoke(app, ["presets", "does_not_exist"])
    assert res_unknown.exit_code == 1

    res_raw_no_name = runner.invoke(app, ["presets", "--raw"])
    assert res_raw_no_name.exit_code == 2


def test_cli_validate_command(tmp_path: Path) -> None:
    valid_path = tmp_path / "txunwind.yaml"
    res_init = runner.invoke(app, ["init", "--preset", "slack", "--output", str(valid_path)])
    assert res_init.exit_code == 0

    res_val = runner.invoke(app, ["validate", str(valid_path), "--json"])
    assert res_val.exit_code == 0, res_val.output
    payload = json.loads(res_val.output)
    assert payload["valid"] is True
    assert payload["tool_count"] >= 8
    assert payload["warnings"] == []

    # Invalid YAML fails cleanly (no Python traceback)
    bad_path = tmp_path / "bad.yaml"
    bad_path.write_text('version: "1"\ntools:\n  x.y:\n    tier: reversible\n', encoding="utf-8")
    res_bad = runner.invoke(app, ["validate", str(bad_path), "--json"])
    assert res_bad.exit_code == 1
    bad_payload = json.loads(res_bad.output)
    assert bad_payload["valid"] is False
    assert "compensate_with" in bad_payload["error"]

    # Validate a new preset (notion) passes with zero warnings
    notion_path = tmp_path / "notion.yaml"
    res_notion_init = runner.invoke(
        app, ["init", "--preset", "notion", "--output", str(notion_path)]
    )
    assert res_notion_init.exit_code == 0
    res_notion_val = runner.invoke(app, ["validate", str(notion_path), "--json"])
    assert res_notion_val.exit_code == 0, res_notion_val.output
    notion_payload = json.loads(res_notion_val.output)
    assert notion_payload["valid"] is True
    assert notion_payload["warnings"] == []

    # Missing file fails cleanly
    res_missing = runner.invoke(app, ["validate", str(tmp_path / "missing.yaml")])
    assert res_missing.exit_code == 1
    assert "Traceback" not in res_missing.output


def test_filesystem_example_manifest_matches_server_readme_tools() -> None:
    """The quickstart manifest classifies the filesystem server's documented tools."""
    path = Path(__file__).resolve().parents[1] / "examples" / "filesystem_mcp.yaml"
    manifest = load_manifest(path)
    assert manifest.unclassified_policy == UnclassifiedToolPolicy.DENY

    read_tools = (
        "read_text_file",
        "read_media_file",
        "read_multiple_files",
        "list_directory",
        "list_directory_with_sizes",
        "directory_tree",
        "search_files",
        "get_file_info",
        "list_allowed_directories",
    )
    for name in read_tools:
        assert manifest.tools[name].tier == ReversibilityTier.READ_ONLY

    assert manifest.tools["read_text_file"].aliases == ["read_file"]

    write = manifest.tools["write_file"]
    assert write.tier == ReversibilityTier.REVERSIBLE
    assert write.pre_fetch is not None
    assert write.pre_fetch.tool == "read_text_file"
    assert write.compensate_with == "write_file"
    assert write.arg_mapping["content"] == "$.pre_state.text"
    assert write.arg_mapping["path"] == "$.input.path"

    deferred = ("edit_file", "append_file", "create_directory", "move_file", "copy_file")
    for name in deferred:
        policy = manifest.tools[name]
        assert policy.tier == ReversibilityTier.IRREVERSIBLE
        assert policy.execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
