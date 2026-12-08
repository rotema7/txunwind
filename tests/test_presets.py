"""Validation tests for packaged starter YAML presets, `txunwind init`, `presets`, and `validate`."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from typer.testing import CliRunner

from txunwind.cli.app import app
from txunwind.manifest import load_manifest, load_manifest_from_yaml
from txunwind.models import DedupePolicy, ExecutionMode, ReversibilityTier
from txunwind.presets import list_presets, read_preset_text

if TYPE_CHECKING:
    from pathlib import Path

runner = CliRunner()

CORE_PRESETS = {"github", "gmail", "linear", "slack", "stripe"}


def test_all_builtin_presets_load_and_validate() -> None:
    names = list_presets()
    assert CORE_PRESETS.issubset(set(names))
    for name in names:
        manifest = load_manifest_from_yaml(read_preset_text(name))
        assert len(manifest.tools) >= 4
        for tool_name, policy in manifest.tools.items():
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
    assert CORE_PRESETS.issubset(names)

    res_table = runner.invoke(app, ["presets", "github"])
    assert res_table.exit_code == 0, res_table.output
    assert "github.update_pull_request" in res_table.output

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

    # Missing file fails cleanly
    res_missing = runner.invoke(app, ["validate", str(tmp_path / "missing.yaml")])
    assert res_missing.exit_code == 1
    assert "Traceback" not in res_missing.output
