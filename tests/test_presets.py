"""Validation tests for all packaged starter YAML presets and `txunwind init`."""

from __future__ import annotations

from typing import TYPE_CHECKING

from typer.testing import CliRunner

from txunwind.cli.app import app
from txunwind.manifest import load_manifest, load_manifest_from_yaml
from txunwind.models import ExecutionMode, ReversibilityTier
from txunwind.presets import list_presets, read_preset_text

if TYPE_CHECKING:
    from pathlib import Path

runner = CliRunner()


def test_all_builtin_presets_load_and_validate() -> None:
    names = list_presets()
    assert set(names) == {"github", "gmail", "linear", "slack", "stripe"}
    for name in names:
        manifest = load_manifest_from_yaml(read_preset_text(name))
        assert len(manifest.tools) >= 4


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
