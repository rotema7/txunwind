"""Unit tests for YAML manifest loading, validation, and composition."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from txunwind.errors import ManifestError
from txunwind.manifest import load_manifest, load_manifest_from_yaml
from txunwind.models import ExecutionMode, ReversibilityTier, UnclassifiedToolPolicy

if TYPE_CHECKING:
    from pathlib import Path


def test_load_valid_manifest_defaults_and_tiers() -> None:
    yaml_text = """
version: "1"
tools:
  linear.create_issue:
    tier: reversible
    compensate_with: linear.delete_issue
    arg_mapping:
      issue_id: "$.output.id"

  crm.update_deal:
    tier: reversible
    pre_fetch:
      tool: crm.get_deal
      arg_mapping:
        deal_id: "$.input.deal_id"
    compensate_with: crm.update_deal
    arg_mapping:
      deal_id: "$.input.deal_id"
      stage: "$.pre_state.stage"

  gmail.send_email:
    tier: irreversible

  crm.get_deal:
    tier: read_only
"""
    manifest = load_manifest_from_yaml(yaml_text)
    assert manifest.unclassified_policy == UnclassifiedToolPolicy.DENY
    assert manifest.tools["linear.create_issue"].tier == ReversibilityTier.REVERSIBLE
    assert manifest.tools["linear.create_issue"].execution_mode == ExecutionMode.IMMEDIATE
    assert manifest.tools["gmail.send_email"].execution_mode == ExecutionMode.DEFER_UNTIL_COMMIT
    assert manifest.tools["crm.update_deal"].pre_fetch is not None
    assert manifest.tools["crm.update_deal"].pre_fetch.tool == "crm.get_deal"


def test_reversible_without_compensate_with_raises() -> None:
    with pytest.raises(ManifestError, match="compensate_with"):
        load_manifest_from_yaml(
            """
version: "1"
tools:
  bad.tool:
    tier: reversible
"""
        )


def test_invalid_jsonpath_in_manifest_rejected_early() -> None:
    with pytest.raises(ManifestError, match="Invalid JSONPath"):
        load_manifest_from_yaml(
            """
version: "1"
tools:
  crm.create:
    tier: reversible
    compensate_with: crm.delete
    arg_mapping:
      id: "$.output..bad"
"""
        )


def test_extends_local_yaml_merges_and_overrides(tmp_path: Path) -> None:
    base = tmp_path / "base.yaml"
    base.write_text(
        """
version: "1"
tools:
  a.create:
    tier: reversible
    compensate_with: a.delete
    arg_mapping:
      id: "$.output.id"
  a.notify:
    tier: irreversible
""",
        encoding="utf-8",
    )
    child = tmp_path / "txunwind.yaml"
    child.write_text(
        """
version: "1"
extends:
  - ./base.yaml
unclassified_policy: defer_irreversible
tools:
  b.charge:
    tier: compensatable
    compensate_with: b.refund
    arg_mapping:
      charge_id: "$.output.charge_id"
""",
        encoding="utf-8",
    )
    manifest = load_manifest(child)
    assert manifest.unclassified_policy == UnclassifiedToolPolicy.DEFER_IRREVERSIBLE
    assert set(manifest.tools.keys()) == {"a.create", "a.notify", "b.charge"}


def test_circular_extends_raises(tmp_path: Path) -> None:
    a = tmp_path / "a.yaml"
    b = tmp_path / "b.yaml"
    a.write_text('version: "1"\nextends:\n  - ./b.yaml\n', encoding="utf-8")
    b.write_text('version: "1"\nextends:\n  - ./a.yaml\n', encoding="utf-8")
    with pytest.raises(ManifestError, match="Circular"):
        load_manifest(a)
