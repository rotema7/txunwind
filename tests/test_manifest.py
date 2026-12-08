"""Unit tests for YAML manifest loading, validation, and composition."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from txunwind.errors import ManifestError
from txunwind.manifest import load_manifest, load_manifest_from_dict, load_manifest_from_yaml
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


def test_unquoted_integer_version_and_no_caller_dict_mutation() -> None:
    manifest = load_manifest_from_yaml("version: 1\ntools: {}\n")
    assert manifest.version == "1"

    raw = {"version": 1, "extends": [], "tools": {}}
    load_manifest_from_dict(raw)
    assert "extends" in raw


def test_manifest_rejects_invalid_defer_mode_bad_regex_and_invalid_jsonpath_roots() -> None:
    with pytest.raises(ManifestError, match="defer_until_commit"):
        load_manifest_from_yaml(
            """
version: 1
tools:
  t:
    tier: reversible
    execution_mode: defer_until_commit
    compensate_with: u
"""
        )

    with pytest.raises(ManifestError, match="Invalid regex"):
        load_manifest_from_yaml('version: 1\nredaction:\n  redact_patterns: ["[bad"]\n')

    with pytest.raises(ManifestError, match="Invalid JSONPath root"):
        load_manifest_from_yaml(
            """
version: 1
tools:
  crm.create:
    tier: reversible
    compensate_with: crm.delete
    arg_mapping:
      id: "$.deal_id"
"""
        )

    with pytest.raises(ManifestError, match="Invalid JSONPath root"):
        load_manifest_from_yaml(
            """
version: 1
tools:
  crm.update:
    tier: reversible
    pre_fetch:
      tool: crm.get
      arg_mapping:
        id: "$.output.id"
    compensate_with: crm.update
"""
        )


def test_extends_tool_override_replaces_arg_mapping_and_tier_cleanly(tmp_path: Path) -> None:
    base = tmp_path / "base.yaml"
    base.write_text(
        """
version: 1
tools:
  a.create:
    tier: reversible
    compensate_with: a.delete
    arg_mapping:
      id: "$.output.id"
      stale_key: "$.input.old"
  a.update:
    tier: reversible
    compensate_with: a.update
    arg_mapping:
      id: "$.input.id"
""",
        encoding="utf-8",
    )
    child = tmp_path / "child.yaml"
    child.write_text(
        """
version: 1
extends:
  - ./base.yaml
tools:
  a.create:
    arg_mapping:
      id: "$.output.new_id"
  a.update:
    tier: read_only
""",
        encoding="utf-8",
    )
    manifest = load_manifest(child)
    assert manifest.tools["a.create"].arg_mapping == {"id": "$.output.new_id"}
    assert manifest.tools["a.update"].tier == ReversibilityTier.READ_ONLY
    assert manifest.tools["a.update"].compensate_with is None
    assert manifest.tools["a.update"].arg_mapping == {}


def test_resolve_tool_exact_key_and_alias_precedence() -> None:
    manifest = load_manifest_from_yaml(
        """
version: "1"
tools:
  github.create_issue:
    tier: compensatable
    aliases:
      - github_create_issue
      - mcp__github__create_issue
    compensate_with: github.update_issue
    arg_mapping:
      issue_number: "$.output.number"
      state: "closed"
  mcp__github__create_issue:
    tier: irreversible
"""
    )

    assert manifest.resolve_tool("") is None
    assert manifest.resolve_tool("unknown.tool") is None
    # Exact key match
    assert manifest.resolve_tool("github.create_issue") is manifest.tools["github.create_issue"]
    # Exact alias match
    assert manifest.resolve_tool("github_create_issue") is manifest.tools["github.create_issue"]
    # Precedence (1) exact key beats (2) exact alias
    assert (
        manifest.resolve_tool("mcp__github__create_issue")
        is manifest.tools["mcp__github__create_issue"]
    )


def test_resolve_tool_glob_matching_and_specificity_precedence() -> None:
    yaml_body = """
version: "1"
tools:
  "*":
    tier: irreversible
  "*.get_*":
    tier: read_only
    description: generic-get
  "github.*":
    tier: irreversible
    description: github-wildcard
  "github.get_*":
    tier: read_only
    description: github-get
  "github.get_issue":
    tier: read_only
    description: github-get-issue-exact
  "linear.read":
    tier: read_only
    description: linear-alias-family
    aliases:
      - "linear_get_issue"
      - "mcp__linear__*"
  "linear.read_detail":
    tier: read_only
    description: linear-get-alias
    aliases:
      - "mcp__linear__get_*"
  "db.read_*":
    tier: read_only
    description: db-star
  "db.read_?":
    tier: read_only
    description: db-question
  "db.read_[0-9]":
    tier: read_only
    description: db-class
  "svc.key_glob_*":
    tier: read_only
    description: key-glob-winner
  "svc.alias_holder":
    tier: irreversible
    description: alias-glob-loser
    aliases:
      - "*_key_glob_x"
"""
    manifest = load_manifest_from_yaml(yaml_body)

    # (1) Exact key beats glob keys
    exact = manifest.resolve_tool("github.get_issue")
    assert exact is not None and exact.description == "github-get-issue-exact"

    # (2) Exact alias beats glob patterns
    exact_alias = manifest.resolve_tool("linear_get_issue")
    assert exact_alias is not None and exact_alias.description == "linear-alias-family"

    # (3) Most-specific glob wins by longest literal non-wildcard character count
    gh_get = manifest.resolve_tool("github.get_repo")
    assert gh_get is not None and gh_get.description == "github-get"

    gh_other = manifest.resolve_tool("github.delete_repo")
    assert gh_other is not None and gh_other.description == "github-wildcard"

    other_get = manifest.resolve_tool("crm.get_deal")
    assert other_get is not None and other_get.description == "generic-get"

    fallback = manifest.resolve_tool("unknown.action")
    assert fallback is not None and fallback.tier == ReversibilityTier.IRREVERSIBLE

    # Glob aliases: mcp__linear__get_* (17 literals) beats mcp__linear__* (13 literals)
    lin_get = manifest.resolve_tool("mcp__linear__get_team")
    assert lin_get is not None and lin_get.description == "linear-get-alias"

    lin_other = manifest.resolve_tool("mcp__linear__list_teams")
    assert lin_other is not None and lin_other.description == "linear-alias-family"

    # Case sensitivity via fnmatchcase: github.GET_repo misses github.get_* (7 literals github.* wins)
    gh_upper = manifest.resolve_tool("github.GET_repo")
    assert gh_upper is not None and gh_upper.description == "github-wildcard"

    # Equal literal counts (8): character class [0-9] > ? > *
    db_digit = manifest.resolve_tool("db.read_5")
    assert db_digit is not None and db_digit.description == "db-class"

    db_letter = manifest.resolve_tool("db.read_a")
    assert db_letter is not None and db_letter.description == "db-question"

    db_multi = manifest.resolve_tool("db.read_all")
    assert db_multi is not None and db_multi.description == "db-star"

    # Deterministic tie-break between equal-specificity globs (independent of dict order)
    order_a = load_manifest_from_dict(
        {
            "version": "1",
            "tools": {
                "alpha.*": {"tier": "read_only", "description": "prefix"},
                "*.alpha": {"tier": "irreversible", "description": "suffix"},
            },
        }
    )
    order_b = load_manifest_from_dict(
        {
            "version": "1",
            "tools": {
                "*.alpha": {"tier": "irreversible", "description": "suffix"},
                "alpha.*": {"tier": "read_only", "description": "prefix"},
            },
        }
    )
    winner_a = order_a.resolve_tool("alpha.alpha")
    winner_b = order_b.resolve_tool("alpha.alpha")
    assert winner_a is not None and winner_b is not None
    assert winner_a.description == winner_b.description == "suffix"

    # Primary glob key beats glob alias on equal literal/wildcard counts (12 literals, 1 star)
    key_vs_alias = load_manifest_from_dict(
        {
            "version": "1",
            "tools": {
                "holder": {
                    "tier": "irreversible",
                    "description": "alias-glob",
                    "aliases": ["*_same_value"],
                },
                "same_value_*": {
                    "tier": "read_only",
                    "description": "key-glob",
                },
            },
        }
    )
    # "same_value__same_value" matches both "*_same_value" (11 literals) and "same_value_*" (11 literals)
    resolved_kva = key_vs_alias.resolve_tool("same_value__same_value")
    assert resolved_kva is not None and resolved_kva.description == "key-glob"


def test_manifest_validates_alias_and_glob_syntax_and_collisions() -> None:
    # Empty alias
    with pytest.raises(ManifestError, match="non-empty"):
        load_manifest_from_yaml(
            'version: "1"\ntools:\n  a.read:\n    tier: read_only\n    aliases: [""]\n'
        )

    # Whitespace in alias
    with pytest.raises(ManifestError, match="whitespace"):
        load_manifest_from_yaml(
            'version: "1"\ntools:\n  a.read:\n    tier: read_only\n    aliases: ["a read"]\n'
        )

    # Whitespace in tool key
    with pytest.raises(ManifestError, match="whitespace"):
        load_manifest_from_dict({"version": "1", "tools": {"bad key": {"tier": "read_only"}}})

    # Control char in alias
    with pytest.raises(ManifestError, match="control"):
        load_manifest_from_dict(
            {"version": "1", "tools": {"a.read": {"tier": "read_only", "aliases": ["a\x00b"]}}}
        )

    # Unclosed '[' in glob
    with pytest.raises(ManifestError, match="Unclosed character class"):
        load_manifest_from_yaml('version: "1"\ntools:\n  "a.[0-9":\n    tier: read_only\n')

    # Empty '[]' and '[!]'
    with pytest.raises(ManifestError, match="Empty character class"):
        load_manifest_from_yaml('version: "1"\ntools:\n  "a.[]":\n    tier: read_only\n')
    with pytest.raises(ManifestError, match="Empty character class"):
        load_manifest_from_yaml('version: "1"\ntools:\n  "a.[!]":\n    tier: read_only\n')

    # Unmatched ']'
    with pytest.raises(ManifestError, match="Unmatched ']'"):
        load_manifest_from_yaml('version: "1"\ntools:\n  "a.0-9]":\n    tier: read_only\n')

    # Reversed range '[z-a]'
    with pytest.raises(ManifestError, match="Invalid character range"):
        load_manifest_from_yaml(
            'version: "1"\ntools:\n  a.read:\n    tier: read_only\n    aliases: ["a_[z-a]"]\n'
        )

    # Literal hyphen at edges of bracket class is valid
    valid_hyphen = load_manifest_from_yaml(
        'version: "1"\ntools:\n  "a.[-a]":\n    tier: read_only\n  "b.[a-]":\n    tier: read_only\n'
    )
    assert valid_hyphen.resolve_tool("a.-") is not None
    assert valid_hyphen.resolve_tool("b.-") is not None

    # Duplicate alias within the same tool
    with pytest.raises(ManifestError, match="Duplicate alias"):
        load_manifest_from_yaml(
            """
version: "1"
tools:
  a.read:
    tier: read_only
    aliases:
      - dup_alias
      - dup_alias
"""
        )

    # Duplicate exact alias across two tools
    with pytest.raises(ManifestError, match="Duplicate alias 'create_issue'"):
        load_manifest_from_yaml(
            """
version: "1"
tools:
  github.create_issue:
    tier: read_only
    aliases: [create_issue]
  linear.create_issue:
    tier: read_only
    aliases: [create_issue]
"""
        )

    # Duplicate glob pattern across two tools (key vs alias and alias vs alias)
    with pytest.raises(ManifestError, match="Duplicate glob pattern"):
        load_manifest_from_yaml(
            """
version: "1"
tools:
  "github.get_*":
    tier: read_only
  other.read:
    tier: read_only
    aliases: ["github.get_*"]
"""
        )

    # Glob wildcards forbidden in compensate_with and pre_fetch.tool
    with pytest.raises(ManifestError, match="concrete tool name"):
        load_manifest_from_yaml(
            """
version: "1"
tools:
  a.create:
    tier: reversible
    compensate_with: "a.delete_*"
"""
        )
    with pytest.raises(ManifestError, match="concrete tool name"):
        load_manifest_from_yaml(
            """
version: "1"
tools:
  a.update:
    tier: reversible
    pre_fetch:
      tool: "a.get_*"
    compensate_with: a.update
"""
        )


def test_extends_alias_override_without_stale_leakage(tmp_path: Path) -> None:
    base = tmp_path / "base.yaml"
    base.write_text(
        """
version: "1"
tools:
  svc.create:
    tier: reversible
    aliases:
      - svc_create
      - mcp__svc__create
    compensate_with: svc.delete
    arg_mapping:
      id: "$.output.id"
  svc.update:
    tier: reversible
    aliases:
      - svc_update
    compensate_with: svc.update
    arg_mapping:
      id: "$.input.id"
  svc.list:
    tier: read_only
    aliases:
      - svc_list
""",
        encoding="utf-8",
    )
    child = tmp_path / "child.yaml"
    child.write_text(
        """
version: "1"
extends:
  - ./base.yaml
tools:
  # Same tier, explicit aliases override replaces base aliases cleanly (no stale leakage)
  svc.create:
    aliases:
      - custom_svc_create
  # Tier change drops base aliases cleanly
  svc.update:
    tier: irreversible
  # Explicit empty aliases clears base aliases so another tool can claim the alias cleanly
  svc.list:
    aliases: []
  custom.list:
    tier: read_only
    aliases:
      - svc_list
""",
        encoding="utf-8",
    )
    manifest = load_manifest(child)

    # Overridden aliases on svc.create do not leak base aliases
    assert manifest.tools["svc.create"].aliases == ["custom_svc_create"]
    assert manifest.resolve_tool("custom_svc_create") is manifest.tools["svc.create"]
    assert manifest.resolve_tool("svc_create") is None
    assert manifest.resolve_tool("mcp__svc__create") is None

    # Tier change on svc.update drops base aliases
    assert manifest.tools["svc.update"].tier == ReversibilityTier.IRREVERSIBLE
    assert manifest.tools["svc.update"].aliases == []
    assert manifest.resolve_tool("svc_update") is None

    # Clearing svc.list aliases allowed custom.list to claim svc_list without collision
    assert manifest.tools["svc.list"].aliases == []
    assert manifest.resolve_tool("svc_list") is manifest.tools["custom.list"]


@pytest.mark.asyncio
async def test_saga_engine_executes_and_rolls_back_aliased_and_glob_tools(tmp_path: Path) -> None:
    from txunwind.engine import CallableToolExecutor, SagaEngine
    from txunwind.store.sqlite import SQLiteWALStore

    manifest = load_manifest_from_yaml(
        """
version: "1"
tools:
  "github.list_*":
    tier: read_only
  github.create_issue:
    tier: compensatable
    aliases:
      - mcp__github__create_issue
    compensate_with: github.update_issue
    arg_mapping:
      owner: "$.input.owner"
      repo: "$.input.repo"
      issue_number: "$.output.number"
      state: "closed"
"""
    )

    calls: list[tuple[str, dict[str, object]]] = []

    def list_milestones(owner: str, repo: str) -> dict[str, object]:
        calls.append(("github.list_milestones", {"owner": owner, "repo": repo}))
        return {"items": []}

    def mcp_create_issue(owner: str, repo: str, title: str) -> dict[str, object]:
        calls.append(("mcp__github__create_issue", {"owner": owner, "repo": repo, "title": title}))
        return {"number": 42}

    def close_issue(owner: str, repo: str, issue_number: int, state: str) -> dict[str, object]:
        calls.append(
            (
                "github.update_issue",
                {"owner": owner, "repo": repo, "issue_number": issue_number, "state": state},
            )
        )
        return {"number": issue_number, "state": state}

    executor = CallableToolExecutor(
        {
            "github.list_milestones": list_milestones,
            "mcp__github__create_issue": mcp_create_issue,
            "github.update_issue": close_issue,
        }
    )

    with SQLiteWALStore(tmp_path / "wal.db") as store:
        engine = SagaEngine(store, manifest, executor)
        tx = engine.begin()

        read_res = await engine.call_tool(
            tx.tx_id, "github.list_milestones", {"owner": "acme", "repo": "app"}
        )
        assert read_res.step.tier == ReversibilityTier.READ_ONLY

        write_res = await engine.call_tool(
            tx.tx_id,
            "mcp__github__create_issue",
            {"owner": "acme", "repo": "app", "title": "Test"},
        )
        assert write_res.step.tier == ReversibilityTier.COMPENSATABLE
        assert write_res.step.tool_name == "mcp__github__create_issue"

        rb = await engine.rollback(tx.tx_id, reason="test")
        assert len(rb.compensated_steps) == 1
        assert calls[-1] == (
            "github.update_issue",
            {"owner": "acme", "repo": "app", "issue_number": 42, "state": "closed"},
        )
