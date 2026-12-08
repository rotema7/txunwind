"""YAML manifest loader, preset composition, and upfront JSONPath validation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from txunwind.errors import JsonPathError, ManifestError
from txunwind.jsonpath import validate_mapping_expressions
from txunwind.models import SagaManifest
from txunwind.presets import read_preset_text

DEFAULT_MANIFEST_FILENAMES: tuple[str, ...] = ("txunwind.yaml", "txunwind.yml", "saga.yaml")


_TOOL_REPLACE_FIELDS: frozenset[str] = frozenset(
    {"aliases", "arg_mapping", "pre_fetch", "synthetic_receipt_template"}
)
_COMPENSATION_JSONPATH_ROOTS: frozenset[str] = frozenset({"input", "output", "pre_state"})
_PREFETCH_JSONPATH_ROOTS: frozenset[str] = frozenset({"input"})


def _shallow_copy_policy(policy: dict[str, Any]) -> dict[str, Any]:
    """Copy a raw tool policy dict without sharing mutable list/dict containers."""
    copied: dict[str, Any] = {}
    for key, value in policy.items():
        if isinstance(value, list):
            copied[key] = list(value)
        elif isinstance(value, dict):
            copied[key] = dict(value)
        else:
            copied[key] = value
    return copied


def _merge_tool_policy(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """Merge an overridden tool policy without leaking stale preset fields or aliases."""
    if "tier" in override and override["tier"] != base.get("tier"):
        return _shallow_copy_policy(override)
    merged = _shallow_copy_policy(base)
    for key, value in override.items():
        if key in _TOOL_REPLACE_FIELDS or not isinstance(value, dict):
            merged[key] = (
                list(value)
                if isinstance(value, list)
                else dict(value)
                if isinstance(value, dict)
                else value
            )
        else:
            existing = merged.get(key)
            if isinstance(existing, dict):
                merged[key] = _deep_merge(existing, value)
            else:
                merged[key] = dict(value)
    return merged


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in override.items():
        existing = merged.get(key)
        if key == "tools" and isinstance(existing, dict) and isinstance(value, dict):
            merged_tools = dict(existing)
            for tool_name, tool_override in value.items():
                base_tool = merged_tools.get(tool_name)
                if isinstance(base_tool, dict) and isinstance(tool_override, dict):
                    merged_tools[tool_name] = _merge_tool_policy(base_tool, tool_override)
                else:
                    merged_tools[tool_name] = tool_override
            merged[key] = merged_tools
        elif isinstance(existing, dict) and isinstance(value, dict):
            merged[key] = _deep_merge(existing, value)
        else:
            merged[key] = value
    return merged


def _validate_manifest_expressions(manifest: SagaManifest) -> None:
    for tool_name, policy in manifest.tools.items():
        try:
            validate_mapping_expressions(
                policy.arg_mapping,
                allowed_roots=_COMPENSATION_JSONPATH_ROOTS,
            )
        except JsonPathError as exc:
            raise ManifestError(
                f"Invalid JSONPath in tools.{tool_name}.arg_mapping: {exc}"
            ) from exc

        if policy.pre_fetch is not None:
            try:
                validate_mapping_expressions(
                    policy.pre_fetch.arg_mapping,
                    allowed_roots=_PREFETCH_JSONPATH_ROOTS,
                )
            except JsonPathError as exc:
                raise ManifestError(
                    f"Invalid JSONPath in tools.{tool_name}.pre_fetch.arg_mapping: {exc}"
                ) from exc


def _resolve_extends(
    raw: dict[str, Any],
    base_dir: Path | None,
    seen: set[str],
) -> dict[str, Any]:
    extends = raw.get("extends")
    if not extends:
        return dict(raw)
    if not isinstance(extends, list):
        raise ManifestError("'extends' must be a list of preset names or YAML file paths.")

    merged_base: dict[str, Any] = {}
    for entry in extends:
        if not isinstance(entry, str) or not entry.strip():
            raise ManifestError(f"Invalid 'extends' entry: {entry!r}")

        if entry.startswith("preset:"):
            preset_name = entry.removeprefix("preset:").strip()
            key = f"preset:{preset_name}"
            if key in seen:
                raise ManifestError(f"Circular manifest extends detected: {key}")
            try:
                content = read_preset_text(preset_name)
            except FileNotFoundError as exc:
                raise ManifestError(str(exc)) from exc
            parsed = _parse_yaml_mapping(content, source=key)
            resolved = _resolve_extends(parsed, base_dir=None, seen={*seen, key})
        else:
            path = Path(entry)
            if not path.is_absolute() and base_dir is not None:
                path = (base_dir / path).resolve()
            else:
                path = path.resolve()
            key = str(path)
            if key in seen:
                raise ManifestError(f"Circular manifest extends detected: {key}")
            if not path.is_file():
                raise ManifestError(f"Extended manifest file not found: {path}")
            parsed = _parse_yaml_mapping(path.read_text(encoding="utf-8"), source=key)
            resolved = _resolve_extends(parsed, base_dir=path.parent, seen={*seen, key})

        merged_base = _deep_merge(merged_base, resolved)

    overlay = {k: v for k, v in raw.items() if k != "extends"}
    return _deep_merge(merged_base, overlay)


def _parse_yaml_mapping(content: str, source: str) -> dict[str, Any]:
    try:
        loaded = yaml.safe_load(content)
    except yaml.YAMLError as exc:
        raise ManifestError(f"Failed to parse YAML in {source}: {exc}") from exc

    if loaded is None:
        return {}
    if not isinstance(loaded, dict):
        raise ManifestError(f"Manifest {source} must be a YAML mapping at top level.")
    return loaded


def load_manifest_from_dict(
    data: dict[str, Any],
    *,
    base_dir: Path | None = None,
    _root_key: str | None = None,
) -> SagaManifest:
    """Validate and construct a SagaManifest from a raw dictionary."""
    initial_seen = {_root_key} if _root_key is not None else set()
    resolved = _resolve_extends(data, base_dir=base_dir, seen=initial_seen)
    resolved.pop("extends", None)
    try:
        manifest = SagaManifest.model_validate(resolved)
    except ValidationError as exc:
        raise ManifestError(f"Invalid manifest configuration:\n{exc}") from exc
    _validate_manifest_expressions(manifest)
    return manifest


def load_manifest_from_yaml(content: str, *, base_dir: Path | None = None) -> SagaManifest:
    """Parse and validate a SagaManifest from a YAML string."""
    raw = _parse_yaml_mapping(content, source="<string>")
    return load_manifest_from_dict(raw, base_dir=base_dir)


def load_manifest(path: str | Path) -> SagaManifest:
    """Load and validate a SagaManifest from disk."""
    manifest_path = Path(path).resolve()
    if not manifest_path.is_file():
        raise ManifestError(f"Manifest file not found: {manifest_path}")
    raw = _parse_yaml_mapping(manifest_path.read_text(encoding="utf-8"), source=str(manifest_path))
    return load_manifest_from_dict(raw, base_dir=manifest_path.parent, _root_key=str(manifest_path))


def discover_manifest(directory: Path | None = None) -> Path | None:
    """Find a default txunwind.yaml / saga.yaml file in the given directory."""
    search_dir = directory or Path.cwd()
    for name in DEFAULT_MANIFEST_FILENAMES:
        candidate = search_dir / name
        if candidate.is_file():
            return candidate
    return None
