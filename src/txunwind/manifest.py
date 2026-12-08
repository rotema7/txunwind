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


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in override.items():
        existing = merged.get(key)
        if isinstance(existing, dict) and isinstance(value, dict):
            merged[key] = _deep_merge(existing, value)
        else:
            merged[key] = value
    return merged


def _validate_manifest_expressions(manifest: SagaManifest) -> None:
    for tool_name, policy in manifest.tools.items():
        try:
            validate_mapping_expressions(policy.arg_mapping)
        except JsonPathError as exc:
            raise ManifestError(
                f"Invalid JSONPath in tools.{tool_name}.arg_mapping: {exc}"
            ) from exc

        if policy.pre_fetch is not None:
            try:
                validate_mapping_expressions(policy.pre_fetch.arg_mapping)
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
        return raw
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
) -> SagaManifest:
    """Validate and construct a SagaManifest from a raw dictionary."""
    resolved = _resolve_extends(data, base_dir=base_dir, seen=set())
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
    return load_manifest_from_dict(raw, base_dir=manifest_path.parent)


def discover_manifest(directory: Path | None = None) -> Path | None:
    """Find a default txunwind.yaml / saga.yaml file in the given directory."""
    search_dir = directory or Path.cwd()
    for name in DEFAULT_MANIFEST_FILENAMES:
        candidate = search_dir / name
        if candidate.is_file():
            return candidate
    return None
