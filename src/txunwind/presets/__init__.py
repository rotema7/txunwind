"""Built-in starter YAML manifest presets for common external tools."""

from __future__ import annotations

from importlib import resources
from pathlib import Path


def list_presets() -> list[str]:
    """Return available built-in preset names sorted alphabetically."""
    preset_dir = resources.files(__package__)
    names: list[str] = []
    for entry in preset_dir.iterdir():
        if entry.name.endswith(".yaml"):
            names.append(entry.name.removesuffix(".yaml"))
    return sorted(names)


def read_preset_text(name: str) -> str:
    """Return the raw YAML content of a built-in preset."""
    normalized = name.strip().lower().removesuffix(".yaml")
    preset_file = resources.files(__package__).joinpath(f"{normalized}.yaml")
    if not preset_file.is_file():
        available = ", ".join(list_presets()) or "(none)"
        raise FileNotFoundError(f"Unknown preset '{name}'. Available presets: {available}")
    return preset_file.read_text(encoding="utf-8")


def get_preset_path(name: str) -> Path:
    """Return a filesystem path for a built-in preset."""
    normalized = name.strip().lower().removesuffix(".yaml")
    path = Path(__file__).resolve().parent / f"{normalized}.yaml"
    if not path.is_file():
        available = ", ".join(list_presets()) or "(none)"
        raise FileNotFoundError(f"Unknown preset '{name}'. Available presets: {available}")
    return path
