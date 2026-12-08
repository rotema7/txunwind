"""Clean-room, eval-free JSONPath resolver for Saga manifest argument mappings.

Supported syntax:
  - Root reference: `$`
  - Dot property traversal: `$.output.id`, `$.pre_state.deal.stage`
  - Quoted bracket property access: `$['output']['deal-id']`, `$["input"]["a.b"]`
  - List indexing (including negative indices): `$.output.items[0].id`, `$.output.items[-1]`
  - Escaped literal dollar strings in arg mappings: `$$literal` -> `$literal`
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from txunwind.errors import JsonPathError


@dataclass(frozen=True, slots=True)
class _KeyToken:
    key: str


@dataclass(frozen=True, slots=True)
class _IndexToken:
    index: int


_Token = _KeyToken | _IndexToken


def parse_jsonpath(expr: str) -> list[_Token]:
    """Parse a bounded JSONPath expression into traversal tokens.

    Raises:
        JsonPathError: If syntax is malformed or uses unsupported operators.
    """
    if not isinstance(expr, str) or not expr:
        raise JsonPathError("JSONPath expression must be a non-empty string.")
    if not expr.startswith("$"):
        raise JsonPathError(f"JSONPath expression must start with '$': {expr!r}")

    tokens: list[_Token] = []
    pos = 1
    length = len(expr)

    while pos < length:
        ch = expr[pos]
        if ch == ".":
            pos += 1
            if pos >= length:
                raise JsonPathError(f"Trailing '.' in JSONPath expression: {expr!r}")
            if expr[pos] == ".":
                raise JsonPathError(
                    f"Recursive descent '..' is not supported in JSONPath: {expr!r}"
                )
            start = pos
            while pos < length and expr[pos] not in ".[":
                pos += 1
            key = expr[start:pos]
            if not key or key == "*":
                raise JsonPathError(f"Invalid property segment {key!r} in JSONPath: {expr!r}")
            tokens.append(_KeyToken(key))
        elif ch == "[":
            pos += 1
            if pos >= length:
                raise JsonPathError(f"Unclosed '[' in JSONPath expression: {expr!r}")
            quote = expr[pos]
            if quote in ("'", '"'):
                pos += 1
                chars: list[str] = []
                closed = False
                while pos < length:
                    cur = expr[pos]
                    if cur == "\\" and pos + 1 < length:
                        chars.append(expr[pos + 1])
                        pos += 2
                        continue
                    if cur == quote:
                        pos += 1
                        closed = True
                        break
                    chars.append(cur)
                    pos += 1
                if not closed or pos >= length or expr[pos] != "]":
                    raise JsonPathError(f"Unterminated quoted key in JSONPath: {expr!r}")
                pos += 1
                tokens.append(_KeyToken("".join(chars)))
            else:
                end = expr.find("]", pos)
                if end == -1:
                    raise JsonPathError(f"Unclosed '[' in JSONPath expression: {expr!r}")
                raw_index = expr[pos:end].strip()
                try:
                    idx = int(raw_index)
                except ValueError as exc:
                    raise JsonPathError(
                        f"Bracket index must be an integer or quoted key in {expr!r}, "
                        f"got {raw_index!r}"
                    ) from exc
                tokens.append(_IndexToken(idx))
                pos = end + 1
        else:
            raise JsonPathError(
                f"Unexpected character {ch!r} at position {pos} in JSONPath: {expr!r}"
            )

    return tokens


def resolve_jsonpath(context: Mapping[str, Any], expr: str) -> Any:
    """Resolve a JSONPath expression against a mapping context."""
    tokens = parse_jsonpath(expr)
    current: Any = context
    traversed = "$"

    for token in tokens:
        if isinstance(token, _KeyToken):
            if not isinstance(current, Mapping):
                raise JsonPathError(
                    f"Cannot access key {token.key!r} on non-mapping value at {traversed} "
                    f"(expression: {expr!r})"
                )
            if token.key not in current:
                raise JsonPathError(
                    f"Key {token.key!r} not found at {traversed} (expression: {expr!r})"
                )
            current = current[token.key]
            traversed = f"{traversed}.{token.key}"
        else:
            if not isinstance(current, list):
                raise JsonPathError(
                    f"Cannot index [{token.index}] on non-list value at {traversed} "
                    f"(expression: {expr!r})"
                )
            try:
                current = current[token.index]
            except IndexError as exc:
                raise JsonPathError(
                    f"List index {token.index} out of range at {traversed} (expression: {expr!r})"
                ) from exc
            traversed = f"{traversed}[{token.index}]"

    return current


def validate_mapping_expressions(mapping: Any) -> None:
    """Recursively validate every JSONPath expression inside an arg_mapping structure."""
    if isinstance(mapping, str):
        if mapping.startswith("$$"):
            return
        if mapping.startswith("$"):
            parse_jsonpath(mapping)
    elif isinstance(mapping, Mapping):
        for value in mapping.values():
            validate_mapping_expressions(value)
    elif isinstance(mapping, list):
        for item in mapping:
            validate_mapping_expressions(item)


def resolve_arg_mapping(mapping: Mapping[str, Any], context: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve an arg_mapping dictionary against an execution context.

    Strings starting with `$` are evaluated as JSONPath expressions.
    Strings starting with `$$` unescape to a literal `$` prefix.
    All other scalar values are preserved verbatim.
    """
    return {key: _resolve_value(val, context) for key, val in mapping.items()}


def _resolve_value(value: Any, context: Mapping[str, Any]) -> Any:
    if isinstance(value, str):
        if value.startswith("$$"):
            return value[1:]
        if value.startswith("$"):
            return resolve_jsonpath(context, value)
        return value
    if isinstance(value, Mapping):
        return {k: _resolve_value(v, context) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_value(item, context) for item in value]
    return value
