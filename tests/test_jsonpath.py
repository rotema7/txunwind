"""Unit tests for the clean-room JSONPath resolver."""

from __future__ import annotations

import pytest

from txunwind.errors import JsonPathError
from txunwind.jsonpath import (
    parse_jsonpath,
    resolve_arg_mapping,
    resolve_jsonpath,
    validate_mapping_expressions,
)


def test_resolve_dot_and_nested_paths() -> None:
    ctx = {
        "input": {"deal_id": "deal_42", "meta": {"owner": "ada"}},
        "output": {"id": "iss_99", "items": [{"sku": "A"}, {"sku": "B"}]},
        "pre_state": {"stage": "qualified"},
    }
    assert resolve_jsonpath(ctx, "$.input.deal_id") == "deal_42"
    assert resolve_jsonpath(ctx, "$.input.meta.owner") == "ada"
    assert resolve_jsonpath(ctx, "$.output.items[0].sku") == "A"
    assert resolve_jsonpath(ctx, "$.output.items[-1].sku") == "B"
    assert resolve_jsonpath(ctx, "$.pre_state.stage") == "qualified"
    assert resolve_jsonpath(ctx, "$") == ctx


def test_resolve_quoted_bracket_keys() -> None:
    ctx = {"output": {"deal-id": "d_1", "a.b": {"c'd": 7}}}
    assert resolve_jsonpath(ctx, "$['output']['deal-id']") == "d_1"
    assert resolve_jsonpath(ctx, '$["output"]["a.b"]["c\'d"]') == 7


def test_resolve_arg_mapping_preserves_literals_and_escapes_dollar() -> None:
    ctx = {"input": {"id": "123"}, "pre_state": {"stage": "open"}}
    mapping = {
        "deal_id": "$.input.id",
        "stage": "$.pre_state.stage",
        "reason": "rollback",
        "currency": "$$USD",
        "count": 1,
        "nested": {"tags": ["auto", "$.pre_state.stage"]},
    }
    resolved = resolve_arg_mapping(mapping, ctx)
    assert resolved == {
        "deal_id": "123",
        "stage": "open",
        "reason": "rollback",
        "currency": "$USD",
        "count": 1,
        "nested": {"tags": ["auto", "open"]},
    }


@pytest.mark.parametrize(
    "bad_expr",
    [
        "",
        "input.id",
        "$.",
        "$..id",
        "$.*",
        "$.items[abc]",
        "$.items['unclosed",
        "$.items[",
        "$foo",
    ],
)
def test_invalid_jsonpath_syntax_rejected(bad_expr: str) -> None:
    with pytest.raises(JsonPathError):
        parse_jsonpath(bad_expr)


def test_missing_key_and_index_errors() -> None:
    ctx = {"output": {"items": [1]}}
    with pytest.raises(JsonPathError, match="not found"):
        resolve_jsonpath(ctx, "$.output.missing")
    with pytest.raises(JsonPathError, match="out of range"):
        resolve_jsonpath(ctx, "$.output.items[5]")
    with pytest.raises(JsonPathError, match="non-list"):
        resolve_jsonpath(ctx, "$.output[0]")
    with pytest.raises(JsonPathError, match="non-mapping"):
        resolve_jsonpath(ctx, "$.output.items[0].nope")


def test_validate_mapping_expressions_catches_nested_bad_path() -> None:
    with pytest.raises(JsonPathError):
        validate_mapping_expressions({"nested": ["ok", "$.bad..path"]})


def test_tuple_indexing_and_cached_parse_and_dot_validation() -> None:
    ctx = {"output": {"items": ("first", "second")}}
    assert resolve_jsonpath(ctx, "$.output.items[0]") == "first"
    assert resolve_jsonpath(ctx, "$.output.items[-1]") == "second"

    parse_jsonpath.cache_clear()
    t1 = parse_jsonpath("$.output.items[0]")
    t2 = parse_jsonpath("$.output.items[0]")
    assert isinstance(t1, tuple)
    assert t1 is t2
    assert parse_jsonpath.cache_info().hits >= 1

    for bad in ("$.output.foo]", "$.output.foo bar", "$.output.foo'bar"):
        with pytest.raises(JsonPathError):
            parse_jsonpath(bad)


def test_validate_mapping_expressions_enforces_allowed_roots() -> None:
    validate_mapping_expressions(
        {"a": "$.input.id", "b": "$.output.id", "c": "$.pre_state.stage", "d": "$"},
        allowed_roots={"input", "output", "pre_state"},
    )
    with pytest.raises(JsonPathError, match="Invalid JSONPath root"):
        validate_mapping_expressions(
            {"id": "$.deal_id"},
            allowed_roots={"input", "output", "pre_state"},
        )
    with pytest.raises(JsonPathError, match="Invalid JSONPath root"):
        validate_mapping_expressions(
            {"id": "$.output.id"},
            allowed_roots={"input"},
        )
