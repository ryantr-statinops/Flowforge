"""Canonical AST hashing and deterministic parameter serialization."""

from __future__ import annotations

import ast
import hashlib
import inspect
import textwrap
from collections.abc import Callable
from typing import Any

import orjson


def _strip_docstring(node: ast.AST) -> None:
    """Remove leading string-literal docstring from function/async-function bodies."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
        first = node.body[0]
        if (
            isinstance(first, ast.Expr)
            and isinstance(first.value, ast.Constant)
            and isinstance(first.value.value, str)
        ):
            node.body = node.body[1:]


def compute_ast_hash(func: Callable[..., Any]) -> str:
    """Compute a whitespace- and comment-insensitive SHA-256 hash of a function's AST."""
    try:
        source = textwrap.dedent(inspect.getsource(func))
        tree = ast.parse(source)
        for node in ast.walk(tree):
            _strip_docstring(node)
        canonical_ast = ast.dump(tree, annotate_fields=True, include_attributes=False)
        return hashlib.sha256(canonical_ast.encode("utf-8")).hexdigest()
    except (OSError, TypeError, SyntaxError):
        # Fallback for dynamically generated callables or REPL lambdas.
        code = getattr(func, "__code__", None)
        raw = code.co_code if code is not None else repr(func).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()


def canonical_json_bytes(payload: Any) -> bytes:
    """Serialize any JSON-compatible value deterministically with sorted keys via orjson."""
    return orjson.dumps(payload, option=orjson.OPT_SORT_KEYS, default=_json_default)


def _json_default(obj: Any) -> Any:
    if hasattr(obj, "model_dump"):
        return obj.model_dump()
    if hasattr(obj, "__dict__"):
        return obj.__dict__
    return str(obj)


def compute_merkle_hash(
    ast_hash: str,
    params: dict[str, Any],
    upstream_hashes: dict[str, str],
    env_tag: str = "py312",
) -> str:
    """Compute a content-addressed Merkle hash for a task node execution."""
    hasher = hashlib.sha256()
    hasher.update(ast_hash.encode("utf-8"))
    hasher.update(b"|")
    hasher.update(env_tag.encode("utf-8"))
    hasher.update(b"|")
    hasher.update(canonical_json_bytes(params))
    hasher.update(b"|")
    hasher.update(canonical_json_bytes(upstream_hashes))
    return hasher.hexdigest()
