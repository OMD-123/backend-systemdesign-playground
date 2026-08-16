#!/usr/bin/env bash
# Scaffold the next day's folders + placeholder files.
# Usage: bash scripts/new_day.sh <NN> <problem_name_snake_case>
# Example: bash scripts/new_day.sh 02 url_shortener
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <NN> <problem_name_snake_case>"
  echo "Example: $0 02 url_shortener"
  exit 1
fi

NN="$1"
NAME="$2"
PKG="src/day_${NN}_${NAME}"
TEST="tests/test_day_${NN}_${NAME}.py"
DOC="docs/daily/day_${NN}_${NAME}.md"

for path in "$PKG" "$TEST" "$DOC"; do
  if [ -e "$path" ]; then
    echo "ERROR: $path already exists. Pick a different day or name."
    exit 2
  fi
done

mkdir -p "$PKG"
cat > "$PKG/__init__.py" <<PY
"""Day ${NN}: ${NAME}."""
from __future__ import annotations
PY

cat > "$PKG/service.py" <<PY
"""Core logic for day ${NN}: ${NAME}.

Public function should be named \`run(...)\` or a clear domain name
(e.g. \`shorten(url)\`, \`get(key)\`). Keep it pure and clock-injectable
where possible.
"""
from __future__ import annotations


def run(*args, **kwargs):  # pragma: no cover - placeholder
    raise NotImplementedError("Day ${NN}: ${NAME} not implemented yet")
PY

cat > "$TEST" <<PY
"""Test for day ${NN}: ${NAME}."""
from __future__ import annotations

import pytest

from src.day_${NN}_${NAME}.service import run


def test_placeholder() -> None:
    # Replace with real assertions once implemented.
    assert run is not None
PY

cat > "$DOC" <<MD
# Day ${NN}: ${NAME}

## Goal
TODO

## API / Interface
TODO

## Approach
TODO

## Complexity
Time: O(?) | Space: O(?)

## Trade-offs
TODO

## Edge cases
- ...

## Test plan
- ...
MD

echo "Scaffolded:"
echo "  - $PKG/"
echo "  - $TEST"
echo "  - $DOC"
