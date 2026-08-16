# Contributing — Daily Workflow

One problem per day. Three files per day:

1. **`docs/daily/day_NN_<name>.md`** — design doc
2. **`src/day_NN_<name>/`** — package with `__init__.py` + at least one module
3. **`tests/test_day_NN_<name>.py`** — pytest, fast, no network

## Design doc template

```
# Day NN: <Problem Name>

## Goal
One sentence — what this thing does.

## API / Interface
- Input: ...
- Output: ...
- Errors: ...

## Approach
Which algorithm? Why?

## Complexity
Time: O(...)
Space: O(...)

## Trade-offs
- Chose X over Y because ...
- Cost if traffic grows 10x: ...

## Edge cases
- ...

## Test plan
- ...
```

## Commit

```bash
git add .
git commit -m "Day NN: <short description>"
git push origin main
```

One commit per day. Don't bundle.
