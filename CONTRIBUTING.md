# Contributing

## Setup

---

```bash
poetry install
pre-commit install
```

Use `poetry run …` unless the Poetry env is already active.

## Checks

---

From the repository root:

```bash
ruff check .
ruff format --check .
mypy src tests
pytest
coverage run -m pytest
coverage report
```

Optional: `pre-commit run --all-files`, `pyright`.

## Commits

---

[Conventional Commits](https://www.conventionalcommits.org/): `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `build`, `style`.

## Tests

---

Add or update tests next to the change:

- `tests/test_filters.py` — unit tests for `MessageFilter` classes and combinators.
- `tests/test_di.py` — unit tests for `DependencyBinder`.
- `tests/router/` — integration tests with `TestRabbitBroker` (`test_wiring.py`, `test_fallthrough.py`, `test_native_cbv.py`).
- `tests/test_smoke.py` — package smoke test.

**AAA** (`# Arrange`, `# Act`, `# Assert`) is for multi-step tests:

- Every heading has a body. Do not leave an empty section.
- Split a fused assert: call under `# Act`, comparison under `# Assert`.
- Short predicate tests stay as plain `assert`s. No AAA headings.

## Docs

---

User-visible behavior or public DSL changes need [SPEC.md](SPEC.md) and [REFERENCE.md](REFERENCE.md) in the same change. README examples must stay consistent with those two.
