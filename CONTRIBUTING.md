# Contributing to Maestral2

### Development Setup

Install an editable checkout with development and test dependencies inside a dedicated Python 3.14 or 3.15 environment:

```bash
pip install -e ".[dev]"
```

Run the standard quality gates before opening a PR or cutting a release:

```bash
python -m pytest -q tests/offline
ruff check src tests macos/menubar
mypy src/maestral
mypy --python-version 3.15 src/maestral
python -m pip check
```

### Documentation

Documentation is built with Sphinx. To build locally from the checkout:

```bash
pip install -e ".[docs]"
sphinx-build -b html docs docs/_build/html
```

Keep docstrings accurate and add concise inline comments only when invariants or failure modes are non-obvious.

### Tests

Tests are grouped into:

- **`tests/offline/`** — fast unit and regression tests requiring no Dropbox account or network access.
- **`tests/linked/`** — integration tests against a **dedicated, disposable Dropbox test account**.

> **Warning:** Linked tests **delete every file and folder** in the target Dropbox account root (except `/test.lock`) and **revoke all shared links** before and after every test case. Never run linked tests against a personal or production Dropbox account.

To prevent accidental runs against a real account, the linked test fixtures refuse to run unless **all** of the following environment variables are explicitly set:

1. `MAESTRAL_LINKED_TEST_ALLOW_DESTRUCTIVE=1` — explicit opt-in acknowledging that the target account will be wiped.
2. `MAESTRAL_LINKED_TEST_ACCOUNT_ID=<dbid:...>` — the exact Dropbox `account_id` of the dedicated test account. The fixture verifies the authenticated account matches this ID **before** acquiring `/test.lock` or modifying any files.
3. `DROPBOX_ACCESS_TOKEN` or `DROPBOX_REFRESH_TOKEN` — a token minted specifically for that dedicated test account (never copy tokens from your default personal Maestral profile).
