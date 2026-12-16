# Contributing

Thank you for contributing to the Async Background Job System!

## Development Setup

```bash
python -m venv .venv
source .venv/bin/activate  # or .venv\Scripts\Activate.ps1 on Windows
pip install -e ".[dev]"
pre-commit install
```

## Quality Checks

Run all checks locally before opening a pull request:

```bash
make lint
make typecheck
make test
```

Coverage must remain at or above **85%**.

## Adding a New Job Type

1. Implement a subclass of `JobHandler` in `src/app/workers/handlers/`.
2. Register the handler in `build_default_registry()` (`src/app/workers/handlers/registry.py`).
3. Add a `FileTypePolicy` entry in `DEFAULT_FILE_POLICIES` (`src/app/services/storage.py`) and register the type name in `SUPPORTED_JOB_TYPES` (`src/app/services/job_service.py`).
4. Add unit and integration tests.

## Commit Convention

Use [Conventional Commits](https://www.conventionalcommits.org/):

- `feat:` new feature (e.g. `feat: add pdf watermark job handler`)
- `fix:` bug fix (e.g. `fix: handle empty csv trailing newline`)
- `docs:` documentation updates
- `test:` test additions or improvements
- `chore:` build, CI, or dependency maintenance
