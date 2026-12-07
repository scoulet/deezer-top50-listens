PY ?= .venv/bin/python

.PHONY: setup test test-slow lint format typecheck check clean

setup:  ## crée .venv et installe les outils de dev
	python3 -m venv .venv
	$(PY) -m pip install -q -e ".[dev]"

test:  ## tests rapides
	$(PY) -m pytest -m "not slow"

test-slow:  ## tests lents (mémoire, volumes)
	$(PY) -m pytest -m slow

lint:
	$(PY) -m ruff check .

format:
	$(PY) -m ruff format .

typecheck:
	$(PY) -m mypy

check: lint typecheck test  ## tout ce qui doit être vert avant un commit

clean:
	rm -rf .pytest_cache .mypy_cache .ruff_cache work output
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
