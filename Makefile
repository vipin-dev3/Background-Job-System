.PHONY: up down build logs ps test test-unit test-integration test-failure lint format typecheck migrate demo clean

COMPOSE := docker compose

up:
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down -v --remove-orphans

build:
	$(COMPOSE) build

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps

test:
	pytest --cov=src/app --cov-report=term-missing

test-unit:
	pytest tests/unit -m unit

test-integration:
	pytest tests/integration -m integration

test-failure:
	pytest tests/failure -m failure

lint:
	ruff check src tests
	ruff format --check src tests

format:
	ruff check --fix src tests
	ruff format src tests

typecheck:
	mypy src

migrate:
	alembic upgrade head

demo:
	python scripts/demo.py

clean:
	rm -rf .pytest_cache .mypy_cache .ruff_cache htmlcov .coverage
