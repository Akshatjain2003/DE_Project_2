.PHONY: install up setup demo drill test lint down

install:            ## Python 3.11 or 3.12, Java 17 or 21
	pip install -e ".[dev]"

up:                 ## Postgres, Kafka and Kafka Connect
	docker compose up -d --build --wait

setup: up           ## seed the bank and start change capture
	ledger-cdc setup

demo: setup         ## a minute of payments, then sync, compare with Postgres and build gold
	ledger-cdc workload --seconds 60
	ledger-cdc sync --catch-up
	ledger-cdc verify
	ledger-cdc gold

drill: down up      ## break everything on purpose and audit the result
	python drills/run.py

test:
	pytest -q

lint:
	ruff check . && ruff format --check .

down:               ## stop everything and delete all data
	docker compose down -v
	rm -rf lake
