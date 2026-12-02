.PHONY: install events run test lint
install:
	pip install -r requirements-dev.txt
events:
	python scripts/generate_events.py --out data/events
run: events
	PYTHONPATH=src python -m cdc.stream --source file --input data/events --once
test:
	pytest -q
lint:
	ruff check src tests scripts
