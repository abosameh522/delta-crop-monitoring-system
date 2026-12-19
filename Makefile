.PHONY: test lint demo

PYTHON ?= python3

test:
	$(PYTHON) -m pytest -q

lint:
	ruff check src tests

demo:
	delta-crops-dashboard --demo
