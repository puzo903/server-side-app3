PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
CONFIG ?= config.json

.PHONY: install run test coverage clean

install:
	$(PYTHON) -m pip install -r requirements.txt

run:
	PYTHONPATH=. $(PYTHON) -m src.server --config $(CONFIG)

test:
	PYTHONPATH=. $(PYTHON) -m pytest -v tests/

coverage:
	PYTHONPATH=. $(PYTHON) -m coverage run --branch --source=src -m pytest -v tests/
	$(PYTHON) -m coverage report -m

clean:
	rm -rf __pycache__ src/__pycache__ tests/__pycache__ .pytest_cache .coverage htmlcov app.db journal.log