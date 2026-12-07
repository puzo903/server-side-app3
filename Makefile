PYTHON ?= python3

.PHONY: install run test coverage clean

install:
	$(PYTHON) -m pip install -r requirements.txt

run:
	$(PYTHON) -m src.server --config config.json

test:
	$(PYTHON) -m pytest -v tests/

coverage:
	$(PYTHON) -m coverage run --branch --source=src -m pytest -v tests/
	$(PYTHON) -m coverage report -m

clean:
	rm -rf __pycache__ src/__pycache__ tests/__pycache__ .pytest_cache .coverage htmlcov app.db journal.log
