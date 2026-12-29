.PHONY: test lint run
test:
	pytest
lint:
	python -m compileall -q app tests
run:
	uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
