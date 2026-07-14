.PHONY: test test-cov lint demo

test:
	pytest

test-cov:
	pytest --cov=mininet_sim --cov-report=term-missing

lint:
	ruff check .

demo:
	mininet demo
