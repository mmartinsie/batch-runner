.PHONY: run test

# Needs only Python 3.12. Stop it at any moment and run it again to continue.
run:
	python3 -m batch_runner

# Plain venv and pip, so that a reviewer needs only Python 3.12 and make.
.venv/.installed: pyproject.toml
	python3 -m venv .venv
	.venv/bin/pip install --quiet "pytest>=8,<9"
	touch $@

test: .venv/.installed
	.venv/bin/python -m pytest
