.PHONY: test

# Plain venv and pip, so that a reviewer needs only Python 3.12 and make.
.venv/.installed: pyproject.toml
	python3 -m venv .venv
	.venv/bin/pip install --quiet "pytest>=8,<9"
	touch $@

test: .venv/.installed
	.venv/bin/python -m pytest
