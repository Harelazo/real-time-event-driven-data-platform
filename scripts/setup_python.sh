#!/usr/bin/env bash

set -euo pipefail

PYTHON_BIN="${PYTHON_BIN:-python3.14}"

if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1
then
    echo "Python 3.14 was not found."
    echo "Install Python 3.14 and run this script again."
    exit 1
fi

if [ ! -d ".venv" ]
then
    echo "Creating virtual environment..."
    "${PYTHON_BIN}" -m venv .venv
else
    echo "Virtual environment already exists."
fi

echo "Activating virtual environment..."
source .venv/bin/activate

echo "Installing project and development dependencies..."
python -m pip install -e ".[dev]"

echo
echo "Running test suite..."
python -m pytest -q

echo
echo "Python environment is ready."