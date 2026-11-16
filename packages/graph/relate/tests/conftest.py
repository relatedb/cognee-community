"""Shared pytest setup: add packages/shared/ to sys.path for contract_suite."""

import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[3] / "shared"))
