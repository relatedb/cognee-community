"""Helpers shared across integration tests."""

from cognee.infrastructure.engine import DataPoint


class Concept(DataPoint):
    name: str
    description: str | None = None
    metadata: dict = {"index_fields": ["name"]}
