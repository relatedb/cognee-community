"""Cognee Community Graph Adapter - Relate."""

from . import _session
from .register import register
from .relate_adapter import RelateAdapter
from .RelateDatasetDatabaseHandler import RelateDatasetDatabaseHandler

RELATE_SESSION_SOURCE_REVISION = _session._SOURCE_REVISION

__version__ = "0.1.0"
__all__ = [
    "RELATE_SESSION_SOURCE_REVISION",
    "RelateAdapter",
    "RelateDatasetDatabaseHandler",
    "register",
]
