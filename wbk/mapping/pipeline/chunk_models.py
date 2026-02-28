"""Typed contracts for chunk-level mapping pipeline stages."""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd

from ..models import ItemSearchMode


@dataclass
class ChunkSearchResult:
    """Result of resolving existing items for a chunk."""

    found: pd.DataFrame
    merge_columns: list[str]


@dataclass
class ChunkPartition:
    """Partitioned chunk rows by existence in Wikibase."""

    existing: pd.DataFrame | None
    new: pd.DataFrame | None


@dataclass
class ChunkActionCounts:
    """Created/updated counters from applying chunk actions."""

    created: int = 0
    updated: int = 0


@dataclass(frozen=True)
class ChunkExecutionConfig:
    """Execution parameters shared by all subchunks of one mapping stage."""

    search_mode: ItemSearchMode
    snak_property_id: str | None
    snak_datatype: str | None
    allow_ambiguous: bool
    include_existing: bool
    create_enabled: bool
