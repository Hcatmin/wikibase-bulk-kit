"""Item search orchestration for mapping chunks."""

from __future__ import annotations

import pandas as pd

from ..models import ItemSearchMode
from .context import MappingContext
from .chunk_models import ChunkSearchResult


class ItemSearchService:
    """Resolve existing items for a mapping chunk by search mode."""

    @staticmethod
    def _cache_items_for_qids(
        qids: list[str],
        context: MappingContext,
    ) -> None:
        if not qids:
            return

        unique_qids = list(dict.fromkeys(qids))
        missing_qids = [
            qid for qid in unique_qids
            if context.get_item(qid) is None
        ]
        if not missing_qids:
            return

        items_by_qid = context.item_searcher.find_items_by_qids(
            missing_qids,
            language=context.language,
        )
        for item in items_by_qid.values():
            context.cache_item(item)

    @staticmethod
    def _search_by_label(
        chunk: pd.DataFrame,
        context: MappingContext,
        allow_ambiguous: bool,
        hydrate_items: bool,
    ) -> ChunkSearchResult:
        merge_columns = ["__label"]
        labels = chunk["__label"].dropna().unique().tolist()
        context.ensure_qids_for_labels(labels)

        qids_found = context.item_searcher.find_qids_by_labels(
            labels,
            allow_ambiguous=allow_ambiguous,
        )

        found_records: list[dict[str, str]] = []
        qids_to_hydrate: list[str] = []
        for label, qid in qids_found.items():
            if qid:
                found_records.append({"__label": label, "__qid": qid})
                qids_to_hydrate.append(qid)

        if hydrate_items and qids_to_hydrate:
            ItemSearchService._cache_items_for_qids(
                list(dict.fromkeys(qids_to_hydrate)),
                context,
            )

        if found_records:
            return ChunkSearchResult(
                found=pd.DataFrame(found_records),
                merge_columns=merge_columns,
            )
        return ChunkSearchResult(
            found=pd.DataFrame(columns=["__label", "__qid"]),
            merge_columns=merge_columns,
        )

    @staticmethod
    def _search_by_label_and_description(
        chunk: pd.DataFrame,
        context: MappingContext,
        hydrate_items: bool,
    ) -> ChunkSearchResult:
        merge_columns = ["__label", "__description"]
        pairs = list(
            chunk[merge_columns].dropna().itertuples(index=False, name=None)
        )
        context.ensure_qids_for_labels_and_descriptions(pairs)

        qids_found = context.item_searcher.find_qids_by_labels_and_descriptions(
            pairs,
            language=context.language,
        )

        found_records: list[dict[str, str]] = []
        qids_to_hydrate: list[str] = []
        for (label, description), qid in qids_found.items():
            if qid:
                found_records.append(
                    {
                        "__label": label,
                        "__description": description,
                        "__qid": qid,
                    }
                )
                qids_to_hydrate.append(qid)

        if hydrate_items and qids_to_hydrate:
            ItemSearchService._cache_items_for_qids(
                list(dict.fromkeys(qids_to_hydrate)),
                context,
            )

        if found_records:
            return ChunkSearchResult(
                found=pd.DataFrame(found_records),
                merge_columns=merge_columns,
            )
        return ChunkSearchResult(
            found=pd.DataFrame(columns=["__label", "__description", "__qid"]),
            merge_columns=merge_columns,
        )

    @staticmethod
    def _search_by_label_and_snak(
        chunk: pd.DataFrame,
        context: MappingContext,
        property_id: str | None,
        datatype: str | None,
        allow_ambiguous: bool,
        hydrate_items: bool,
    ) -> ChunkSearchResult:
        merge_columns = ["__label", "__snak_value"]
        keys = list(
            chunk[merge_columns].dropna().itertuples(index=False, name=None)
        )
        context.ensure_qids_for_snaks(
            keys,
            property_id,
            datatype,
            allow_ambiguous=allow_ambiguous,
        )
        qids_found = context.get_qids_for_snaks_from_cache(
            keys,
            property_id,
            datatype,
        )

        found_records: list[dict[str, str]] = []
        qids_to_hydrate: list[str] = []
        for (label, snak_value), qid in qids_found.items():
            if qid:
                found_records.append(
                    {
                        "__label": label,
                        "__snak_value": snak_value,
                        "__qid": qid,
                    }
                )
                qids_to_hydrate.append(qid)

        if hydrate_items and qids_to_hydrate:
            ItemSearchService._cache_items_for_qids(
                list(dict.fromkeys(qids_to_hydrate)),
                context,
            )

        if found_records:
            return ChunkSearchResult(
                found=pd.DataFrame(found_records),
                merge_columns=merge_columns,
            )
        return ChunkSearchResult(
            found=pd.DataFrame(columns=["__label", "__snak_value", "__qid"]),
            merge_columns=merge_columns,
        )

    def search_items_in_chunk(
        self,
        chunk: pd.DataFrame,
        search_mode: ItemSearchMode,
        context: MappingContext,
        snak_property_id: str | None = None,
        snak_datatype: str | None = None,
        allow_ambiguous: bool = False,
        hydrate_items: bool = False,
    ) -> ChunkSearchResult:
        """Search existing items for the provided chunk and search mode."""
        if search_mode == ItemSearchMode.LABEL:
            return self._search_by_label(
                chunk,
                context,
                allow_ambiguous=allow_ambiguous,
                hydrate_items=hydrate_items,
            )
        if search_mode == ItemSearchMode.LABEL_DESCRIPTION:
            return self._search_by_label_and_description(
                chunk,
                context,
                hydrate_items=hydrate_items,
            )
        if search_mode == ItemSearchMode.LABEL_SNAK:
            return self._search_by_label_and_snak(
                chunk,
                context,
                property_id=snak_property_id,
                datatype=snak_datatype,
                allow_ambiguous=allow_ambiguous,
                hydrate_items=hydrate_items,
            )
        raise ValueError(f"Unknown search mode: {search_mode}")
