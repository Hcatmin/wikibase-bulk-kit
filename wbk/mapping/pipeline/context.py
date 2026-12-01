"""Shared context and caching utilities for the mapping pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Tuple, Dict, Any, List, Hashable, TypeVar

from RaiseWikibase.dbconnection import DBConnection
from wbk.backend.raisewikibase import RaiseWikibaseBackend

from ..models import StatementDefinition, ValueDefinition, MappingRule


def _iter_claims(schema: list[StatementDefinition] | None):
    if not schema:
        return []
    return [claim for claim in schema if getattr(claim, "property", None)]


CacheKeyT = TypeVar("CacheKeyT", bound=Hashable)


@dataclass
class PropertyInfoCache:
    """Cache for property label/id lookups and datatypes."""

    by_label: dict[str, Dict[str, str | None]] = field(default_factory=dict)


@dataclass
class SearchQidCache:
    """Cache for item lookup results by different key shapes."""

    by_label: dict[str, str] = field(default_factory=dict)
    label_miss: set[str] = field(default_factory=set)
    by_label_desc: dict[tuple[str | None, str], str] = field(default_factory=dict)
    label_desc_miss: set[tuple[str | None, str]] = field(default_factory=set)
    by_snak: dict[tuple[str | None, str, str], str] = field(default_factory=dict)
    snak_miss: set[tuple[str | None, str, str]] = field(default_factory=set)

    def clear_misses(self) -> None:
        self.label_miss.clear()
        self.label_desc_miss.clear()
        self.snak_miss.clear()


@dataclass
class ItemEntityCache:
    """Cache for hydrated item entities by QID."""

    by_qid: dict[str, dict] = field(default_factory=dict)


@dataclass
class MappingContext:
    """Holds cross-cutting collaborators for the mapping pipeline."""

    def __init__(self, language: str) -> None:
        self.language = language
        self.property_cache = PropertyInfoCache()
        self.search_qid_cache = SearchQidCache()
        self.item_entity_cache = ItemEntityCache()

        # Backward-compatible aliases while we incrementally split responsibilities.
        self.pid_cache = self.property_cache.by_label
        self.qid_cache_label = self.search_qid_cache.by_label
        self.qid_cache_label_miss = self.search_qid_cache.label_miss
        self.qid_cache_label_desc = self.search_qid_cache.by_label_desc
        self.qid_cache_label_desc_miss = self.search_qid_cache.label_desc_miss
        self.qid_cache_snak = self.search_qid_cache.by_snak
        self.qid_cache_snak_miss = self.search_qid_cache.snak_miss
        self.qid_cache_unique = self.search_qid_cache.by_snak
        self.item_cache = self.item_entity_cache.by_qid

        self.db_connection = DBConnection()
        self.item_searcher = RaiseWikibaseBackend()

    def clear_negative_qid_caches(self) -> None:
        """Clear negative lookup caches after creates (misses may become hits)."""
        self.search_qid_cache.clear_misses()

    def _collect_property_labels_from_value_spec(
        self,
        value_spec: Any,
        labels: set[str],
    ) -> None:
        """Collect property labels from ValueDefinition.snak specs recursively."""
        if isinstance(value_spec, ValueDefinition):
            if value_spec.snak and value_spec.snak.property:
                labels.add(value_spec.snak.property)
            return
        if isinstance(value_spec, list):
            for elem in value_spec:
                self._collect_property_labels_from_value_spec(elem, labels)

    def _collect_property_labels_from_statement(
        self,
        statement: StatementDefinition,
        labels: set[str],
    ) -> None:
        labels.add(statement.property)
        self._collect_property_labels_from_value_spec(statement.value, labels)

        for qualifier in _iter_claims(statement.qualifiers):
            labels.add(qualifier.property)
            self._collect_property_labels_from_value_spec(qualifier.value, labels)

        for reference in _iter_claims(statement.references):
            labels.add(reference.property)
            self._collect_property_labels_from_value_spec(reference.value, labels)

    def _collect_property_labels(self, mapping: MappingRule) -> set[str]:
        labels: set[str] = set()

        if mapping.statements:
            for statement in mapping.statements:
                self._collect_property_labels_from_statement(statement, labels)

        statement_matcher = mapping.item.snak
        if statement_matcher and statement_matcher.property:
            labels.add(statement_matcher.property)

        return labels

    def _cache_property_info_for_labels(self, labels: set[str]) -> None:
        for label in labels:
            if label in self.pid_cache:
                continue

            pid, datatype = self.db_connection.find_property_info(label)
            if not pid:
                raise ValueError(f"Property not found: {label}")
            self.pid_cache[label] = {"id": pid, "datatype": datatype}

    def ensure_properties(self, mapping: MappingRule) -> None:
        """Populate the property cache (id + datatype) using labels from statements."""
        labels = self._collect_property_labels(mapping)
        self._cache_property_info_for_labels(labels)

    @staticmethod
    def _pending_uncached_keys(
        keys: Iterable[CacheKeyT],
        hit_cache: dict[CacheKeyT, str],
        miss_cache: set[CacheKeyT],
    ) -> list[CacheKeyT]:
        pending: list[CacheKeyT] = []
        for key in dict.fromkeys(keys):
            if key in hit_cache or key in miss_cache:
                continue
            pending.append(key)
        return pending

    @staticmethod
    def _store_lookup_result(
        cache_key: CacheKeyT,
        qid: str | None,
        hit_cache: dict[CacheKeyT, str],
        miss_cache: set[CacheKeyT],
    ) -> str | None:
        if qid:
            hit_cache[cache_key] = qid
            miss_cache.discard(cache_key)
            return qid
        miss_cache.add(cache_key)
        return None

    @staticmethod
    def _cache_lookup_results(
        keys: Iterable[CacheKeyT],
        found_qids: dict[CacheKeyT, str | None],
        hit_cache: dict[CacheKeyT, str],
        miss_cache: set[CacheKeyT],
    ) -> None:
        for key in keys:
            MappingContext._store_lookup_result(
                cache_key=key,
                qid=found_qids.get(key),
                hit_cache=hit_cache,
                miss_cache=miss_cache,
            )

    @staticmethod
    def _normalize_label_desc_pair(
        label: str | None,
        description: str | None,
    ) -> tuple[str | None, str] | None:

        norm_label = MappingContext._normalize_term(label)
        norm_desc = MappingContext._normalize_term(description)

        if not norm_desc or (
            label is not None and not norm_label
        ):
            return None

        return norm_label, norm_desc

    @staticmethod
    def _normalize_snak_pair(
        label: str | None,
        value: str | None,
        property_datatype: str | None,
    ) -> tuple[str | None, str] | None:
        norm_label = MappingContext._normalize_term(label)
        norm_value = MappingContext._normalize_unique_value(value, property_datatype)
        if not norm_value or (label is not None and not norm_label):
            return None
        return norm_label, norm_value

    @staticmethod
    def _snak_cache_key(
        label: str | None,
        property_id: str,
        value: str,
    ) -> tuple[str | None, str, str]:
        return (label, property_id, value)

    def ensure_qids_for_labels(self, labels: Iterable[str]) -> None:
        """Populate qid cache for label-only wikibase-item references."""
        normalized = [label for label in (self._normalize_term(lbl) for lbl in labels) if label]
        if not normalized:
            return

        pending = self._pending_uncached_keys(
            keys=normalized,
            hit_cache=self.qid_cache_label,
            miss_cache=self.qid_cache_label_miss,
        )
        if not pending:
            return

        qids_found = self.item_searcher.find_items_by_labels_optimized(pending)
        self._cache_lookup_results(
            keys=pending,
            found_qids=qids_found,
            hit_cache=self.qid_cache_label,
            miss_cache=self.qid_cache_label_miss,
        )

    def cache_item(self, item: dict | None) -> None:
        """Store a full item entity by qid for reuse."""
        if not item:
            return
        qid = item.get("id")
        if qid:
            self.item_cache[qid] = item

    def get_item(self, qid: str | None) -> dict | None:
        """Return cached item entity."""
        if not qid:
            return None
        return self.item_cache.get(qid)

    def ensure_qids_for_unique_keys(
        self,
        keys: Iterable[Tuple[str | None, str]],
        property_id: str,
        property_datatype: str | None,
        allow_ambiguous: bool = False,
    ) -> None:
        """Populate qid cache for label + unique_key combinations."""
        self.ensure_qids_for_snaks(
            keys,
            property_id,
            property_datatype,
            allow_ambiguous=allow_ambiguous,
        )

    def ensure_qids_for_snaks(
        self,
        keys: Iterable[Tuple[str | None, str]],
        property_id: str,
        property_datatype: str | None,
        allow_ambiguous: bool = False,
    ) -> None:
        """Populate qid cache for label (optional) + snak (property-value) combinations."""
        if not property_id:
            return

        normalized_keys: list[tuple[str | None, str]] = []
        for label, value in keys:
            normalized = self._normalize_snak_pair(label, value, property_datatype)
            if normalized:
                normalized_keys.append(normalized)
        if not normalized_keys:
            return

        cache_keys = [
            self._snak_cache_key(label, property_id, value)
            for label, value in normalized_keys
        ]
        pending_cache_keys = self._pending_uncached_keys(
            keys=cache_keys,
            hit_cache=self.qid_cache_snak,
            miss_cache=self.qid_cache_snak_miss,
        )
        if not pending_cache_keys:
            return
        pending_pairs = [(label, value) for label, _, value in pending_cache_keys]

        qids_found = self.item_searcher.find_qids_by_label_and_snak(
            pending_pairs,
            property_id=property_id,
            property_datatype=property_datatype,
            language=self.language,
            allow_ambiguous=allow_ambiguous,
        )
        for label, _, value in pending_cache_keys:
            cache_key = self._snak_cache_key(label, property_id, value)
            self._store_lookup_result(
                cache_key=cache_key,
                qid=qids_found.get((label, value)),
                hit_cache=self.qid_cache_snak,
                miss_cache=self.qid_cache_snak_miss,
            )

    def get_qids_for_snaks_from_cache(
        self,
        keys: Iterable[Tuple[str | None, str]],
        property_id: str,
        property_datatype: str | None,
    ) -> dict[tuple[str | None, str], str]:
        """Return cached qids for label (optional) + snak keys using normalized values."""
        found: dict[tuple[str | None, str], str] = {}
        for label, value in keys:
            normalized = self._normalize_snak_pair(label, value, property_datatype)
            if not normalized:
                continue
            norm_label, norm_value = normalized
            cache_key = self._snak_cache_key(norm_label, property_id, norm_value)
            qid = self.qid_cache_snak.get(cache_key)
            if qid:
                found[(norm_label, norm_value)] = qid
        return found

    def ensure_qids_for_labels_and_descriptions(
        self,
        pairs: Iterable[Tuple[str | None, str]],
    ) -> None:
        """Populate qid cache for label (optional) + description combinations."""
        normalized_pairs: List[Tuple[str | None, str]] = []
        for label, desc in pairs:
            normalized = self._normalize_label_desc_pair(label, desc)
            if normalized:
                normalized_pairs.append(normalized)
        if not normalized_pairs:
            return

        pending = self._pending_uncached_keys(
            keys=normalized_pairs,
            hit_cache=self.qid_cache_label_desc,
            miss_cache=self.qid_cache_label_desc_miss,
        )
        if not pending:
            return

        qids_found = self.item_searcher.find_qids_by_labels_and_descriptions(
            pending,
            language=self.language,
        )
        self._cache_lookup_results(
            keys=pending,
            found_qids=qids_found,
            hit_cache=self.qid_cache_label_desc,
            miss_cache=self.qid_cache_label_desc_miss,
        )

    def get_property_info(self, property_label_or_id: str) -> tuple[str, str | None]:
        """Resolve property id and datatype by label or id."""
        if property_label_or_id in self.pid_cache:
            info = self.pid_cache[property_label_or_id]
            return info["id"], info.get("datatype")

        pid, datatype = self.db_connection.find_property_info(property_label_or_id)
        if pid and property_label_or_id:
            self.pid_cache[property_label_or_id] = {"id": pid, "datatype": datatype}
        return pid, datatype

    def get_property_id(self, property_label_or_id: str | None) -> str:
        """Resolve a property identifier from an id or label."""
        if not property_label_or_id:
            raise ValueError("Property label or id is required")
        pid, _ = self.get_property_info(property_label_or_id)
        if not pid:
            raise ValueError(f"Property not found: {property_label_or_id}")
        return pid

    def get_property_datatype(self, property_label_or_id: str) -> str | None:
        """Return cached property datatype."""
        _, datatype = self.get_property_info(property_label_or_id)
        return datatype

    def get_qid_by_label(self, label: str | None) -> str | None:
        """Return qid for label-only lookup (from cache only)."""
        norm = self._normalize_term(label)
        if not norm:
            return None
        return self.qid_cache_label.get(norm)

    def get_qid_by_label_and_description(
        self,
        label: str | None,
        description: str | None,
    ) -> str | None:
        """Return qid for a label (optional) + description combination."""
        cache_key = self._normalize_label_desc_pair(label, description)
        if not cache_key:
            return None

        cached = self.qid_cache_label_desc.get(cache_key)
        if cached:
            return cached
        if cache_key in self.qid_cache_label_desc_miss:
            return None

        # Fallback to on-demand lookup
        found_qids = self.item_searcher.find_qids_by_labels_and_descriptions(
            [cache_key],
            language=self.language,
        )
        return self._store_lookup_result(
            cache_key=cache_key,
            qid=found_qids.get(cache_key),
            hit_cache=self.qid_cache_label_desc,
            miss_cache=self.qid_cache_label_desc_miss,
        )

    def get_qid_by_unique_key(
        self,
        label: str | None,
        property_label_or_id: str,
        value: str | None,
    ) -> str | None:
        """Return qid for a label + unique key combination (property/value).

        Deprecated: Use get_qid_by_snak instead.
        """
        return self.get_qid_by_snak(label, property_label_or_id, value)

    def get_qid_by_snak(
        self,
        label: str | None,
        property_label_or_id: str,
        value: str | None,
    ) -> str | None:
        """Return qid for a label + snak (property/value) combination."""
        property_id, property_datatype = self.get_property_info(property_label_or_id)
        normalized = self._normalize_snak_pair(label, value, property_datatype)
        if not normalized:
            return None
        norm_label, norm_value = normalized
        cache_key = self._snak_cache_key(norm_label, property_id, norm_value)

        cached = self.qid_cache_snak.get(cache_key)
        if cached:
            return cached
        if cache_key in self.qid_cache_snak_miss:
            return None

        # Fallback to on-demand lookup
        found_qids = self.item_searcher.find_qids_by_label_and_snak(
            [(norm_label, norm_value)],
            property_id=property_id,
            property_datatype=property_datatype,
            language=self.language,
        )
        return self._store_lookup_result(
            cache_key=cache_key,
            qid=found_qids.get((norm_label, norm_value)),
            hit_cache=self.qid_cache_snak,
            miss_cache=self.qid_cache_snak_miss,
        )


    @staticmethod
    def _normalize_term(term: str | None) -> str | None:
        if term is None:
            return None
        term_str = str(term).strip()
        return term_str or None

    @staticmethod
    def _normalize_unique_value(value: Any | None, datatype: str | None) -> str | None:
        """Normalize unique key values consistently with item search."""
        def _extract_dict_value(raw_value: Any) -> Any:
            if not isinstance(raw_value, dict):
                return raw_value
            for key in ("amount", "value", "text", "id"):
                candidate = raw_value.get(key)
                if candidate:
                    return candidate
            return raw_value

        def _format_quantity(raw_value: Any) -> str:
            value_to_cast = str(raw_value).removeprefix("+")
            try:
                numeric = float(value_to_cast)
            except Exception:
                return value_to_cast
            if numeric.is_integer():
                return str(int(numeric))
            return str(numeric)

        if value is None:
            return None

        normalized = _extract_dict_value(value)
        normalized_str = (
            _format_quantity(normalized)
            if datatype == "quantity"
            else str(normalized)
        )
        normalized_str = normalized_str.strip()
        return normalized_str or None
