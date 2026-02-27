"""Shared context and caching utilities for the mapping pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Tuple, Dict, Any, List

from RaiseWikibase.dbconnection import DBConnection
from wbk.backend.raisewikibase import RaiseWikibaseBackend

from ..models import StatementDefinition, ValueDefinition, MappingRule


def _iter_claims(schema: list[StatementDefinition] | None):
    if not schema:
        return []
    return [claim for claim in schema if getattr(claim, "property", None)]


@dataclass
class MappingContext:
    """Holds cross-cutting collaborators for the mapping pipeline."""

    def __init__(self, language: str) -> None:
        self.language = language
        # property label -> {"id": pid, "datatype": datatype}
        self.pid_cache: dict[str, Dict[str, str | None]] = {}
        # label -> qid cache (label-only lookups)
        self.qid_cache_label: dict[str, str] = {}
        # label misses (not found)
        self.qid_cache_label_miss: set[str] = set()
        # (label, description) -> qid cache
        self.qid_cache_label_desc: dict[tuple[str, str], str] = {}
        # (label, description) misses (not found)
        self.qid_cache_label_desc_miss: set[tuple[str, str]] = set()
        # (label, property_id, snak_value) -> qid
        self.qid_cache_snak: dict[tuple[str, str, str], str] = {}
        # (label, property_id, snak_value) misses (not found)
        self.qid_cache_snak_miss: set[tuple[str, str, str]] = set()
        # Backward compatibility alias
        self.qid_cache_unique = self.qid_cache_snak
        # qid -> full item entity cache
        self.item_cache: dict[str, dict] = {}
        self.db_connection = DBConnection()
        self.item_searcher = RaiseWikibaseBackend()

    def clear_negative_qid_caches(self) -> None:
        """Clear negative lookup caches after creates (misses may become hits)."""
        self.qid_cache_label_miss.clear()
        self.qid_cache_label_desc_miss.clear()
        self.qid_cache_snak_miss.clear()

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

    def ensure_qids_for_labels(self, labels: Iterable[str]) -> None:
        """Populate qid cache for label-only wikibase-item references."""
        normalized = [self._normalize_term(lbl) for lbl in labels]
        normalized = [lbl for lbl in normalized if lbl]
        if not normalized:
            return
        pending: list[str] = []
        for label in dict.fromkeys(normalized):
            if label in self.qid_cache_label or label in self.qid_cache_label_miss:
                continue
            pending.append(label)
        if not pending:
            return

        qids_found = self.item_searcher.find_items_by_labels_optimized(pending)
        for label in pending:
            qid = qids_found.get(label)
            if qid:
                self.qid_cache_label[label] = qid
                self.qid_cache_label_miss.discard(label)
            else:
                self.qid_cache_label_miss.add(label)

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
        keys: Iterable[Tuple[str, str]],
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
        keys: Iterable[Tuple[str, str]],
        property_id: str,
        property_datatype: str | None,
        allow_ambiguous: bool = False,
    ) -> None:
        """Populate qid cache for label + snak (property-value) combinations."""
        if not property_id:
            return

        normalized_keys = []
        for label, value in keys:
            norm_label = self._normalize_term(label)
            norm_value = self._normalize_unique_value(value, property_datatype)
            if norm_label and norm_value:
                normalized_keys.append((norm_label, norm_value))
        if not normalized_keys:
            return

        pending: list[tuple[str, str]] = []
        for norm_label, norm_value in dict.fromkeys(normalized_keys):
            cache_key = (norm_label, property_id, norm_value)
            if cache_key in self.qid_cache_snak or cache_key in self.qid_cache_snak_miss:
                continue
            pending.append((norm_label, norm_value))

        if not pending:
            return

        qids_found = self.item_searcher.find_qids_by_label_and_snak(
            pending,
            property_id=property_id,
            property_datatype=property_datatype,
            language=self.language,
            allow_ambiguous=allow_ambiguous,
        )
        for label, value in pending:
            cache_key = (label, property_id, value)
            qid = qids_found.get((label, value))
            if qid:
                self.qid_cache_snak[cache_key] = qid
                self.qid_cache_snak_miss.discard(cache_key)
            else:
                self.qid_cache_snak_miss.add(cache_key)

    def get_qids_for_snaks_from_cache(
        self,
        keys: Iterable[Tuple[str, str]],
        property_id: str,
        property_datatype: str | None,
    ) -> dict[tuple[str, str], str]:
        """Return cached qids for label+snak keys using normalized values."""
        found: dict[tuple[str, str], str] = {}
        for label, value in keys:
            norm_label = self._normalize_term(label)
            norm_value = self._normalize_unique_value(value, property_datatype)
            if not norm_label or not norm_value:
                continue
            qid = self.qid_cache_snak.get((norm_label, property_id, norm_value))
            if qid:
                found[(norm_label, norm_value)] = qid
        return found

    def ensure_qids_for_labels_and_descriptions(
        self,
        pairs: Iterable[Tuple[str, str]],
    ) -> None:
        """Populate qid cache for label + description combinations."""
        normalized_pairs: List[Tuple[str, str]] = []
        for label, desc in pairs:
            norm_label = self._normalize_term(label)
            norm_desc = self._normalize_term(desc)
            if norm_label and norm_desc:
                normalized_pairs.append((norm_label, norm_desc))
        if not normalized_pairs:
            return
        pending: list[tuple[str, str]] = []
        for pair in dict.fromkeys(normalized_pairs):
            if pair in self.qid_cache_label_desc or pair in self.qid_cache_label_desc_miss:
                continue
            pending.append(pair)
        if not pending:
            return

        qids_found = self.item_searcher.find_qids_by_labels_and_descriptions(
            pending,
            language=self.language,
        )
        for label, desc in pending:
            cache_key = (label, desc)
            qid = qids_found.get(cache_key)
            if qid:
                self.qid_cache_label_desc[cache_key] = qid
                self.qid_cache_label_desc_miss.discard(cache_key)
            else:
                self.qid_cache_label_desc_miss.add(cache_key)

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
        """Return qid for a label + description combination."""
        norm_label = self._normalize_term(label)
        norm_desc = self._normalize_term(description)
        if not norm_label or not norm_desc:
            return None

        cached = self.qid_cache_label_desc.get((norm_label, norm_desc))
        if cached:
            return cached
        cache_key = (norm_label, norm_desc)
        if cache_key in self.qid_cache_label_desc_miss:
            return None

        # Fallback to on-demand lookup
        found_qids = self.item_searcher.find_qids_by_labels_and_descriptions(
            [cache_key],
            language=self.language,
        )
        qid = found_qids.get(cache_key)
        if qid:
            self.qid_cache_label_desc[cache_key] = qid
            self.qid_cache_label_desc_miss.discard(cache_key)
            return qid
        self.qid_cache_label_desc_miss.add(cache_key)
        return None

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
        norm_label = self._normalize_term(label)
        property_id, property_datatype = self.get_property_info(property_label_or_id)
        norm_value = self._normalize_unique_value(value, property_datatype)
        if not norm_label or not norm_value:
            return None

        cached = self.qid_cache_snak.get((norm_label, property_id, norm_value))
        if cached:
            return cached
        cache_key = (norm_label, property_id, norm_value)
        if cache_key in self.qid_cache_snak_miss:
            return None

        # Fallback to on-demand lookup
        found_qids = self.item_searcher.find_qids_by_label_and_snak(
            [(norm_label, norm_value)],
            property_id=property_id,
            property_datatype=property_datatype,
            language=self.language,
        )
        qid = found_qids.get((norm_label, norm_value))
        if qid:
            self.qid_cache_snak[cache_key] = qid
            self.qid_cache_snak_miss.discard(cache_key)
            return qid
        self.qid_cache_snak_miss.add(cache_key)
        return None


    @staticmethod
    def _normalize_term(term: str | None) -> str | None:
        if term is None:
            return None
        term_str = str(term).strip()
        return term_str or None

    @staticmethod
    def _normalize_unique_value(value: Any | None, datatype: str | None) -> str | None:
        """Normalize unique key values consistently with item search."""
        if value is None:
            return None

        normalized = value
        if isinstance(normalized, dict):
            normalized = (
                normalized.get("amount")
                or normalized.get("value")
                or normalized.get("text")
                or normalized.get("id")
                or normalized
            )

        if datatype == "quantity":
            try:
                if isinstance(normalized, str) and normalized.startswith("+"):
                    normalized = normalized[1:]
                numeric = float(str(normalized))
                if numeric.is_integer():
                    normalized = str(int(numeric))
                else:
                    normalized = str(numeric)
            except Exception:
                normalized = str(normalized)
        else:
            normalized = str(normalized)

        normalized = normalized.strip()
        return normalized or None
