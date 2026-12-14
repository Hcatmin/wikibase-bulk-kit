from __future__ import annotations

import copy
import json
import hashlib
from contextlib import contextmanager
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from RaiseWikibase.datamodel import entity, label, description
from RaiseWikibase.dbconnection import DBConnection
from RaiseWikibase.raiser import batch

from wbk.backend.interface import BackendStrategy
from wbk.schema.models import ItemSchema, PropertySchema


def _decode_text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


class RaiseWikibaseBackend(BackendStrategy):
    """Backend strategy using RaiseWikibase for optimized bulk operations."""

    def __init__(self):
        self._failed_snak_indexes: set[str] = set()
        

    @contextmanager
    def _db_cursor(self):
        connection = DBConnection()
        cursor = connection.conn.cursor()
        try:
            yield cursor
        finally:
            try:
                cursor.close()
            except Exception:
                pass
            connection.conn.close()

    @staticmethod
    def _normalize_label(value: Any) -> Optional[str]:
        if value is None:
            return None
        text = str(value).strip()
        if not text:
            return None
        lower = text.lower()
        if lower in {"nan", "none"}:
            return None
        return text

    def _normalize_unique_value(
        self,
        value: Any | None,
        property_datatype: Optional[str] = None,
    ) -> Optional[str]:
        if value is None:
            return None

        normalized: Any = value
        if isinstance(normalized, dict):
            normalized = (
                normalized.get("amount")
                or normalized.get("value")
                or normalized.get("text")
                or normalized.get("id")
                or normalized
            )

        if property_datatype == "quantity":
            try:
                if isinstance(normalized, str) and normalized.startswith("+"):
                    normalized = normalized[1:]
                numeric = float(str(normalized))
                normalized = str(int(numeric)) if numeric.is_integer() else str(numeric)
            except Exception:
                normalized = str(normalized)
        else:
            normalized = str(normalized)

        normalized = normalized.strip()
        return normalized or None

    def _extract_claim_values(
        self,
        item_json: dict,
        property_id: str,
        property_datatype: Optional[str],
    ) -> List[str]:
        claims = item_json.get("claims") or {}
        if property_id not in claims:
            return []
        values: List[str] = []
        for claim_obj in claims.get(property_id, []):
            mainsnak = claim_obj.get("mainsnak", {})
            datavalue = mainsnak.get("datavalue", {})
            raw_value = datavalue.get("value")
            normalized = self._normalize_unique_value(raw_value, property_datatype)
            if normalized is not None:
                values.append(normalized)
        return values

    def _create_empty_item(
        self,
        item_qid: Optional[str],
        item_label: str,
        language: str,
    ) -> dict:
        empty_item = entity(
            labels=label(language, item_label),
            aliases={},
            descriptions={},
            claims={},
            etype="item",
        )
        if item_qid:
            empty_item["id"] = item_qid
        return empty_item

    def _build_item_entity_from_json(
        self,
        qid: str,
        item_json: dict[str, Any] | None,
        language: str,
        fallback_label: Optional[str] = None,
    ) -> dict:
        label_for_empty = fallback_label or qid
        if item_json:
            claims = item_json.get("claims", {}) or {}
            labels_dict = item_json.get("labels", {}) or {}
            descriptions_dict = item_json.get("descriptions", {}) or {}
            item_entity = entity(
                labels=labels_dict,
                aliases={},
                descriptions=descriptions_dict,
                claims=claims,
                etype="item",
            )
            item_entity["id"] = qid
            return item_entity
        return self._create_empty_item(qid, label_for_empty, language)

    def _build_item_entity(
        self,
        qid: str,
        item_json_text: Any,
        language: str,
        fallback_label: Optional[str] = None,
    ) -> dict:
        label_for_empty = fallback_label or qid
        if item_json_text:
            try:
                if isinstance(item_json_text, bytes):
                    item_json_text = item_json_text.decode("utf-8")
                item_json = json.loads(item_json_text)
                return self._build_item_entity_from_json(
                    qid,
                    item_json,
                    language,
                    fallback_label=label_for_empty,
                )
            except Exception as exc:
                print(f"Warning: Could not parse item JSON for {qid}: {exc}")

        return self._create_empty_item(qid, label_for_empty, language)

    def find_property_by_label(self, label: str, language: str) -> Optional[str]:
        # Not implemented efficiently yet, fallback or TODO
        return None

    def find_item_by_label(self, label: str, language: str) -> Optional[str]:
        return self.get_qid_by_label(label)

    def find_item_by_label_and_description(
        self, label: str, description: str, language: str
    ) -> Optional[str]:
        return self.get_qid_by_label_and_description(label, description)

    def find_item_by_expression(self, expression: str, language: str) -> Optional[str]:
        # TODO: Implement expression parsing and search
        return None

    def create_property(self, property_schema: PropertySchema, language: str) -> Optional[str]:
        # Not supported by RaiseWikibase batch efficiently for single prop?
        return None

    def update_property(self, property_schema: PropertySchema, language: str) -> bool:
        return False

    def create_item(self, item_schema: ItemSchema, language: str) -> Optional[str]:
        item_dict = entity(
            labels=label(language, item_schema.label),
            descriptions=description(language, item_schema.description)
            if item_schema.description
            else {},
            etype="item",
        )
        results = batch(content_model="wikibase-item", texts=[item_dict], new=True)
        if results and len(results) > 0:
            return results[0].get("id")
        return None

    def update_item(self, item_schema: ItemSchema, language: str) -> bool:
        if not item_schema.id:
            return False

        item_dict = entity(
            labels=label(language, item_schema.label),
            descriptions=description(language, item_schema.description)
            if item_schema.description
            else {},
            etype="item",
        )
        item_dict["id"] = item_schema.id

        results = batch(content_model="wikibase-item", texts=[item_dict], new=False)
        return bool(results)

    def find_qids(self, keys: List[dict], language: str) -> dict:
        """Bulk find QIDs from key dictionaries (label/description/unique_key)."""
        idx_to_qid: Dict[int, Optional[str]] = {}
        label_desc_pairs: List[Tuple[str, str]] = []
        label_only: List[str] = []
        pair_indices: Dict[Tuple[str, str], List[int]] = {}

        for i, key in enumerate(keys):
            label_value = key.get("label")
            if label_value is None:
                idx_to_qid[i] = None
                continue
            label_norm = self._normalize_label(label_value)
            if not label_norm:
                idx_to_qid[i] = None
                continue

            desc_value = key.get("description")
            if desc_value:
                desc_norm = self._normalize_label(desc_value)
                if desc_norm:
                    pair = (label_norm, desc_norm)
                    label_desc_pairs.append(pair)
                    pair_indices.setdefault(pair, []).append(i)
                    continue
            label_only.append(label_norm)
            pair_indices.setdefault((label_norm, None), []).append(i)

        if label_desc_pairs:
            found_pairs = self._find_qids_by_label_and_description(label_desc_pairs, language=language)
            for pair, qid in found_pairs.items():
                for idx in pair_indices.get(pair, []):
                    idx_to_qid[idx] = qid

        if label_only:
            found_labels = self.find_items_by_labels_optimized(label_only)
            for label, qid in found_labels.items():
                for idx in pair_indices.get((label, None), []):
                    idx_to_qid[idx] = qid

        return idx_to_qid
        
    def _fetch_items_by_property(
        self,
        cursor,
        property_id: str,
    ):
        """Fetch current item JSON for items containing the specified property.

        This scans entity content rather than using an indexed WDQS lookup.
        """
        query = """
            SELECT
                p.page_title,
                t.old_text
            FROM page AS p
            JOIN slots AS s
                ON s.slot_revision_id = p.page_latest
            JOIN content AS c
                ON c.content_id = s.slot_content_id
            JOIN text AS t
                ON c.content_address = CONCAT('tt:', t.old_id)
            WHERE p.page_namespace IN (0, 120)
              AND p.page_title REGEXP '^Q[0-9]+$'
              AND JSON_VALID(t.old_text)
              AND JSON_CONTAINS_PATH(
                  t.old_text, 'one', %s
              )
        """

        cursor.execute(
            query,
            [f'$.claims."{property_id}"']
        )

        return [
            (None, _decode_text(qid), item_json)
            for qid, item_json in cursor.fetchall()
        ]

    def create_items(self, items: List[dict], language: str) -> List[str]:
        if not items:
            return []

        created_items = batch(content_model="wikibase-item", texts=items, new=True)
        return [item.get("id") for item in created_items]

    def update_items(self, items: List[dict], language: str) -> List[bool]:
        if not items:
            return []

        updated_items = batch(content_model="wikibase-item", texts=items, new=False)
        return [True] * len(updated_items)

    def get_qid_by_label(self, label: str) -> Optional[str]:
        label_norm = self._normalize_label(label)
        if not label_norm:
            return None
        with self._db_cursor() as cursor:
            return self._select_qid_by_label(cursor, label_norm)

    def get_qid_by_label_and_description(
        self,
        label: str,
        description: str,
    ) -> Optional[str]:
        label_norm = self._normalize_label(label)
        desc_norm = self._normalize_label(description)
        if not label_norm or not desc_norm:
            return None
        with self._db_cursor() as cursor:
            return self._select_qid_by_label_and_description(
                cursor,
                label_norm,
                desc_norm,
            )

    def get_item_by_label(
        self,
        label: str,
        language: str = "en",
    ) -> Optional[dict]:
        qid = self.get_qid_by_label(label)
        if not qid:
            return None
        return self._load_item_by_qid(qid, language)

    def get_item_by_label_and_description(
        self,
        label: str,
        description: str,
        language: str = "en",
    ) -> Optional[dict]:
        qid = self.get_qid_by_label_and_description(label, description)
        if not qid:
            return None
        return self._load_item_by_qid(qid, language)

    def get_qid_by_label_and_claims(
        self,
        label: str,
        claim_filters: Dict[str, str],
        language: str = "en",
    ) -> Optional[str]:
        """
        Resolve a QID by label plus a set of literal property/value matches.
        claim_filters keys are property ids (e.g., 'P123'), values are literals.
        """
        if not claim_filters:
            return self.get_qid_by_label(label)

        qid = self.get_qid_by_label(label)
        if not qid:
            return None

        item = self._load_item_by_qid(qid, language)
        if not item:
            return None

        claims = item.get("claims", {})
        for pid, expected in claim_filters.items():
            values = self._extract_claim_values(
                {"claims": {pid: claims.get(pid, [])}},
                pid,
                None,
            )
            normalized_expected = self._normalize_unique_value(expected, None)
            if normalized_expected is None or normalized_expected not in values:
                return None
        return qid

    def _bulk_find_items_db(
        self,
        cursor: Any,
        labels: List[str],
    ) -> Dict[str, Optional[str]]:
        if not labels:
            return {}

        placeholders = ",".join(["%s"] * len(labels))
        query = f"""
        SELECT wbx_text as text, wbit_item_id as id 
        FROM wbt_item_terms 
        LEFT JOIN wbt_term_in_lang ON wbit_term_in_lang_id = wbtl_id 
        LEFT JOIN wbt_text_in_lang ON wbtl_text_in_lang_id = wbxl_id 
        LEFT JOIN wbt_text ON wbxl_text_id = wbx_id 
        WHERE wbtl_type_id = 1 AND wbx_text IN ({placeholders})
        """

        try:
            cursor.execute(query, labels)
            rows = cursor.fetchall()
        except Exception as exc:
            print(f"Error in bulk search: {exc}")
            return {}

        results: Dict[str, Optional[str]] = {}
        for text, item_id in rows:
            label_text = _decode_text(text)
            results[label_text] = f"Q{item_id}"
        return results

    def _bulk_find_label_qid_rows_db(
        self,
        cursor: Any,
        labels: List[str],
    ) -> List[Tuple[str, str]]:
        """Return all (label, qid) matches for the given labels.

        Unlike `_bulk_find_items_db`, this preserves multiple QIDs for the same label,
        which is needed for ambiguity checks and snak-based filtering.
        """
        if not labels:
            return []

        placeholders = ",".join(["%s"] * len(labels))
        query = f"""
        SELECT wbx_text as text, CONCAT('Q', wbit_item_id) as qid
        FROM wbt_item_terms
        INNER JOIN wbt_term_in_lang ON wbit_term_in_lang_id = wbtl_id
        INNER JOIN wbt_text_in_lang ON wbtl_text_in_lang_id = wbxl_id
        INNER JOIN wbt_text ON wbxl_text_id = wbx_id
        WHERE wbtl_type_id = 1 AND wbx_text IN ({placeholders})
        """
        try:
            cursor.execute(query, labels)
            rows = cursor.fetchall()
        except Exception as exc:
            print(f"Error fetching label/qid rows: {exc}")
            return []

        return [
            (_decode_text(label_text), _decode_text(qid_text))
            for label_text, qid_text in rows
        ]

    def _select_qid_by_label(self, cursor: Any, label: str) -> Optional[str]:
        query = """
        SELECT wbit_item_id 
        FROM wbt_item_terms 
        LEFT JOIN wbt_term_in_lang ON wbit_term_in_lang_id = wbtl_id 
        LEFT JOIN wbt_text_in_lang ON wbtl_text_in_lang_id = wbxl_id 
        LEFT JOIN wbt_text ON wbxl_text_id = wbx_id 
        WHERE wbtl_type_id = 1 AND wbx_text = %s
        LIMIT 1
        """
        try:
            cursor.execute(query, [label])
            row = cursor.fetchone()
            if row:
                return f"Q{row[0]}"
        except Exception as exc:
            print(f"Error selecting qid by label: {exc}")
        return None

    def _select_qid_by_label_and_description(
        self,
        cursor: Any,
        label: str,
        description: str,
    ) -> Optional[str]:
        query = """
        SELECT label_terms.wbit_item_id
        FROM wbt_item_terms AS label_terms
        INNER JOIN wbt_term_in_lang AS label_lang
            ON label_terms.wbit_term_in_lang_id = label_lang.wbtl_id
        INNER JOIN wbt_text_in_lang AS label_text_lang
            ON label_lang.wbtl_text_in_lang_id = label_text_lang.wbxl_id
        INNER JOIN wbt_text AS labels
            ON label_text_lang.wbxl_text_id = labels.wbx_id
        INNER JOIN wbt_item_terms AS desc_terms
            ON desc_terms.wbit_item_id = label_terms.wbit_item_id
        INNER JOIN wbt_term_in_lang AS desc_lang
            ON desc_terms.wbit_term_in_lang_id = desc_lang.wbtl_id
        INNER JOIN wbt_text_in_lang AS desc_text_lang
            ON desc_lang.wbtl_text_in_lang_id = desc_text_lang.wbxl_id
        INNER JOIN wbt_text AS descriptions
            ON desc_text_lang.wbxl_text_id = descriptions.wbx_id
        WHERE label_lang.wbtl_type_id = 1
          AND desc_lang.wbtl_type_id = 2
          AND labels.wbx_text = %s
          AND descriptions.wbx_text = %s
        LIMIT 1
        """
        try:
            cursor.execute(query, [label, description])
            row = cursor.fetchone()
            if row:
                return f"Q{row[0]}"
        except Exception as exc:
            print(f"Error selecting qid by label/description: {exc}")
        return None

    def find_items_by_labels_optimized(
        self,
        labels: List[str],
    ) -> Dict[str, Optional[str]]:
        if not labels:
            return {}

        normalized = [
            self._normalize_label(label) for label in labels if self._normalize_label(label)
        ]
        if not normalized:
            return {}

        normalized = list(dict.fromkeys(normalized))
        with self._db_cursor() as cursor:
            return self._bulk_find_items_db(cursor, normalized)

    def _bulk_fetch_item_json_by_qid_db(
        self,
        cursor: Any,
        qids: List[str],
    ) -> Dict[str, Any]:
        """Fetch raw item JSON text by QID using indexed page title lookup."""
        if not qids:
            return {}

        placeholders = ",".join(["%s"] * len(qids))
        query = f"""
            SELECT
                p.page_title AS qid,
                t.old_text AS item_json
            FROM page AS p
            JOIN slots AS s
                ON s.slot_revision_id = p.page_latest
            JOIN content AS c
                ON c.content_id = s.slot_content_id
            JOIN text AS t
                ON c.content_address = CONCAT('tt:', t.old_id)
            WHERE p.page_namespace IN (0, 120)
              AND p.page_title IN ({placeholders})
        """

        try:
            cursor.execute(query, qids)
            results = cursor.fetchall()
        except Exception as exc:
            print(f"Error fetching item JSON by QID: {exc}")
            return {}

        json_by_qid: Dict[str, Any] = {}
        for qid_text, item_json_text in results:
            qid = _decode_text(qid_text)
            json_by_qid[qid] = item_json_text
        return json_by_qid

    def _fetch_items_with_data(
        self,
        cursor: Any,
        labels: List[str],
        language: str = "en",
    ) -> List[Tuple[str, Optional[str], Any]]:
        """Fetch (label, qid, item_json) without the casted page join.

        Step 1 resolves labels -> qids using indexed term tables.
        Step 2 loads JSON by qid via page.page_title IN (...), which uses the page index.
        """
        if not labels:
            return []

        normalized = [
            self._normalize_label(lbl) for lbl in labels if self._normalize_label(lbl)
        ]
        if not normalized:
            return []

        normalized = list(dict.fromkeys(normalized))
        label_qid_rows = self._bulk_find_label_qid_rows_db(cursor, normalized)
        if not label_qid_rows:
            return []

        qids = list(dict.fromkeys(qid for _, qid in label_qid_rows if qid))
        item_json_by_qid = self._bulk_fetch_item_json_by_qid_db(cursor, qids)

        rows: List[Tuple[str, Optional[str], Any]] = []
        for label_text, item_qid in label_qid_rows:
            rows.append((label_text, item_qid, item_json_by_qid.get(item_qid)))
        return rows

    def _bulk_find_items_with_data_by_qid_db(
        self,
        cursor: Any,
        qids: List[str],
        language: str,
    ) -> Dict[str, dict]:
        if not qids:
            return {}

        items_by_qid: Dict[str, dict] = {}
        item_json_by_qid = self._bulk_fetch_item_json_by_qid_db(cursor, qids)
        for qid, item_json_text in item_json_by_qid.items():
            items_by_qid[qid] = self._build_item_entity(qid, item_json_text, language)

        return items_by_qid

    def _load_item_by_qid(self, qid: str, language: str = "en") -> Optional[dict]:
        with self._db_cursor() as cursor:
            results = self._bulk_find_items_with_data_by_qid_db(
                cursor, [qid], language=language
            )
        return results.get(qid)

    def _find_qids_by_label_and_description(
        self,
        pairs: List[Tuple[str, str]],
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[Tuple[str, str], Optional[str]]:
        """Find QIDs by label and description in a given language."""

        normalized: List[Tuple[str, str]] = []

        for label_value, description_value in pairs:
            label_norm = self._normalize_label(label_value)
            desc_norm = self._normalize_label(description_value)

            if label_norm and desc_norm:
                normalized.append((label_norm, desc_norm))

        normalized = list(dict.fromkeys(normalized))

        if not normalized:
            return {}

        placeholders = ",".join(
            ["(%s, %s)"] * len(normalized)
        )

        params: List[str] = []

        for label_text, description_text in normalized:
            params.extend([label_text, description_text])

        params.extend([language, language])

        query = f"""
            SELECT
                labels.wbx_text AS label_text,
                descriptions.wbx_text AS description_text,
                label_terms.wbit_item_id AS id
            FROM wbt_item_terms AS label_terms
            INNER JOIN wbt_term_in_lang AS label_lang
                ON label_terms.wbit_term_in_lang_id = label_lang.wbtl_id
            INNER JOIN wbt_text_in_lang AS label_text_lang
                ON label_lang.wbtl_text_in_lang_id = label_text_lang.wbxl_id
            INNER JOIN wbt_text AS labels
                ON label_text_lang.wbxl_text_id = labels.wbx_id
            INNER JOIN wbt_item_terms AS desc_terms
                ON desc_terms.wbit_item_id = label_terms.wbit_item_id
            INNER JOIN wbt_term_in_lang AS desc_lang
                ON desc_terms.wbit_term_in_lang_id = desc_lang.wbtl_id
            INNER JOIN wbt_text_in_lang AS desc_text_lang
                ON desc_lang.wbtl_text_in_lang_id = desc_text_lang.wbxl_id
            INNER JOIN wbt_text AS descriptions
                ON desc_text_lang.wbxl_text_id = descriptions.wbx_id
            WHERE label_lang.wbtl_type_id = 1
              AND desc_lang.wbtl_type_id = 2
              AND (labels.wbx_text, descriptions.wbx_text)
                  IN ({placeholders})
              AND label_text_lang.wbxl_language = %s
              AND desc_text_lang.wbxl_language = %s
        """

        with self._db_cursor() as cursor:
            cursor.execute(query, params)
            rows = cursor.fetchall()

        matches: Dict[Tuple[str, str], set[str]] = {}

        for label_text, description_text, item_id in rows:
            key = (
                _decode_text(label_text),
                _decode_text(description_text),
            )

            matches.setdefault(key, set()).add(f"Q{item_id}")

        results: Dict[Tuple[str, str], Optional[str]] = {}

        for pair in normalized:
            qids = sorted(matches.get(pair, set()))

            if len(qids) > 1 and not allow_ambiguous:
                raise ValueError(
                    f"Ambiguous match: Multiple items ({qids}) "
                    f"have label '{pair[0]}' and "
                    f"description '{pair[1]}'"
                )

            results[pair] = qids[0] if qids else None

        return results
        
    def _find_qids_by_description(
        self,
        descriptions: List[str],
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[str, Optional[str]]:
        if not descriptions:
            return {}

        descriptions = list(dict.fromkeys(descriptions))
        placeholders = ",".join(["%s"] * len(descriptions))

        query = f"""
                SELECT
                    t.wbx_text,
                    CONCAT('Q', it.wbit_item_id)
                FROM wbt_text AS t
                JOIN wbt_text_in_lang AS tl
                    ON tl.wbxl_text_id = t.wbx_id
                JOIN wbt_term_in_lang AS term
                    ON term.wbtl_text_in_lang_id = tl.wbxl_id
                JOIN wbt_item_terms AS it
                    ON it.wbit_term_in_lang_id = term.wbtl_id
                WHERE t.wbx_text IN ({placeholders})
                  AND tl.wbxl_language = %s
                  AND term.wbtl_type_id = 2
        """

        with self._db_cursor() as cursor:
            cursor.execute(query, [*descriptions, language])
            rows = cursor.fetchall()

        matches: Dict[str, set[str]] = {}

        for desc, qid in rows:
            matches.setdefault(
                _decode_text(desc), set()
            ).add(_decode_text(qid))

        results: Dict[str, Optional[str]] = {}

        for desc in descriptions:
            qids = sorted(matches.get(desc, set()))

            if len(qids) > 1 and not allow_ambiguous:
                raise ValueError(
                    f"Ambiguous match: Multiple items ({qids}) "
                    f"have description '{desc}'"
                )

            results[desc] = qids[0] if qids else None

        return results

    def find_items_by_qids(
        self,
        qids: List[Any],
        language: str = "en",
    ) -> Dict[str, dict]:
        if not qids:
            return {}

        normalized: List[str] = []
        for qid in qids:
            if pd.isna(qid) or qid is None:
                continue
            qid_str = str(qid).strip()
            if not qid_str:
                continue
            if not qid_str.upper().startswith("Q"):
                qid_str = f"Q{qid_str}"
            else:
                qid_str = f"Q{qid_str[1:]}" if qid_str.startswith("q") else qid_str
            normalized.append(qid_str)

        normalized = list(dict.fromkeys(normalized))
        if not normalized:
            return {}

        items_by_qid: Dict[str, dict] = {}
        with self._db_cursor() as cursor:
            items_by_qid.update(
                self._bulk_find_items_with_data_by_qid_db(
                    cursor, normalized, language=language
                )
            )

        for qid in normalized:
            if qid not in items_by_qid:
                items_by_qid[qid] = self._create_empty_item(qid, qid, language)

        return items_by_qid

    def find_qids_by_labels(
        self,
        labels: List[str],
        allow_ambiguous: bool = False,
    ) -> Dict[str, Optional[str]]:
        """Find QIDs by label without loading item JSON."""
        if not labels:
            return {}

        normalized = [
            self._normalize_label(lbl) for lbl in labels
            if self._normalize_label(lbl)
        ]
        if not normalized:
            return {}

        normalized = list(dict.fromkeys(normalized))
        with self._db_cursor() as cursor:
            rows = self._bulk_find_label_qid_rows_db(
                cursor, normalized
            )

        qids_by_label: Dict[str, List[str]] = {}
        for label_text, item_qid in rows:
            if item_qid:
                qids_by_label.setdefault(label_text, []).append(item_qid)

        results: Dict[str, Optional[str]] = {}
        for label in normalized:
            qids = qids_by_label.get(label, [])
            if len(qids) > 1 and not allow_ambiguous:
                raise ValueError(
                    f"Ambiguous match: Multiple items ({qids}) have the label "
                    f"'{label}'. Use description or statement to disambiguate."
                )
            results[label] = qids[0] if qids else None
        return results

    def find_qids_by_labels_and_descriptions(
        self,
        pairs: List[Tuple[Optional[str], str]],
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[Tuple[Optional[str], str], Optional[str]]:

        labelled_pairs: List[Tuple[str, str]] = []
        descriptions: List[str] = []

        for label, desc in pairs:
            norm_label = self._normalize_label(label)
            norm_desc = self._normalize_label(desc)

            if not norm_desc:
                continue

            if label is None:
                descriptions.append(norm_desc)
            elif norm_label is not None:
                labelled_pairs.append((norm_label, norm_desc))

        results: Dict[
            Tuple[Optional[str], str], Optional[str]
        ] = {}

        if labelled_pairs:
            results.update(
                self._find_qids_by_label_and_description(
                    labelled_pairs,
                    language=language,
                    allow_ambiguous=allow_ambiguous,
                )
            )

        if descriptions:
            found = self._find_qids_by_description(
                descriptions,
                language=language,
                allow_ambiguous=allow_ambiguous,
            )

            results.update({
                (None, desc): qid
                for desc, qid in found.items()
            })

        return results

    def _find_matches_by_snak(
        self,
        keys: List[Tuple[Optional[str], Optional[str]]],
        property_id: str,
        property_datatype: Optional[str] = None,
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[Tuple[Optional[str], str], Tuple[str, dict]]:
        """Resolve snaks, optionally constrained by a label.

        Return normalized lookup keys mapped to (QID, parsed item JSON).
        Unmatched keys are omitted. Only None denotes an omitted label.
        """
        lookup: Dict[Optional[str], set[str]] = {}
        for label, value in keys:
            norm_label = self._normalize_label(label)
            norm_value = self._normalize_unique_value(value, property_datatype)
            if norm_value is not None and (
                label is None or norm_label is not None
            ):
                lookup.setdefault(norm_label, set()).add(norm_value)

        if not lookup:
            return {}

        labels = [label for label in lookup if label is not None]
        with self._db_cursor() as cursor:
            rows = self._fetch_items_with_data(cursor, labels, language=language)
            if None in lookup:
                rows.extend(
                    self._fetch_items_by_snak(
                        cursor,
                        property_id,
                        property_datatype,
                        lookup[None],
                    )
                )

        # Index matches by QID to avoid counting duplicate rows as ambiguity.
        matches: Dict[Tuple[Optional[str], str], Dict[str, dict]] = {}
        for label_text, qid, raw_json in rows:
            if not qid or not raw_json:
                continue
            try:
                item_json = json.loads(raw_json)
                if not isinstance(item_json, dict):
                    continue
                claim_values = self._extract_claim_values(
                    item_json, property_id, property_datatype
                )
            except (ValueError, TypeError, AttributeError) as exc:
                print(f"Warning: Could not parse item JSON for {qid}: {exc}")
                continue

            for value in lookup.get(label_text, set()).intersection(claim_values):
                matches.setdefault((label_text, value), {})[qid] = item_json

        results: Dict[Tuple[Optional[str], str], Tuple[str, dict]] = {}
        for key, candidates in matches.items():
            qids = sorted(candidates)
            if len(qids) > 1 and not allow_ambiguous:
                raise ValueError(
                    f"Ambiguous match: {qids} for label '{key[0]}' "
                    f"and snak {property_id}='{key[1]}'"
                )
            qid = qids[0]
            results[key] = (qid, candidates[qid])
        return results

    def find_qids_by_label_and_snak(
        self,
        keys: List[Tuple[Optional[str], Optional[str]]],
        property_id: str,
        property_datatype: Optional[str] = None,
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[Tuple[Optional[str], str], Optional[str]]:
        """Find QIDs by snak, optionally constrained by a label."""
        matches = self._find_matches_by_snak(
            keys, property_id, property_datatype, language, allow_ambiguous
        )
        return {key: qid for key, (qid, _) in matches.items()}

    def find_items_by_label_and_snak(
        self,
        keys: List[Tuple[Optional[str], Optional[str]]],
        property_id: str,
        property_datatype: Optional[str] = None,
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[Tuple[Optional[str], str], Optional[dict]]:
        """Find item entities by snak, optionally constrained by a label."""
        matches = self._find_matches_by_snak(
            keys, property_id, property_datatype, language, allow_ambiguous
        )
        return {
            key: copy.deepcopy(self._build_item_entity_from_json(
                qid, item_json, language, fallback_label=key[0]
            ))
            for key, (qid, item_json) in matches.items()
        }

    def find_items_by_labels(
        self,
        labels: List[str],
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[str, Optional[dict]]:
        """Find items by label only.

        Args:
            labels: List of labels to search for.
            language: Language code for fallback labels.
            allow_ambiguous: If True, return the first match when multiple items
                share the same label instead of raising.

        Returns:
            Dict mapping label -> item entity or None.

        Raises:
            ValueError: If any label matches multiple items (ambiguity).
        """
        if not labels:
            return {}

        normalized = [
            self._normalize_label(lbl) for lbl in labels
            if self._normalize_label(lbl)
        ]
        if not normalized:
            return {}

        normalized = list(dict.fromkeys(normalized))
        with self._db_cursor() as cursor:
            # First get all label -> qid matches using indexed term tables only.
            rows = self._bulk_find_label_qid_rows_db(
                cursor, normalized
            )

            # Group items by label for ambiguity handling before loading JSON blobs.
            qids_by_label: Dict[str, List[str]] = {}
            for label_text, item_qid in rows:
                if item_qid:
                    qids_by_label.setdefault(label_text, []).append(item_qid)

            selected_qids: List[str] = []
            selected_qid_by_label: Dict[str, str] = {}
            for label in normalized:
                items = qids_by_label.get(label, [])
                if len(items) > 1 and not allow_ambiguous:
                    raise ValueError(
                        f"Ambiguous match: Multiple items ({items}) have the label "
                        f"'{label}'. Use description or statement to disambiguate."
                    )
                if items:
                    chosen_qid = items[0]
                    selected_qid_by_label[label] = chosen_qid
                    selected_qids.append(chosen_qid)

            items_by_qid = self._bulk_find_items_with_data_by_qid_db(
                cursor,
                list(dict.fromkeys(selected_qids)),
                language,
            )

        # Check for ambiguity and build results
        results: Dict[str, Optional[dict]] = {}
        for label in normalized:
            qid = selected_qid_by_label.get(label)
            if not qid:
                results[label] = None
                continue
            item = items_by_qid.get(qid)
            results[label] = item or self._create_empty_item(qid, label, language)

        return results

    def find_items_by_labels_and_descriptions(
        self,
        pairs: List[Tuple[Optional[str], str]],
        language: str = "en",
        allow_ambiguous: bool = False,
    ) -> Dict[Tuple[Optional[str], str], Optional[dict]]:
        """Find items by description, optionally constrained by a label."""

        qid_results = self.find_qids_by_labels_and_descriptions(
            pairs,
            language=language,
            allow_ambiguous=allow_ambiguous,
        )

        qids_to_load = list({
            qid for qid in qid_results.values() if qid
        })

        items_by_qid: Dict[str, dict] = {}

        if qids_to_load:
            with self._db_cursor() as cursor:
                items_by_qid = self._bulk_find_items_with_data_by_qid_db(
                    cursor, qids_to_load, language
                )

        return {
            pair: copy.deepcopy(items_by_qid.get(qid))
            for pair, qid in qid_results.items()
        }
        
    def _ensure_snak_index(
        self,
        cursor,
        property_id: str,
    ) -> bool:
        if property_id in self._failed_snak_indexes:
            return False

        if (
            not property_id.startswith("P")
            or not property_id[1:].isdigit()
        ):
            return False

        column = f"wbk_snak_{property_id.lower()}"
        index = f"wbk_idx_snak_{property_id.lower()}"

        try:
            cursor.execute(
                """
                SELECT 1
                FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = 'text'
                  AND INDEX_NAME = %s
                  AND COLUMN_NAME = %s
                  AND SEQ_IN_INDEX = 1
                """,
                (index, column),
            )

            if cursor.fetchone():
                return True

            print(
                f"Creating snak index for {property_id}. "
                "This may take some time and only works "
                "for single-valued properties...",
                flush=True,
            )

            cursor.execute(f"""
                    ALTER TABLE text
                    ADD COLUMN IF NOT EXISTS {column} BINARY(32)
                    GENERATED ALWAYS AS (
                        CASE
                            WHEN JSON_VALID(old_text) THEN
                                UNHEX(SHA2(
                                    TRIM(JSON_UNQUOTE(JSON_EXTRACT(
                                        old_text,
                                        '$.claims.{property_id}[0].mainsnak.datavalue.value'
                                    ))),
                                    256
                                ))
                            ELSE NULL
                        END
                    ) VIRTUAL,
                    ADD INDEX IF NOT EXISTS {index} ({column})
            """)

            print(
                f"Snak index for {property_id} created.",
                flush=True,
            )

            return True

        except Exception as exc:
            print(
                f"Could not create or access snak index "
                f"for {property_id}: {exc}. "
                "Falling back to JSON scan.",
                flush=True,
            )
            
            self._failed_snak_indexes.add(property_id)

            return False


    def _fetch_items_by_indexed_snak(
        self,
        cursor,
        property_id: str,
        values: set[str],
    ):

        if not values:
            return []

        column = f"wbk_snak_{property_id.lower()}"

        hashes = list({
            hashlib.sha256(value.encode("utf-8")).digest()
            for value in values
        })

        placeholders = ",".join(["%s"] * len(hashes))

        query = f"""
            SELECT
                p.page_title,
                t.old_text
            FROM text AS t
            JOIN content AS c
                ON c.content_address = CONCAT('tt:', t.old_id)
            JOIN slots AS s
                ON s.slot_content_id = c.content_id
            JOIN page AS p
                ON p.page_latest = s.slot_revision_id
            WHERE t.{column} IN ({placeholders})
              AND p.page_namespace IN (0, 120)
              AND p.page_title REGEXP '^Q[0-9]+$'
        """

        cursor.execute(query, hashes)

        return [
            (None, _decode_text(qid), item_json)
            for qid, item_json in cursor.fetchall()
        ]
        
    def _fetch_items_by_snak(
        self,
        cursor,
        property_id: str,
        property_datatype: Optional[str],
        values: set[str],
    ):

        if property_datatype in {"string", "external-id"}:

            if self._ensure_snak_index(cursor, property_id):
                try:
                    return self._fetch_items_by_indexed_snak(
                        cursor,
                        property_id,
                        values,
                    )

                except Exception as exc:
                    self._failed_snak_indexes.add(property_id)
                    print(
                        f"Indexed lookup failed for "
                        f"{property_id}: {exc}. "
                        "Falling back to JSON scan.",
                        flush=True,
                    )

        return self._fetch_items_by_property(
            cursor,
            property_id,
        )