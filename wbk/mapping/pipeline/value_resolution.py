"""Utility helpers to resolve values and infer required columns."""

from __future__ import annotations

from typing import Any, Tuple, Set
import re

import pandas as pd

from ..models import ValueSpec, ValueDefinition
from .context import MappingContext


class ValueResolver:
    """Parses `ValueSpec` structures and resolves them to concrete values."""

    def __init__(self) -> None:
        self._template_columns_cache: dict[str, list[str]] = {}

    def extract_columns(self, value_spec: ValueSpec | None) -> list[str]:
        """Return dataframe columns required to resolve a value spec."""
        if value_spec is None:
            return []

        columns = self._extract_columns(value_spec)
        return list(dict.fromkeys(columns))

    def _extract_columns(self, value_spec: ValueSpec) -> list[str]:
        if isinstance(value_spec, ValueDefinition):
            return self._extract_columns_from_value_definition(value_spec)
        if isinstance(value_spec, str):
            columns = [value_spec]
            columns.extend(self._extract_template_columns(value_spec))
            return columns
        if isinstance(value_spec, dict):
            return self._extract_columns_from_dict(value_spec)
        if isinstance(value_spec, list):
            columns: list[str] = []
            for elem in value_spec:
                columns.extend(self._extract_columns(elem))
            return columns
        return []

    def _extract_columns_from_value_definition(
        self,
        value_definition: ValueDefinition,
    ) -> list[str]:
        columns: list[str] = []
        if value_definition.label:
            columns.extend(self._extract_template_columns(value_definition.label))
            columns.append(value_definition.label)
        if value_definition.snak and value_definition.snak.value:
            columns.extend(self._extract_template_columns(value_definition.snak.value))
            columns.append(value_definition.snak.value)
        if value_definition.description:
            columns.extend(self._extract_template_columns(value_definition.description))
            columns.append(value_definition.description)
        return columns

    def _extract_columns_from_dict(self, value_spec: dict[str, Any]) -> list[str]:
        columns: list[str] = []
        column_name = value_spec.get("column") or value_spec.get("value_column")
        if column_name:
            columns.append(column_name)
        if "value" in value_spec and isinstance(value_spec["value"], str):
            columns.extend(self._extract_template_columns(value_spec["value"]))
        if "label" in value_spec and isinstance(value_spec["label"], str):
            columns.extend(self._extract_template_columns(value_spec["label"]))
        return columns

    def extract_item_lookups(
        self,
        value_spec: ValueSpec | None,
        dataframe: pd.DataFrame | None = None,
    ) -> tuple[Set[str], Set[Tuple[str | None, str, str]], Set[Tuple[str | None, str]]]:
        """
        Collect label-only and unique-key-based lookup requests for wikibase-item values.

        Returns:
            (label_only, unique_keys, label_description_keys) where:
            - label_only: set of labels to resolve by label only
            - unique_keys: set of tuples (label, unique_property_label, unique_value)
            - label_description_keys: set of (optional label, description) pairs
        """
        label_only: set[str] = set()
        unique_keys: set[tuple[str | None, str, str]] = set()
        label_description_keys: set[tuple[str | None, str]] = set()

        if value_spec is not None:
            self._extract_item_lookups_into(
                value_spec,
                dataframe,
                label_only,
                unique_keys,
                label_description_keys,
            )

        return label_only, unique_keys, label_description_keys

    def _add_labels_from_series(
        self,
        template: str | None,
        dataframe: pd.DataFrame | None,
    ) -> set[str]:
        if template is None:
            return set()
        if dataframe is not None and template in dataframe.columns:
            return set(
                dataframe[template]
                .dropna()
                .astype(str)
                .map(str.strip)
                .tolist()
            )
        return {
            value
            for value in self._resolve_series_from_template(template, dataframe)
            if value
        }

    def _extract_item_lookups_into(
        self,
        value_spec: ValueSpec,
        dataframe: pd.DataFrame | None,
        label_only: set[str],
        unique_keys: set[tuple[str | None, str, str]],
        label_description_keys: set[tuple[str | None, str]]
    ) -> None:
        if isinstance(value_spec, ValueDefinition):
            self._extract_item_lookups_from_value_definition(
                value_spec,
                dataframe,
                label_only,
                unique_keys,
                label_description_keys,
            )
            return

        if isinstance(value_spec, str):
            self._extract_item_lookups_from_string(
                value_spec,
                dataframe,
                label_only,
            )
            return

        if isinstance(value_spec, dict):
            self._extract_item_lookups_from_dict(
                value_spec,
                dataframe,
                label_only,
            )
            return

        if isinstance(value_spec, list):
            self._extract_item_lookups_from_list(
                value_spec,
                dataframe,
                label_only,
                unique_keys,
                label_description_keys,
            )

    def _extract_item_lookups_from_value_definition(
        self,
        value_definition: ValueDefinition,
        dataframe: pd.DataFrame | None,
        label_only: set[str],
        unique_keys: set[tuple[str | None, str, str]],
        label_description_keys: set[tuple[str | None, str]]
    ) -> None:
        if value_definition.description is not None:
            label_description_keys.update(
                self._extract_label_description_pairs(
                    value_definition,
                    dataframe,
                )
            )
            return
        labels: set[str | None] = set(self._add_labels_from_series(value_definition.label, dataframe))
        if not value_definition.snak:
            label_only.update(label for label in labels if label)
            return

        values = self._resolve_series_from_template(
            value_definition.snak.value,
            dataframe,
        )
        
        if value_definition.label is None:
            labels = {None}
        
        for label in labels:
            for value in values:
                if value:
                    unique_keys.add(
                        (
                            label,
                            value_definition.snak.property,
                            value,
                        )
                    )

    def _extract_label_description_pairs(
        self,
        value_definition: ValueDefinition,
        dataframe: pd.DataFrame | None,
    ) -> set[tuple[str | None, str]]:

        pairs: set[tuple[str | None, str]] = set()

        label_template = value_definition.label
        desc_template = value_definition.description

        if desc_template is None:
            return pairs

        columns = set(
            self._extract_template_columns(label_template or "")
            + self._extract_template_columns(desc_template)
        )

        if dataframe is not None and dataframe.empty:
            return pairs

        if not columns or dataframe is None:
            rows = [pd.Series(dtype=object)]
        else:
            available_columns = [
                col for col in columns
                if col in dataframe.columns
            ]

            rows = (
                row
                for _, row in dataframe[available_columns]
                .drop_duplicates()
                .iterrows()
            )

        for row in rows:
            label = (
                self._render_template(label_template, row)
                if label_template is not None
                else None
            )

            desc = self._render_template(desc_template, row)

            if label_template is not None:
                if not label or not label.strip():
                    continue

            if not desc or not desc.strip():
                continue

            pairs.add((
                label.strip() if label is not None else None,
                desc.strip(),
            ))

        return pairs

    def _extract_item_lookups_from_string(
        self,
        value_spec: str,
        dataframe: pd.DataFrame | None,
        label_only: set[str],
    ) -> None:
        label_only.update(self._add_labels_from_series(value_spec, dataframe))

    def _extract_item_lookups_from_dict(
        self,
        value_spec: dict[str, Any],
        dataframe: pd.DataFrame | None,
        label_only: set[str],
    ) -> None:
        column_name = value_spec.get("column") or value_spec.get("value_column")
        if column_name:
            label_only.update(self._add_labels_from_series(column_name, dataframe))
            return
        if "label" in value_spec:
            label_only.add(str(value_spec["label"]))
            return
        if "value" in value_spec:
            label_only.add(str(value_spec["value"]))

    def _extract_item_lookups_from_list(
        self,
        value_specs: list[Any],
        dataframe: pd.DataFrame | None,
        label_only: set[str],
        unique_keys: set[tuple[str | None, str, str]],
        label_description_keys: set[tuple[str | None, str]],
    ) -> None:
        for value_spec in value_specs:
            self._extract_item_lookups_into(
                value_spec,
                dataframe,
                label_only,
                unique_keys,
                label_description_keys,
            )

    def resolve(
        self,
        value_spec: ValueSpec | None,
        row: pd.Series,
        datatype: str | None,
        context: MappingContext,
    ) -> Any | tuple:
        """Resolve a value specification using a dataframe row and context caches."""
        if value_spec is None:
            raise ValueError("No value specified")

        if isinstance(value_spec, list):
            return tuple(
                self._resolve_element(elem, row, datatype, context)
                for elem in value_spec
            )

        resolved = self._resolve_element(value_spec, row, datatype, context)
        return self._normalize_resolved_value(resolved, datatype)

    def _resolve_element(
        self,
        element: ValueSpec,
        row: pd.Series,
        datatype: str | None,
        context: MappingContext,
    ) -> Any:
        if isinstance(element, ValueDefinition):
            return self._resolve_value_definition(element, row, datatype, context)
        if isinstance(element, str):
            return self._resolve_string_spec(element, row, datatype, context)
        if isinstance(element, dict):
            return self._resolve_dict_spec(element, row, datatype, context)
        if isinstance(element, list):
            return tuple(
                self._resolve_element(sub_element, row, datatype, context)
                for sub_element in element
            )
        return element

    def _resolve_value_definition(
        self,
        value_definition: ValueDefinition,
        row: pd.Series,
        datatype: str | None,
        context: MappingContext,
    ) -> Any:
        label_value = (
            self._render_template(value_definition.label, row)
            if value_definition.label
            else None
        )
        if value_definition.label is not None and not label_value:
            return None
        if value_definition.description is not None:
            description_value = self._render_template(
                value_definition.description, row
            )

            if not description_value:
                return None

            return context.get_qid_by_label_and_description(
                label_value,
                description_value,
            )
        if value_definition.snak:
            unique_value = self._render_template(value_definition.snak.value, row)
            return context.get_qid_by_unique_key(
                label_value,
                value_definition.snak.property,
                unique_value,
            )
        return self._resolve_wikibase_item_value(label_value, datatype, context)

    def _resolve_string_spec(
        self,
        value: str,
        row: pd.Series,
        datatype: str | None,
        context: MappingContext,
    ) -> Any:
        if value in row.index:
            raw = row[value]
        elif "{" in value:
            raw = self._render_template(value, row)
        else:
            raw = value
        return self._resolve_wikibase_item_value(raw, datatype, context)

    def _resolve_dict_spec(
        self,
        value_spec: dict[str, Any],
        row: pd.Series,
        datatype: str | None,
        context: MappingContext,
    ) -> Any:
        if "column" in value_spec:
            return row.get(value_spec["column"])
        if "value" in value_spec:
            value = value_spec["value"]
            if isinstance(value, str) and "{" in value:
                return self._render_template(value, row)
            return value
        if "label" in value_spec:
            label_value = value_spec["label"]
            if isinstance(label_value, str) and "{" in label_value:
                label_value = self._render_template(label_value, row)
            return self._resolve_wikibase_item_value(label_value, datatype, context)
        raise ValueError(f"Invalid value spec dict: {value_spec}")

    @staticmethod
    def _normalize_resolved_value(
        resolved: Any,
        datatype: str | None,
    ) -> Any:
        if (
            datatype == "wikibase-item"
            and isinstance(resolved, str)
            and resolved.startswith("Q")
            and resolved[1:].isdigit()
        ):
            return resolved
        return resolved

    @staticmethod
    def _resolve_wikibase_item_value(
        value: Any,
        datatype: str | None,
        context: MappingContext,
    ) -> Any:
        if datatype != "wikibase-item":
            return value
        qid = context.get_qid_by_label(value)
        return qid or value

    def _resolve_series_from_template(
        self,
        template: str | None,
        dataframe: pd.DataFrame | None,
    ) -> set[str]:
        """Resolve a template over an entire dataframe column-wise, returning unique non-empty values."""
        if template is None:
            return set()
        columns = self._extract_template_columns(template)
        if dataframe is not None and template in dataframe.columns:
            return set(
                dataframe[template]
                .dropna()
                .astype(str)
                .map(str.strip)
                .tolist()
            )
        if not columns:
            return {template}
        if dataframe is None:
            return set()
        available_cols = [col for col in columns if col in dataframe.columns]
        if not available_cols:
            return set()
        resolved: set[str] = set()
        for _, row in dataframe[available_cols].dropna().iterrows():
            resolved_value = self._render_template(template, row)
            if resolved_value:
                resolved.add(resolved_value)
        return resolved

    @staticmethod
    def _render_template(template: str | None, row: pd.Series) -> str | None:
        if not template:
            return None
        result = template
        for column in set(re.findall(r"{(.*?)}", template)):
            replacement = ""
            if column in row:
                value = row[column]
                if isinstance(value, str):
                    replacement = value.strip()
                else:
                    try:
                        if pd.isna(value):  # type: ignore[attr-defined]
                            value = ""
                    except TypeError:
                        pass
                    replacement = "" if value is None else str(value)
            result = result.replace(f"{{{column}}}", replacement)
        return result

    def _extract_template_columns(self, template: str) -> list[str]:
        if not template or "{" not in template:
            return []
        cached = self._template_columns_cache.get(template)
        if cached is not None:
            return cached
        columns = list(dict.fromkeys(re.findall(r"{(.*?)}", template)))
        self._template_columns_cache[template] = columns
        return columns
