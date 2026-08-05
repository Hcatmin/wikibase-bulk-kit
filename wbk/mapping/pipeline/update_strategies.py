"""Update strategies and creation helpers for the mapping pipeline."""

from __future__ import annotations

import copy
from abc import ABC, abstractmethod
from typing import Type, Any, NamedTuple, Callable

import pandas as pd

from RaiseWikibase.datamodel import entity, label, description
from RaiseWikibase.raiser import batch
from RaiseWikibase.utils import is_same_claim

from ..models import MappingRule, UpdateAction, StatementDefinition, CSVFileConfig
from .context import MappingContext
from .claim_builder import ClaimBuilder
from .claim_matching import ClaimMatching


class BatchMixin:
    """Utility mixin for batching operations."""

    def _flush_items(self, items: list[dict], new: bool) -> None:
        if not items:
            return
        batch("wikibase-item", items, new=new)
        items.clear()

    def _set_labels_and_descriptions(self, item: dict, row: pd.Series, language: str) -> None:
        if (new_label_value := row.get("__new_label")) is not None:
            item["labels"][language] = {
                "language": language,
                "value": str(new_label_value)
            }
        elif (label_value := row.get("__label")) is not None:
            item["labels"][language] = {
                "language": language, 
                "value": str(label_value)
            }
        if (new_description_value := row.get("__new_description")) is not None:
            item["descriptions"][language] = {
                "language": language,
                "value": str(new_description_value)
            }
        elif (description_value := row.get("__description")) is not None:
            item["descriptions"][language] = {
                "language": language,
                "value": str(description_value)
            }
            

class CreateItemsStep(BatchMixin):
    """Handles creation of new items in chunks."""

    def __init__(self, claim_builder: ClaimBuilder | None = None) -> None:
        self.claim_builder = claim_builder or ClaimBuilder()

    def _maybe_build_snak_statement(
        self, mapping_rule: MappingRule
    ) -> StatementDefinition | None:
        """Build a statement from the item's statement matcher if not already present."""
        snak = mapping_rule.item.snak
        if not snak:
            return None
        if any(
            stmt.property == snak.property for stmt in (mapping_rule.statements or [])
        ):
            return None
        return StatementDefinition(property=snak.property, value=snak.value)

    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        if dataframe.empty:
            return

        statements = list(mapping_rule.statements or [])
        extra_snak = self._maybe_build_snak_statement(mapping_rule)
        if extra_snak:
            statements.append(extra_snak)

        items: list[dict] = []
        for _, row in dataframe.iterrows():
            item = entity(
                labels={},
                aliases={},
                descriptions={},
                claims={},
                etype="item",
            )
            self._set_labels_and_descriptions(item, row, context.language)

            self.claim_builder.apply_statements(
                item,
                row,
                statements,
                context,
            )
            items.append(item)

        self._flush_items(items, new=True)
        # Newly created items can turn prior lookup misses into hits.
        context.clear_negative_qid_caches()


class UpdateStrategy(BatchMixin, ABC):
    """Base class for update strategies."""

    ClaimMatchFn = Callable[[dict, dict], bool]
    ClaimOnMatchFn = Callable[[list[dict], int, dict, dict], None]
    ClaimApplyFn = Callable[[list[dict], dict], None]
    StatementPropertyFn = Callable[
        [pd.Series, dict[str, list[dict]], StatementDefinition, str, MappingContext],
        None,
    ]

    class RowContext(NamedTuple):
        row: pd.Series
        label: str
        unique_value: Any | None
        description_value: Any | None
        qid: str | None

    def __init__(self, claim_builder: ClaimBuilder | None = None) -> None:
        self.claim_builder = claim_builder or ClaimBuilder()
        self._working_items: dict[str, dict] = {}

    @abstractmethod
    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        raise NotImplementedError

    def _build_snak_statement(
        self, mapping_rule: MappingRule
    ) -> StatementDefinition | None:
        """Build a statement from the item's statement matcher if not already present."""
        snak = mapping_rule.item.snak
        if not snak:
            return None
        if any(
            stmt.property == snak.property for stmt in (mapping_rule.statements or [])
        ):
            return None
        return StatementDefinition(property=snak.property, value=snak.value)

    def _statements_with_snak(
        self, mapping_rule: MappingRule
    ) -> list[StatementDefinition]:
        """Get statements with the snak statement appended if not already present."""
        statements = list(mapping_rule.statements or [])
        extra = self._build_snak_statement(mapping_rule)
        if extra:
            statements.append(extra)
        return statements

    @staticmethod
    def _row_item_dict(row: pd.Series) -> dict | None:
        row_item = row.get("__item")
        if isinstance(row_item, dict):
            return row_item
        return None

    def _resolve_row_qid(self, row: pd.Series) -> str | None:
        qid = row.get("__qid")
        if qid is not None:
            return qid

        row_item = self._row_item_dict(row)
        if not row_item:
            return None
        return row_item.get("id")

    def _get_or_init_item(
        self,
        row: pd.Series,
        context: MappingContext,
    ) -> dict | None:
        """Return a working item dict for this row, initializing once per qid."""
        qid = self._resolve_row_qid(row)
        if not qid:
            return None

        cached_item = self._working_items.get(qid)
        if cached_item:
            return cached_item

        base_item = context.get_item(qid)
        if not base_item:
            base_item = self._row_item_dict(row)
        if not base_item:
            return None

        working_item = copy.deepcopy(base_item)
        self._working_items[qid] = working_item
        return working_item

    def _flush_working_items(self, new: bool, context: MappingContext) -> None:
        """Flush all accumulated working items, refresh cache, and clear state."""
        self._flush_items(list(self._working_items.values()), new=new)
        for item in self._working_items.values():
            context.cache_item(item)
        self._working_items.clear()

    def _reset_working_items(self) -> None:
        """Clear working item cache at the start of a run."""
        self._working_items.clear()

    def _iter_existing_items(
        self,
        dataframe: pd.DataFrame,
        context: MappingContext,
    ):
        """Yield (row, item) pairs for rows that resolve to existing items."""
        for _, row in dataframe.iterrows():
            item = self._get_or_init_item(row, context)
            if not item:
                continue
            yield row, item

    def _iter_built_claims_for_row(
        self,
        row: pd.Series,
        statements: list[StatementDefinition],
        context: MappingContext,
    ):
        """Yield (property_id, claim_dict) for valid claims built from row."""
        for statement in statements:
            property_id_stmt, _ = context.get_property_info(statement.property)
            if not property_id_stmt:
                continue

            claim = self._build_claim_for_property(
                statement=statement,
                row=row,
                context=context,
                property_id_stmt=property_id_stmt,
            )
            if not claim:
                continue

            yield property_id_stmt, claim

    @staticmethod
    def _first_claim_for_property(
        claim_dict: dict | None,
        property_id_stmt: str,
    ) -> dict | None:
        if not claim_dict:
            return None
        claims_for_property = claim_dict.get(property_id_stmt) or []
        if not claims_for_property:
            return None
        return claims_for_property[0]

    def _build_claim_for_property(
        self,
        statement: StatementDefinition,
        row: pd.Series,
        context: MappingContext,
        property_id_stmt: str,
    ) -> dict | None:
        claim_dict = self.claim_builder.build_claim(
            statement,
            row,
            context,
        )
        return self._first_claim_for_property(claim_dict, property_id_stmt)

    @staticmethod
    def _mainsnak_values_equal(claim1: dict, claim2: dict) -> bool:
        return ClaimMatching.mainsnak_values_equal(claim1, claim2)

    @staticmethod
    def _reference_blocks_equal(reference1: dict, reference2: dict) -> bool:
        return ClaimMatching.reference_blocks_equal(reference1, reference2)

    def _ref_present(self, new_claim: dict, existing_claim: dict) -> bool:
        return ClaimMatching.ref_present(new_claim, existing_claim)

    def _merge_reference_blocks(
        self,
        existing_refs: list[dict],
        new_refs: list[dict],
    ) -> None:
        ClaimMatching.merge_reference_blocks(existing_refs, new_refs)

    @staticmethod
    def _qualifiers_equal(claim1: dict, claim2: dict) -> bool:
        return ClaimMatching.qualifiers_equal(claim1, claim2)

    @staticmethod
    def _merge_qualifiers(existing_claim: dict, new_claim: dict) -> None:
        ClaimMatching.merge_qualifiers(existing_claim, new_claim)

    def _merge_references(
        self,
        existing_claim: dict,
        new_claim: dict,
        ensure_references_list: bool = False,
    ) -> None:
        """Merge reference blocks from new claim into existing claim."""
        new_refs = new_claim.get("references", [])
        if ensure_references_list:
            existing_refs = existing_claim.setdefault("references", [])
        else:
            existing_refs = existing_claim.get("references", [])
        self._merge_reference_blocks(existing_refs, new_refs)

    @staticmethod
    def _noop_on_claim_match(
        existing_claims: list[dict],
        claim_index: int,
        existing_claim: dict,
        new_claim: dict,
    ) -> None:
        del existing_claims, claim_index, existing_claim, new_claim

    @staticmethod
    def _append_claim(
        existing_claims: list[dict],
        new_claim: dict,
    ) -> None:
        existing_claims.append(new_claim)

    def _upsert_claim_into_property(
        self,
        existing_claims: list[dict],
        new_claim: dict,
        match_claim: ClaimMatchFn,
        on_match: ClaimOnMatchFn,
    ) -> None:
        for idx, existing_claim in enumerate(existing_claims):
            if not match_claim(new_claim, existing_claim):
                continue
            on_match(existing_claims, idx, existing_claim, new_claim)
            return
        existing_claims.append(new_claim)

    def _run_claim_upsert_strategy(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
        match_claim: ClaimMatchFn,
        on_match: ClaimOnMatchFn | None = None,
    ) -> None:
        match_handler = on_match or self._noop_on_claim_match

        def apply_claim(existing_claims: list[dict], new_claim: dict) -> None:
            self._upsert_claim_into_property(
                existing_claims=existing_claims,
                new_claim=new_claim,
                match_claim=match_claim,
                on_match=match_handler,
            )

        self._run_claim_apply_strategy(
            dataframe=dataframe,
            mapping_rule=mapping_rule,
            context=context,
            apply_claim=apply_claim,
        )

    def _run_claim_apply_strategy(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
        apply_claim: ClaimApplyFn,
    ) -> None:
        self._reset_working_items()
        if dataframe.empty:
            return

        statements = self._statements_with_snak(mapping_rule)

        for row, existing_item in self._iter_existing_items(dataframe, context):
            self._set_labels_and_descriptions(existing_item, row, context.language)
            claims_by_property = existing_item.setdefault("claims", {})

            for property_id_stmt, new_claim in self._iter_built_claims_for_row(
                row,
                statements,
                context,
            ):
                property_claims = claims_by_property.setdefault(property_id_stmt, [])
                apply_claim(
                    existing_claims=property_claims,
                    new_claim=new_claim,
                )

        self._flush_working_items(new=False, context=context)

    def _run_statement_property_strategy(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
        process_statement_property: StatementPropertyFn,
    ) -> None:
        self._reset_working_items()
        if dataframe.empty:
            return

        statements = self._statements_with_snak(mapping_rule)
        for row, existing_item in self._iter_existing_items(dataframe, context):
            self._set_labels_and_descriptions(existing_item, row, context.language)
            claims_by_property = existing_item.setdefault("claims", {})

            for statement in statements:
                property_id_stmt, _ = context.get_property_info(statement.property)
                if not property_id_stmt:
                    continue

                process_statement_property(
                    row=row,
                    claims_by_property=claims_by_property,
                    statement=statement,
                    property_id_stmt=property_id_stmt,
                    context=context,
                )

        self._flush_working_items(new=False, context=context)


class ReplaceAllStrategy(UpdateStrategy):
    """Replace the full set of claims for existing items."""

    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        self._reset_working_items()
        if dataframe.empty:
            return

        statements = self._statements_with_snak(mapping_rule)
        for row, item in self._iter_existing_items(dataframe, context):
            self._set_labels_and_descriptions(item, row, context.language)

            item["claims"] = {}

            self.claim_builder.apply_statements(item, row, statements, context)

        self._flush_working_items(new=False, context=context)


class AppendOrReplaceStrategy(UpdateStrategy):
    """Append or replace claims depending on existing values."""

    @staticmethod
    def _replace_claim_preserving_id(
        existing_claims: list[dict],
        claim_index: int,
        existing_claim: dict,
        new_claim: dict,
    ) -> None:
        if existing_claim.get("id"):
            new_claim["id"] = existing_claim["id"]
        existing_claims[claim_index] = new_claim

    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        self._run_claim_upsert_strategy(
            dataframe=dataframe,
            mapping_rule=mapping_rule,
            context=context,
            match_claim=is_same_claim,
            on_match=self._replace_claim_preserving_id,
        )


class ForceAppendStrategy(UpdateStrategy):
    """Always append new claims even if duplicates exist."""

    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        self._run_claim_apply_strategy(
            dataframe=dataframe,
            mapping_rule=mapping_rule,
            context=context,
            apply_claim=self._append_claim,
        )


class KeepStrategy(UpdateStrategy):
    """Keep existing claims and append only missing properties."""

    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        if dataframe.empty or not mapping_rule.statements:
            return

        kept_claims = 0
        appended_claims = 0

        def process_missing_properties(
            row: pd.Series,
            claims_by_property: dict[str, list[dict]],
            statement: StatementDefinition,
            property_id_stmt: str,
            context: MappingContext,
        ) -> None:
            nonlocal kept_claims, appended_claims

            if claims_by_property.get(property_id_stmt):
                kept_claims += 1
                return

            new_claim = self._build_claim_for_property(
                statement=statement,
                row=row,
                context=context,
                property_id_stmt=property_id_stmt,
            )
            if not new_claim:
                return

            claims_by_property[property_id_stmt] = [new_claim]
            appended_claims += 1

        self._run_statement_property_strategy(
            dataframe=dataframe,
            mapping_rule=mapping_rule,
            context=context,
            process_statement_property=process_missing_properties,
        )

        print(
            f"KEEP action summary: kept {kept_claims} existing claims, "
            f"appended {appended_claims} new claims."
        )


class MergeRefsOrAppendStrategy(UpdateStrategy):
    """Merge references if claim exists, otherwise append.
    
    This strategy is useful when aggregating data from multiple sources.
    It will:
    1. Find existing claims with matching mainsnak value and qualifiers
    2. Merge new references into existing claims if they don't already exist
    3. Append new claims if no matching claim is found
    
    Example:
        Existing claim: Population=50000 (date=2020-01-01, ref=Q456)
        New data: Population=50000 (date=2020-01-01, ref=Q789)
        Result: Same claim with both references (Q456, Q789)
        
        New data: Population=52000 (date=2021-01-01, ref=Q456)
        Result: New claim appended (different value/qualifiers)
    """

    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        self._run_claim_upsert_strategy(
            dataframe=dataframe,
            mapping_rule=mapping_rule,
            context=context,
            match_claim=self._matches_same_value_and_qualifiers,
            on_match=self._merge_references_on_match,
        )

    def _matches_same_value_and_qualifiers(
        self,
        new_claim: dict,
        existing_claim: dict,
    ) -> bool:
        if not self._mainsnak_values_equal(new_claim, existing_claim):
            return False
        return self._qualifiers_equal(new_claim, existing_claim)

    def _merge_references_on_match(
        self,
        existing_claims: list[dict],
        claim_index: int,
        existing_claim: dict,
        new_claim: dict,
    ) -> None:
        del existing_claims, claim_index
        if not self._ref_present(new_claim, existing_claim):
            self._merge_references(existing_claim, new_claim)


class MergeQualifiersStrategy(UpdateStrategy):
    """Merge qualifiers if claim exists with same value, otherwise append.
    
    This strategy merges qualifier values when claims have the same property
    and mainsnak value, even if qualifiers differ. It will:
    1. Find existing claims with matching mainsnak value
    2. Merge new qualifier values into existing claims (deduplicating)
    3. Merge references if they don't already exist
    4. Append new claims if no matching claim is found
    
    Example:
        Existing claim: 
            property="personas matrículadas", value=7
            qualifiers: año=2020, identificador género=mujer
        
        New data: 
            property="personas matrículadas", value=7
            qualifiers: año=2021, identificador género=mujer
        
        Result: Same claim with merged qualifiers:
            qualifiers: año=2020,2021, identificador género=mujer
    """

    def run(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        context: MappingContext,
    ) -> None:
        self._run_claim_upsert_strategy(
            dataframe=dataframe,
            mapping_rule=mapping_rule,
            context=context,
            match_claim=self._mainsnak_values_equal,
            on_match=self._merge_qualifiers_and_references_on_match,
        )

    def _merge_qualifiers_and_references_on_match(
        self,
        existing_claims: list[dict],
        claim_index: int,
        existing_claim: dict,
        new_claim: dict,
    ) -> None:
        del existing_claims, claim_index
        self._merge_qualifiers(existing_claim, new_claim)
        if not self._ref_present(new_claim, existing_claim):
            self._merge_references(
                existing_claim,
                new_claim,
                ensure_references_list=True,
            )


class UpdateStrategyFactory:
    """Small factory to resolve the correct update strategy."""

    STRATEGY_MAP: dict[
        UpdateAction,
        Type[UpdateStrategy],
    ] = {
        UpdateAction.REPLACE_ALL: ReplaceAllStrategy,
        UpdateAction.APPEND_OR_REPLACE: AppendOrReplaceStrategy,
        UpdateAction.FORCE_APPEND: ForceAppendStrategy,
        UpdateAction.KEEP: KeepStrategy,
        UpdateAction.MERGE_REFS_OR_APPEND: MergeRefsOrAppendStrategy,
        UpdateAction.MERGE_QUALIFIERS_OR_APPEND: MergeQualifiersStrategy,
    }

    @classmethod
    def for_mapping(
        cls,
        csv_config: CSVFileConfig,
        mapping_rule: MappingRule,
        claim_builder: ClaimBuilder | None = None,
        action: UpdateAction | None = None,
    ) -> UpdateStrategy | None:
        action = action or mapping_rule.update_action or csv_config.update_action
        if not action:
            return None
        strategy_cls = cls.STRATEGY_MAP.get(action)
        if not strategy_cls:
            return None
        return strategy_cls(claim_builder=claim_builder)
