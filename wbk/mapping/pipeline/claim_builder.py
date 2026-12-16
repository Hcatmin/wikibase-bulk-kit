"""Claim construction utilities that leverage the value resolver."""

from __future__ import annotations

import pandas as pd

from RaiseWikibase.datamodel import claim, snak, entity, label, description

from ..models import StatementDefinition
from .context import MappingContext
from .conditions import ConditionEvaluator
from .value_resolution import ValueResolver


class ClaimBuilder:
    """Builds snaks and claims for statements, qualifiers, and references."""

    def __init__(
        self,
        value_resolver: ValueResolver | None = None,
        condition_evaluator: ConditionEvaluator | None = None,
    ) -> None:
        self.value_resolver = value_resolver or ValueResolver()
        self.condition_evaluator = (
            condition_evaluator or ConditionEvaluator()
        )

    def _create_snak(
        self,
        claim_mapping: StatementDefinition,
        row: pd.Series,
        context: MappingContext,
    ) -> dict:
        property_id, datatype = context.get_property_info(claim_mapping.property)
        if not property_id:
            raise ValueError(f"Property not found: {claim_mapping.property}")

        value = self.value_resolver.resolve(
            claim_mapping.value,
            row,
            datatype,
            context,
        )

        return snak(
            datatype=datatype or "",
            value=value,
            prop=property_id,
            snaktype="value",
        )

    def _resolve_claim_value(
        self,
        statement: StatementDefinition,
        row: pd.Series,
        datatype: str | None,
        context: MappingContext,
    ):
        try:
            return self.value_resolver.resolve(
                statement.value,
                row,
                datatype,
                context,
            )
        except ValueError:
            return None

    @staticmethod
    def _is_invalid_claim_value(value) -> bool:
        return isinstance(value, tuple) and any(part == " " for part in value)

    def _build_snaks(
        self,
        statements: list[StatementDefinition] | None,
        row: pd.Series,
        context: MappingContext,
    ) -> list[dict]:

        snaks: list[dict] = []

        if not statements:
            return snaks

        for statement in statements:

            # Skip qualifiers or references whose condition is false
            if not self.condition_evaluator.evaluate(
                statement.condition, row
            ):
                continue

            snaks.append(
                self._create_snak(statement, row, context)
            )

        return snaks

    @staticmethod
    def _build_mainsnak(
        property_id: str,
        datatype: str | None,
        value,
    ) -> dict:
        return snak(
            datatype=datatype or "",
            value=value,
            prop=property_id,
            snaktype="value",
        )

    @staticmethod
    def _apply_claim_rank(
        claim_dict: dict,
        property_id: str,
        rank: str | None,
    ) -> None:
        if rank and rank != "normal":
            claim_dict[property_id][0]["rank"] = rank

    def build_claim(
        self,
        statement: StatementDefinition,
        row: pd.Series,
        context: MappingContext,
    ) -> dict | None:
    
        # Skip statements whose condition is false
        if not self.condition_evaluator.evaluate(
            statement.condition, row
        ):
            return None
        
        property_id, datatype = context.get_property_info(statement.property)
        if not property_id:
            return None

        value = self._resolve_claim_value(statement, row, datatype, context)
        if value is None:
            return None

        if self._is_invalid_claim_value(value):
            return None

        qualifiers = self._build_snaks(statement.qualifiers, row, context)
        references = self._build_snaks(statement.references, row, context)
        mainsnak_dict = self._build_mainsnak(property_id, datatype, value)
        if not mainsnak_dict:
            return None

        claim_dict = claim(
            prop=property_id,
            mainsnak=mainsnak_dict,
            qualifiers=qualifiers,
            references=references,
        )
        self._apply_claim_rank(claim_dict, property_id, statement.rank)

        return claim_dict

    def apply_statements(
        self,
        item: entity,
        row: pd.Series,
        statements: list[StatementDefinition] | None,
        context: MappingContext,
    ) -> None:
        if not statements:
            return

        for statement in statements:
            claim_dict = self.build_claim(statement, row, context)
            if not claim_dict:
                continue
            item["claims"].update(claim_dict)
