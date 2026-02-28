"""Shared claim comparison and merge helpers for update strategies."""

from __future__ import annotations

from RaiseWikibase.utils import is_same_snak


class ClaimMatching:
    """Utilities for comparing and merging claims, references, and qualifiers."""

    @staticmethod
    def mainsnak_values_equal(claim1: dict, claim2: dict) -> bool:
        mainsnak1 = claim1.get("mainsnak", {})
        mainsnak2 = claim2.get("mainsnak", {})
        datavalue1 = mainsnak1.get("datavalue", {})
        datavalue2 = mainsnak2.get("datavalue", {})
        return datavalue1.get("value") == datavalue2.get("value")

    @staticmethod
    def reference_blocks_equal(reference1: dict, reference2: dict) -> bool:
        snaks1 = reference1.get("snaks", {})
        snaks2 = reference2.get("snaks", {})
        order1 = reference1.get("snaks-order", [])
        order2 = reference2.get("snaks-order", [])

        if set(order1) != set(order2):
            return False

        for prop in order1:
            prop_snaks1 = snaks1.get(prop, [])
            prop_snaks2 = snaks2.get(prop, [])
            if len(prop_snaks1) != len(prop_snaks2):
                return False
            for snak1, snak2 in zip(prop_snaks1, prop_snaks2):
                if not is_same_snak(snak1, snak2):
                    return False
        return True

    @classmethod
    def ref_present(cls, new_claim: dict, existing_claim: dict) -> bool:
        new_refs = new_claim.get("references", [])
        existing_refs = existing_claim.get("references", [])
        if not new_refs:
            return True

        for new_ref in new_refs:
            for existing_ref in existing_refs:
                if cls.reference_blocks_equal(new_ref, existing_ref):
                    return True
        return False

    @classmethod
    def merge_reference_blocks(
        cls,
        existing_refs: list[dict],
        new_refs: list[dict],
    ) -> None:
        if not new_refs:
            return

        for new_ref in new_refs:
            ref_exists = any(
                cls.reference_blocks_equal(new_ref, existing_ref)
                for existing_ref in existing_refs
            )
            if not ref_exists:
                existing_refs.append(new_ref)

    @staticmethod
    def qualifiers_equal(claim1: dict, claim2: dict) -> bool:
        qualifiers1 = claim1.get("qualifiers", {})
        qualifiers2 = claim2.get("qualifiers", {})
        order1 = claim1.get("qualifiers-order", [])
        order2 = claim2.get("qualifiers-order", [])
        if set(order1) != set(order2):
            return False

        for prop in order1:
            quals1 = qualifiers1.get(prop, [])
            quals2 = qualifiers2.get(prop, [])
            if len(quals1) != len(quals2):
                return False
            for qualifier1, qualifier2 in zip(quals1, quals2):
                if not is_same_snak(qualifier1, qualifier2):
                    return False
        return True

    @staticmethod
    def qualifier_snak_exists(
        qualifier_snak: dict,
        qualifiers_list: list[dict],
    ) -> bool:
        return any(is_same_snak(qualifier_snak, existing) for existing in qualifiers_list)

    @classmethod
    def merge_qualifiers(cls, existing_claim: dict, new_claim: dict) -> None:
        new_qualifiers = new_claim.get("qualifiers", {})
        if not new_qualifiers:
            return

        if "qualifiers" not in existing_claim:
            existing_claim["qualifiers"] = {}
        existing_qualifiers = existing_claim["qualifiers"]

        if "qualifiers-order" not in existing_claim:
            existing_claim["qualifiers-order"] = []
        existing_order = existing_claim["qualifiers-order"]

        for prop in new_claim.get("qualifiers-order", []):
            new_prop_qualifiers = new_qualifiers.get(prop, [])
            if not new_prop_qualifiers:
                continue

            existing_prop_qualifiers = existing_qualifiers.setdefault(prop, [])
            for new_qualifier in new_prop_qualifiers:
                if not cls.qualifier_snak_exists(new_qualifier, existing_prop_qualifiers):
                    existing_prop_qualifiers.append(new_qualifier)

            if prop not in existing_order:
                existing_order.append(prop)
