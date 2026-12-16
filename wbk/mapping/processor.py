"""New mapping processor implementation using a composable pipeline."""

from __future__ import annotations
from .pipeline.conditions import (
    ConditionEvaluator,
    combine_conditions,
)

from pathlib import Path
from datetime import datetime
import time
import yaml
import pandas as pd
from typing import Iterator

from wbk.mapping.models import (
    MappingRule,
    CSVFileConfig,
    MappingConfig,
    ItemSearchMode,
    UpdateAction,
    StatementDefinition,
)
from .pipeline import (
    MappingContext,
    ValueResolver,
    ClaimBuilder,
    ItemSearchService,
    ChunkSearchResult,
    ChunkPartition,
    ChunkActionCounts,
    ChunkExecutionConfig,
    UpdateStrategy,
    UpdateStrategyFactory,
    CreateItemsStep,
)

from RaiseWikibase.dbconnection import DBConnection


class MappingProcessor:
    """Processes mapping configurations using the new pipeline architecture."""

    def __init__(self) -> None:
        self._chunk_size = 1000
        self.value_resolver = ValueResolver()
        self.condition_evaluator = ConditionEvaluator()
        
        self.claim_builder = ClaimBuilder(self.value_resolver,  self.condition_evaluator)
        self.item_search_service = ItemSearchService()
        self.creator = CreateItemsStep(
            claim_builder=self.claim_builder,
        )
        self.updater: UpdateStrategy | None = None

    @property
    def chunk_size(self) -> int:
        return self._chunk_size

    @chunk_size.setter
    def chunk_size(self, value: int) -> None:
        self._chunk_size = value

    def _resolve_actions(
        self,
        mapping_rule: MappingRule,
        csv_config: CSVFileConfig,
    ) -> tuple[bool, UpdateAction | None]:
        """Compute creation/update behavior for a mapping.

        Defaults:
        - No create/update params: create enabled.
        - Only update_action provided: create disabled.
        - Explicit create provided: respect it.
        """
        action = mapping_rule.update_action or csv_config.update_action
        create_flag = mapping_rule.create
        if create_flag is None:
            create_flag = csv_config.create
        if create_flag is None:
            create_flag = action is None
        return create_flag, action

    def _load_mapping_config(self, mapping_path: str) -> MappingConfig:
        mapping_file = Path(mapping_path)
        if not mapping_file.exists():
            raise FileNotFoundError(f"Mapping file not found: {mapping_path}")

        with open(mapping_file, "r", encoding="utf-8") as file_handle:
            mapping_data = yaml.safe_load(file_handle)

        return MappingConfig(**mapping_data)

    def _load_dataframe_chunks(
        self,
        csv_config: CSVFileConfig,
        mapping_config: MappingConfig,
    ) -> pd.io.parsers.TextFileReader:
        encoding = csv_config.encoding or mapping_config.encoding
        delimiter = csv_config.delimiter or mapping_config.delimiter
        decimal_separator = csv_config.decimal_separator or mapping_config.decimal_separator
        return pd.read_csv(
            csv_config.file_path,
            encoding=encoding,
            delimiter=delimiter,
            decimal=decimal_separator,
            chunksize=self.chunk_size,
            dtype=str,
        )

    @staticmethod
    def _is_missing_value(value: object) -> bool:
        if value is None:
            return True
        try:
            return bool(pd.isna(value))  # type: ignore[arg-type]
        except Exception:
            return False

    @staticmethod
    def _clean_value(value: object) -> object | None:
        """Normalize scalar values from a dataframe row (trim strings, drop NaN)."""
        if MappingProcessor._is_missing_value(value):
            return None

        if isinstance(value, str):
            value = value.strip()
            return value or None
        return value

    def _render_value(self, template: str | None, row: pd.Series) -> object | None:
        """Render a template or column name against a dataframe row."""
        if template is None:
            return None
        if "{" in template:
            return self._clean_value(self.value_resolver._render_template(template, row))
        if template in row.index:
            return self._clean_value(row.get(template))
        return self._clean_value(template)

    def _extract_template_columns(self, template: str | None) -> set[str]:
        if not template:
            return set()
        return set(self.value_resolver._extract_template_columns(template))

    def _log_metrics(self, lines: list[str]) -> None:
        """Append metric lines to a log file with timestamps."""
        timestamp = datetime.utcnow().isoformat()
        log_path = Path("mapping_metrics.log")
        with open(log_path, "a", encoding="utf-8") as log_file:
            for line in lines:
                log_file.write(f"{timestamp} {line}\n")

    def _required_columns(
        self,
        mapping_rule: MappingRule,
    ) -> list[str]:
        """Collect dataframe columns needed to resolve item and snak values."""
        columns: set[str] = set()
        columns.update(self._collect_item_identity_columns(mapping_rule))
        columns.update(self._collect_statement_input_columns(mapping_rule))
        columns.update(self._collect_condition_columns(mapping_rule))
        return [col for col in columns if col]

    def _collect_condition_columns(
        self,
        mapping_rule: MappingRule,
    ) -> set[str]:
        """Collect dataframe columns referenced by conditions."""
        columns: set[str] = set()

        # Mapping-level condition
        columns.update(
            self.condition_evaluator.get_columns(mapping_rule.condition)
        )

        # Statement-level conditions, including nested statements
        for statement in self._iter_statement_tree(
            mapping_rule.statements or []
        ):
            columns.update(
                self.condition_evaluator.get_columns(statement.condition)
            )

        return columns

    def _collect_template_or_plain_column(
        self,
        template_or_column: str | None,
    ) -> set[str]:
        if not template_or_column:
            return set()

        columns = self._extract_template_columns(template_or_column)
        if "{" not in template_or_column:
            columns.add(template_or_column)
        return columns

    def _collect_item_identity_columns(
        self,
        mapping_rule: MappingRule,
    ) -> set[str]:
        columns: set[str] = set()
        item_def = mapping_rule.item

        columns.update(self._collect_template_or_plain_column(item_def.label))
        if item_def.snak and item_def.snak.value:
            columns.update(self._collect_template_or_plain_column(item_def.snak.value))
        columns.update(self._collect_template_or_plain_column(item_def.description))

        return columns

    def _collect_columns_from_statement(
        self,
        statement: object,
    ) -> set[str]:
        columns: set[str] = set()
        value = getattr(statement, "value", None)
        columns.update(self.value_resolver.extract_columns(value))
        return columns

    def _iter_statement_tree(
        self,
        statements: list[StatementDefinition] | None,
    ) -> Iterator[StatementDefinition]:
        """Yield all statements, qualifiers and references."""

        for statement, _ in self._iter_statement_conditions(
            statements
        ):
            yield statement

    def _iter_statement_conditions(
        self,
        statements: list[StatementDefinition] | None,
        parent_condition: str | None = None,
    ) -> Iterator[tuple[StatementDefinition, str | None]]:
        """Yield statements with their effective conditions including parent conditions"""

        for statement in statements or []:
            condition = combine_conditions(
                parent_condition,
                statement.condition,
            )

            yield statement, condition

            yield from self._iter_statement_conditions(
                statement.qualifiers,
                condition,
            )

            yield from self._iter_statement_conditions(
                statement.references,
                condition,
            )

    def _collect_statement_input_columns(
        self,
        mapping_rule: MappingRule,
    ) -> set[str]:
        columns: set[str] = set()
        for statement in self._iter_statement_tree(mapping_rule.statements):
            columns.update(self._collect_columns_from_statement(statement))
        return columns

    def _strip_string_columns(
        self,
        dataframe: pd.DataFrame,
    ) -> None:
        string_columns = dataframe.select_dtypes(include=["object", "string"]).columns
        for column in string_columns:
            dataframe[column] = dataframe[column].where(
                dataframe[column].isna(),
                dataframe[column].astype(str).str.strip(),
            )

    def _critical_columns_for_mapping(
        self,
        mapping_rule: MappingRule,
    ) -> set[str]:
        item_def = mapping_rule.item
        critical_columns: set[str] = set()
        critical_columns.update(self._collect_template_or_plain_column(item_def.label))
        if item_def.snak and item_def.snak.value:
            critical_columns.update(
                self._collect_template_or_plain_column(item_def.snak.value)
            )
        critical_columns.update(
            self._collect_template_or_plain_column(item_def.description)
        )
        return critical_columns

    def _filter_dataframe(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
    ) -> pd.DataFrame:
        condition_columns = self._collect_condition_columns(mapping_rule)
        missing_columns = condition_columns - set(dataframe.columns)

        if missing_columns:
            raise ValueError(
                f"Unknown condition columns: "
                f"{', '.join(sorted(missing_columns))}"
            )
    
        required_columns = self._required_columns(mapping_rule)
        selected_columns = [col for col in required_columns if col in dataframe.columns]
        filtered = dataframe[selected_columns].copy()
        self._strip_string_columns(filtered)

        critical_columns = self._critical_columns_for_mapping(mapping_rule)

        subset = [col for col in critical_columns if col in filtered.columns]
        if subset:
            filtered = filtered.dropna(subset=subset)

        return filtered.drop_duplicates()

    def _add_rendered_column(
        self,
        dataframe: pd.DataFrame,
        column_name: str,
        template: str,
    ) -> None:
        dataframe[column_name] = dataframe.apply(
            lambda row: self._render_value(template, row),
            axis=1,
        )

    @staticmethod
    def _duplicate_key_spec(
        search_mode: ItemSearchMode,
    ) -> tuple[list[str], str]:
        specs: dict[ItemSearchMode, tuple[list[str], str]] = {
            ItemSearchMode.LABEL: (
                ["__label"],
                "Duplicate labels found in data:",
            ),
            ItemSearchMode.LABEL_DESCRIPTION: (
                ["__label", "__description"],
                "Duplicate label+description pairs found in data:",
            ),
            ItemSearchMode.LABEL_SNAK: (
                ["__label", "__snak_value"],
                "Duplicate label+snak pairs found in data:",
            ),
        }
        return specs[search_mode]

    def _prepare_item_fields(
        self,
        dataframe: pd.DataFrame,
        mapping_rule: MappingRule,
        allow_duplicate_search_keys: bool,
    ) -> pd.DataFrame:
        """Add computed helper columns based on item search mode.

        Columns added depend on search mode:
        - LABEL: ["__label"]
        - LABEL_DESCRIPTION: ["__label", "__description"]
        - LABEL_SNAK: ["__label", "__snak_value"]

        Duplicate search keys are only allowed when explicitly enabled
        (used for update-only append-style mappings).
        """
        search_mode = mapping_rule.item.search_mode

        def _build_render_specs() -> list[tuple[str, str | None]]:
            specs: list[tuple[str, str | None]] = [
                ("__label", mapping_rule.item.label),
            ]

            if search_mode == ItemSearchMode.LABEL_SNAK and mapping_rule.item.snak:
                specs.append(("__snak_value", mapping_rule.item.snak.value))
            elif (
                search_mode == ItemSearchMode.LABEL_DESCRIPTION
                and mapping_rule.item.description
            ):
                specs.append(("__description", mapping_rule.item.description))

            for column_name, template in (
                ("__new_label", mapping_rule.label),
                ("__new_description", mapping_rule.description),
            ):
                if template:
                    specs.append((column_name, template))

            return specs

        def _validate_duplicate_search_keys(working_df: pd.DataFrame) -> None:
            if allow_duplicate_search_keys:
                return

            subset, error_message = self._duplicate_key_spec(search_mode)
            duplicated = working_df.duplicated(subset=subset)
            if duplicated.any():
                raise ValueError(f"{error_message}\n {working_df[duplicated].head(10)}")

        df = dataframe.copy()
        for column_name, template in _build_render_specs():
            self._add_rendered_column(df, column_name, template)
        _validate_duplicate_search_keys(df)
        return df

    def _collect_item_lookups(
        self,
        dataframe: pd.DataFrame,
        statements: list,
        context: MappingContext,
    ) -> tuple[
        set[str],
        dict[str, set[tuple[str | None, str]]],
        set[tuple[str | None, str]],
    ]:
        """Collect wikibase-item lookups needed for value resolution."""

        label_only: set[str] = set()

        unique_keys_by_property: dict[
            str, set[tuple[str | None, str]]
        ] = {}

        label_description_keys: set[
            tuple[str | None, str]
        ] = set()

        for statement, condition in self._iter_statement_conditions(
            statements
        ):
            datatype = context.get_property_datatype(
                statement.property
            )

            if datatype != "wikibase-item":
                continue

            statement_df = self.condition_evaluator.filter_dataframe(
                condition,
                dataframe,
            )

            if statement_df.empty:
                continue

            l_only, u_keys, ld_keys = (
                self.value_resolver.extract_item_lookups(
                    statement.value,
                    statement_df,
                )
            )

            label_only.update(l_only)
            label_description_keys.update(ld_keys)

            for lbl, prop_label, val in u_keys:
                if not prop_label or val is None:
                    continue

                unique_keys_by_property.setdefault(
                    prop_label, set()
                ).add((lbl, val))

        return (
            label_only,
            unique_keys_by_property,
            label_description_keys,
        )

    @staticmethod
    def _normalize_optional_value(value: object) -> object | None:
        if MappingProcessor._is_missing_value(value):
            return None
        return value

    def _build_row_key(
        self,
        row_values: tuple[object, ...],
    ) -> tuple[object, ...]:
        return tuple(self._normalize_optional_value(value) for value in row_values)

    def _drop_seen_filtered_rows(
        self,
        dataframe: pd.DataFrame,
        seen_filtered_rows: set[tuple[object, ...]],
    ) -> pd.DataFrame:
        if dataframe.empty:
            return dataframe

        mask: list[bool] = []
        new_keys: list[tuple[object, ...]] = []
        for row_values in dataframe.itertuples(index=False, name=None):
            key = self._build_row_key(row_values)
            if key in seen_filtered_rows:
                mask.append(False)
            else:
                mask.append(True)
                new_keys.append(key)

        if mask and not all(mask):
            dataframe = dataframe.loc[mask]
        seen_filtered_rows.update(new_keys)
        return dataframe

    def _collect_search_keys(
        self,
        dataframe: pd.DataFrame,
        search_mode: ItemSearchMode,
    ) -> tuple[list[tuple[int, object]], str]:
        error_message = ""
        keyed_rows: list[tuple[int, object]] = []

        match search_mode:
            case ItemSearchMode.LABEL:
                labels = dataframe["__label"].map(self._normalize_optional_value)
                keyed_rows = list(zip(labels.index, labels))
                error_message = "Duplicate labels found in data:"
            case ItemSearchMode.LABEL_DESCRIPTION:
                labels = dataframe["__label"].map(self._normalize_optional_value)
                descriptions = dataframe["__description"].map(self._normalize_optional_value)
                keyed_rows = [
                    (idx, (label, desc))
                    for idx, label, desc in zip(labels.index, labels, descriptions)
                ]
                error_message = "Duplicate label+description pairs found in data:"
            case ItemSearchMode.LABEL_SNAK:
                labels = dataframe["__label"].map(self._normalize_optional_value)
                snak_values = dataframe["__snak_value"].map(self._normalize_optional_value)
                keyed_rows = [
                    (idx, (label, snak_value))
                    for idx, label, snak_value in zip(
                        labels.index, labels, snak_values
                    )
                ]
                error_message = "Duplicate label+snak pairs found in data:"
            case _:
                raise ValueError(f"Unknown search mode: {search_mode}")

        return keyed_rows, error_message

    def _ensure_unique_search_keys(
        self,
        dataframe: pd.DataFrame,
        search_mode: ItemSearchMode,
        allow_duplicates: bool,
        seen_search_keys: set[object],
    ) -> None:
        if allow_duplicates or dataframe.empty:
            return

        duplicate_indices: list[int] = []
        new_keys: list[object] = []
        keyed_rows, error_message = self._collect_search_keys(dataframe, search_mode)
        for idx, key in keyed_rows:
            if key in seen_search_keys:
                duplicate_indices.append(idx)
            else:
                new_keys.append(key)

        if duplicate_indices:
            duplicate_sample = dataframe.loc[duplicate_indices].head(10)
            raise ValueError(f"{error_message}\n {duplicate_sample}")

        seen_search_keys.update(new_keys)

    def _prime_value_lookup_caches(
        self,
        dataframe: pd.DataFrame,
        mapping: MappingRule,
        context: MappingContext,
        allow_duplicates: bool,
    ) -> None:
        if not mapping.statements:
            return

        label_only, unique_keys, label_description_keys = (
            self._collect_item_lookups(
                dataframe,
                mapping.statements,
                context,
            )
        )

        if label_only:
            context.ensure_qids_for_labels(label_only)

        if label_description_keys:
            context.ensure_qids_for_labels_and_descriptions(
                label_description_keys
            )

        for prop_label, keys in unique_keys.items():
            property_id, datatype = context.get_property_info(
                prop_label
            )

            if property_id:
                context.ensure_qids_for_unique_keys(
                    keys,
                    property_id,
                    datatype,
                    allow_ambiguous=allow_duplicates,
                )

    def _iter_subchunks(self, dataframe: pd.DataFrame) -> Iterator[pd.DataFrame]:
        working_df = dataframe
        while not working_df.empty:
            chunk_size = min(self.chunk_size, len(working_df))
            chunk = working_df.iloc[:chunk_size].copy()
            working_df = working_df.iloc[chunk_size:].reset_index(drop=True)
            if chunk.empty:
                continue
            yield chunk

    @staticmethod
    def _split_chunk_rows(
        chunk: pd.DataFrame,
        search_result: ChunkSearchResult,
        include_existing: bool,
        include_new: bool,
    ) -> ChunkPartition:
        df_existing: pd.DataFrame | None = None
        df_new: pd.DataFrame | None = None
        found_df = search_result.found
        merge_columns = search_result.merge_columns

        if include_existing:
            df_existing = chunk.merge(
                found_df,
                on=merge_columns,
                how="inner",
            )

        if include_new:
            if found_df.empty:
                df_new = chunk
            else:
                df_new = (
                    chunk.merge(
                        found_df[merge_columns],
                        on=merge_columns,
                        how="left",
                        indicator=True,
                    )
                    .loc[lambda x: x["_merge"] == "left_only"]
                    .drop(columns=["_merge"])
                )

        return ChunkPartition(existing=df_existing, new=df_new)

    def _apply_chunk_actions(
        self,
        partition: ChunkPartition,
        mapping: MappingRule,
        context: MappingContext,
        create_enabled: bool,
    ) -> ChunkActionCounts:
        def _count_rows(dataframe: pd.DataFrame | None) -> int:
            if dataframe is None or dataframe.empty:
                return 0
            return len(dataframe)

        def _count_updated_rows(dataframe: pd.DataFrame) -> int:
            if "__qid" not in dataframe.columns:
                return len(dataframe)
            return int(dataframe["__qid"].nunique())

        df_new = partition.new
        df_existing = partition.existing
        new_rows = _count_rows(df_new)
        existing_rows = _count_rows(df_existing)

        created_count = 0
        if new_rows:
            if create_enabled and df_new is not None:
                self.creator.run(df_new, mapping, context)
                created_count = new_rows
            elif not create_enabled:
                print(
                    f"[V2] Skipping creation for {new_rows} rows "
                    f"(create disabled for mapping: {mapping.item.label})"
                )

        updated_count = 0
        if existing_rows and self.updater and df_existing is not None:
            self.updater.run(df_existing, mapping, context)
            updated_count = _count_updated_rows(df_existing)

        return ChunkActionCounts(
            created=created_count,
            updated=updated_count,
        )

    def _resolve_snak_search_info(
        self,
        mapping: MappingRule,
        search_mode: ItemSearchMode,
        context: MappingContext,
    ) -> tuple[str | None, str | None]:
        if search_mode != ItemSearchMode.LABEL_SNAK:
            return None, None

        stmt = mapping.item.snak
        if not stmt:
            raise ValueError(
                "Statement matcher is required for LABEL_SNAK search mode."
            )
        snak_property_id, snak_datatype = context.get_property_info(stmt.property)
        if not snak_property_id:
            raise ValueError(f"Statement property not found: {stmt.property}")
        return snak_property_id, snak_datatype

    def _execute_chunk_stage(
        self,
        chunk: pd.DataFrame,
        mapping: MappingRule,
        context: MappingContext,
        config: ChunkExecutionConfig,
    ) -> ChunkActionCounts:
        search_result = self._search_items_in_chunk(
            chunk=chunk,
            search_mode=config.search_mode,
            context=context,
            snak_property_id=config.snak_property_id,
            snak_datatype=config.snak_datatype,
            allow_ambiguous=config.allow_ambiguous,
        )
        partition = self._split_chunk_rows(
            chunk=chunk,
            search_result=search_result,
            include_existing=config.include_existing,
            include_new=config.create_enabled,
        )
        return self._apply_chunk_actions(
            partition=partition,
            mapping=mapping,
            context=context,
            create_enabled=config.create_enabled,
        )

    def _prepare_dataframe_stage(
        self,
        dataframe: pd.DataFrame,
        mapping: MappingRule,
        context: MappingContext,
        search_mode: ItemSearchMode,
        allow_duplicates: bool,
        seen_filtered_rows: set[tuple[object, ...]],
        seen_search_keys: set[object],
    ) -> pd.DataFrame | None:
        filtered_df = self._filter_dataframe(dataframe, mapping)
        
        filtered_df = self.condition_evaluator.filter_dataframe(
            mapping.condition,
            filtered_df,
        )
        
        filtered_df = self._drop_seen_filtered_rows(
            filtered_df,
            seen_filtered_rows,
        )
        
        if filtered_df.empty:
            return None

        prepared_df = self._prepare_item_fields(
            filtered_df,
            mapping,
            allow_duplicates,
        )
        if prepared_df.empty:
            return None

        self._ensure_unique_search_keys(
            prepared_df,
            search_mode,
            allow_duplicates,
            seen_search_keys,
        )
        self._prime_value_lookup_caches(
            prepared_df,
            mapping,
            context,
            allow_duplicates,
        )
        return prepared_df

    def _process_prepared_dataframe_chunks(
        self,
        prepared_df: pd.DataFrame,
        mapping: MappingRule,
        context: MappingContext,
        config: ChunkExecutionConfig,
    ) -> ChunkActionCounts:
        counts = ChunkActionCounts()
        for chunk in self._iter_subchunks(prepared_df):
            chunk_counts = self._execute_chunk_stage(
                chunk=chunk,
                mapping=mapping,
                context=context,
                config=config,
            )
            counts.created += chunk_counts.created
            counts.updated += chunk_counts.updated
        return counts

    def _process_item_mapping(
        self,
        mapping: MappingRule,
        csv_config: CSVFileConfig,
        mapping_config: MappingConfig,
        context: MappingContext,
        create_enabled: bool,
        update_action: UpdateAction | None,
    ) -> tuple[int, int]:
        if not create_enabled and not self.updater:
            return 0, 0

        allow_duplicates = (not create_enabled) and (
            update_action != UpdateAction.REPLACE_ALL
        )

        print(f"allow_duplicates: {allow_duplicates}")

        # Prime property cache (ids + datatypes)
        context.ensure_properties(mapping)

        search_mode = mapping.item.search_mode
        snak_property_id, snak_datatype = self._resolve_snak_search_info(
            mapping,
            search_mode,
            context,
        )
        chunk_config = ChunkExecutionConfig(
            search_mode=search_mode,
            snak_property_id=snak_property_id,
            snak_datatype=snak_datatype,
            allow_ambiguous=allow_duplicates,
            include_existing=bool(self.updater),
            create_enabled=create_enabled,
        )

        seen_filtered_rows: set[tuple[object, ...]] = set()
        seen_search_keys: set[object] = set()
        created_count = 0
        updated_count = 0

        reader = self._load_dataframe_chunks(csv_config, mapping_config)
        try:
            for dataframe in reader:
                prepared_df = self._prepare_dataframe_stage(
                    dataframe=dataframe,
                    mapping=mapping,
                    context=context,
                    search_mode=search_mode,
                    allow_duplicates=allow_duplicates,
                    seen_filtered_rows=seen_filtered_rows,
                    seen_search_keys=seen_search_keys,
                )
                if prepared_df is None:
                    continue

                chunk_counts = self._process_prepared_dataframe_chunks(
                    prepared_df,
                    mapping,
                    context,
                    chunk_config,
                )
                created_count += chunk_counts.created
                updated_count += chunk_counts.updated
        finally:
            reader.close()
        return created_count, updated_count

    def _search_items_in_chunk(
        self,
        chunk: pd.DataFrame,
        search_mode: ItemSearchMode,
        context: MappingContext,
        snak_property_id: str | None = None,
        snak_datatype: str | None = None,
        allow_ambiguous: bool = False,
    ) -> ChunkSearchResult:
        """Search for existing items based on the search mode.

        Returns:
            ChunkSearchResult with found rows and merge columns.
        """
        return self.item_search_service.search_items_in_chunk(
            chunk=chunk,
            search_mode=search_mode,
            context=context,
            snak_property_id=snak_property_id,
            snak_datatype=snak_datatype,
            allow_ambiguous=allow_ambiguous,
            hydrate_items=bool(self.updater),
        )

    @staticmethod
    def _get_last_item_eid() -> int | None:
        db_connection = DBConnection()
        try:
            return db_connection.get_last_eid("wikibase-item")
        finally:
            db_connection.conn.close()

    def _process_all_mappings(
        self,
        mapping_config: MappingConfig,
        context: MappingContext,
    ) -> tuple[int, int]:
        total_created = 0
        total_updated = 0

        for csv_config in mapping_config.csv_files:
            for mapping in csv_config.mappings:
                print(f"[V2] Processing item mapping: {mapping.item.label}")
                create_enabled, resolved_action = self._resolve_actions(
                    mapping,
                    csv_config,
                )
                self.updater = UpdateStrategyFactory.for_mapping(
                    csv_config,
                    mapping,
                    self.claim_builder,
                    action=resolved_action,
                )
                created, updated = self._process_item_mapping(
                    mapping,
                    csv_config,
                    mapping_config,
                    context,
                    create_enabled,
                    resolved_action,
                )
                total_created += created
                total_updated += updated

        return total_created, total_updated

    def _log_run_metrics(
        self,
        start_time: float,
        total_created: int,
        total_updated: int,
        start_items: int | None,
        end_items: int | None,
    ) -> None:
        elapsed = time.perf_counter() - start_time
        metric_lines = [
            f"[Metrics] Runtime: {elapsed:.2f}s | "
            f"created (rows): {total_created} | "
            f"updated (items): {total_updated}"
        ]
        if start_items is not None and end_items is not None:
            created_delta = end_items - start_items
            metric_lines.append(
                f"[Metrics] wikibase-item id delta: {created_delta} "
                f"(start={start_items}, end={end_items})"
            )
        self._log_metrics(metric_lines)

    def process(self, mapping_path: str) -> None:
        mapping_config = self._load_mapping_config(mapping_path)
        if mapping_config.chunk_size:
            self.chunk_size = mapping_config.chunk_size
        context = MappingContext(language=mapping_config.language)

        start_time, start_items = time.perf_counter(), self._get_last_item_eid()
        total_created, total_updated = self._process_all_mappings(
            mapping_config=mapping_config,
            context=context,
        )
        end_items = self._get_last_item_eid()
        self._log_run_metrics(
            start_time=start_time,
            total_created=total_created,
            total_updated=total_updated,
            start_items=start_items,
            end_items=end_items,
        )
