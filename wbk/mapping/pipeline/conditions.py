"""Evaluation of conditions in WBK mappings."""

import re
from functools import lru_cache

import pandas as pd
from simpleeval import EvalWithCompoundTypes


# Match quoted strings before matching column references.
TOKEN_PATTERN = re.compile(
    r"""("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')"""
    r"""|\{([^{}]+)\}"""
)


def empty(value):
    """Return whether a scalar value is missing or blank."""
    return (
        value is None
        or pd.isna(value)
        or (isinstance(value, str) and not value.strip())
    )


def nonempty(value):
    """Return whether a scalar value is non-empty."""
    return not empty(value)


class ConditionEvaluator:
    """Evaluate mapping conditions over CSV rows."""

    def __init__(self):
        self.evaluator = EvalWithCompoundTypes(
            functions={
                "empty": empty,
                "nonempty": nonempty,
                "int": int,
                "float": float,
                "str": str,
                "bool": bool,
                "len": len,
                "abs": abs,
                "round": round,
            },
            allowed_attrs={
                str: {
                    "startswith",
                    "endswith",
                    "lower",
                    "upper",
                    "casefold",
                    "strip",
                    "lstrip",
                    "rstrip",
                    "isdigit",
                    "isalpha",
                    "isalnum",
                    "replace",
                    "count",
                    "find",
                }
            },
        )

    @lru_cache(maxsize=256)
    def _compile(self, expression):
        """Translate column references and parse expression."""
        columns = {}

        def replace_token(match):
            # Preserve quoted string literals.
            if match.group(1) is not None:
                return match.group(1)

            column = match.group(2).strip()

            if column not in columns:
                columns[column] = f"_col_{len(columns)}"

            return columns[column]

        translated = TOKEN_PATTERN.sub(
            replace_token, expression
        )

        parsed = self.evaluator.parse(translated)

        return translated, parsed, columns

    def get_columns(self, expression):
        """Return the columns referenced by a condition."""
        if expression is None:
            return set()

        _, _, columns = self._compile(expression)

        return set(columns)

    def evaluate(self, expression, row):
        """Evaluate a condition over a single row."""
        if expression is None:
            return True

        translated, parsed, columns = self._compile(
            expression
        )

        names = {}

        for column, variable in columns.items():
            if column not in row:
                raise ValueError(
                    f"Unknown condition column: {column}"
                )

            value = row[column]

            if pd.isna(value):
                value = None

            names[variable] = value

        self.evaluator.names = names

        try:
            return bool(
                self.evaluator.eval(
                    translated,
                    previously_parsed=parsed,
                )
            )
        except Exception as exc:
            raise ValueError(
                f"Error evaluating condition "
                f"{expression!r}: {exc}"
            ) from exc

    def filter_dataframe(self, expression, dataframe):
        """Retain rows satisfying a condition."""

        if expression is None:
            return dataframe

        condition_columns = self.get_columns(expression)
        missing_columns = condition_columns - set(dataframe.columns)

        if missing_columns:
            raise ValueError(
                f"Unknown condition columns: "
                f"{', '.join(sorted(missing_columns))}"
            )

        if len(dataframe) == 0:
            return dataframe

        mask = dataframe.apply(
            lambda row: self.evaluate(expression, row),
            axis=1,
        )

        return dataframe.loc[mask]

def combine_conditions(
    parent: str | None,
    child: str | None,
) -> str | None:
    """Combine two optional conditions by conjunction."""
    if parent is None:
        return child

    if child is None:
        return parent

    return f"({parent}) and ({child})"