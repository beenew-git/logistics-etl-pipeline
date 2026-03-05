"""
Data quality check functions for Logistics ETL pipeline.
"""

import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, concat_ws, coalesce, to_timestamp,
    to_date, row_number, trim, upper, lower, regexp_extract
)
from pyspark.sql.window import Window

logger = logging.getLogger("logistics-etl")


def check_not_null(df, columns):
    """
    Split DataFrame into valid (no nulls in specified columns) and rejected rows.

    Returns:
        Tuple of (valid_df, rejected_df, flag_name)
    """
    condition = col(columns[0]).isNotNull()
    for c in columns[1:]:
        condition = condition & col(c).isNotNull()

    valid_df = df.filter(condition)
    rejected_df = df.filter(~condition)
    return valid_df, rejected_df


def check_enum_values(df, column, valid_values):
    """
    Validate column values against an allowed set.

    Returns:
        Tuple of (valid_df, rejected_df)
    """
    valid_df = df.filter(col(column).isin(valid_values) | col(column).isNull())
    rejected_df = df.filter(~col(column).isin(valid_values) & col(column).isNotNull())
    return valid_df, rejected_df


def check_value_range(df, column, min_val=None, max_val=None):
    """
    Validate a numeric column is within a specified range.

    Returns:
        Tuple of (valid_df, rejected_df)
    """
    condition = lit(True)
    if min_val is not None:
        condition = condition & (col(column) >= min_val)
    if max_val is not None:
        condition = condition & (col(column) <= max_val)

    # Allow nulls through (separate null check should handle those)
    full_condition = condition | col(column).isNull()
    valid_df = df.filter(full_condition)
    rejected_df = df.filter(~full_condition)
    return valid_df, rejected_df


def check_date_valid(df, column, format_str="yyyy-MM-dd HH:mm:ss"):
    """
    Validate that a string column can be parsed as a date/timestamp.
    Rows where parsing results in null (but source was not null) are rejected.

    Returns:
        Tuple of (valid_df, rejected_df)
    """
    parsed_col = f"_parsed_{column}"
    df_with_parsed = df.withColumn(parsed_col, to_timestamp(col(column), format_str))

    # Valid: source is null OR parsed is not null
    valid_df = df_with_parsed.filter(
        col(column).isNull() | col(parsed_col).isNotNull()
    ).drop(parsed_col)

    # Rejected: source is not null AND parsed is null
    rejected_df = df_with_parsed.filter(
        col(column).isNotNull() & col(parsed_col).isNull()
    ).drop(parsed_col)

    return valid_df, rejected_df


def deduplicate(df, key_columns, order_column, ascending=False):
    """
    Deduplicate by key columns, keeping the latest (or earliest) record
    based on the order column.

    Args:
        df: Input DataFrame
        key_columns: List of columns forming the dedup key
        order_column: Column to order by for picking the winner
        ascending: If False, keep the latest (descending order)

    Returns:
        Deduplicated DataFrame
    """
    order_expr = col(order_column).asc() if ascending else col(order_column).desc()
    window_spec = Window.partitionBy(*key_columns).orderBy(order_expr)

    return df \
        .withColumn("_rn", row_number().over(window_spec)) \
        .filter(col("_rn") == 1) \
        .drop("_rn")


def add_dq_flags(df, flag_conditions):
    """
    Add a _dq_flags column summarizing data quality issues for each row.

    Args:
        df: Input DataFrame
        flag_conditions: List of tuples (condition_expr, flag_name)
            where condition_expr is a Column that evaluates to True when there IS an issue.

    Returns:
        DataFrame with _dq_flags column added
    """
    flag_exprs = []
    for condition_expr, flag_name in flag_conditions:
        flag_exprs.append(
            when(condition_expr, lit(flag_name))
        )

    return df.withColumn(
        "_dq_flags",
        concat_ws(",", *flag_exprs)
    )


def standardize_string(df, column):
    """Trim whitespace and convert to uppercase."""
    return df.withColumn(column, upper(trim(col(column))))


def standardize_email(df, column):
    """Trim whitespace and convert to lowercase."""
    return df.withColumn(column, lower(trim(col(column))))


def parse_boolean(df, column):
    """
    Parse various boolean representations to actual boolean.
    Handles: Y/N, Yes/No, true/false, 1/0, T/F
    """
    return df.withColumn(
        column,
        when(upper(trim(col(column))).isin("Y", "YES", "TRUE", "1", "T"), lit(True))
        .when(upper(trim(col(column))).isin("N", "NO", "FALSE", "0", "F"), lit(False))
        .otherwise(lit(None))
    )


def validate_email_format(df, column):
    """
    Add a flag for invalid email formats.

    Returns:
        DataFrame with additional _invalid_email flag column
    """
    email_pattern = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
    return df.withColumn(
        "_invalid_email",
        when(
            col(column).isNotNull() &
            (regexp_extract(col(column), email_pattern, 0) == ""),
            lit(True)
        ).otherwise(lit(False))
    )


def run_quality_checks(df, table_name, checks):
    """
    Run a series of data quality checks and collect metrics.

    Args:
        df: Input DataFrame
        table_name: Name of the table being processed
        checks: List of dicts with keys 'type', 'column', and type-specific params

    Returns:
        Tuple of (valid_df, all_rejected_df, dq_report)
    """
    from functools import reduce
    from pyspark.sql import DataFrame

    input_count = df.count()
    valid_df = df
    rejected_dfs = []
    check_results = {}

    for check in checks:
        check_type = check["type"]
        column = check.get("column")

        if check_type == "not_null":
            columns = check.get("columns", [column])
            v, r = check_not_null(valid_df, columns)
            check_name = f"null_{'-'.join(columns)}"

        elif check_type == "enum":
            v, r = check_enum_values(valid_df, column, check["values"])
            check_name = f"invalid_{column}"

        elif check_type == "range":
            v, r = check_value_range(
                valid_df, column,
                min_val=check.get("min"),
                max_val=check.get("max")
            )
            check_name = f"out_of_range_{column}"

        elif check_type == "date":
            v, r = check_date_valid(
                valid_df, column,
                format_str=check.get("format", "yyyy-MM-dd HH:mm:ss")
            )
            check_name = f"invalid_date_{column}"

        else:
            continue

        rejected_count = r.count()
        check_results[check_name] = {
            "passed": v.count(),
            "failed": rejected_count
        }

        if rejected_count > 0:
            rejected_dfs.append(r)

        valid_df = v

    # Combine all rejected records
    if rejected_dfs:
        all_rejected = rejected_dfs[0]
        for rdf in rejected_dfs[1:]:
            all_rejected = all_rejected.unionByName(rdf, allowMissingColumns=True)
    else:
        all_rejected = df.limit(0)  # empty DataFrame with same schema

    output_count = valid_df.count()
    rejected_count = input_count - output_count

    dq_report = {
        "table": table_name,
        "input_records": input_count,
        "valid_records": output_count,
        "rejected_records": rejected_count,
        "rejection_rate": round(rejected_count / max(input_count, 1), 4),
        "checks": check_results
    }

    logger.info(json.dumps({
        "event": "DQ_CHECK_COMPLETE",
        **dq_report
    }))

    return valid_df, all_rejected, dq_report


# Need json import for logging
import json
