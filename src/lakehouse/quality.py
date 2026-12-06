from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def trim_strings(df: DataFrame) -> DataFrame:
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, F.trim(F.col(name)))
    return df


def apply_transforms(df: DataFrame, transforms: dict) -> DataFrame:
    for column, expr in transforms.items():
        df = df.withColumn(column, F.expr(expr))
    return df


def apply_casts(df: DataFrame, casts: dict) -> DataFrame:
    # try_cast turns unparseable values into null so the rules can reject them
    for column, dtype in casts.items():
        df = df.withColumn(column, F.expr(f"try_cast({column} as {dtype})"))
    return df


def add_failed_rules(df: DataFrame, rules: dict) -> DataFrame:
    # a rule that evaluates to null counts as a failure
    checks = [
        F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name))
        for name, expr in rules.items()
    ]
    if checks:
        failed = F.filter(F.array(*checks), lambda x: x.isNotNull())
    else:
        failed = F.array().cast("array<string>")
    return df.withColumn("_failed_rules", failed)


def validate(df: DataFrame, cfg: dict) -> DataFrame:
    df = trim_strings(df)
    df = apply_transforms(df, cfg["transforms"])
    df = apply_casts(df, cfg["casts"])
    return add_failed_rules(df, cfg["rules"])


def split_valid_invalid(df: DataFrame):
    good = df.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    bad = df.filter(F.size("_failed_rules") > 0)
    return good, bad


def dedupe_latest(df: DataFrame, keys: list, order_col: str = "_ingested_at") -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return (df.withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn"))
