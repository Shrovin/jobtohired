"""Data quality checks for the silver layer."""
from datetime import datetime, timezone

from pyspark.sql import Window
from pyspark.sql import functions as F

RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
MAX_QUARANTINE_SHARE = 0.20  # stop the pipeline if more than 20% of responses fail


def respondent_rules():
    """Built inside a function so Spark is already running when F.col is used."""
    return [
        ("consent_missing", ~F.col("consent_given")),
        ("role_unknown", F.col("role").isNull()),
        ("timestamp_unparsed", F.col("submitted_at").isNull()),
        ("country_missing", F.col("country").isNull()),
    ]


def check_respondents(respondents):
    """Split respondents into valid rows and quarantined rows (with a reason)."""
    rules = respondent_rules()
    window = Window.partitionBy("response_id").orderBy("submitted_at")
    df = respondents.withColumn("_copy_number", F.row_number().over(window))

    reason = F.lit(None).cast("string")
    for name, failed in rules:
        reason = F.when(reason.isNull() & failed, name).otherwise(reason)
    reason = F.when(reason.isNull() & (F.col("_copy_number") > 1), "duplicate_response").otherwise(reason)
    df = df.withColumn("dq_reason", reason).cache()

    valid = df.where(F.col("dq_reason").isNull()).drop("_copy_number", "dq_reason")
    quarantine = df.where(F.col("dq_reason").isNotNull()).select("response_id", "dq_reason")

    total = df.count()
    checks = [name for name, _ in rules] + ["duplicate_response"]
    log = [(c, "respondents", total, df.where(F.col("dq_reason") == c).count()) for c in checks]
    return valid, quarantine, log


def check_ratings(ratings, table_name):
    """Keep only ratings between 1 and 5."""
    in_range = F.col("rating").between(1, 5)
    total = ratings.count()
    failed = ratings.where(~in_range).count()
    return ratings.where(in_range), ("rating_out_of_range", table_name, total, failed)


def keep_valid_respondents(df, valid_ids):
    """Drop answers that belong to quarantined responses."""
    return df.join(valid_ids, "response_id", "left_semi")


def build_log(spark, entries, source_file):
    """One row per check for this run."""
    rows = [
        (RUN_ID, source_file, check, table, checked, failed, "PASS" if failed == 0 else "FAIL")
        for check, table, checked, failed in entries
    ]
    return spark.createDataFrame(
        rows,
        "run_id string, source_file string, check_name string, table_name string, "
        "rows_checked long, rows_failed long, status string",
    )


def enforce_threshold(total, quarantined):
    """Stop the pipeline if too many responses failed."""
    if total and quarantined / total > MAX_QUARANTINE_SHARE:
        raise SystemExit(
            f"Data quality stop: {quarantined} of {total} responses failed checks "
            f"(limit {MAX_QUARANTINE_SHARE:.0%}). Silver was NOT updated."
        )