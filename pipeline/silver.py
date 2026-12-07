import re
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from read_bronze import download_latest_bronze, get_spark
from schema import CLEAN_NAMES, FACTORS, MARKET, read_raw_header, validate_header
from dq import RUN_ID, build_log, check_ratings, check_respondents, enforce_threshold, keep_valid_respondents
from lake import upload_layer

LOCAL_SILVER = Path(__file__).parent / "_data" / "silver"
TIMESTAMP_FORMAT = "dd/MM/yyyy HH:mm:ss"

KNOWN_INDUSTRIES = [
    "Technology / IT", "Finance, banking and accounting", "Retail",
    "Pharma and healthcare", "Supply chain and logistics",
    "Engineering and manufacturing", "Hospitality and food", "Education",
    "Sales and marketing", "Consulting",
]
INDUSTRY_OTHER_MAP = {
    "consulting": "Consulting",
    "business services, consultancy": "Consulting",
    "merchant navy": "Maritime",
    "eventd": "Hospitality and food",
    "events": "Hospitality and food",
}
KNOWN_ROLE_TYPES = [
    "Technical (IT, data, engineering)", "Business and finance",
    "Customer-facing / operations",
]
ROLE_TYPE_OTHER_MAP = {
    "sap consultant": "Technical (IT, data, engineering)",
    "navigation": "Maritime / navigation",
    "navigating officer": "Maritime / navigation",
    "doctor": "Healthcare / clinical",
    "manufacturing, engineering, operations, etc": "Manufacturing & engineering",
    "nursing": "Healthcare / clinical",
    "sales": "Customer-facing / operations",
}

CHANNELS = [
    "LinkedIn", "Indeed / other job boards", "Company websites",
    "Employee referrals", "Recruitment agencies", "Recruiters contacting me",
    "Cold emails / messages", "Career fairs / events",
]
IMPROVEMENTS = [
    "Earned a certification", "Took an online course",
    "Built personal projects / a portfolio", "Started or finished a degree",
    "Tailored my CV for each job", "Practiced interviews",
    "Networked or attended events", "None of these",
]
REJECT_REASONS = [
    "Generic, not tailored", "Spelling mistakes", "Too long",
    "No relevant experience", "Gaps not explained", "Missing key skills",
]


# ---------- helpers ----------

def clean_text(df):
    """Trim every column and turn empty answers into nulls."""
    for c in df.columns:
        trimmed = F.trim(F.col(c))
        df = df.withColumn(c, F.when(trimmed == "", None).otherwise(trimmed))
    return df


def group_category(col, known, other_map):
    """Keep known options, map known 'Other' answers, everything else = 'Other'."""
    mapping = F.create_map([F.lit(x) for pair in other_map.items() for x in pair])
    return (
        F.when(col.isNull(), None)
        .when(col.isin(known), col)
        .otherwise(F.coalesce(mapping[F.lower(col)], F.lit("Other")))
    )


def role_from_answer(col):
    """Turn the long Q2 answer into a short role code."""
    text = F.lower(col)
    return (
        F.when(text.contains("looking for a change"), "changer")
        .when(text.contains("looking for a job"), "seeker")
        .when(text.contains("got a job"), "hired")
        .when(text.contains("recruiter"), "recruiter")
    )


def union_all(frames):
    return reduce(DataFrame.unionByName, frames)


def explode_multiselect(df, source_col, options, context, value_name):
    """One row per selected option. Unknown leftover text becomes 'Other'."""
    col = F.col(source_col)
    frames = [
        df.where(col.contains(opt)).select(
            "response_id", F.lit(context).alias("context"), F.lit(opt).alias(value_name)
        )
        for opt in options
    ]
    leftover = col
    for opt in options:
        leftover = F.regexp_replace(leftover, re.escape(opt), "")
    leftover = F.regexp_replace(leftover, r"[,\s]", "")
    frames.append(
        df.where(col.isNotNull() & (leftover != "")).select(
            "response_id", F.lit(context).alias("context"), F.lit("Other").alias(value_name)
        )
    )
    return union_all(frames)


def unpivot_grid(df, prefix, items, group):
    """One row per (response, factor) with an integer rating."""
    frames = [
        df.select(
            "response_id",
            F.lit(group).alias("respondent_group"),
            F.lit(code).alias("factor"),
            F.col(f"{prefix}_{code}").try_cast("int").alias("rating"),
        )
        for code, _ in items
    ]
    return union_all(frames).where(F.col("rating").isNotNull())


# ---------- silver tables ----------

def build_respondents(df, source_file):
    """One clean row per survey response."""
    return df.select(
        "response_id",
        F.try_to_timestamp(F.col("submitted_at"), F.lit(TIMESTAMP_FORMAT)).alias("submitted_at"),
        role_from_answer(F.col("role_raw")).alias("role"),
        F.col("consent").isNotNull().alias("consent_given"),
        F.coalesce("cand_country", "rec_country").alias("country"),
        group_category(F.coalesce("cand_industry", "rec_industry"),
                       KNOWN_INDUSTRIES, INDUSTRY_OTHER_MAP).alias("industry"),
        group_category(F.coalesce("cand_role_type", "rec_role_type"),
                       KNOWN_ROLE_TYPES, ROLE_TYPE_OTHER_MAP).alias("role_type"),
        F.coalesce("cand_experience", "rec_experience").alias("experience"),
        F.coalesce("cand_age_band", "rec_age_band").alias("age_band"),
        "seek_time_looking", "seek_applications", "seek_interviews",
        "seek_referrals",
        F.col("seek_stress").try_cast("int").alias("seek_stress"),
        "change_tenure", "change_reason", "change_field",
        "hired_search_length", "hired_applications", "hired_channel",
        "hired_job_wanted",
        "rec_applications_per_role", "rec_ai_screening",
        F.lit("v1").alias("survey_version"),
        F.lit(source_file).alias("source_file"),
    )


def build_factor_ratings(df):
    return union_all([
        unpivot_grid(df, "seek_help", FACTORS, "candidate"),
        unpivot_grid(df, "hired_help", FACTORS, "hired"),
        unpivot_grid(df, "rec_help", FACTORS, "recruiter"),
    ])


def build_market_ratings(df):
    return unpivot_grid(df, "market", MARKET, "candidate").drop("respondent_group")


def build_open_text(df):
    frames = [
        df.where(F.col(c).isNotNull()).select(
            "response_id", F.lit(q).alias("question"), F.col(c).alias("answer")
        )
        for c, q in [
            ("seek_hardest_part", "hardest_part"),
            ("hired_what_helped", "what_helped"),
            ("rec_tip", "recruiter_tip"),
        ]
    ]
    return union_all(frames)


def save(df, name):
    LOCAL_SILVER.mkdir(parents=True, exist_ok=True)
    df.toPandas().to_parquet(LOCAL_SILVER / f"{name}.parquet", index=False)
    print(f"Saved silver/{name}.parquet: {df.count()} rows")


if __name__ == "__main__":
    blob_name, path = download_latest_bronze()
    problems = validate_header(read_raw_header(path))
    if problems:
        raise SystemExit("Schema check failed:\n" + "\n".join(problems))

    spark = get_spark()
    raw = spark.read.csv(str(path), header=True, multiLine=True, escape='"')
    df = clean_text(raw.toDF(*CLEAN_NAMES)).withColumn(
        "response_id", F.substring(F.sha2(F.col("submitted_at"), 256), 1, 16)
    )

    tables = {
        "respondents": build_respondents(df, blob_name),
        "factor_ratings": build_factor_ratings(df),
        "market_ratings": build_market_ratings(df),
        "channels_used": union_all([
            explode_multiselect(df, "seek_channels_used", CHANNELS, "searching", "channel"),
            explode_multiselect(df, "hired_channels_used", CHANNELS, "hired", "channel"),
        ]),
        "improvements": union_all([
            explode_multiselect(df, "seek_improvements", IMPROVEMENTS, "searching", "action"),
            explode_multiselect(df, "hired_improvements", IMPROVEMENTS, "hired", "action"),
        ]),
        "reject_reasons": explode_multiselect(
            df, "rec_reject_reasons", REJECT_REASONS, "recruiter", "reason"
        ),
        "open_text": build_open_text(df),
    }

    # ---------- data quality ----------
    total = tables["respondents"].count()
    valid, quarantine, log = check_respondents(tables["respondents"])
    enforce_threshold(total, quarantine.count())

    tables["respondents"] = valid
    valid_ids = valid.select("response_id")
    for name in ["factor_ratings", "market_ratings", "channels_used",
                 "improvements", "reject_reasons", "open_text"]:
        tables[name] = keep_valid_respondents(tables[name], valid_ids)
    for name in ["factor_ratings", "market_ratings"]:
        tables[name], entry = check_ratings(tables[name], name)
        log.append(entry)

    tables["dq_log"] = build_log(spark, log, blob_name)
    tables["quarantine"] = quarantine

    print("Data quality results:")
    tables["dq_log"].select("check_name", "table_name", "rows_checked",
                            "rows_failed", "status").show(truncate=False)

    for name, table in tables.items():
        save(table, name)
    upload_layer(LOCAL_SILVER, "silver", list(tables.keys()), RUN_ID)
    spark.stop()