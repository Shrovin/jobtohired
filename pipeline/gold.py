"""Silver -> gold: build a star schema (dimensions + facts) for Power BI."""
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from dq import RUN_ID
from lake import upload_layer
from read_bronze import get_spark

BASE = Path(__file__).parent / "_data"
LOCAL_SILVER = BASE / "silver"
LOCAL_GOLD = BASE / "gold"

ROLES = [  # role, label, sort order
    ("seeker", "Job seeker", 1),
    ("changer", "Job changer", 2),
    ("hired", "Recently hired", 3),
    ("recruiter", "Recruiter", 4),
]
FACTOR_LABELS = {
    "referrals": "Referrals / who you know",
    "many_applications": "Applying to many jobs",
    "certifications": "Certifications",
    "degree": "Degree / qualifications",
    "experience": "Work experience",
    "projects": "Portfolio / projects",
    "tailored_cv": "Tailored CV",
    "interview_skills": "Interview skills",
    "ai": "AI in hiring",
    "fewer_junior": "Fewer junior roles",
    "economy": "Economy & cost of living",
    "conflicts": "Global conflicts",
    "visa": "Visa / work permit rules",
    "applicant_volume": "Too many applicants",
}
MARKET_FACTORS = {"ai", "fewer_junior", "economy", "conflicts", "visa", "applicant_volume"}
DIM_COLUMNS = ["country", "industry", "role_type", "experience", "age_band"]


def read_silver(spark, name: str) -> DataFrame:
    """Read a silver parquet file (via pandas, to avoid Spark's nanosecond-timestamp issue)."""
    return spark.createDataFrame(pd.read_parquet(LOCAL_SILVER / f"{name}.parquet"))


def build_dim(df: DataFrame, col: str) -> DataFrame:
    """One row per distinct value, with a surrogate key. Blanks become 'Unknown'."""
    values = df.select(F.coalesce(F.col(col), F.lit("Unknown")).alias(col)).distinct()
    return values.withColumn(f"{col}_key", F.row_number().over(Window.orderBy(col))).select(f"{col}_key", col)


def build_dim_role(spark) -> DataFrame:
    rows = [(i + 1, role, label, order) for i, (role, label, order) in enumerate(ROLES)]
    return spark.createDataFrame(rows, ["role_key", "role", "role_label", "role_sort"])


def build_dim_factor(spark, ratings: DataFrame) -> DataFrame:
    names = sorted(r["factor"] for r in ratings.select("factor").distinct().collect())
    rows = [
        (i + 1, name, FACTOR_LABELS.get(name, name.replace("_", " ").title()),
         "market" if name in MARKET_FACTORS else "job_search")
        for i, name in enumerate(names)
    ]
    return spark.createDataFrame(rows, ["factor_key", "factor", "factor_label", "factor_type"])


def build_dim_date(respondents: DataFrame) -> DataFrame:
    bounds = respondents.select(F.min(F.to_date("submitted_at")).alias("start"),
                                F.max(F.to_date("submitted_at")).alias("end"))
    dates = bounds.select(F.explode(F.sequence("start", "end")).alias("date"))
    return dates.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.date_format("date", "MMM").alias("month_name"),
        F.weekofyear("date").alias("week"),
        F.date_format("date", "EEE").alias("day_name"),
        F.dayofweek("date").alias("day_of_week"),
    )


def build_fact_responses(respondents: DataFrame, dims: dict, dim_role: DataFrame) -> DataFrame:
    fact = respondents.withColumn("date_key", F.date_format(F.to_date("submitted_at"), "yyyyMMdd").cast("int"))
    for col in DIM_COLUMNS:
        fact = fact.withColumn(col, F.coalesce(F.col(col), F.lit("Unknown"))).join(dims[col], col, "left")
    fact = fact.join(dim_role.select("role", "role_key"), "role", "left")
    answers = [c for c in respondents.columns if c.startswith(("seek_", "change_", "hired_", "rec_"))]
    keys = ["date_key", "role_key"] + [f"{c}_key" for c in DIM_COLUMNS]
    return fact.select("response_id", "submitted_at", *keys, *answers, "survey_version", "source_file")


def check_no_missing_keys(df: DataFrame, name: str) -> None:
    key_cols = [c for c in df.columns if c.endswith("_key")]
    missing = df.filter(F.greatest(*[F.col(c).isNull().cast("int") for c in key_cols]) == 1).count()
    if missing:
        raise SystemExit(f"STOP: {name} has {missing} rows with a missing key")


def check_count(actual: int, expected: int, name: str) -> None:
    status = "PASS" if actual == expected else "FAIL"
    print(f"{status}  {name}: {actual} rows (expected {expected})")
    if status == "FAIL":
        raise SystemExit(f"STOP: {name} row count does not match silver")


def save(df: DataFrame, name: str) -> None:
    LOCAL_GOLD.mkdir(parents=True, exist_ok=True)
    pdf = df.toPandas()
    pdf.to_parquet(LOCAL_GOLD / f"{name}.parquet", index=False)
    print(f"Saved gold/{name}.parquet: {len(pdf)} rows")


if __name__ == "__main__":
    spark = get_spark()

    respondents = read_silver(spark, "respondents")
    factor = read_silver(spark, "factor_ratings")
    market = read_silver(spark, "market_ratings")
    channels = read_silver(spark, "channels_used")
    improvements = read_silver(spark, "improvements")
    rejects = read_silver(spark, "reject_reasons")
    open_text = read_silver(spark, "open_text")

    # --- Dimensions ---
    ratings = factor.select("response_id", "respondent_group", "factor", "rating").unionByName(
        market.select("response_id", F.lit("candidate").alias("respondent_group"), "factor", "rating"))
    dims = {col: build_dim(respondents, col) for col in DIM_COLUMNS}
    dim_role = build_dim_role(spark)
    dim_factor = build_dim_factor(spark, ratings)
    dim_date = build_dim_date(respondents)

    # --- Facts ---
    fact_responses = build_fact_responses(respondents, dims, dim_role)
    resp_keys = fact_responses.select("response_id", "date_key", "role_key", *[f"{c}_key" for c in DIM_COLUMNS])

    fact_ratings = (ratings.join(dim_factor.select("factor", "factor_key"), "factor", "left")
                    .join(resp_keys, "response_id", "inner")
                    .select("response_id", "factor_key", "respondent_group", "rating", *resp_keys.columns[1:]))

    choices = (channels.select("response_id", "context", F.lit("channel").alias("question"), F.col("channel").alias("choice"))
               .unionByName(improvements.select("response_id", "context", F.lit("improvement").alias("question"), F.col("action").alias("choice")))
               .unionByName(rejects.select("response_id", "context", F.lit("reject_reason").alias("question"), F.col("reason").alias("choice"))))
    fact_choices = choices.join(resp_keys, "response_id", "inner")
    fact_open_text = open_text.join(resp_keys, "response_id", "inner")

    # --- Checks: gold must reconcile with silver ---
    print("\nGold checks:")
    check_count(fact_responses.count(), respondents.count(), "fact_responses")
    check_count(fact_ratings.count(), factor.count() + market.count(), "fact_ratings")
    check_count(fact_choices.count(), channels.count() + improvements.count() + rejects.count(), "fact_choices")
    check_count(fact_open_text.count(), open_text.count(), "fact_open_text")
    for name, df in [("fact_responses", fact_responses), ("fact_ratings", fact_ratings),
                     ("fact_choices", fact_choices), ("fact_open_text", fact_open_text)]:
        check_no_missing_keys(df, name)
    print("PASS  no missing keys in any fact table\n")

    tables = {
        "dim_role": dim_role, "dim_factor": dim_factor, "dim_date": dim_date,
        **{f"dim_{c}": dims[c] for c in DIM_COLUMNS},
        "fact_responses": fact_responses, "fact_ratings": fact_ratings,
        "fact_choices": fact_choices, "fact_open_text": fact_open_text,
    }
    for name, table in tables.items():
        save(table, name)
    upload_layer(LOCAL_GOLD, "gold", list(tables.keys()), RUN_ID)
    spark.stop()