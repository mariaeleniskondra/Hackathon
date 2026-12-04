
from pathlib import Path

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    ArrayType
)

from pyspark.sql.functions import explode

from spark_config import create_spark_session


ROOT_DIR = Path(__file__).resolve().parents[1]

SAMPLE_PATH = (
    ROOT_DIR / "tests" / "fixtures" / "similarity_sample.json"
)


# Common business profile schema
PROFILE_SCHEMA = StructType([
    StructField("id", LongType(), True),
    StructField("external_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("type", StringType(), True),
    StructField("description", StringType(), True),
    StructField("category", StringType(), True),
    StructField("skills", ArrayType(StringType()), True),
    StructField("services", ArrayType(StringType()), True),
    StructField("products", ArrayType(StringType()), True),
    StructField("needs", ArrayType(StringType()), True),
    StructField("location", StringType(), True),
    StructField("source_id", LongType(), True),
    StructField("source", StringType(), True),
    StructField("source_url", StringType(), True),
    StructField("profile_url", StringType(), True),
    StructField("updated_at", StringType(), True),
])


# Export schema with metadata
EXPORT_SCHEMA = StructType([
    StructField("metadata", StructType([
        StructField("format_version", LongType(), True),
        StructField("data_revision", LongType(), True),
        StructField("exported_at", StringType(), True),
        StructField("profile_count", LongType(), True),
    ]), True),

    StructField("profiles", ArrayType(PROFILE_SCHEMA), True),
])


def load_profiles(spark, file_path=SAMPLE_PATH):
    """Loads profiles from a simple JSON array."""

    file_path = Path(file_path).resolve()

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Profile file not found: {file_path}"
        )

    profiles = (
        spark.read
        .schema(PROFILE_SCHEMA)
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .json(file_path.as_posix())
    )

    return profiles


def load_export(spark, file_path):
    """Loads an export file and returns profiles and data revision."""

    file_path = Path(file_path).resolve()

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Export not found: {file_path}"
        )

    raw = (
        spark.read
        .schema(EXPORT_SCHEMA)
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .json(file_path.as_posix())
    )

    metadata = raw.select(
        "metadata.format_version",
        "metadata.data_revision"
    ).first()

    if metadata is None or metadata["data_revision"] is None:
        raise ValueError("Missing data_revision in export metadata")

    if metadata["format_version"] != 1:
        raise ValueError("Unsupported export format version")

    data_revision = metadata["data_revision"]

    profiles = (
        raw.select(explode("profiles").alias("profile"))
        .select("profile.*")
    )

    return profiles, data_revision


if __name__ == "__main__":

    spark = create_spark_session("SmartHelixDataLoader")

    try:
        profiles = load_profiles(spark)

        print("Profiles loaded successfully!")
        print("Number of profiles:", profiles.count())

        print("\nProfile schema:")
        profiles.printSchema()

        print("\nBusiness profiles:")
        profiles.select(
            "id",
            "name",
            "category",
            "skills"
        ).show(truncate=False)

    finally:
        spark.stop()
