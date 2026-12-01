
import math

from pyspark.ml import Pipeline

from pyspark.ml.feature import (
    HashingTF,
    IDF,
    Normalizer
)

from spark_config import create_spark_session

from data_loader import load_profiles

from preprocessing import preprocess_profiles


NUM_FEATURES = 4096


def extract_features(profiles, num_features=NUM_FEATURES):
    """Converts preprocessed profiles into normalized TF-IDF vectors."""

    hashing_tf = HashingTF(
        inputCol="filtered_tokens",
        outputCol="raw_features",
        numFeatures=num_features
    )

    idf = IDF(
        inputCol="raw_features",
        outputCol="tfidf_features"
    )

    normalizer = Normalizer(
        inputCol="tfidf_features",
        outputCol="features",
        p=2.0
    )

    pipeline = Pipeline(
        stages=[
            hashing_tf,
            idf,
            normalizer
        ]
    )

    model = pipeline.fit(profiles)

    featured_profiles = model.transform(profiles)

    return featured_profiles, model


if __name__ == "__main__":

    spark = create_spark_session(
        "SmartHelixFeatureExtraction"
    )

    try:

        # Step 1: Load profiles
        profiles = load_profiles(spark)

        # Step 2: Preprocess profiles
        processed_profiles = preprocess_profiles(
            profiles
        )

        # Step 3: Extract TF-IDF features
        featured_profiles, model = extract_features(
            processed_profiles
        )

        print("\n===== FEATURE EXTRACTION =====")

        print(
            "Number of profiles:",
            featured_profiles.count()
        )

        print(
            "Vector dimensions:",
            NUM_FEATURES
        )

        print("\n===== FEATURE VECTORS =====")

        featured_profiles.select(
            "id",
            "name",
            "features"
        ).orderBy("id").show(truncate=False)

        # Step 4: Validate feature vectors
        print("\n===== VECTOR VALIDATION =====")

        rows = featured_profiles.select(
            "id",
            "name",
            "features"
        ).orderBy("id").collect()

        assert len(rows) == 5

        for row in rows:

            vector = row["features"]

            norm = float(vector.norm(2))

            non_zero = vector.numNonzeros()

            print(
                f"Profile {row['id']} | "
                f"{row['name']} | "
                f"Dimensions: {vector.size} | "
                f"Non-zero values: {non_zero} | "
                f"Norm: {norm:.6f}"
            )

            assert vector.size == NUM_FEATURES

            assert non_zero > 0

            assert math.isclose(
                norm,
                1.0,
                abs_tol=1e-6
            )

        print(
            "\nALL FEATURE EXTRACTION TESTS PASSED!"
        )

    finally:
        spark.stop()
