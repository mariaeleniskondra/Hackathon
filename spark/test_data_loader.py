
from pathlib import Path

from spark_config import create_spark_session

from data_loader import (
    load_profiles,
    load_export,
    PROFILE_SCHEMA
)


ROOT_DIR = Path(__file__).resolve().parents[1]

EXPORT_PATH = (
    ROOT_DIR / "tests" / "fixtures" / "export_sample.json"
)


def run_tests():

    spark = create_spark_session("SmartHelixDataLoaderTest")

    try:

        # Test 1: Original JSON format
        print("\n===== TEST 1: ORIGINAL JSON =====")

        original_profiles = load_profiles(spark)

        original_count = original_profiles.count()

        assert original_count == 5

        assert original_profiles.schema == PROFILE_SCHEMA

        print("Profiles loaded:", original_count)
        print("TEST 1 PASSED")


        # Test 2: Export JSON format
        print("\n===== TEST 2: EXPORT JSON =====")

        exported_profiles, data_revision = load_export(
            spark,
            EXPORT_PATH
        )

        exported_count = exported_profiles.count()

        assert exported_count == 5

        assert exported_profiles.schema == PROFILE_SCHEMA

        print("Profiles loaded:", exported_count)
        print("TEST 2 PASSED")


        # Test 3: Data revision
        print("\n===== TEST 3: DATA REVISION =====")

        assert data_revision == 1

        print("Data revision:", data_revision)
        print("TEST 3 PASSED")


        # Test 4: Data consistency
        print("\n===== TEST 4: DATA CONSISTENCY =====")

        original_rows = original_profiles.orderBy("id").collect()

        exported_rows = exported_profiles.orderBy("id").collect()

        assert original_rows == exported_rows

        print("Original and exported profiles are identical")
        print("TEST 4 PASSED")


        # Test 5: Missing file
        print("\n===== TEST 5: MISSING FILE =====")

        try:
            load_export(
                spark,
                ROOT_DIR / "tests" / "fixtures" / "missing_export.json"
            )

        except FileNotFoundError:
            print("Missing file handled correctly")

        else:
            raise AssertionError("Expected FileNotFoundError")

        print("TEST 5 PASSED")


        print("\n===== EXPORTED PROFILES =====")

        exported_profiles.select(
            "id",
            "name",
            "category"
        ).orderBy("id").show(truncate=False)


        print("\nALL DATA LOADER TESTS PASSED SUCCESSFULLY!")


    finally:
        spark.stop()


if __name__ == "__main__":
    run_tests()
