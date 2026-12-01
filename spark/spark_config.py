
import os
import sys

from pathlib import Path
from pyspark.sql import SparkSession


SPARK_DIR = Path(__file__).resolve().parent


def create_spark_session(app_name="SmartHelix"):
    """Creates the shared local Spark session."""

    # Use the same Python environment for Spark workers
    os.environ["PYSPARK_PYTHON"] = sys.executable

    # Make local Spark modules available to Python workers
    existing_path = os.environ.get("PYTHONPATH", "")

    python_paths = [
        path for path in existing_path.split(os.pathsep)
        if path
    ]

    if str(SPARK_DIR) not in python_paths:
        python_paths.insert(0, str(SPARK_DIR))

    os.environ["PYTHONPATH"] = os.pathsep.join(
        python_paths
    )

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


if __name__ == "__main__":

    spark = create_spark_session()

    try:

        print("Spark initialized successfully!")
        print("Spark version:", spark.version)
        print("Python executable:", sys.executable)
        print("Spark modules directory:", SPARK_DIR)

        spark.range(5).show()

    finally:
        spark.stop()
