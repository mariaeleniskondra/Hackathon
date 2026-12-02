import os
import sys

from pathlib import Path
from pyspark.sql import SparkSession


SPARK_DIR = Path(__file__).resolve().parent


def create_spark_session(app_name="SmartHelix"):
    """Creates the shared local Spark session."""

    os.environ["PYSPARK_PYTHON"] = sys.executable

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

    master = os.environ.get(
        "SMARTHELIX_SPARK_MASTER", "local[2]"
    )

    driver_memory = os.environ.get(
        "SMARTHELIX_SPARK_MEMORY", "2g"
    )

    shuffle_partitions = os.environ.get(
        "SMARTHELIX_SPARK_PARTITIONS", "8"
    )

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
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

        print("\n===== SPARK CONFIGURATION =====")

        print("Spark master:", spark.sparkContext.master)

        print(
            "Driver memory:",
            spark.conf.get("spark.driver.memory")
        )

        print(
            "Shuffle partitions:",
            spark.conf.get("spark.sql.shuffle.partitions")
        )

        print(
            "Default parallelism:",
            spark.sparkContext.defaultParallelism
        )

        heap_bytes = (
            spark.sparkContext._jvm.java.lang.Runtime
            .getRuntime().maxMemory()
        )

        print(
            f"Actual JVM heap limit: "
            f"{heap_bytes / (1024 ** 3):.2f} GiB"
        )

        print("\n===== SPARK TEST =====")

        spark.range(5).show()

        print("\nSPARK CONFIGURATION TEST PASSED!")

    finally:
        spark.stop()
