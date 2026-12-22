from pathlib import Path
import urllib.request
import logging
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
# Project folders
ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
OUTPUT = ROOT / "outputs"
LOGS = ROOT / "logs"

DATA.mkdir(exist_ok=True)
OUTPUT.mkdir(exist_ok=True)
LOGS.mkdir(exist_ok=True)

# Dataset source
URL = "https://catalog.ourworldindata.org/emissions/owid_co2/owid_co2.csv"
CSV_FILE = DATA / "owid_co2.csv"

# Logging setup
logging.basicConfig(
    filename=LOGS / "pipeline.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    force=True
)
def main():

    start_time = time.time()
    print("Starting CivicData CO2 Pipeline...")

    # Step 1: Download dataset if not available
    if not CSV_FILE.exists():
        print("Downloading dataset...")
        urllib.request.urlretrieve(URL, CSV_FILE)

    # Step 2: Start Spark
    spark = (
        SparkSession.builder
        .appName("CivicData-CO2-Pipeline")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    try:
        # Step 3: Read dataset
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(CSV_FILE))
        )

        original_rows = df.count()

        print("Original rows:", original_rows)
        print("Total columns:", len(df.columns))

        logging.info("Original rows: %s", original_rows)
        logging.info("Total columns: %s", len(df.columns))

        # Step 4: Validate schema
        required = {"country", "year", "co2"}
        missing = required - set(df.columns)

        if missing:
            raise ValueError(f"Missing required columns: {missing}")

        print("Schema validation passed.")

        # Step 5: Data quality checks
        duplicate_rows = original_rows - df.dropDuplicates().count()

        missing_country = df.filter(
            F.col("country").isNull()
        ).count()

        missing_year = df.filter(
            F.col("year").isNull()
        ).count()

        missing_co2 = df.filter(
            F.col("co2").isNull()
        ).count()

        print("Duplicate rows:", duplicate_rows)
        print("Missing country:", missing_country)
        print("Missing year:", missing_year)
        print("Missing CO2:", missing_co2)

        logging.info("Duplicate rows: %s", duplicate_rows)
        logging.info("Missing country: %s", missing_country)
        logging.info("Missing year: %s", missing_year)
        logging.info("Missing CO2: %s", missing_co2)

        # Step 6: Clean data
        cleaned = (
            df.dropDuplicates()
            .withColumn("year", F.col("year").cast("int"))
            .withColumn("co2", F.col("co2").cast("double"))
            .filter(F.col("country").isNotNull())
            .filter(F.col("year").isNotNull())
            .filter(F.col("co2").isNotNull())
            .filter(F.col("co2") >= 0)
        )

        cleaned_rows = cleaned.count()

        print("Cleaned rows:", cleaned_rows)
        print("Rows removed:", original_rows - cleaned_rows)

        logging.info("Cleaned rows: %s", cleaned_rows)
        logging.info("Rows removed: %s", original_rows - cleaned_rows)

        # Step 7: Save cleaned data using Pandas and PyArrow
        cleaned.toPandas().to_parquet(
            OUTPUT / "cleaned_co2.parquet",
            index=False
        )

        print("Cleaned data saved.")

        # Step 8: Latest CO2 emissions by country
        country_data = cleaned.filter(
            F.col("iso_code").rlike("^[A-Z]{3}$")
        )

        latest_years = (
            country_data.groupBy("country")
            .agg(F.max("year").alias("latest_year"))
        )

        latest = (
            country_data.alias("c")
            .join(
                latest_years.alias("l"),
                (F.col("c.country") == F.col("l.country"))
                & (F.col("c.year") == F.col("l.latest_year"))
            )
            .select(
                F.col("c.country").alias("country"),
                F.col("c.year").alias("year"),
                F.col("c.co2").alias("co2")
            )
            .orderBy(F.desc("co2"))
        )
        
        latest.toPandas().to_parquet(
            OUTPUT / "latest_country_co2.parquet",
            index=False
        )

        # Step 9: World CO2 emissions trend
        world = (
            cleaned.filter(F.col("country") == "World")
            .select("year", "co2")
            .orderBy("year")
        )

        world.toPandas().to_parquet(
            OUTPUT / "world_co2_trend.parquet",
            index=False
        )

        # Step 10: Execution summary
        duration = round(time.time() - start_time, 2)

        logging.info("Pipeline execution time: %s seconds", duration)
        logging.info("Pipeline completed successfully")

        print("Execution time:", duration, "seconds")
        print("Pipeline completed successfully!")
        print("Check the outputs folder.")

    except Exception:
        logging.exception("Pipeline failed")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()