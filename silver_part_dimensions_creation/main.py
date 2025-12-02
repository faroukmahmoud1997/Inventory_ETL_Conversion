# silver_parts_dimension_builder.py
#!/usr/bin/env python3
import os
import sys
import logging
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import ensure_directory, SILVER_PARTS_VALIDATED_OUTPUT, SILVER_PART_DIMENSIONS_OUTPUT, SILVER_PARTS_ENRICHED_OUTPUT
from common_utils import create_spark_session

# =============================
# Logging
# =============================
logger = logging.getLogger("silver_parts_dimension_builder")
logger.setLevel(logging.INFO)

formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")

console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

file_handler = logging.FileHandler("silver_parts_dimension_builder.log", encoding="utf-8")
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

# =============================
# Config
# =============================
JOB_NAME = "silver_parts_dimension_builder"

INPUT_DIR = str(SILVER_PARTS_VALIDATED_OUTPUT)

# Dimension outputs
OUT_DIM_GRADE         = str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_grade")
OUT_DIM_PACKAGE       = str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_package")
OUT_DIM_MANUFACTURER  = str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_manufacturer")
OUT_DIM_PL            = str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_pl")
OUT_DIM_COMMODITY     = str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_commodity")

# Enriched fact output
OUT_PARTS_ENRICHED    = str(SILVER_PARTS_ENRICHED_OUTPUT)

# Dimension config (source column name in parts & FK column name)
DIMENSION_CONFIG = {
    "grade":        {"source_column": "part_grade",     "id_column": "grade_id"},
    "package":      {"source_column": "package_name",   "id_column": "package_id"},
    "manufacturer": {"source_column": "z2_manufacturer","id_column": "manufacturer_id"},
    "pl":           {"source_column": "pl_name",        "id_column": "pl_id"},
}

# Helpers
def _clean_str(col: F.Column) -> F.Column:
    return (F.when(col.isNull(), F.lit(None))
             .when(F.trim(col.cast("string")) == "", F.lit(None))
             .otherwise(F.trim(col.cast("string"))))

def df_is_empty(df: DataFrame) -> bool:
    try:
        return df.isEmpty()
    except AttributeError:
        return df.limit(1).count() == 0

# =============================
# Dimension Table Creation
# =============================
def create_dimension_table(spark: SparkSession, df: DataFrame, dimension_name: str, source_column: str) -> DataFrame:
    """
    Create a dimension DF with columns: id, name, processing_timestamp
    IDs are stable (1..N) via row_number() over the sorted distinct names.
    """
    logger.info(f"Creating dimension table for: {dimension_name}")

    if source_column not in df.columns:
        logger.warning(f"Column {source_column} not found for {dimension_name}")
        return spark.createDataFrame([], "id long, name string, processing_timestamp timestamp")

    cleaned_col = f"{source_column}_clean"
    base = (df.select(_clean_str(F.col(source_column)).alias(cleaned_col))
              .filter(F.col(cleaned_col).isNotNull())
              .dropDuplicates([cleaned_col])
              .orderBy(F.col(cleaned_col).asc_nulls_last()))

    if df_is_empty(base):
        logger.warning(f"No values found for dimension: {dimension_name}")
        return spark.createDataFrame([], "id long, name string, processing_timestamp timestamp")

    win = Window.orderBy(F.col(cleaned_col).asc_nulls_last())
    dim = (base.withColumn("id", F.row_number().over(win))
              .withColumn("name", F.col(cleaned_col))
              .withColumn("processing_timestamp", F.current_timestamp())
              .select("id", "name", "processing_timestamp"))
    logger.info(f"Created dimension table for {dimension_name} with {dim.count()} records")
    return dim

# =============================
# Commodity Hierarchy (3 levels)
# =============================
def create_commodity_hierarchy(spark: SparkSession, df: DataFrame) -> DataFrame:
    """
    Build a single hierarchical dimension DF with columns:
      id, name, level (0/1/2), parent_id, processing_timestamp
    Level0: commodity, Level1: subcommodity (parent=commodity), Level2: subsubcommodity (parent=subcommodity)
    """
    logger.info("Creating commodity hierarchy dimension table")

    # Cleaned base columns
    c  = _clean_str(F.col("commodity")).alias("commodity_clean")
    s  = _clean_str(F.col("subcommodity")).alias("subcommodity_clean")
    ss = _clean_str(F.col("subsubcommodity")).alias("subsubcommodity_clean")
    base = df.select(c, s, ss).dropDuplicates()

    # ---------- Level 0 (commodity) ----------
    lvl0 = (base.select("commodity_clean")
                 .filter(F.col("commodity_clean").isNotNull())
                 .dropDuplicates()
                 .orderBy("commodity_clean"))

    if df_is_empty(lvl0):
        logger.warning("No commodity hierarchy data found")
        return spark.createDataFrame([], "id long, name string, level int, parent_id long, processing_timestamp timestamp")

    win0 = Window.orderBy(F.col("commodity_clean").asc_nulls_last())
    dim0 = (lvl0.withColumn("id", F.row_number().over(win0))
               .withColumn("name", F.col("commodity_clean"))
               .withColumn("level", F.lit(0))
               .withColumn("parent_id", F.lit(None).cast("long"))
               .withColumn("processing_timestamp", F.current_timestamp())
               .select("id", "name", "level", "parent_id", "processing_timestamp"))
    dim0_count = dim0.count()

    # ---------- Level 1 (subcommodity; parent = commodity) ----------
    lvl1 = (base.select("commodity_clean", "subcommodity_clean")
                 .filter(F.col("commodity_clean").isNotNull() & F.col("subcommodity_clean").isNotNull())
                 .dropDuplicates()
                 .orderBy("commodity_clean", "subcommodity_clean"))

    # get parent_id from level0
    l1_with_parent = (lvl1.join(
        dim0.select(F.col("id").alias("parent_id"),
                    F.col("name").alias("commodity_name")),
        on=(F.col("commodity_clean") == F.col("commodity_name")),
        how="left"
    ))

    win1 = Window.orderBy(F.col("commodity_clean").asc_nulls_last(),
                          F.col("subcommodity_clean").asc_nulls_last())

    # KEEP the keys here (commodity_clean, subcommodity_clean)
    dim1_core = (l1_with_parent
                 .withColumn("id", F.row_number().over(win1) + F.lit(dim0_count))
                 .select("id", "commodity_clean", "subcommodity_clean", "parent_id"))

    dim1 = (dim1_core
            .withColumn("name", F.col("subcommodity_clean"))
            .withColumn("level", F.lit(1))
            .withColumn("processing_timestamp", F.current_timestamp())
            .select("id", "name", "level", "parent_id", "processing_timestamp"))
    dim1_count = dim1.count()

    # ---------- Level 2 (subsubcommodity; parent = subcommodity) ----------
    lvl2 = (base.select("commodity_clean", "subcommodity_clean", "subsubcommodity_clean")
                 .filter(F.col("commodity_clean").isNotNull() &
                         F.col("subcommodity_clean").isNotNull() &
                         F.col("subsubcommodity_clean").isNotNull())
                 .dropDuplicates()
                 .orderBy("commodity_clean", "subcommodity_clean", "subsubcommodity_clean"))

    # map (commodity_clean, subcommodity_clean) -> subcommodity_id from dim1_core
    sub_map = (dim1_core
               .select("commodity_clean", "subcommodity_clean",
                       F.col("id").alias("subcommodity_id"))
               .dropDuplicates())

    lvl2_j = (lvl2.join(sub_map, on=["commodity_clean", "subcommodity_clean"], how="left")
                  .withColumnRenamed("subcommodity_id", "parent_id"))

    win2 = Window.orderBy(F.col("commodity_clean").asc_nulls_last(),
                          F.col("subcommodity_clean").asc_nulls_last(),
                          F.col("subsubcommodity_clean").asc_nulls_last())

    dim2 = (lvl2_j
            .withColumn("id", F.row_number().over(win2) + F.lit(dim0_count + dim1_count))
            .withColumn("name", F.col("subsubcommodity_clean"))
            .withColumn("level", F.lit(2))
            .withColumn("processing_timestamp", F.current_timestamp())
            .select("id", "name", "level", "parent_id", "processing_timestamp"))

    # ---------- union levels ----------
    commodity_dim = dim0.unionByName(dim1).unionByName(dim2)
    logger.info(f"Created commodity hierarchy with {commodity_dim.count()} records")
    return commodity_dim


# =============================
# Enrich Parts with Dimension FKs
# =============================
def enrich_parts_with_dimensions(parts_df: DataFrame, dims: dict) -> DataFrame:
    df = parts_df

    # Clean source columns
    for dim_name, cfg in DIMENSION_CONFIG.items():
        src = cfg["source_column"]
        if src in df.columns:
            df = df.withColumn(f"{src}_clean", _clean_str(F.col(src)))

    # Clean hierarchy text columns
    for c in ["commodity", "subcommodity", "subsubcommodity"]:
        if c in df.columns:
            df = df.withColumn(f"{c}_clean", _clean_str(F.col(c)))

    # Simple dimensions
    for dim_name, cfg in DIMENSION_CONFIG.items():
        src = cfg["source_column"]
        fk  = cfg["id_column"]
        if dim_name in dims and src in df.columns:
            dim_df = dims[dim_name]  # id, name, processing_timestamp
            df = (df.join(dim_df.select(F.col("id").alias(f"{fk}"),
                                        F.col("name").alias(f"{src}_dim_name")),
                          on=df[f"{src}_clean"] == F.col(f"{src}_dim_name"),
                          how="left")
                    .drop(f"{src}_dim_name"))

    # Commodity hierarchy levels
    if "commodity" in dims:
        cmd = dims["commodity"]

        # Level 0
        l0 = (cmd.filter(F.col("level") == 0)
                  .select(F.col("id").alias("commodity_id"),
                          F.col("name").alias("commodity_name")))
        df = (df.join(l0, on=df["commodity_clean"] == l0["commodity_name"], how="left")
                .drop("commodity_name"))

        # Level 1
        l1 = (cmd.filter(F.col("level") == 1)
                  .select(F.col("id").alias("subcommodity_id"),
                          F.col("name").alias("subcommodity_name"),
                          F.col("parent_id").alias("subcommodity_parent_id")))
        df = (df.join(l1,
                      on=[df["subcommodity_clean"] == l1["subcommodity_name"],
                          df["commodity_id"] == l1["subcommodity_parent_id"]],
                      how="left")
                .drop("subcommodity_name", "subcommodity_parent_id"))

        # Level 2
        l2 = (cmd.filter(F.col("level") == 2)
                  .select(F.col("id").alias("subsubcommodity_id"),
                          F.col("name").alias("subsubcommodity_name"),
                          F.col("parent_id").alias("subsubcommodity_parent_id")))
        df = (df.join(l2,
                      on=[df["subsubcommodity_clean"] == l2["subsubcommodity_name"],
                          df["subcommodity_id"] == l2["subsubcommodity_parent_id"]],
                      how="left")
                .drop("subsubcommodity_name", "subsubcommodity_parent_id"))

    logger.info("Parts enrichment completed")
    return df

# =============================
# Keep only FK IDs
# =============================
def remove_original_text_columns(df: DataFrame) -> DataFrame:
    columns_to_keep = [
        "part_id", "part_number",
        "grade_id", "package_id", "manufacturer_id", "pl_id",
        "commodity_id", "subcommodity_id", "subsubcommodity_id",
        "end_of_life", "introduction_year", "life_cycle_status",
    ]
    for c in columns_to_keep:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    return df.select(*columns_to_keep)

# =============================
# Augmentation
# =============================
def augment_data(df: DataFrame, source_system: str, run_id: str = None) -> DataFrame:
    out = (df.withColumn("processing_timestamp", F.current_timestamp())
             .withColumn("processing_date", F.lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
             .withColumn("source_system", F.lit(source_system)))
    if run_id:
        out = out.withColumn("run_id", F.lit(run_id))
    return out

# =============================
# Main
# =============================
def main():
    spark = None
    try:
        spark = create_spark_session(JOB_NAME)

        logger.info(f"🚀 Starting job: {JOB_NAME} | Spark {spark.version}")
        logger.info(f"📁 Input directory: {INPUT_DIR}")

        if not os.path.exists(INPUT_DIR):
            raise FileNotFoundError(f"Input folder not found: {INPUT_DIR}")

        parts = spark.read.parquet(INPUT_DIR)
        if df_is_empty(parts):
            logger.warning("No data found in silver_parts_validated.")
            return

        logger.info("📊 Input schema:")
        parts.printSchema()

        # 1) Simple dimensions
        dims = {}
        dims["grade"]        = create_dimension_table(spark, parts, "grade",        DIMENSION_CONFIG["grade"]["source_column"])
        dims["package"]      = create_dimension_table(spark, parts, "package",      DIMENSION_CONFIG["package"]["source_column"])
        dims["manufacturer"] = create_dimension_table(spark, parts, "manufacturer", DIMENSION_CONFIG["manufacturer"]["source_column"])
        dims["pl"]           = create_dimension_table(spark, parts, "pl",           DIMENSION_CONFIG["pl"]["source_column"])

        # 2) Commodity hierarchy
        dims["commodity"] = create_commodity_hierarchy(spark, parts)

        # 3) Enrich parts with FKs
        enriched = enrich_parts_with_dimensions(parts, dims)

        # 4) Keep only FK IDs
        final_parts = remove_original_text_columns(enriched)

        # 5) Add metadata
        final_parts_aug = augment_data(final_parts, "silver_parts_validated", "latest")

        # 6) Write outputs
        ensure_directory(SILVER_PARTS_ENRICHED_OUTPUT)
        final_parts_aug.write.mode("overwrite").parquet(OUT_PARTS_ENRICHED)

        ensure_directory(SILVER_PART_DIMENSIONS_OUTPUT / "dim_grade")
        dims["grade"].write.mode("overwrite").parquet(OUT_DIM_GRADE)

        ensure_directory(SILVER_PART_DIMENSIONS_OUTPUT / "dim_package")
        dims["package"].write.mode("overwrite").parquet(OUT_DIM_PACKAGE)

        ensure_directory(SILVER_PART_DIMENSIONS_OUTPUT / "dim_manufacturer")
        dims["manufacturer"].write.mode("overwrite").parquet(OUT_DIM_MANUFACTURER)

        ensure_directory(SILVER_PART_DIMENSIONS_OUTPUT / "dim_pl")
        dims["pl"].write.mode("overwrite").parquet(OUT_DIM_PL)

        ensure_directory(SILVER_PART_DIMENSIONS_OUTPUT / "dim_commodity")
        dims["commodity"].write.mode("overwrite").parquet(OUT_DIM_COMMODITY)

        logger.info("✅ Job completed successfully!")
        logger.info(f"📦 Enriched parts → {OUT_PARTS_ENRICHED}")
        logger.info(f"📦 Dimensions → {OUT_DIM_GRADE}, {OUT_DIM_PACKAGE}, {OUT_DIM_MANUFACTURER}, {OUT_DIM_PL}, {OUT_DIM_COMMODITY}")

    except Exception as e:
        logger.exception(f"❌ Job failed: {e}")
        raise
    finally:
        if spark is not None:
            spark.stop()
        logger.info("🏁 Job finished.")

if __name__ == "__main__":
    main()
