import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.functions import broadcast

def create_spark_session(app_name: str = "ETL_Progetto"):
    """
    Crea e restituisce una SparkSession configurata per esecuzione locale.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")  
        .config("spark.sql.shuffle.partitions", "8")  
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def read_parquet_sources(spark: SparkSession, base_dir: str = "data_local"):
    """
    Legge le tabelle Parquet e restituisce tre DataFrame Spark:
    transactions_df, products_df, regions_df
    """
    parquet_dir = os.path.join(base_dir, "parquet_normalized")
    parquet_dir_spark = parquet_dir.replace("\\", "/")

    # Trova tutti i batch
    batch_files = [
        f"{parquet_dir_spark}/{f}"
        for f in os.listdir(parquet_dir)
        if f.startswith("transactions_batch_") and f.endswith(".parquet")
    ]

    if not batch_files:
        raise FileNotFoundError("Nessun file transactions_batch_*.parquet trovato!")

    print("File trovati:")
    for f in batch_files:
        print(" -", f)

    transactions_df = spark.read.parquet(*batch_files)
    products_df = spark.read.parquet(f"{parquet_dir_spark}/products.parquet")
    regions_df = spark.read.parquet(f"{parquet_dir_spark}/regions.parquet")

    return transactions_df, products_df, regions_df

def prepare_lookup_tables(products_df: DataFrame, regions_df: DataFrame) -> tuple:
    """
    Riduce le lookup tables alle colonne necessarie e forza tipi coerenti.
    Restituisce products_small, regions_small.
    """
    products_small = products_df.select(
        F.col("product_id").cast("int"),
        F.col("category")
    )
    regions_small = regions_df.select(
        F.col("region_id").cast("int"),
        F.col("region_name")
    )
    return products_small, regions_small

def transform_join_transactions(transactions_df: DataFrame,
                                products_small: DataFrame,
                                regions_small: DataFrame,
                                use_broadcast_products: bool = False) -> DataFrame:
    """
    Esegue i join per le transazioni con category e region_name.
    Restituisce un DataFrame con colonne:
    transaction_id, region_name, category, amount, year
    """
    # Forza tipi coerenti nelle transazioni
    tx = (transactions_df
          .withColumn("product_id", F.col("product_id").cast("int"))
          .withColumn("region_id", F.col("region_id").cast("int"))
          .withColumn("amount", F.col("amount").cast("double"))
          .withColumn("year", F.col("year").cast("int"))
         )

    # Join transazioni -> prodotti 
    if use_broadcast_products:
        tx_prod = tx.join(broadcast(products_small), on="product_id", how="left")
    else:
        tx_prod = tx.join(products_small, on="product_id", how="left")

    # Join con regioni
    tx_prod_region = tx_prod.join(regions_small, on="region_id", how="left")

    # Seleziona colonne finali
    result = tx_prod_region.select(
        F.col("transaction_id"),
        F.col("region_name"),
        F.col("category"),
        F.col("amount"),
        F.col("year")
    )

    # Filtri di pulizia: rimuovi righe con valori critici mancanti
    result_clean = result.filter(
        F.col("transaction_id").isNotNull() &
        F.col("amount").isNotNull()
    )

    return result_clean

def write_processed_sales(df: DataFrame, output_dir: str = "data_local/processed_sales"):
    """
    Scrive il DataFrame in formato Parquet partizionato per 'year'.
    """
    df.write.mode("overwrite").partitionBy("year").parquet(output_dir)
    print(f"Risultato scritto in {output_dir} partizionato per year.")

if __name__ == "__main__":
    spark = create_spark_session("ETL_Progetto")
    try:
        # 1. Read
        tx_df, prod_df, reg_df = read_parquet_sources(spark, base_dir="data_local")

        # 2. Prepare lookup
        products_small, regions_small = prepare_lookup_tables(prod_df, reg_df)

        # 3. Transform (join)
        processed_df = transform_join_transactions(tx_df, products_small, regions_small, use_broadcast_products=False)

        # 4. Controlli 
        print("\nSchema risultato dopo join:")
        processed_df.printSchema()

        print("\nEsempio righe risultato:")
        processed_df.show(10, truncate=False)

        # Azioni per controllo
        total_rows = processed_df.count()
        null_category = processed_df.filter(F.col("category").isNull()).count()
        null_region = processed_df.filter(F.col("region_name").isNull()).count()

        print(f"\nConteggio righe risultato: {total_rows}")
        print(f"Righe con category NULL: {null_category}")
        print(f"Righe con region_name NULL: {null_region}")

        # Salva il risultato partizionato per year
        write_processed_sales(processed_df, output_dir="data_local/processed_sales")

    finally:
        spark.sparkContext.cancelAllJobs()
        spark.stop()