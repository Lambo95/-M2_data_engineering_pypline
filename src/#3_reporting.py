import os
import time
import math
import subprocess
import sys
import pandas as pd
import seaborn as sns
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession, functions as F

# Configurazioni
PARQUET_PATH = os.path.join("data_local", "processed_sales")
OUTPUT_IMAGE = "fatturato_per_categoria.png"

def create_spark():
    spark = (
        SparkSession.builder
        .appName("ETL_Reporting")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.local.dir", "C:\\tmp\\spark")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def main():
    start_all = time.perf_counter()
    spark = create_spark()
    try:
        if not os.path.exists(PARQUET_PATH):
            raise FileNotFoundError(f"Cartella Parquet non trovata: {PARQUET_PATH}")

        t0 = time.perf_counter()
        df = spark.read.parquet(PARQUET_PATH)
        t1 = time.perf_counter()
        print(f"Lettura Parquet completata in {t1 - t0:.3f} s")

        # Aggregazione: fatturato totale per category
        t0 = time.perf_counter()
        agg = df.groupBy("category").agg(F.sum("amount").alias("revenue"))
        agg_sorted = agg.orderBy(F.col("revenue").desc())
        pdf = agg_sorted.toPandas()
        t1 = time.perf_counter()
        print(f"Aggregazione e toPandas() completati in {t1 - t0:.3f} s")

        # Controllo risultato
        pd.set_option('display.float_format', lambda x: f"{x:,.2f}")
        print("\nFatturato totale per category (Pandas):")
        print(pdf)

        if pdf.shape[0] == 0:
            raise ValueError("Aggregazione vuota: nessuna categoria trovata.")

        # Ordina per revenue decrescente
        pdf = pdf.sort_values(by="revenue", ascending=False).reset_index(drop=True)

        # Plot
        sns.set_theme(style="whitegrid")
        plt.figure(figsize=(10, 6))
        ax = sns.barplot(data=pdf, x="category", y="revenue", palette="viridis")
        ax.set_title("Fatturato Totale per Categoria")
        ax.set_xlabel("Categoria")
        ax.set_ylabel("Fatturato (EUR)")
        plt.xticks(rotation=45, ha='right')

        # Annotazioni sulle barre
        for p in ax.patches:
            height = p.get_height()
            if math.isfinite(height):
                ax.annotate(f"{height:,.2f}",
                            (p.get_x() + p.get_width() / 2., height),
                            ha='center', va='bottom', fontsize=9, xytext=(0, 4), textcoords='offset points')

        plt.tight_layout()
        plt.savefig(OUTPUT_IMAGE, dpi=300)
        print(f"Grafico salvato come: {OUTPUT_IMAGE}")

        # Mostra il grafico 
        try:
            plt.show()
        except Exception:
            print("Ambiente headless: immagine salvata ma non mostrata a video.")

        total_time = time.perf_counter() - start_all
        print(f"Tempo totale script: {total_time:.3f} s")

    except Exception as e:
        print("Errore durante l'esecuzione:", e)
    finally:
        try:
            spark.stop()
        except Exception:
            pass

if __name__ == "__main__":
    main()