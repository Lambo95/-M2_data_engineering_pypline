import os
import time
import dask.dataframe as dd

# Percorso della cartella con i file JSONL
DATA_DIR = "data_local/json"  
GLOB_PATTERN = os.path.join(DATA_DIR, "*.jsonl")  

def dask_groupby_mean_amount(glob_pattern: str):
    """
    Legge tutti i file JSON con Dask, raggruppa per regione -->(NB. payment_type non c'è nei file generati)<--
    e calcola la media della colonna 'amount'.
    """
    # 1. Costruisce il Dask DataFrame leggendo tutti i file 
    ddf = dd.read_json(glob_pattern, lines=True)

    # 2. Mostra info sul dataframe per debug
    print("Dask dataframe creato. Partizioni:", ddf.npartitions)
    print("Colonne:", ddf.columns.tolist())

    # 3. Raggruppa per region_id e calcola la media di amount (operazione lazy)
    grouped = ddf.groupby("region_id")["amount"].mean()

    return grouped

if __name__ == "__main__":
    start = time.perf_counter()

    grouped_lazy = dask_groupby_mean_amount(GLOB_PATTERN)

    # 4. Esegui il calcolo e porta il risultato in memoria con .compute()
    t0 = time.perf_counter()
    result = grouped_lazy.compute()
    t1 = time.perf_counter()

    print("\nRisultato (media amount per region_id):")
    print(result)

    print(f"\nTempo compute(): {t1 - t0:.3f} s")
    print(f"Tempo wall clock totale: {time.perf_counter() - start:.3f} s")
