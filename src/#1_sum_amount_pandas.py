import os
import time
import pandas as pd
from typing import List

# Percorso della cartella con i file JSONL
DATA_DIR = "data_local/json"  

def list_json_files(data_dir: str) -> List[str]:
    """Restituisce la lista ordinata di file .json o .jsonl nella cartella."""
    files = sorted(
        f for f in os.listdir(data_dir)
        if f.lower().endswith(".json") or f.lower().endswith(".jsonl")
    )
    return [os.path.join(data_dir, f) for f in files]

def sum_amounts_file_by_file(data_dir: str) -> float:
    """
    Legge i file JSONL uno per uno con Pandas, calcola la somma della colonna 'amount'
    per ogni file e misura i tempi.
    """
    files = list_json_files(data_dir)
    if not files:
        print("Nessun file JSON trovato in", data_dir)
        return 0.0

    total_amount = 0.0
    total_time = 0.0

    print(f"Trovati {len(files)} file. Inizio elaborazione...\n")

    for idx, path in enumerate(files, start=1):
        print(f"[{idx}/{len(files)}] Leggo {os.path.basename(path)} ...")
        t0 = time.perf_counter()

        df = pd.read_json(path, lines=True)

        t1 = time.perf_counter()
        file_sum = df["amount"].sum()
        elapsed = t1 - t0

        print(f"  Somma file: {file_sum:.2f}  Tempo lettura+sum: {elapsed:.3f} s\n")

        total_amount += float(file_sum)
        total_time += elapsed

    print("Elaborazione completata.")
    print(f"Totale generale amount: {total_amount:.2f}")
    print(f"Tempo totale (somma dei tempi per file): {total_time:.3f} s")

    return total_amount

if __name__ == "__main__":
    start = time.perf_counter()
    total = sum_amounts_file_by_file(DATA_DIR)
    end = time.perf_counter()
    wall_clock = end - start
    print(f"Tempo wall clock totale (incluso overhead): {wall_clock:.3f} s")
