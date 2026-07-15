import os
import pyarrow.parquet as pq
import pyarrow as pa

PARQUET_DIR = "data_local/parquet"
OUT_DIR = "data_local/parquet_normalized"
os.makedirs(OUT_DIR, exist_ok=True)

def inspect_schema(path):
    tbl = pq.read_table(path, columns=[])
    print(f"\nSchema logical types per {os.path.basename(path)}:")
    print(tbl.schema)

def normalize_with_pyarrow(path_in, path_out, target_unit="us"):
    """
    Legge il file Parquet con pyarrow e lo riscrive forzando i timestamp a target_unit.
    target_unit: 'us' (microsecondi) o 'ms' (millisecondi)
    """
    # Legge la tabella completa con pyarrow 
    table = pq.read_table(path_in)

    # Scrive la tabella forzando i timestamp a target_unit
    # coerce_timestamps converte i timestamp in unità target; allow_truncated_timestamps True permette troncamento
    pq.write_table(
        table,
        path_out,
        coerce_timestamps=target_unit,
        allow_truncated_timestamps=True,
        compression="snappy"
    )
    print(f"Riscritto: {os.path.basename(path_in)} -> {os.path.basename(path_out)} (unit={target_unit})")

def main():
    files = sorted(f for f in os.listdir(PARQUET_DIR) if f.endswith(".parquet"))
    if not files:
        print("Nessun file .parquet trovato in", PARQUET_DIR)
        return

    for fname in files:
        in_path = os.path.join(PARQUET_DIR, fname)
        out_path = os.path.join(OUT_DIR, fname)
        try:
            inspect_schema(in_path)  #mostra il tipo logico
            normalize_with_pyarrow(in_path, out_path, target_unit="us")
        except Exception as e:
            print(f"Errore su {fname}: {e}")

if __name__ == "__main__":
    main()
