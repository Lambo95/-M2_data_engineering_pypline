"""Per testare inserisci copia ed incolla insieme o un file per volta dalla cartella #4_protoype_file_jsonl alla cartella json"""

import os
import time
import json
import pandas as pd
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

DATA_DIR = "data_local/json"

# Dizionario globale per il conteggio live
region_counts = {}

def process_new_file(path: str):
    """
    Legge un file JSON/JSONL e aggiorna il conteggio delle transazioni per region_id.
    """
    global region_counts

    try:
        # JSONL → una transazione per riga
        df = pd.read_json(path, lines=True)

        # Conta le transazioni per region_id
        counts = df["region_id"].value_counts()

        # Aggiorna il dizionario globale
        for region_id, count in counts.items():
            region_counts[region_id] = region_counts.get(region_id, 0) + int(count)

        # Stampa aggiornamento live
        print("\n Nuovo file rilevato:", os.path.basename(path))
        print("Aggiornamento transazioni per region:")
        for region_id, total in sorted(region_counts.items()):
            print(f"  Region {region_id}: {total} transazioni")

        print("-" * 40)

    except Exception as e:
        print(f"Errore nel processare {path}: {e}")

class NewFileHandler(FileSystemEventHandler):
    """
    Handler che intercetta nuovi file nella cartella.
    """
    def on_created(self, event):
        if event.is_directory:
            return
        if event.src_path.endswith(".json") or event.src_path.endswith(".jsonl"):
            process_new_file(event.src_path)

def start_monitoring():
    """
    Avvia il monitoraggio live della cartella data_local/json/.
    """
    print(f"Monitoraggio live della cartella: {DATA_DIR}")
    print("In attesa di nuovi file...\n")

    event_handler = NewFileHandler()
    observer = Observer()
    observer.schedule(event_handler, DATA_DIR, recursive=False)
    observer.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Monitoraggio interrotto.")
        observer.stop()

    observer.join()

if __name__ == "__main__":
    start_monitoring()
