
import csv
import sqlite3
from pathlib import Path

import pandas as pd


# ============================================================
# 1. CHEMINS ET PARAMETRES
# ============================================================

ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = ROOT / "data" / "processed"
OUTPUT_DIR = ROOT / "ml" / "data"

DB_PATH = ROOT / "results" / "serving" / "mr2_batch_v1.sqlite"

VERSION = "v1"

# Traitement complet
CHUNK_SIZE = 50_000
MAX_ROWS = None


SUBSETS = {
    "train": DATA_DIR / "train" / "paysim_train.csv",
    "validation": DATA_DIR / "validation" / "paysim_validation.csv",
    "test": DATA_DIR / "test" / "paysim_test.csv",
}


INPUT_COLUMNS = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "isFraud",
]


OUTPUT_COLUMNS = [
    "step",
    "type",
    "amount",
    "nbOperations24",
    "sommeMontants24",
    "moyenneHistorique24",
    "ecartMontantCourant",
    "tauxTransfer24",
    "tauxCashOut24",
    "historyStatus",
    "hasProfile",
    "isFraud",
]


# ============================================================
# 2. TABLE TEMPORAIRE SQLITE
# ============================================================

def create_temp_table(connection):

    connection.execute("""
        CREATE TEMP TABLE IF NOT EXISTS tx_batch (
            row_id INTEGER PRIMARY KEY,
            step INTEGER NOT NULL,
            type TEXT NOT NULL,
            amount REAL NOT NULL,
            nameOrig TEXT NOT NULL,
            isFraud INTEGER NOT NULL
        )
    """)

    connection.commit()


# ============================================================
# 3. PREPARATION D'UN SOUS-ENSEMBLE
# ============================================================

def prepare_subset(connection, subset, csv_path):

    if not csv_path.exists():
        raise FileNotFoundError(
            f"Fichier introuvable : {csv_path}"
        )

    output_path = OUTPUT_DIR / f"{subset}_features.csv"

    print(f"\nPreparation : {subset}")
    print(f"Source : {csv_path}")
    print(f"Destination : {output_path}")

    create_temp_table(connection)

    total_rows = 0

    with open(csv_path, "r", encoding="utf-8", newline="") as source, \
         open(output_path, "w", encoding="utf-8", newline="") as destination:

        reader = pd.read_csv(
            source,
            usecols=INPUT_COLUMNS,
            chunksize=CHUNK_SIZE
        )

        writer = csv.writer(destination)
        writer.writerow(OUTPUT_COLUMNS)

        for chunk_number, chunk in enumerate(reader, start=1):

            # Respecter une limite si elle est definie
            if MAX_ROWS is not None:
                remaining = MAX_ROWS - total_rows
                chunk = chunk.head(remaining)

            if chunk.empty:
                break

            # Vider le bloc precedent
            connection.execute("DELETE FROM tx_batch")

            # Inserer les transactions du bloc
            transactions = [
                (
                    row_id,
                    int(row.step),
                    str(row.type),
                    float(row.amount),
                    str(row.nameOrig),
                    int(row.isFraud),
                )
                for row_id, row in enumerate(
                    chunk.itertuples(index=False)
                )
            ]

            connection.executemany("""
                INSERT INTO tx_batch
                (row_id, step, type, amount, nameOrig, isFraud)
                VALUES (?, ?, ?, ?, ?, ?)
            """, transactions)

            # Recherche du dernier profil strictement anterieur
            query = """
                SELECT
                    t.step,
                    t.type,
                    t.amount,

                    COALESCE(p.nbOperations24, 0),
                    COALESCE(p.sommeMontants24, 0),
                    COALESCE(p.moyenneHistorique24, 0),
                    COALESCE(p.ecartMontantCourant, 0),
                    COALESCE(p.tauxTransfer24, 0),
                    COALESCE(p.tauxCashOut24, 0),

                    COALESCE(p.historyStatus, 'NO_HISTORY'),

                    CASE
                        WHEN p.nameOrig IS NULL THEN 0
                        ELSE 1
                    END,

                    t.isFraud

                FROM tx_batch t

                LEFT JOIN mr2_profiles p
                    ON p.nameOrig = t.nameOrig
                    AND p.version = ?
                    AND p.step = (
                        SELECT MAX(h.step)
                        FROM mr2_profiles h
                        WHERE h.nameOrig = t.nameOrig
                          AND h.version = ?
                          AND h.step < t.step
                    )

                ORDER BY t.row_id
            """

            cursor = connection.execute(
                query,
                (VERSION, VERSION)
            )

            # Ecriture progressive des resultats
            while True:

                rows = cursor.fetchmany(10_000)

                if not rows:
                    break

                writer.writerows(rows)
                total_rows += len(rows)

            connection.commit()

            print(
                f"{subset} - Bloc {chunk_number} termine. "
                f"Total : {total_rows}"
            )

            if MAX_ROWS is not None and total_rows >= MAX_ROWS:
                break

    print(f"\nFichier genere : {output_path}")
    print(f"Total traite : {total_rows}")

    return total_rows


# ============================================================
# 4. PROGRAMME PRINCIPAL
# ============================================================

def main():

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    if not DB_PATH.exists():
        raise FileNotFoundError(
            f"Base SQLite introuvable : {DB_PATH}"
        )

    print("Connexion a la base historique MR2...")
    print(f"Version des profils : {VERSION}")
    print(f"Taille des blocs : {CHUNK_SIZE}")

    connection = sqlite3.connect(
        f"file:{DB_PATH.as_posix()}?mode=ro",
        uri=True
    )

    try:

        for subset, csv_path in SUBSETS.items():

            prepare_subset(
                connection,
                subset,
                csv_path
            )

    finally:
        connection.close()

    print("\nPreparation complete des trois sous-ensembles terminee.")


if __name__ == "__main__":
    main()
