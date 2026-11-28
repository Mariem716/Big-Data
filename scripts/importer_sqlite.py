import csv
import sqlite3
from pathlib import Path

# Chemins du projet
ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / "results" / "batch" / "v1" / "mr2_batch_v1.tsv"
DEST_DIR = ROOT / "results" / "serving"
DATABASE = DEST_DIR / "mr2_batch_v1.sqlite"

BATCH_SIZE = 10000

COLUMNS = [
    "nameOrig", "step", "subset", "nbOperations24",
    "sommeMontants24", "moyenneHistorique24",
    "ecartMontantCourant", "tauxTransfer24",
    "tauxCashOut24", "historyStatus", "version"
]

def number(value, converter):
    if value == "NA" or value == "":
        return None
    return converter(value)

def main():
    if not SOURCE.exists():
        raise FileNotFoundError("Fichier source introuvable : {}".format(SOURCE))

    DEST_DIR.mkdir(parents=True, exist_ok=True)

    if DATABASE.exists():
        raise FileExistsError(
            "La base existe deja : {}. Ne pas l'ecraser.".format(DATABASE)
        )

    connection = sqlite3.connect(str(DATABASE))
    cursor = connection.cursor()

    cursor.execute("PRAGMA journal_mode=WAL")
    cursor.execute("PRAGMA synchronous=NORMAL")

    cursor.execute("""
        CREATE TABLE mr2_profiles (
            nameOrig TEXT NOT NULL,
            step INTEGER NOT NULL,
            subset TEXT NOT NULL,
            nbOperations24 INTEGER,
            sommeMontants24 REAL,
            moyenneHistorique24 REAL,
            ecartMontantCourant REAL,
            tauxTransfer24 REAL,
            tauxCashOut24 REAL,
            historyStatus TEXT NOT NULL,
            version TEXT NOT NULL,
            PRIMARY KEY (nameOrig, step, version)
        )
    """)

    cursor.execute("""
        CREATE TABLE metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    """)

    insert_sql = """
        INSERT INTO mr2_profiles VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )
    """

    batch = []
    total = 0
    train_count = 0
    validation_count = 0

    print("Debut de l'importation SQLite...")

    try:
        with SOURCE.open("r", encoding="utf-8", newline="") as file:
            reader = csv.reader(file, delimiter="\t")

            for line_number, row in enumerate(reader, start=1):
                if len(row) != 11:
                    raise ValueError(
                        "Ligne {} : {} colonnes au lieu de 11".format(
                            line_number, len(row)
                        )
                    )

                record = (
                    row[0],
                    int(row[1]),
                    row[2],
                    number(row[3], int),
                    number(row[4], float),
                    number(row[5], float),
                    number(row[6], float),
                    number(row[7], float),
                    number(row[8], float),
                    row[9],
                    row[10]
                )

                batch.append(record)

                if row[2] == "train":
                    train_count += 1
                elif row[2] == "validation":
                    validation_count += 1
                else:
                    raise ValueError(
                        "Subset inattendu ligne {}".format(line_number)
                    )

                if len(batch) >= BATCH_SIZE:
                    cursor.executemany(insert_sql, batch)
                    total += len(batch)
                    connection.commit()
                    batch.clear()

                    print("{} lignes importees".format(total))

            if batch:
                cursor.executemany(insert_sql, batch)
                total += len(batch)
                connection.commit()
                batch.clear()

        # Index pour accélérer les recherches par compte et période
        cursor.execute("""
            CREATE INDEX idx_mr2_step_subset
            ON mr2_profiles(step, subset)
        """)

        metadata = [
            ("version", "v1"),
            ("window", "24"),
            ("minimum_step", "1"),
            ("temporal_rule", "steps < scored_step"),
            ("source", "HDFS /p02/mr2/batch/v1"),
            ("row_count", str(total))
        ]

        cursor.executemany(
            "INSERT INTO metadata (key, value) VALUES (?, ?)",
            metadata
        )

        connection.commit()

        print("\nImportation terminee.")
        print("Total :", total)
        print("Train :", train_count)
        print("Validation :", validation_count)
        print("Base SQLite :", DATABASE)

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

if __name__ == "__main__":
    main()