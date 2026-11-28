
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "ml" / "data"

FILES = {
    "train": DATA_DIR / "train_features.csv",
    "validation": DATA_DIR / "validation_features.csv",
    "test": DATA_DIR / "test_features.csv"
}

EXPECTED_ROWS = {
    "train": 6082007,
    "validation": 191147,
    "test": 89466
}

EXPECTED_COLUMNS = [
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
    "isFraud"
]

total_rows = 0
total_fraud = 0
errors = []

for subset, path in FILES.items():
    print("\n" + "=" * 50)
    print("Verification :", subset)

    if not path.exists():
        print("ERREUR : fichier introuvable :", path)
        errors.append(subset + " : fichier absent")
        continue

    rows = 0
    fraud = 0
    statuses = {}
    profiles = {0: 0, 1: 0}
    missing = 0

    for chunk in pd.read_csv(path, chunksize=100000):
        rows += len(chunk)
        fraud += int(chunk["isFraud"].sum())

        missing += int(chunk.isnull().sum().sum())

        for status, count in chunk["historyStatus"].value_counts().items():
            statuses[status] = statuses.get(status, 0) + int(count)

        for value, count in chunk["hasProfile"].value_counts().items():
            profiles[int(value)] = profiles.get(int(value), 0) + int(count)

        if list(chunk.columns) != EXPECTED_COLUMNS:
            errors.append(subset + " : schema incorrect")
            break

    print("Lignes :", rows)
    print("Lignes attendues :", EXPECTED_ROWS[subset])
    print("Fraudes :", fraud)
    print("Transactions normales :", rows - fraud)
    print("Valeurs manquantes :", missing)
    print("Historique :", statuses)
    print("Profils disponibles :", profiles)

    if rows != EXPECTED_ROWS[subset]:
        errors.append(subset + " : nombre de lignes incorrect")

    if missing > 0:
        errors.append(subset + " : valeurs manquantes")

    total_rows += rows
    total_fraud += fraud

print("\n" + "=" * 50)
print("BILAN GENERAL")
print("Total lignes :", total_rows)
print("Total fraudes :", total_fraud)
print("Total normal :", total_rows - total_fraud)

if errors:
    print("\nANOMALIES DETECTEES :")
    for error in errors:
        print("-", error)
else:
    print("\nVERIFICATION TERMINEE : AUCUNE ANOMALIE DETECTEE.")
