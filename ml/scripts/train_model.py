
from pathlib import Path
import json
import numpy as np
import pandas as pd
import joblib

from scipy.sparse import csr_matrix, hstack
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.linear_model import SGDClassifier
from sklearn.metrics import (
    precision_score,
    recall_score,
    f1_score,
    average_precision_score,
    confusion_matrix
)

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "ml" / "data"
MODEL_DIR = ROOT / "ml" / "models"
RESULT_DIR = ROOT / "ml" / "results"

MODEL_DIR.mkdir(parents=True, exist_ok=True)
RESULT_DIR.mkdir(parents=True, exist_ok=True)

TRAIN_FILE = DATA_DIR / "train_features.csv"
VALIDATION_FILE = DATA_DIR / "validation_features.csv"
TEST_FILE = DATA_DIR / "test_features.csv"

CHUNK_SIZE = 100000
EPOCHS = 3
RANDOM_STATE = 42
MODEL_VERSION = "v1"

NUMERIC_FEATURES = [
    "step",
    "amount",
    "nbOperations24",
    "sommeMontants24",
    "moyenneHistorique24",
    "ecartMontantCourant",
    "tauxTransfer24",
    "tauxCashOut24",
    "hasProfile"
]

CATEGORICAL_FEATURES = [
    "type",
    "historyStatus"
]

COLUMNS = NUMERIC_FEATURES + CATEGORICAL_FEATURES

print("=" * 60)
print("ENTRAINEMENT DU MODELE DE DETECTION DE FRAUDE")
print("=" * 60)

# --------------------------------------------------
# 1. Vérifier les fichiers
# --------------------------------------------------

for file in [TRAIN_FILE, VALIDATION_FILE, TEST_FILE]:
    if not file.exists():
        raise FileNotFoundError(f"Fichier introuvable : {file}")

# --------------------------------------------------
# 2. Calculer la normalisation et le poids des classes
# --------------------------------------------------

print("\nETAPE 1 : Preparation des donnees train")

scaler = StandardScaler()

total_rows = 0
fraud_count = 0

for chunk in pd.read_csv(TRAIN_FILE, chunksize=CHUNK_SIZE):

    scaler.partial_fit(chunk[NUMERIC_FEATURES].astype(float))

    total_rows += len(chunk)
    fraud_count += int(chunk["isFraud"].sum())

normal_count = total_rows - fraud_count

if fraud_count == 0 or normal_count == 0:
    raise ValueError("Les deux classes doivent etre presentes dans train.")

fraud_weight = float(np.sqrt(normal_count / fraud_count))

print("Transactions train :", total_rows)
print("Fraudes :", fraud_count)
print("Transactions normales :", normal_count)
print("Poids de la classe fraude :", round(fraud_weight, 2))

# --------------------------------------------------
# 3. Encoder les variables categorielles
# --------------------------------------------------

encoder = OneHotEncoder(
    categories=[
        ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER", "OTHER"],
        ["INCOMPLETE", "NO_HISTORY", "OK"]
    ],
    handle_unknown="ignore"
)

encoder.fit(pd.DataFrame({
    "type": ["CASH_IN"],
    "historyStatus": ["NO_HISTORY"]
}))

def construire_X(chunk):
    numerique = scaler.transform(
        chunk[NUMERIC_FEATURES].astype(float)
    )

    categoriel = encoder.transform(
        chunk[CATEGORICAL_FEATURES].astype(str)
    )

    return hstack(
        [csr_matrix(numerique), categoriel],
        format="csr"
    )

# --------------------------------------------------
# 4. Creer et entrainer le modele
# --------------------------------------------------

print("\nETAPE 2 : Entrainement du modele")

model = SGDClassifier(
    loss="log_loss",
    penalty="l2",
    alpha=0.0001,
    learning_rate="constant",
    eta0=0.0001,
    class_weight={
        0: 1.0,
        1: fraud_weight
    },
    random_state=RANDOM_STATE
)

first_batch = True

for epoch in range(EPOCHS):

    print(f"\nEpoch {epoch + 1}/{EPOCHS}")

    for chunk_number, chunk in enumerate(
        pd.read_csv(TRAIN_FILE, chunksize=CHUNK_SIZE),
        start=1
    ):

        # Melanger les lignes dans chaque bloc
        chunk = chunk.sample(
            frac=1,
            random_state=RANDOM_STATE + epoch + chunk_number
        )

        X = construire_X(chunk)
        y = chunk["isFraud"].astype(int).to_numpy()

        if first_batch:
            model.partial_fit(
                X,
                y,
                classes=np.array([0, 1])
            )
            first_batch = False
        else:
            model.partial_fit(X, y)

        if chunk_number % 10 == 0:
            print(f"Bloc traite : {chunk_number}")

print("\nEntrainement termine.")

# --------------------------------------------------
# 5. Fonction d'evaluation
# --------------------------------------------------

def obtenir_scores(file):

    all_y = []
    all_scores = []

    for chunk in pd.read_csv(file, chunksize=CHUNK_SIZE):

        X = construire_X(chunk)
        y = chunk["isFraud"].astype(int).to_numpy()

        scores = model.predict_proba(X)[:, 1]

        all_y.append(y)
        all_scores.append(scores)

    return np.concatenate(all_y), np.concatenate(all_scores)


# --------------------------------------------------
# 6. Validation : choisir le seuil
# --------------------------------------------------

print("\nETAPE 3 : Validation du modele")

y_val, scores_val = obtenir_scores(VALIDATION_FILE)

from sklearn.metrics import precision_recall_curve

precision_values, recall_values, thresholds = (
    precision_recall_curve(y_val, scores_val)
)

if len(thresholds) == 0:
    raise ValueError("Impossible de calculer le seuil.")

f1_values = (
    2 * precision_values[:-1] * recall_values[:-1]
    / (precision_values[:-1] + recall_values[:-1] + 1e-12)
)

best_index = int(np.argmax(f1_values))
threshold = float(thresholds[best_index])

print("Seuil choisi sur validation :", threshold)
print("F1 validation au seuil choisi :", f1_values[best_index])

# --------------------------------------------------
# 7. Evaluation des trois sous-ensembles
# --------------------------------------------------

def evaluer_subset(nom, file, threshold):

    print(f"\nEvaluation : {nom}")

    y_true, scores = obtenir_scores(file)
    y_pred = (scores >= threshold).astype(int)

    precision = precision_score(
        y_true, y_pred, zero_division=0
    )

    recall = recall_score(
        y_true, y_pred, zero_division=0
    )

    f1 = f1_score(
        y_true, y_pred, zero_division=0
    )

    pr_auc = average_precision_score(y_true, scores)

    matrix = confusion_matrix(
        y_true, y_pred, labels=[0, 1]
    )

    result = {
        "transactions": int(len(y_true)),
        "fraudes_reelles": int(y_true.sum()),
        "precision": float(precision),
        "recall": float(recall),
        "f1_score": float(f1),
        "pr_auc": float(pr_auc),
        "matrice_confusion": matrix.tolist()
    }

    print("Transactions :", result["transactions"])
    print("Fraudes reelles :", result["fraudes_reelles"])
    print("Precision :", round(precision, 6))
    print("Recall :", round(recall, 6))
    print("F1-score :", round(f1, 6))
    print("PR-AUC :", round(pr_auc, 6))
    print("Matrice de confusion :")
    print(matrix)

    return result


print("\nETAPE 4 : Evaluation finale")

metrics = {}

metrics["train"] = evaluer_subset(
    "train", TRAIN_FILE, threshold
)

metrics["validation"] = evaluer_subset(
    "validation", VALIDATION_FILE, threshold
)

# Le test est utilise uniquement pour l'evaluation finale.
metrics["test"] = evaluer_subset(
    "test", TEST_FILE, threshold
)

# --------------------------------------------------
# 8. Sauvegarder le modele et ses parametres
# --------------------------------------------------

model_package = {
    "model": model,
    "scaler": scaler,
    "encoder": encoder,
    "numeric_features": NUMERIC_FEATURES,
    "categorical_features": CATEGORICAL_FEATURES,
    "threshold": threshold,
    "version": MODEL_VERSION,
    "random_state": RANDOM_STATE
}

model_path = MODEL_DIR / "fraud_model_v1.joblib"

joblib.dump(model_package, model_path)

# Sauvegarder les metriques et les parametres
report = {
    "model_version": MODEL_VERSION,
    "algorithm": "SGDClassifier_log_loss",
    "epochs": EPOCHS,
    "random_state": RANDOM_STATE,
    "threshold": threshold,
    "train_rows": total_rows,
    "train_fraud": fraud_count,
    "class_weight_fraud": fraud_weight,
    "features": COLUMNS,
    "metrics": metrics
}

report_path = RESULT_DIR / "evaluation_v1.json"

with open(report_path, "w", encoding="utf-8") as f:
    json.dump(report, f, indent=4, ensure_ascii=False)

print("\n" + "=" * 60)
print("ENTRAINEMENT ET EVALUATION TERMINES")
print("=" * 60)
print("Modele :", model_path)
print("Rapport :", report_path)
print("Version :", MODEL_VERSION)
print("Seuil :", threshold)
