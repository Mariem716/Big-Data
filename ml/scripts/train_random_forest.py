
from pathlib import Path
import json
import numpy as np
import pandas as pd
import joblib

from scipy.sparse import csr_matrix, hstack
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import (
    precision_score,
    recall_score,
    f1_score,
    average_precision_score,
    confusion_matrix,
    precision_recall_curve
)

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "ml" / "data"
MODEL_DIR = ROOT / "ml" / "models"
RESULT_DIR = ROOT / "ml" / "results"

TRAIN_FILE = DATA_DIR / "train_features.csv"
VALIDATION_FILE = DATA_DIR / "validation_features.csv"
TEST_FILE = DATA_DIR / "test_features.csv"

LR_MODEL_FILE = MODEL_DIR / "fraud_model_v1.joblib"

MODEL_DIR.mkdir(parents=True, exist_ok=True)
RESULT_DIR.mkdir(parents=True, exist_ok=True)

CHUNK_SIZE = 100000
RANDOM_STATE = 42
MODEL_VERSION = "rf_v1"

print("=" * 60)
print("ENTRAINEMENT RANDOM FOREST")
print("=" * 60)

# 1. Vérifier les fichiers

for file in [TRAIN_FILE, VALIDATION_FILE, TEST_FILE, LR_MODEL_FILE]:
    if not file.exists():
        raise FileNotFoundError(f"Fichier introuvable : {file}")

# 2. Réutiliser le prétraitement du premier modèle

print("\nChargement du scaler et de l'encoder...")

lr_package = joblib.load(LR_MODEL_FILE)

scaler = lr_package["scaler"]
encoder = lr_package["encoder"]

NUMERIC_FEATURES = lr_package["numeric_features"]
CATEGORICAL_FEATURES = lr_package["categorical_features"]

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

# 3. Préparer un échantillon du train

print("\nLecture du train...")
print("Conservation de toutes les fraudes et de 10 % des transactions normales.")

samples = []
total_rows = 0
total_frauds = 0

for chunk in pd.read_csv(TRAIN_FILE, chunksize=CHUNK_SIZE):

    total_rows += len(chunk)
    total_frauds += int(chunk["isFraud"].sum())

    frauds = chunk[chunk["isFraud"] == 1]
    normals = chunk[chunk["isFraud"] == 0]

    normals_sample = normals.sample(
        frac=0.10,
        random_state=RANDOM_STATE
    )

    sample = pd.concat([frauds, normals_sample])
    samples.append(sample)

train_sample = pd.concat(samples, ignore_index=True)

print("Train original :", total_rows)
print("Fraudes originales :", total_frauds)
print("Train utilisé :", len(train_sample))
print("Fraudes conservées :", int(train_sample["isFraud"].sum()))

# 4. Construire les variables

X_train = construire_X(train_sample)
y_train = train_sample["isFraud"].astype(int).to_numpy()

del train_sample
del samples

# 5. Entraîner Random Forest

print("\nEntraînement Random Forest...")

model = RandomForestClassifier(
    n_estimators=100,
    max_depth=12,
    min_samples_leaf=5,
    class_weight="balanced_subsample",
    random_state=RANDOM_STATE,
    n_jobs=-1
)

model.fit(X_train, y_train)

print("Entraînement terminé.")

# 6. Obtenir les scores par blocs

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

# 7. Choisir le seuil uniquement sur validation

print("\nCalcul du seuil sur validation...")

y_val, scores_val = obtenir_scores(VALIDATION_FILE)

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

print("Seuil choisi :", threshold)
print("F1 validation :", float(f1_values[best_index]))

# 8. Évaluer validation et test

def evaluer(nom, y_true, scores):

    y_pred = (scores >= threshold).astype(int)

    matrix = confusion_matrix(
        y_true, y_pred, labels=[0, 1]
    )

    result = {
        "transactions": int(len(y_true)),
        "fraudes_reelles": int(y_true.sum()),
        "precision": float(precision_score(
            y_true, y_pred, zero_division=0
        )),
        "recall": float(recall_score(
            y_true, y_pred, zero_division=0
        )),
        "f1_score": float(f1_score(
            y_true, y_pred, zero_division=0
        )),
        "pr_auc": float(average_precision_score(
            y_true, scores
        )),
        "matrice_confusion": matrix.tolist()
    }

    print("\n", nom)
    print("Precision :", round(result["precision"], 6))
    print("Recall :", round(result["recall"], 6))
    print("F1-score :", round(result["f1_score"], 6))
    print("PR-AUC :", round(result["pr_auc"], 6))
    print("Matrice de confusion :")
    print(matrix)

    return result

print("\nÉvaluation validation...")
validation_metrics = evaluer(
    "VALIDATION",
    y_val,
    scores_val
)

# Le test est utilisé uniquement pour l'évaluation finale.
print("\nÉvaluation finale test...")

y_test, scores_test = obtenir_scores(TEST_FILE)

test_metrics = evaluer(
    "TEST",
    y_test,
    scores_test
)

# 9. Sauvegarder le modèle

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

model_path = MODEL_DIR / "fraud_model_rf_v1.joblib"
joblib.dump(model_package, model_path)

# 10. Sauvegarder les résultats

report = {
    "model_version": MODEL_VERSION,
    "algorithm": "RandomForestClassifier",
    "parameters": {
        "n_estimators": 100,
        "max_depth": 12,
        "min_samples_leaf": 5,
        "class_weight": "balanced_subsample"
    },
    "random_state": RANDOM_STATE,
    "sampling": {
        "method": "all_frauds_and_10_percent_normals",
        "train_original_rows": total_rows,
        "train_original_frauds": total_frauds,
        "train_used_rows": int(len(y_train)),
        "train_used_frauds": int(y_train.sum())
    },
    "threshold": threshold,
    "features": NUMERIC_FEATURES + CATEGORICAL_FEATURES,
    "metrics": {
        "validation": validation_metrics,
        "test": test_metrics
    }
}

report_path = RESULT_DIR / "evaluation_rf_v1.json"

with open(report_path, "w", encoding="utf-8") as f:
    json.dump(report, f, indent=4, ensure_ascii=False)

print("\n" + "=" * 60)
print("RANDOM FOREST TERMINÉ")
print("=" * 60)
print("Modèle :", model_path)
print("Rapport :", report_path)
print("Seuil :", threshold)
