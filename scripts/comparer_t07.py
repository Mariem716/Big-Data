
import sqlite3
import joblib
import pandas as pd

from pathlib import Path
from scipy.sparse import csr_matrix, hstack


# ==========================================
# 1. CONFIGURATION
# ==========================================

ROOT = Path(__file__).resolve().parents[1]

MODEL_PATH = ROOT / "ml" / "models" / "fraud_model_v1.joblib"

DB_V1 = ROOT / "results" / "serving" / "mr2_batch_v1.sqlite"
DB_V2 = ROOT / "results" / "serving" / "mr2_batch_v2.sqlite"

event = {
    "step": 637,
    "type": "TRANSFER",
    "amount": 685201.41
}

account = "C601768975"


# ==========================================
# 2. CHARGEMENT DU MODELE
# ==========================================

package = joblib.load(MODEL_PATH)

model = package["model"]
scaler = package["scaler"]
encoder = package["encoder"]

numeric_features = package["numeric_features"]
categorical_features = package["categorical_features"]

print("Modele :", package["version"])
print("Transaction :", event)
print()


# ==========================================
# 3. RECUPERATION DU PROFIL
# ==========================================

def get_profile(db_path, version):

    db = sqlite3.connect(
        f"file:{db_path.as_posix()}?mode=ro",
        uri=True
    )

    db.row_factory = sqlite3.Row

    row = db.execute("""
        SELECT
            step,
            nbOperations24,
            sommeMontants24,
            moyenneHistorique24,
            ecartMontantCourant,
            tauxTransfer24,
            tauxCashOut24,
            historyStatus
        FROM mr2_profiles
        WHERE nameOrig = ?
          AND version = ?
          AND step < ?
        ORDER BY step DESC
        LIMIT 1
    """, (account, version, event["step"])).fetchone()

    db.close()

    if row is None:
        return {
            "nbOperations24": 0.0,
            "sommeMontants24": 0.0,
            "moyenneHistorique24": 0.0,
            "ecartMontantCourant": 0.0,
            "tauxTransfer24": 0.0,
            "tauxCashOut24": 0.0,
            "historyStatus": "NO_HISTORY",
            "hasProfile": 0,
            "profile_step": None
        }

    return {
        "nbOperations24": float(row["nbOperations24"] or 0),
        "sommeMontants24": float(row["sommeMontants24"] or 0),
        "moyenneHistorique24": float(row["moyenneHistorique24"] or 0),
        "ecartMontantCourant": float(row["ecartMontantCourant"] or 0),
        "tauxTransfer24": float(row["tauxTransfer24"] or 0),
        "tauxCashOut24": float(row["tauxCashOut24"] or 0),
        "historyStatus": row["historyStatus"],
        "hasProfile": 1,
        "profile_step": int(row["step"])
    }


# ==========================================
# 4. CALCUL DU SCORE ML
# ==========================================

def calculate_score(profile):

    features = {
        **event,
        **profile
    }

    frame = pd.DataFrame([features])

    numeric = scaler.transform(
        frame[numeric_features].astype(float)
    )

    categorical = encoder.transform(
        frame[categorical_features].astype(str)
    )

    X = hstack(
        [csr_matrix(numeric), categorical],
        format="csr"
    )

    return float(model.predict_proba(X)[0, 1])


# ==========================================
# 5. COMPARAISON V1 / V2
# ==========================================

profile_v1 = get_profile(DB_V1, "v1")
profile_v2 = get_profile(DB_V2, "v2")

score_v1 = calculate_score(profile_v1)
score_v2 = calculate_score(profile_v2)

print("PROFIL V1 :", profile_v1)
print("PROFIL V2 :", profile_v2)

print()
print("SCORE AVEC V1 :", f"{score_v1:.8f}")
print("SCORE AVEC V2 :", f"{score_v2:.8f}")
print("DIFFERENCE :", f"{abs(score_v2 - score_v1):.8f}")

print()
print("Seuil ML :", package["threshold"])
