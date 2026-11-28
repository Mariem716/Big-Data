
import os
import argparse
import csv
import json
import sqlite3
from datetime import datetime
from pathlib import Path

import joblib
import pandas as pd

from scipy.sparse import csr_matrix, hstack
from kafka import KafkaConsumer


# ==================================================
# 1. CONFIGURATION
# ==================================================

ROOT = Path(__file__).resolve().parents[2]

MODEL_PATH = ROOT / "ml" / "models" / "fraud_model_v1.joblib"

# Version du profil historique : v1 par defaut, v2 si demandee
PROFILE_VERSION = os.getenv("PROFILE_VERSION", "v1")

# Chemin SQLite genere automatiquement selon la version
SQLITE_PATH = (
    ROOT / "results" / "serving"
    / f"mr2_batch_{PROFILE_VERSION}.sqlite"
)

LOG_DIR = ROOT / "stream" / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

JOURNAL_FILE = LOG_DIR / "consumer_journal.csv"
ALERTS_FILE = LOG_DIR / "alerts.csv"
STATE_DB = LOG_DIR / "consumer_state.sqlite"

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "paysim-transactions"

# Groupe Kafka different selon la version du profil
KAFKA_GROUP = f"paysim-consumer-{PROFILE_VERSION}"

RULE_AMOUNT_LIMIT = 200000.0
COMMIT_EVERY = 100


# ==================================================
# 2. CHARGEMENT DU MODELE
# ==================================================

print("Chargement du modele ML...")

if not MODEL_PATH.exists():
    raise FileNotFoundError(
        f"Modele introuvable : {MODEL_PATH}"
    )

package = joblib.load(MODEL_PATH)

model = package["model"]
scaler = package["scaler"]
encoder = package["encoder"]

THRESHOLD = float(package["threshold"])
MODEL_VERSION = package["version"]

NUMERIC_FEATURES = package["numeric_features"]
CATEGORICAL_FEATURES = package["categorical_features"]

print("Modele :", MODEL_VERSION)
print("Seuil ML :", THRESHOLD)


# ==================================================
# 3. CONNEXION SQLITE EN LECTURE SEULE
# ==================================================

print("Base historique selectionnee :", SQLITE_PATH)

if not SQLITE_PATH.exists():
    raise FileNotFoundError(
        f"Base historique introuvable : {SQLITE_PATH}"
    )

sqlite_uri = f"file:{SQLITE_PATH.as_posix()}?mode=ro"

history_db = sqlite3.connect(
    sqlite_uri,
    uri=True
)

history_db.row_factory = sqlite3.Row

print("Connexion SQLite reussie.")
print("Version des profils :", PROFILE_VERSION)


# ==================================================
# 4. BASE DE TRACABILITE DU CONSUMER
# ==================================================

state_db = sqlite3.connect(STATE_DB)

state_db.execute("""
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    step INTEGER,
    transaction_type TEXT,
    amount REAL,
    nameOrig TEXT,
    ml_score REAL,
    rule_triggered INTEGER,
    is_alert INTEGER,
    reason TEXT,
    model_version TEXT,
    profile_version TEXT,
    profile_step INTEGER,
    history_status TEXT,
    ground_truth_isFraud INTEGER,
    kafka_topic TEXT,
    kafka_partition INTEGER,
    kafka_offset INTEGER,
    processed_at TEXT
)
""")

state_db.execute("""
CREATE TABLE IF NOT EXISTS alerts (
    event_id TEXT PRIMARY KEY,
    score REAL,
    step INTEGER,
    transaction_type TEXT,
    amount REAL,
    model_version TEXT,
    reason TEXT,
    profile_version TEXT,
    profile_step INTEGER,
    history_status TEXT,
    kafka_topic TEXT,
    kafka_partition INTEGER,
    kafka_offset INTEGER,
    created_at TEXT
)
""")

state_db.commit()


# ==================================================
# 5. RECUPERATION DU PROFIL HISTORIQUE
# ==================================================

PROFILE_QUERY = """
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
"""


def get_historical_profile(account, current_step):

    row = history_db.execute(
        PROFILE_QUERY,
        (account, PROFILE_VERSION, current_step)
    ).fetchone()

    # Aucun profil historique disponible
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

    # Profil disponible
    return {
        "nbOperations24": float(
            row["nbOperations24"] or 0
        ),
        "sommeMontants24": float(
            row["sommeMontants24"] or 0
        ),
        "moyenneHistorique24": float(
            row["moyenneHistorique24"] or 0
        ),
        "ecartMontantCourant": float(
            row["ecartMontantCourant"] or 0
        ),
        "tauxTransfer24": float(
            row["tauxTransfer24"] or 0
        ),
        "tauxCashOut24": float(
            row["tauxCashOut24"] or 0
        ),
        "historyStatus": row["historyStatus"],
        "hasProfile": 1,
        "profile_step": int(row["step"])
    }


# ==================================================
# 6. CONSTRUCTION DES FEATURES ET SCORING ML
# ==================================================

def calculate_ml_score(event, profile):

    features = {
        "step": int(event["step"]),
        "type": str(event["type"]),
        "amount": float(event["amount"]),

        "nbOperations24": profile["nbOperations24"],
        "sommeMontants24": profile["sommeMontants24"],
        "moyenneHistorique24": profile["moyenneHistorique24"],
        "ecartMontantCourant": profile["ecartMontantCourant"],
        "tauxTransfer24": profile["tauxTransfer24"],
        "tauxCashOut24": profile["tauxCashOut24"],
        "hasProfile": profile["hasProfile"],

        "historyStatus": profile["historyStatus"]
    }

    frame = pd.DataFrame([features])

    numeric = scaler.transform(
        frame[NUMERIC_FEATURES].astype(float)
    )

    categorical = encoder.transform(
        frame[CATEGORICAL_FEATURES].astype(str)
    )

    X = hstack(
        [csr_matrix(numeric), categorical],
        format="csr"
    )

    return float(
        model.predict_proba(X)[0, 1]
    )


# ==================================================
# 7. REGLE METIER + ML
# ==================================================

def evaluate_event(event, profile):

    score = calculate_ml_score(event, profile)

    transaction_type = str(event["type"])
    amount = float(event["amount"])

    # Regle : TRANSFER d'au moins 200000
    rule_triggered = (
        transaction_type == "TRANSFER"
        and amount >= RULE_AMOUNT_LIMIT
    )

    # Decision ML
    ml_triggered = score >= THRESHOLD

    # Fusion : regle OU ML
    is_alert = rule_triggered or ml_triggered

    reasons = []

    if rule_triggered:
        reasons.append("REGLE_TRANSFER_SUP_200000")

    if ml_triggered:
        reasons.append("SEUIL_ML_ATTEINT")

    if not reasons:
        reasons.append("AUCUN_CRITERE_ALERTE")

    return {
        "score": score,
        "rule_triggered": int(rule_triggered),
        "is_alert": int(is_alert),
        "reason": " + ".join(reasons)
    }


# ==================================================
# 8. INITIALISATION DES FICHIERS CSV
# ==================================================

JOURNAL_FIELDS = [
    "event_id", "step", "type", "amount", "nameOrig",
    "score", "rule_triggered", "is_alert", "reason",
    "model_version", "profile_version", "profile_step",
    "historyStatus", "ground_truth_isFraud",
    "topic", "partition", "offset", "processed_at"
]

ALERT_FIELDS = [
    "event_id", "score", "step", "type", "amount",
    "model_version", "reason", "profile_version",
    "profile_step", "historyStatus",
    "topic", "partition", "offset", "created_at"
]


def open_csv(path, fields):

    file_exists = (
        path.exists()
        and path.stat().st_size > 0
    )

    f = open(
        path,
        "a",
        newline="",
        encoding="utf-8"
    )

    writer = csv.DictWriter(
        f,
        fieldnames=fields
    )

    if not file_exists:
        writer.writeheader()

    return f, writer


journal_file, journal_writer = open_csv(
    JOURNAL_FILE,
    JOURNAL_FIELDS
)

alerts_file, alerts_writer = open_csv(
    ALERTS_FILE,
    ALERT_FIELDS
)


# ==================================================
# 9. PARAMETRES DU CONSUMER
# ==================================================

parser = argparse.ArgumentParser()

parser.add_argument(
    "--limit",
    type=int,
    default=None,
    help="Nombre maximal de messages a traiter"
)

args = parser.parse_args()


# ==================================================
# 10. CONNEXION KAFKA
# ==================================================

consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    group_id=KAFKA_GROUP,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    ),
    max_poll_records=100
)

print("\nConsumer Kafka demarre.")
print("Topic :", KAFKA_TOPIC)
print("Groupe :", KAFKA_GROUP)


# ==================================================
# 11. TRAITEMENT DES TRANSACTIONS
# ==================================================

processed_count = 0
duplicate_count = 0
alert_count = 0
idle_polls = 0

try:

    while True:

        if (
            args.limit is not None
            and processed_count >= args.limit
        ):
            break

        records = consumer.poll(
            timeout_ms=1000,
            max_records=100
        )

        if not records:

            idle_polls += 1

            if idle_polls >= 10:
                break

            continue

        idle_polls = 0

        for partition, messages in records.items():

            for message in messages:

                event = message.value

                event_id = str(event["event_id"])
                step = int(event["step"])
                account = str(event["nameOrig"])

                # Recuperation de l'historique anterieur
                profile = get_historical_profile(
                    account,
                    step
                )

                # Scoring sans utiliser isFraud
                decision = evaluate_event(
                    event,
                    profile
                )

                score = decision["score"]
                is_alert = decision["is_alert"]

                processed_at = datetime.now().isoformat(
                    timespec="seconds"
                )

                # Verite terrain : evaluation uniquement
                ground_truth = int(
                    event.get("isFraud", 0)
                )

                cursor = state_db.execute("""
                    INSERT OR IGNORE INTO processed_events (
                        event_id, step, transaction_type, amount,
                        nameOrig, ml_score, rule_triggered, is_alert,
                        reason, model_version, profile_version,
                        profile_step, history_status,
                        ground_truth_isFraud, kafka_topic,
                        kafka_partition, kafka_offset, processed_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    event_id,
                    step,
                    event["type"],
                    float(event["amount"]),
                    account,
                    score,
                    decision["rule_triggered"],
                    is_alert,
                    decision["reason"],
                    MODEL_VERSION,
                    PROFILE_VERSION,
                    profile["profile_step"],
                    profile["historyStatus"],
                    ground_truth,
                    message.topic,
                    message.partition,
                    message.offset,
                    processed_at
                ))

                # Transaction deja traitee
                if cursor.rowcount == 0:

                    duplicate_count += 1
                    processed_count += 1

                    continue

                # Generation d'une alerte
                if is_alert:

                    state_db.execute("""
                        INSERT OR IGNORE INTO alerts (
                            event_id, score, step, transaction_type,
                            amount, model_version, reason,
                            profile_version, profile_step,
                            history_status, kafka_topic,
                            kafka_partition, kafka_offset, created_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, (
                        event_id,
                        score,
                        step,
                        event["type"],
                        float(event["amount"]),
                        MODEL_VERSION,
                        decision["reason"],
                        PROFILE_VERSION,
                        profile["profile_step"],
                        profile["historyStatus"],
                        message.topic,
                        message.partition,
                        message.offset,
                        processed_at
                    ))

                    alert_count += 1

                    alerts_writer.writerow({
                        "event_id": event_id,
                        "score": score,
                        "step": step,
                        "type": event["type"],
                        "amount": event["amount"],
                        "model_version": MODEL_VERSION,
                        "reason": decision["reason"],
                        "profile_version": PROFILE_VERSION,
                        "profile_step": profile["profile_step"],
                        "historyStatus": profile["historyStatus"],
                        "topic": message.topic,
                        "partition": message.partition,
                        "offset": message.offset,
                        "created_at": processed_at
                    })

                    print(
                        f"ALERTE | step={step} | "
                        f"type={event['type']} | "
                        f"amount={event['amount']} | "
                        f"score={score:.6f} | "
                        f"raison={decision['reason']}"
                    )

                # Journal de traitement
                journal_writer.writerow({
                    "event_id": event_id,
                    "step": step,
                    "type": event["type"],
                    "amount": event["amount"],
                    "nameOrig": account,
                    "score": score,
                    "rule_triggered": decision["rule_triggered"],
                    "is_alert": is_alert,
                    "reason": decision["reason"],
                    "model_version": MODEL_VERSION,
                    "profile_version": PROFILE_VERSION,
                    "profile_step": profile["profile_step"],
                    "historyStatus": profile["historyStatus"],
                    "ground_truth_isFraud": ground_truth,
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "processed_at": processed_at
                })

                state_db.commit()

                processed_count += 1

                if processed_count % COMMIT_EVERY == 0:

                    consumer.commit()

                    journal_file.flush()
                    alerts_file.flush()

                    print(
                        f"Transactions traitees : {processed_count} "
                        f"| Alertes : {alert_count}"
                    )

        # Commit apres chaque lot
        state_db.commit()
        consumer.commit()

finally:

    state_db.commit()
    consumer.commit()

    consumer.close()

    history_db.close()
    state_db.close()

    journal_file.close()
    alerts_file.close()


# ==================================================
# 12. BILAN FINAL
# ==================================================

print("\n" + "=" * 55)
print("TRAITEMENT CONSUMER TERMINE")
print("=" * 55)

print("Messages traites :", processed_count)
print("Doublons ignores :", duplicate_count)
print("Alertes generees :", alert_count)

print("Modele utilise :", MODEL_VERSION)
print("Version profils :", PROFILE_VERSION)

print("Journal :", JOURNAL_FILE)
print("Alertes :", ALERTS_FILE)
print("Base de tracabilite :", STATE_DB)
