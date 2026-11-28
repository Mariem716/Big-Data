
import csv
import json
import os
import argparse
from datetime import datetime, timezone
from time import perf_counter

from kafka import KafkaProducer


# Configuration du projet
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "paysim-transactions"

BASE_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..")
)

INPUT_FILE = os.path.join(
    BASE_DIR, "data", "processed", "test", "paysim_test.csv"
)

LOG_DIR = os.path.join(BASE_DIR, "stream", "logs")
JOURNAL_FILE = os.path.join(LOG_DIR, "producer_journal.csv")

REQUIRED_COLUMNS = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "nameDest",
    "isFraud"
]


def load_transactions(limit=None):
    """Charge et trie les transactions par step."""

    transactions = []

    with open(INPUT_FILE, "r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)

        for row_number, row in enumerate(reader, start=1):

            if not all(column in row for column in REQUIRED_COLUMNS):
                raise ValueError("Schema CSV invalide.")

            transaction = {
                "event_id": f"test-{row_number:09d}",
                "step": int(row["step"]),
                "type": row["type"],
                "amount": float(row["amount"]),
                "nameOrig": row["nameOrig"],
                "nameDest": row["nameDest"],
                "isFraud": int(row["isFraud"])
            }

            if transaction["step"] < 632 or transaction["step"] > 743:
                raise ValueError(
                    f"Step hors période test : {transaction['step']}"
                )

            if transaction["amount"] < 0:
                raise ValueError("Montant négatif détecté.")

            if transaction["isFraud"] not in (0, 1):
                raise ValueError("Label isFraud invalide.")

            transactions.append(transaction)

    # Tri stable : step croissant, puis ordre original du fichier.
    transactions.sort(key=lambda x: x["step"])

    if limit is not None:
        transactions = transactions[:limit]

    return transactions


def write_journal(records, run_id):
    """Enregistre les événements confirmés par Kafka."""

    os.makedirs(LOG_DIR, exist_ok=True)

    file_exists = os.path.exists(JOURNAL_FILE)

    with open(JOURNAL_FILE, "a", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)

        if not file_exists or os.path.getsize(JOURNAL_FILE) == 0:
            writer.writerow([
                "run_id",
                "event_id",
                "step",
                "type",
                "amount",
                "topic",
                "partition",
                "offset",
                "produced_at_utc",
                "latency_ms",
                "status"
            ])

        writer.writerows(records)


def main():
    parser = argparse.ArgumentParser(
        description="Producteur Kafka PaySim"
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Nombre maximal de transactions à rejouer."
    )

    args = parser.parse_args()

    if args.limit is not None and args.limit <= 0:
        raise ValueError("La limite doit être positive.")

    transactions = load_transactions(args.limit)

    if not transactions:
        raise ValueError("Aucune transaction à envoyer.")

    # Identifiant unique de cette exécution.
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8")
    )

    print("Début du rejeu Kafka")
    print("Run ID :", run_id)
    print("Topic :", TOPIC)
    print("Transactions :", len(transactions))

    batch_size = 500
    journal_records = []
    total_sent = 0
    previous_step = -1

    try:
        for start in range(0, len(transactions), batch_size):

            batch = transactions[start:start + batch_size]
            pending = []

            for transaction in batch:

                if transaction["step"] < previous_step:
                    raise ValueError("Ordre des steps incorrect.")

                previous_step = transaction["step"]

                # isFraud est conservé comme vérité terrain
                # pour l'évaluation, jamais comme variable prédictive.
                event = {
                    "event_id": transaction["event_id"],
                    "step": transaction["step"],
                    "type": transaction["type"],
                    "amount": transaction["amount"],
                    "nameOrig": transaction["nameOrig"],
                    "nameDest": transaction["nameDest"],
                    "isFraud": transaction["isFraud"]
                }

                start_time = perf_counter()

                future = producer.send(
                    TOPIC,
                    key=transaction["nameOrig"],
                    value=event
                )

                pending.append((transaction, future, start_time))

            # Attendre la confirmation Kafka pour chaque message.
            for transaction, future, start_time in pending:

                metadata = future.get(timeout=60)

                latency_ms = (
                    perf_counter() - start_time
                ) * 1000

                produced_at = datetime.now(
                    timezone.utc
                ).isoformat()

                journal_records.append([
                    run_id,
                    transaction["event_id"],
                    transaction["step"],
                    transaction["type"],
                    transaction["amount"],
                    metadata.topic,
                    metadata.partition,
                    metadata.offset,
                    produced_at,
                    round(latency_ms, 3),
                    "SENT"
                ])

                total_sent += 1

            # Journaliser chaque lot confirmé.
            write_journal(journal_records, run_id)
            journal_records.clear()

            print(
                f"Transactions envoyées : {total_sent}/{len(transactions)}"
            )

        producer.flush()

        print("\nRejeu terminé avec succès.")
        print("Total envoyé :", total_sent)
        print("Journal :", JOURNAL_FILE)

    finally:
        producer.close()


if __name__ == "__main__":
    main()
