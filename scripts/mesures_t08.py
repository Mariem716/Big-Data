import csv
import statistics
import datetime
from collections import Counter, defaultdict

def lire(fichier):
    with open(fichier, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))

producer = lire("stream/logs/producer_journal.csv")
consumer = lire("stream/logs/consumer_journal.csv")
alerts = lire("stream/logs/alerts.csv")

print("\n========== PRODUCER ==========")

groupes = defaultdict(list)
for row in producer:
    groupes[row["run_id"]].append(row)

for run_id, rows in groupes.items():
    sent = [r for r in rows if r["status"] == "SENT"]
    latences = [float(r["latency_ms"]) for r in sent if r["latency_ms"]]

    print("\nRun ID :", run_id)
    print("Messages envoyes :", len(sent))

    if latences:
        print("Latence moyenne (ms) :", round(statistics.mean(latences), 3))
        print("Latence mediane (ms) :", round(statistics.median(latences), 3))

    offsets = [int(r["offset"]) for r in sent]
    if offsets:
        print("Offsets :", min(offsets), "->", max(offsets))

print("\n========== CONSUMER ==========")

print("Messages traites :", len(consumer))
print("IDs uniques :", len(set(r["event_id"] for r in consumer)))
print("Alertes :", sum(r["is_alert"] == "1" for r in consumer))
print("Fichier alerts.csv :", len(alerts))

dates = [
    datetime.datetime.fromisoformat(r["processed_at"])
    for r in consumer if r["processed_at"]
]

if dates:
    duree = (max(dates) - min(dates)).total_seconds()
    print("Duree selon timestamps (s) :", round(duree, 2))
    print("Debit (msg/s) :", round(len(consumer) / duree, 2) if duree else "N/A")

print("Versions modele :", Counter(r["model_version"] for r in consumer))
print("Versions profils :", Counter(r["profile_version"] for r in consumer))
print("Statuts historiques :", Counter(r["historyStatus"] for r in consumer))