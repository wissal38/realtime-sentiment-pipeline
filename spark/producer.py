import csv
import json
import sys
import time
from kafka import KafkaProducer

# Arguments :
#   rate  = tweets par seconde (0 = vitesse maximale)
#   limit = nombre de tweets à envoyer (0 = tout le fichier)
rate  = float(sys.argv[1]) if len(sys.argv) > 1 else 20
limit = int(sys.argv[2]) if len(sys.argv) > 2 else 0

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=20,
    batch_size=65536)

sent = 0
start = time.time()
with open("/spark/tweets_shuffled.csv", encoding="latin-1", newline="") as f:
    for row in csv.reader(f):
        if len(row) < 6:
            continue
        message = {
            "id": row[1],
            "user": row[4],
            "text": row[5],
            "true_label": 1 if row[0] == "4" else 0,   # pour mesurer l'accuracy en direct
            "sent_at": time.time(),
        }
        producer.send("tweets", message)
        sent += 1
        if sent % 10000 == 0:
            print("Tweets envoyés :", sent, flush=True)
        if limit and sent >= limit:
            break
        if rate > 0:
            # on attend pour respecter le débit demandé
            ahead = start + sent / rate - time.time()
            if ahead > 0:
                time.sleep(ahead)

producer.flush()
print("Terminé :", sent, "tweets envoyés en %.1f s" % (time.time() - start))