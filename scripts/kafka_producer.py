"""
Producteur Kafka : envoie des transactions en continu dans le topic 'transactions'.
Même schéma que l'historique batch. ~1 transaction toutes les 0.2s.
"""
import json
import random
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer

TOPIC = "transactions"
BOOTSTRAP = "localhost:9092"
FRAUD_RATE = 0.015

COUNTRIES = ["MA", "FR", "ES", "US", "DE", "GB", "IT", "CA", "BR", "NG"]
MERCHANTS = ["Amazon", "Carrefour", "Marjane", "Total", "Uber", "Netflix",
             "Apple", "Steam", "Booking", "Decathlon", "Inwi", "IAM"]
CARD_TYPES = ["VISA", "MASTERCARD", "AMEX"]

CARDS = [str(uuid.uuid4())[:18] for _ in range(500)]
CLIENTS = {c: str(uuid.uuid4())[:12] for c in CARDS}

def make_transaction():
    card = random.choice(CARDS)
    amount = round(random.expovariate(1 / 80) + 5, 2)
    country = random.choice(COUNTRIES)
    is_fraud = 0
    if random.random() < FRAUD_RATE:
        is_fraud = 1
        amount = round(amount * random.uniform(3, 10), 2)
        country = random.choice(["NG", "BR", "US", "GB"])
    return {
        "transaction_id": str(uuid.uuid4()),
        "client_id": CLIENTS[card],
        "card_id": card,
        "card_type": random.choice(CARD_TYPES),
        "merchant": random.choice(MERCHANTS),
        "country": country,
        "amount": amount,
        "timestamp": datetime.now().isoformat(),
        "is_fraud": is_fraud,
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Producteur démarré → topic '{TOPIC}' (Ctrl+C pour arrêter)")
    try:
        while True:
            tx = make_transaction()
            producer.send(TOPIC, tx)
            producer.flush()
            print(f"→ envoyé {tx['transaction_id'][:8]} montant={tx['amount']} fraude={tx['is_fraud']}")
            time.sleep(0.2)
    except KeyboardInterrupt:
        print("\nArrêt du producteur.")
    finally:
        producer.close()

if __name__ == "__main__":
    main()