"""
Génère un historique de transactions bancaires (batch) pour la branche Lambda.
Sortie : data/raw/transactions_history.csv
~2 000 000 lignes, avec ~1.5% de fraudes.
"""
import random
import uuid
from datetime import datetime, timedelta
import pandas as pd
from faker import Faker

fake = Faker()
random.seed(42)

N_ROWS = 2_000_000
FRAUD_RATE = 0.015

COUNTRIES = ["MA", "FR", "ES", "US", "DE", "GB", "IT", "CA", "BR", "NG"]
MERCHANTS = ["Amazon", "Carrefour", "Marjane", "Total", "Uber", "Netflix",
             "Apple", "Steam", "Booking", "Decathlon", "Inwi", "IAM"]
CARD_TYPES = ["VISA", "MASTERCARD", "AMEX"]

def generate_history(n=N_ROWS):
    start = datetime(2024, 1, 1)
    rows = []
    cards = [str(uuid.uuid4())[:18] for _ in range(5000)]
    clients = [str(uuid.uuid4())[:12] for _ in range(5000)]
    card_client = dict(zip(cards, clients))

    for i in range(n):
        card = random.choice(cards)
        client = card_client[card]
        ts = start + timedelta(seconds=random.randint(0, 365 * 24 * 3600))
        merchant = random.choice(MERCHANTS)
        country = random.choice(COUNTRIES)
        card_type = random.choice(CARD_TYPES)
        amount = round(random.expovariate(1 / 80) + 5, 2)

        is_fraud = 0
        if random.random() < FRAUD_RATE:
            is_fraud = 1
            amount = round(amount * random.uniform(3, 10), 2)
            country = random.choice(["NG", "BR", "US", "GB"])

        rows.append({
            "transaction_id": str(uuid.uuid4()),
            "client_id": client,
            "card_id": card,
            "card_type": card_type,
            "merchant": merchant,
            "country": country,
            "amount": amount,
            "timestamp": ts.isoformat(),
            "is_fraud": is_fraud,
        })

    return pd.DataFrame(rows)

if __name__ == "__main__":
    print(f"Génération de {N_ROWS} transactions...")
    df = generate_history()
    out = "data/raw/transactions_history.csv"
    df.to_csv(out, index=False)
    print(f"✅ Écrit : {out} ({len(df)} lignes, {df['is_fraud'].sum()} fraudes)")