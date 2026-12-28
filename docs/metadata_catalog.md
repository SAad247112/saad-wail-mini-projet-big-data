# Catalogue de métadonnées

## Bronze

| Table | Source | Colonnes | Sensibilité |
|---|---|---|---|
| transactions_batch | CSV 2M | transaction_id, client_id, card_id, card_type, merchant, country, amount, timestamp, is_fraud, ingestion_ts, source | Pseudonymisée |
| transactions_stream | Kafka | idem | Pseudonymisée |

## Silver

| Table | Description | Sensibilité |
|---|---|---|
| transactions_batch | Nettoyée, typée, dédupliquée | Pseudonymisée |
| transactions_stream | Idem flux | Pseudonymisée |

## Gold

| Table | Description | Sensibilité |
|---|---|---|
| gold_fraud_by_country | Taux de fraude par pays | Agrégée |
| gold_fraud_by_merchant | Fraudes par marchand | Agrégée |
| gold_fraud_daily | Évolution quotidienne | Agrégée |
| gold_card_features | Features ML par carte | Pseudonymisée |
| gold_fraud_cube | Cube pays × marchand × type carte | Agrégée |

## Modèle ML

| Élément | Valeur |
|---|---|
| Nom | fraud_rf_baseline |
| Algorithme | Random Forest (Spark MLlib) |
| Features | amount, amount_log, hour, is_night, country_ohe, card_type_ohe, merchant_ohe |
| Label | is_fraud |
| Métriques | AUC 0.911, accuracy 0.9848, F1 0.9772 |

## Traçabilité

- Delta `_delta_log/` pour l'historique des versions.
- Runs ML tracés dans MLflow.
- Exécutions pipeline tracées dans Airflow.