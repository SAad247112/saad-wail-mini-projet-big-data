# Conformité RGPD

## Données traitées

- Identifiants pseudonymisés (UUID) : transaction_id, client_id, card_id.
- Données transactionnelles : montant, marchand, pays, type de carte, horodatage.
- Label : is_fraud.

## Principes appliqués

### Minimisation
Seules les colonnes nécessaires au modèle sont conservées. Aucune donnée identifiante réelle.

### Pseudonymisation
Identifiants générés aléatoirement (UUID), sans table de correspondance.

### Finalité
Détection de fraude uniquement.

### Sécurité
- Chiffrement au repos (Delta Lake).
- Accès restreint aux couches Silver/Gold.
- Journalisation des accès (Airflow, MLflow).

### Droit à l'effacement
Purge par client_id (hash) via un job Spark dédié.

### Durée de conservation
- Bronze : 12 mois.
- Silver/Gold : 12 mois glissants.
- Logs : 6 mois.

## Limites

Prototype pédagogique : pas de TLS entre services, pas de gestion fine des rôles. En production : chiffrement KMS, consentements, registre des traitements, DPO.