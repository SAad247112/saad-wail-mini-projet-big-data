# Plateforme de détection de fraude bancaire en temps réel

## Architecture Lambda et Lakehouse Delta Lake en environnement conteneurisé

---

**École Marocaine des Sciences de l’Ingénieur (EMSI)**

**Module : Processus Décisionnel BigData**

**Rapport technique de projet**

| Membre du trinôme | Responsabilités |
|---|---|
| **AMARGUI Saad** | Ingestion, lakehouse, qualité des données |
| **SABRI Rayan** | Analytics, Machine Learning |
| **ICAME Anass** | Orchestration, visualisation, gouvernance |

**Encadrant :** [à compléter]

**Filière / niveau :** [à compléter]

**Date :** 26 décembre 2026

<div style="page-break-after: always;"></div>

## Résumé exécutif

La fraude à la carte bancaire exige une réaction rapide : un contrôle exécuté le lendemain constate la perte sans pouvoir l’empêcher. Ce projet construit un prototype de plateforme de détection de fraude fondé sur l’architecture **Lambda** et sur un **Lakehouse Delta Lake** organisé selon le modèle médaillon (Bronze, Silver, Gold). L’ensemble se déploie localement avec **Docker Compose** (9 services).

La couche batch traite un historique synthétique de 2 000 000 de transactions. La couche temps réel ingère, via **Apache Kafka**, un flux d’environ une transaction toutes les 0,2 seconde. Les contrôles **Great Expectations** (7 attentes) réussissent sur un échantillon de 50 000 lignes. Des tables analytiques alimentent un tableau de bord **Superset**. Un modèle **Random Forest** (Spark MLlib) atteint une AUC de 0,911, et le traitement batch est orchestré par **Airflow**, avec un suivi des expériences dans **MLflow**.

Trois réserves encadrent ces résultats :

- Le flux temps réel est ingéré et nettoyé jusqu’à la couche Silver, mais **le modèle ne note pas encore les transactions en ligne**.
- L’accuracy de 0,9848 ne traduit pas une capacité de détection : l’analyse des métriques indique qu’au seuil par défaut **le modèle classe toutes les transactions comme légitimes** (section 8.4).
- Le monitoring Prometheus surveille pour l’instant Prometheus lui-même, et non le pipeline de fraude.

Le prototype constitue ainsi un socle technique cohérent, dont les priorités d’évolution sont identifiées : rééquilibrage des classes, scoring en flux, observabilité métier et sécurisation.

## Sommaire

- Résumé exécutif
- 1. Introduction et problématique métier
- 2. État de l’art
- 3. Architecture globale
- 4. Choix techniques et justifications
- 5. Ingestion des données
- 6. Lakehouse et qualité des données
- 7. Analytics et cube analytique
- 8. Machine Learning
- 9. Orchestration MLOps
- 10. Restitution et monitoring
- 11. Gouvernance et conformité RGPD
- 12. Limites et perspectives
- 13. Conclusion
- 14. Annexes

<div style="page-break-after: always;"></div>


## 1. Introduction et problématique métier

### 1.1 La fraude bancaire, un problème de vitesse et de volume

La généralisation du paiement par carte, du commerce en ligne et des services par abonnement a multiplié les points d’exposition à la fraude. Carte volée, numéro compromis, compte détourné ou achats inhabituels depuis un pays étranger sont autant de scénarios qu’une banque doit repérer parmi un très grand nombre d’opérations légitimes.

La difficulté tient à quatre caractéristiques :

- **La rareté.** Les fraudes représentent une faible fraction des transactions. Notre simulation retient un taux cible de 1,5 %. Ce déséquilibre complique l’apprentissage et rend trompeuses les métriques globales.
- **La vitesse.** Un fraudeur enchaîne souvent plusieurs opérations en peu de temps. Chaque minute de retard accroît le préjudice.
- **Le volume.** Les systèmes doivent absorber un flux continu tout en conservant un historique profond pour l’analyse.
- **L’évolution des comportements.** Les schémas de fraude changent, ce qui impose de réentraîner et de surveiller les modèles.

Les conséquences dépassent la perte financière directe : coûts de traitement des réclamations, opposition et renouvellement des cartes, dégradation de la confiance, et exigences réglementaires accrues. À l’inverse, un système trop sévère bloque des clients honnêtes. La détection est donc un arbitrage permanent entre fraudes manquées et fausses alertes.

### 1.2 Limites des contrôles batch à J+1

Dans une chaîne décisionnelle classique, les transactions de la journée sont extraites, chargées puis analysées pendant la nuit. Cette approche est robuste et peu coûteuse, mais elle présente des limites nettes pour la fraude.

| Critère | Contrôle batch J+1 | Traitement en flux |
|---|---|---|
| Délai de détection | Plusieurs heures à un jour | De l’ordre de la seconde, selon la conception |
| Action possible | Constat, remboursement, opposition tardive | Alerte, blocage ou authentification renforcée |
| Historique exploitable | Complet | Limité sans couche complémentaire |
| Complexité d’exploitation | Modérée | Plus élevée |
| Correction d’erreurs | Simple rejeu | Gestion des points de reprise et des doublons |

Le batch reste indispensable pour recalculer des indicateurs sur l’ensemble de l’historique et entraîner des modèles. Il ne suffit cependant pas pour agir au moment de la transaction.

### 1.3 Objectif et périmètre du projet

La problématique retenue est la suivante :

> **Comment concevoir une plateforme de données capable d’ingérer des transactions en continu, d’exploiter un historique volumineux, de garantir la qualité des données et de produire des indicateurs et un modèle de détection, le tout de manière reproductible ?**

Les objectifs opérationnels sont les suivants :

1. ingérer un historique batch et un flux temps réel partageant le même schéma ;
2. structurer les données en couches de qualité croissante ;
3. contrôler automatiquement la qualité ;
4. produire des agrégats métier et un cube analytique ;
5. entraîner, évaluer et tracer un modèle de classification ;
6. orchestrer la chaîne batch et restituer les résultats ;
7. documenter la gouvernance et la conformité.

Le projet est un **prototype académique**. Les données sont entièrement synthétiques : il démontre une chaîne technique et non une performance de détection transposable à une banque réelle. L’objectif « temps réel » est atteint pour l’ingestion et la préparation des données ; la décision en ligne fait partie des perspectives.

### 1.4 Répartition du travail

| Membre | Réalisations principales |
|---|---|
| AMARGUI Saad | Générateur d’historique, producteur Kafka, Kafka et Zookeeper, jobs Bronze et Silver (batch et flux), Great Expectations, configuration Delta Lake |
| SABRI Rayan | Tables Gold, export vers PostgreSQL, entraînement Spark MLlib, intégration MLflow, analyse des résultats |
| ICAME Anass | DAG Airflow et image associée, dashboard Superset, monitoring Grafana et Prometheus, catalogue de métadonnées, RGPD |

## 2. État de l’art

### 2.1 Architecture Lambda

L’architecture Lambda, popularisée par Nathan Marz, sépare le traitement en trois ensembles. La **couche batch** conserve l’historique immuable et recalcule périodiquement des vues complètes. La **couche speed** traite les événements récents avec une faible latence. La **couche serving** expose les résultats et, dans sa forme complète, réunit les deux vues.

Son atout principal est la résilience : toute erreur dans la voie rapide peut être corrigée par un recalcul batch. Son coût principal est la duplication de la logique de transformation dans deux chemins qui doivent rester cohérents.

### 2.2 Architecture Kappa

L’architecture Kappa, proposée par Jay Kreps, supprime la couche batch. Tout est traité comme un flux, et l’historique est retraité en rejouant le journal d’événements.

| Critère | Lambda | Kappa |
|---|---|---|
| Chemins de traitement | Deux (batch et speed) | Un seul (flux) |
| Retraitement historique | Recalcul batch | Rejeu du journal |
| Cohérence du code | Risque de divergence | Code unique |
| Exigence sur le bus d’événements | Rétention modérée | Rétention longue |
| Entraînement ML sur historique | Naturel | Demande une matérialisation du flux |
| Complexité | Deux chaînes à maintenir | Maîtrise avancée du streaming |

### 2.3 Lakehouse et architecture médaillon

Un **entrepôt de données** offre fiabilité et performance SQL, mais il est peu souple face aux données brutes. Un **lac de données** stocke à faible coût tous les formats, mais manque de garanties transactionnelles. Le **lakehouse** cherche à réunir les deux en ajoutant une couche de gestion de tables au-dessus de fichiers ouverts.

L’**architecture médaillon** organise ce lakehouse en trois niveaux :

| Couche | Rôle | Utilisateurs typiques |
|---|---|---|
| **Bronze** | Conservation des données brutes et de leur provenance | Ingénieurs données |
| **Silver** | Données nettoyées, typées et dédupliquées | Ingénieurs et data scientists |
| **Gold** | Agrégats et jeux de données orientés métier | Analystes et décideurs |

Cette progression rend les transformations auditables : en cas d’erreur dans une règle, les couches supérieures peuvent être reconstruites à partir du Bronze.

### 2.4 Delta Lake

**Delta Lake** est un format de table ouvert qui stocke les données en Parquet et tient un journal de transactions (`_delta_log/`). Il apporte :

- des transactions ACID, qui évitent l’exposition d’écritures partielles ;
- le contrôle et l’évolution du schéma ;
- le *time travel*, c’est-à-dire la lecture d’une version antérieure ;
- l’utilisation d’une même table en batch et en streaming ;
- les opérations `MERGE`, `UPDATE` et `DELETE`, utiles à la déduplication et au droit à l’effacement.

Apache Iceberg et Apache Hudi répondent à des besoins voisins. Delta Lake a été retenu pour son intégration directe avec Spark et Structured Streaming.

## 3. Architecture globale

### 3.1 Vue d’ensemble

La plateforme comporte deux chemins d’ingestion. Le chemin batch part d’un fichier CSV historique ; le chemin speed part d’un producteur Python qui publie dans le topic Kafka `transactions`. Spark traite les deux et écrit des tables Delta. La couche batch alimente ensuite les tables Gold et le modèle. Les tables Gold sont exportées vers PostgreSQL, que Superset interroge.

**[Figure 1 — Schéma d’architecture globale : à insérer]**

```mermaid
flowchart LR
  subgraph Sources
    CSV[CSV historique<br/>2 000 000 lignes]
    PROD[Producteur Python<br/>1 tx / 0,2 s]
  end
  PROD --> K[(Kafka<br/>topic transactions)]

  subgraph Lakehouse["Delta Lake sur Spark 3.5"]
    BB[Bronze batch]
    SB[Silver batch]
    BS[Bronze stream]
    SS[Silver stream]
    G[Gold<br/>5 tables]
  end

  CSV --> BB --> SB --> G
  K --> BS --> SS
  SB --> ML[Random Forest<br/>Spark MLlib]
  ML --> MF[MLflow]
  SB --> GE[Great Expectations]
  G --> PG[(PostgreSQL)] --> SUP[Superset]
  PROM[Prometheus] --> GRA[Grafana]
  AF[Airflow] -. orchestre .-> BB
  AF -.-> SB
  AF -.-> G
  AF -.-> ML
  SS -. perspective : scoring en ligne .-> ML
```

Version texte du même schéma :

```text
 CSV 2M ──► Bronze batch ──► Silver batch ──┬──► Gold ──► PostgreSQL ──► Superset
                                            ├──► Random Forest ──► MLflow
                                            └──► Great Expectations

 Producteur ──► Kafka ──► Bronze stream ──► Silver stream  (terminus actuel)

 Airflow : bronze_batch → silver_batch → gold_batch → ml_train
 Prometheus (auto-surveillance) ──► Grafana
```

### 3.2 Justification du choix Lambda

Le choix Lambda répond à trois besoins :

1. **Disposer d’un historique exploitable.** L’entraînement du modèle et les agrégats s’appuient naturellement sur un traitement batch de 2 000 000 de lignes.
2. **Ingérer les événements sans attendre.** La voie Kafka et Structured Streaming rend les transactions disponibles en continu.
3. **Pouvoir recalculer.** Une règle corrigée peut être réappliquée à l’historique conservé en Bronze.

Il répond aussi à un objectif pédagogique : manipuler les deux modes de traitement et comprendre leurs contraintes.

### 3.3 Limites de la mise en œuvre

L’implémentation actuelle est une **Lambda partielle** :

- **Logique dupliquée.** Les règles Silver existent dans `silver_batch.py` et dans `silver_stream.py`. Elles ont déjà divergé : la version batch déduplique par `transaction_id`, la version flux ne le fait pas.
- **Absence de fusion dans la couche serving.** Les tables Gold sont calculées uniquement à partir du Silver batch. Les transactions du flux n’apparaissent donc pas dans les dashboards.
- **Pas de décision en ligne.** Le modèle n’est pas appliqué au flux.

Pour la première limite, une fonction de transformation partagée, importée par les deux jobs, constitue la réponse la plus directe.

### 3.4 Les trois couches du médaillon

| Couche | Tables | Traitements | Mode d’écriture |
|---|---|---|---|
| Bronze | `transactions_batch`, `transactions_stream` | Données brutes, ajout de `ingestion_ts` et `source` | Overwrite (batch), append (flux) |
| Silver | `transactions_batch`, `transactions_stream` | Typage, normalisation, filtrage, déduplication (batch), `processing_ts` | Overwrite (batch), append (flux) |
| Gold | Cinq tables `gold_*` | Agrégations, features par carte, rollup | Overwrite |

Les répertoires sont séparés (`data/bronze`, `data/silver`, `data/gold`), et le répertoire local `data` est monté dans le conteneur Spark sous `/opt/spark-data`.

**[Figure 2 — Flux de données dans l’architecture médaillon : à insérer]**

## 4. Choix techniques et justifications

### 4.1 Synthèse

| Besoin | Outil | Justification | Alternative envisageable |
|---|---|---|---|
| Transport d’événements | Kafka | Journal persistant, découplage producteur/consommateur, rejeu | RabbitMQ, Pulsar |
| Calcul | Spark 3.5 | Un même moteur pour batch, flux, SQL et ML | Flink |
| Stockage analytique | Delta Lake | Transactions ACID et journal de versions | Iceberg, Hudi |
| Qualité | Great Expectations | Règles déclaratives et rapport explicite | Deequ, Soda |
| Orchestration | Airflow | DAG en Python, dépendances, reprises | Dagster, Prefect |
| Suivi ML | MLflow | Traçabilité des paramètres et métriques | Weights & Biases |
| Visualisation métier | Superset | Outil libre, orienté SQL | Metabase, Power BI |
| Monitoring | Prometheus et Grafana | Séries temporelles et tableaux de bord | Pile Elastic |
| Déploiement | Docker Compose | Environnement local reproductible | Kubernetes |

### 4.2 Kafka et Zookeeper

Kafka joue le rôle de tampon entre la production des transactions et leur traitement. Si le job Spark s’arrête, les messages restent disponibles selon la politique de rétention, et le point de reprise permet de reprendre la lecture. Le broker est unique, avec un facteur de réplication de 1 pour les offsets : ce réglage convient à une démonstration, mais n’offre aucune tolérance aux pannes. Zookeeper assure la coordination du cluster dans la version d’image utilisée (Confluent 7.5.0).

Deux adresses d’écoute sont déclarées : `localhost:9092` pour le producteur lancé sur la machine hôte, et `kafka:29092` pour les conteneurs.

### 4.3 Spark et Delta Lake

Spark 3.5.0 exécute les jobs Python (PySpark). Delta Lake 3.1.0 est chargé à partir de fichiers JAR déclarés dans `spark-defaults.conf`, avec les connecteurs Kafka et PostgreSQL. Cette méthode évite un téléchargement de dépendances à chaque lancement.

La mémoire du driver et de l’exécuteur est fixée à 2 Go. Le conteneur démarre un master Spark, mais aucun worker n’est déclaré et les commandes `spark-submit` ne précisent pas d’option `--master` : **les jobs s’exécutent donc en mode local**. La répartition sur plusieurs nœuds reste à mettre en œuvre.

### 4.4 Great Expectations, Airflow et MLflow

**Great Expectations** (0.18.19) exprime les contrôles sous forme d’attentes lisibles. Il est exécuté depuis un environnement virtuel Python sur la machine hôte (Windows), à partir d’un échantillon Parquet.

**Airflow** (2.9.3, exécuteur `LocalExecutor`) utilise PostgreSQL pour ses métadonnées. Il déclenche les jobs avec `docker exec` dans le conteneur Spark.

**MLflow** reçoit les métriques au moyen de son API REST. Ce choix évite d’installer la bibliothèque cliente dans l’image Spark. Le serveur MLflow s’exécute hors Docker Compose et il est atteint via `host.docker.internal:5000`.

### 4.5 Superset, Grafana et Docker Compose

**Superset** (3.1.0) répond au besoin décisionnel à partir de tables relationnelles. **Grafana** (10.4.0), associé à **Prometheus** (2.51.0), répond au besoin d’observation technique. Les deux usages sont volontairement distincts : l’un s’adresse au métier, l’autre à l’exploitation.

| # | Service | Image | Port hôte | Rôle |
|---|---|---|---|---|
| 1 | `zookeeper` | `confluentinc/cp-zookeeper:7.5.0` | 2181 | Coordination de Kafka |
| 2 | `kafka` | `confluentinc/cp-kafka:7.5.0` | 9092 | Bus d’événements |
| 3 | `postgres` | `postgres:15` | 5432 | Métadonnées Airflow et données Gold |
| 4 | `spark` | Custom (`apache/spark:3.5.0`) | 7077, 8080 | Traitements |
| 5 | `airflow` | Custom (`apache/airflow:2.9.3`) | 8081 | Interface web |
| 6 | `airflow-scheduler` | Custom (`apache/airflow:2.9.3`) | — | Planification |
| 7 | `superset` | `apache/superset:3.1.0` | 8088 | Dashboards métier |
| 8 | `prometheus` | `prom/prometheus:v2.51.0` | 9090 | Collecte de métriques |
| 9 | `grafana` | `grafana/grafana:10.4.0` | 3000 | Visualisation technique |

Deux images personnalisées complètent les images officielles. La première ajoute NumPy à Spark, nécessaire à Spark MLlib :

```dockerfile
FROM apache/spark:3.5.0
USER root
RUN pip install --no-cache-dir "numpy==1.24.4"
USER spark
```

Initialement, NumPy avait dû être installé dans un conteneur en cours d’exécution, et l’installation disparaissait à sa recréation. L’image personnalisée règle ce problème. La seconde image ajoute le client Docker à Airflow (`apt-get install docker.io`).

## 5. Ingestion des données

### 5.1 Schéma des transactions

Les deux voies partagent le même schéma, ce qui facilite l’application de règles communes.

| Champ | Type logique | Description | Exemple de domaine |
|---|---|---|---|
| `transaction_id` | Chaîne (UUID) | Identifiant de la transaction | UUID aléatoire |
| `client_id` | Chaîne | Identifiant pseudonyme du client | UUID tronqué à 12 caractères |
| `card_id` | Chaîne | Identifiant pseudonyme de la carte | UUID tronqué à 18 caractères |
| `card_type` | Chaîne | Réseau de la carte | VISA, MASTERCARD, AMEX |
| `merchant` | Chaîne | Marchand | 12 valeurs |
| `country` | Chaîne | Pays de l’opération | 10 codes |
| `amount` | Décimal | Montant (devise : [à compléter]) | Strictement positif |
| `timestamp` | Chaîne ISO 8601, puis timestamp | Date et heure | — |
| `is_fraud` | Entier | Étiquette de fraude | 0 ou 1 |

Les marchands simulés sont Amazon, Carrefour, Marjane, Total, Uber, Netflix, Apple, Steam, Booking, Decathlon, Inwi et IAM. Les pays sont MA, FR, ES, US, DE, GB, IT, CA, BR et NG.

### 5.2 Génération de l’historique batch

Le script `generate_history.py` produit 2 000 000 de lignes réparties sur 365 jours à partir du 1er janvier 2024, avec 5 000 cartes associées à 5 000 identifiants clients. La bibliothèque pandas écrit le fichier `data/raw/transactions_history.csv`.

Les montants suivent une loi exponentielle de moyenne 80, décalée de 5. La fraude est injectée avec une probabilité de 1,5 % :

```python
amount = round(random.expovariate(1 / 80) + 5, 2)
is_fraud = 0
if random.random() < FRAUD_RATE:          # 0.015
    is_fraud = 1
    amount = round(amount * random.uniform(3, 10), 2)
    country = random.choice(["NG", "BR", "US", "GB"])
```

Cette construction introduit volontairement deux signaux : un montant multiplié par un facteur compris entre 3 et 10, et une localisation limitée à quatre pays. Elle permet de vérifier que la chaîne analytique les retrouve. Elle impose aussi des précautions d’interprétation :

- le marchand, le type de carte et l’heure sont tirés indépendamment de la fraude et ne portent donc aucun signal réel ;
- le type de carte est tiré à chaque transaction, si bien qu’une même carte peut apparaître sous plusieurs réseaux ;
- la graine aléatoire ne contrôle pas les UUID, les identifiants changent donc d’une génération à l’autre.

### 5.3 Ingestion batch vers Bronze

Le job `bronze_batch.py` lit le CSV, ajoute les colonnes de traçabilité et écrit une table Delta :

```python
df_bronze = (df.withColumn("ingestion_ts", current_timestamp())
               .withColumn("source", lit("batch_csv")))
df_bronze.write.format("delta").mode("overwrite") \
    .save("/opt/spark-data/bronze/transactions_batch")
```

Le mode `overwrite` rend le job rejouable sans accumulation de doublons. Le schéma est inféré à la lecture ; un schéma explicite serait préférable, pour éviter une lecture supplémentaire et détecter les dérives.

### 5.4 Flux temps réel avec Kafka

Le script `kafka_producer.py` génère des transactions au format JSON et les envoie dans le topic `transactions`, à raison d’environ une toutes les 0,2 seconde, soit au plus environ 5 par seconde. Il utilise son propre ensemble de 500 cartes, distinct de celui de l’historique : aucun profil de carte ne relie donc encore les deux voies.

```python
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)
producer.send("transactions", make_transaction())
producer.flush()
time.sleep(0.2)
```

L’appel à `flush()` après chaque message rend la démonstration lisible, au prix du débit.

Le job `bronze_stream.py` consomme le topic avec Spark Structured Streaming. Il applique un schéma explicite au JSON, ajoute `ingestion_ts` et `source = "kafka_stream"`, puis écrit en mode `append`. L’option `startingOffsets = earliest` s’applique au premier démarrage ; ensuite, le **checkpoint** détermine la position de reprise. Avec le sink Delta, ce mécanisme évite de réécrire les lots déjà validés.

Un message mal formé n’interrompt pas le flux : `from_json` produit des valeurs nulles, ensuite écartées en Silver. En revanche, le contenu d’origine n’est pas conservé en Bronze. Archiver la valeur brute du message, ou créer une file de rejet, renforcerait la traçabilité.

## 6. Lakehouse et qualité des données

### 6.1 Couche Bronze

La couche Bronze est la mémoire de la plateforme. Elle conserve les enregistrements sans règle métier, avec leur date d’ingestion et leur origine. Le script `check_bronze.py` vérifie les volumes, les colonnes et la répartition de `is_fraud` pour les deux tables. Le nombre exact de lignes et de fraudes observées est à relever lors de l’exécution : [à compléter].

### 6.2 Transformation Bronze vers Silver

| Règle | Traitement | Batch | Flux |
|---|---|---|---|
| Typage | `amount` en double, `is_fraud` en entier, `timestamp` en timestamp | Oui | Oui |
| Normalisation | `trim` et majuscules pour `country` et `card_type`, `trim` pour `merchant` | Oui | Oui |
| Identifiant | Rejet si `transaction_id` est nul | Oui | Oui |
| Montant | Rejet si `amount` ≤ 0 ou nul | Oui | Oui |
| Étiquette | Rejet hors de {0, 1} | Oui | Oui |
| Pays | Rejet si nul ou vide | Oui | Oui |
| Déduplication | Par `transaction_id` | **Oui** | **Non** |
| Traçabilité | Ajout de `processing_ts` | Oui | Oui |

Extrait du job batch :

```python
df_silver = (df
    .withColumn("amount", col("amount").cast("double"))
    .withColumn("timestamp", to_timestamp(col("timestamp")))
    .filter(col("transaction_id").isNotNull())
    .filter(col("amount") > 0)
    .filter(col("is_fraud").isin(0, 1))
    .dropDuplicates(["transaction_id"]))
```

Pour le flux, la correction recommandée consiste à définir un *watermark* sur l’horodatage, puis à utiliser `dropDuplicatesWithinWatermark`, disponible à partir de Spark 3.5. L’état conservé en mémoire reste ainsi borné.

Les lignes rejetées sont aujourd’hui supprimées sans comptage. Une table de quarantaine, accompagnée du motif de rejet, permettrait de mesurer la qualité des sources.

### 6.3 Contrôles Great Expectations

Le job `export_silver_sample.py` extrait 50 000 lignes du Silver batch au format Parquet. Le script `great_expectations_check.py` applique ensuite sept attentes.

| # | Attente | Colonne | Critère | Dimension | Résultat |
|---|---|---|---|---|---|
| 1 | `expect_column_to_exist` | `transaction_id` | Colonne présente | Conformité du schéma | OK |
| 2 | `expect_column_values_to_not_be_null` | `transaction_id` | Aucune valeur nulle | Complétude | OK |
| 3 | `expect_column_values_to_be_unique` | `transaction_id` | Aucun doublon | Unicité | OK |
| 4 | `expect_column_values_to_be_between` | `amount` | Minimum 0,01 | Validité | OK |
| 5 | `expect_column_values_to_be_in_set` | `is_fraud` | {0, 1} | Validité | OK |
| 6 | `expect_column_values_to_be_in_set` | `country` | 10 pays autorisés | Cohérence référentielle | OK |
| 7 | `expect_column_values_to_not_be_null` | `timestamp` | Aucune valeur nulle | Complétude | OK |

**Résultat global : SUCCESS = True sur 50 000 lignes.** En cas d’échec, le script s’arrête avec un code d’erreur, ce qui permettrait de bloquer un pipeline.

```python
ds.expect_column_values_to_be_unique("transaction_id")
ds.expect_column_values_to_be_between("amount", min_value=0.01)
result = ds.validate()
if not result["success"]:
    raise SystemExit("Controles qualite echoues")
```

### 6.4 Portée des résultats

Ce succès doit être interprété avec mesure :

- l’échantillon est obtenu par `limit`, il n’est pas tiré aléatoirement ;
- l’unicité n’est vérifiée qu’à l’intérieur de cet échantillon, après déduplication ;
- le montant n’a pas de borne maximale ;
- le flux temps réel n’est pas contrôlé ;
- le contrôle est lancé manuellement et ne figure pas dans le DAG Airflow.

L’évolution naturelle consiste à intégrer cette étape entre `silver_batch` et `gold_batch`, comme barrière de qualité.

## 7. Analytics et cube analytique

### 7.1 Principes

Le job `gold_batch.py` lit le Silver batch, le met en cache car il est réutilisé par plusieurs agrégations, puis produit cinq tables avec l’API DataFrame de **Spark SQL**. Chaque table répond à une question métier.

| Table Gold | Grain | Principales mesures | Question métier |
|---|---|---|---|
| `gold_fraud_by_country` | Pays | `nb_transactions`, `nb_fraudes`, `taux_fraude`, `montant_moyen`, `montant_suspect` | Où se concentre la fraude ? |
| `gold_fraud_by_merchant` | Marchand | `nb_transactions`, `nb_fraudes`, `taux_fraude`, `montant_moyen` | Quels marchands sont exposés ? |
| `gold_fraud_daily` | Jour | `nb_transactions`, `nb_fraudes`, `taux_fraude`, `montant_total` | Comment évolue la fraude ? |
| `gold_card_features` | Carte et type de carte | Volumes, montants, diversité des pays et marchands, historique de fraude | Quel est le profil d’une carte ? |
| `gold_fraud_cube` | Pays × marchand × type de carte | `nb_transactions`, `nb_fraudes`, `taux_fraude`, `montant_moyen` | Quelles combinaisons sont à risque ? |

### 7.2 Indicateurs

Le **taux de fraude** est le rapport entre le nombre de fraudes et le nombre de transactions. Le **montant suspect** est la somme des montants des transactions étiquetées frauduleuses.

```python
silver.groupBy("country").agg(
    count("*").alias("nb_transactions"),
    sum("is_fraud").alias("nb_fraudes"),
    spark_round(sum(when(col("is_fraud") == 1, col("amount"))
                    .otherwise(0)), 2).alias("montant_suspect"),
)
```

La même agrégation s’écrit en SQL :

```sql
SELECT country,
       COUNT(*) AS nb_transactions,
       SUM(is_fraud) AS nb_fraudes,
       ROUND(SUM(is_fraud) / COUNT(*), 4) AS taux_fraude,
       ROUND(SUM(CASE WHEN is_fraud = 1 THEN amount ELSE 0 END), 2) AS montant_suspect
FROM silver_transactions
GROUP BY country
ORDER BY montant_suspect DESC;
```

Ici, `silver_transactions` désigne une vue temporaire définie sur la table Silver.

### 7.3 Features par carte

La table `gold_card_features` calcule, pour chaque couple carte et type de carte, le nombre de transactions, les montants moyen et total, le nombre de pays et de marchands distincts, ainsi que l’historique de fraude. Elle prépare un enrichissement du modèle, mais **n’est pas utilisée par l’entraînement actuel**.

Une précaution sera nécessaire : `nb_fraudes_hist` et `taux_fraude_hist` sont calculés sur toute la période. Les joindre tels quels au jeu d’apprentissage provoquerait une fuite de cible. Les features devront être calculées uniquement à partir des événements antérieurs à chaque transaction.

### 7.4 Cube analytique par rollup

```python
gold_cube = (silver.sample(fraction=0.1, seed=42)
    .rollup("country", "merchant", "card_type")
    .agg(count("*").alias("nb_transactions"),
         sum("is_fraud").alias("nb_fraudes"),
         spark_round(avg("amount"), 2).alias("montant_moyen")))
```

L’opérateur `rollup` produit des sous-totaux **hiérarchiques** :

| Niveau | `country` | `merchant` | `card_type` |
|---|---|---|---|
| Détail | Renseigné | Renseigné | Renseigné |
| Sous-total pays et marchand | Renseigné | Renseigné | NULL |
| Sous-total pays | Renseigné | NULL | NULL |
| Total général | NULL | NULL | NULL |

Ces niveaux permettent un *drill-down* du total vers le pays, puis le marchand, puis le type de carte. Un sous-total par marchand seul n’est pas disponible : il faudrait utiliser l’opérateur `cube`, qui calcule toutes les combinaisons.

Le rollup porte sur un échantillon d’environ 10 % du Silver, afin de limiter la consommation de mémoire. Les **volumes** du cube ne sont donc pas des totaux réels et ne doivent pas être comparés directement à ceux des autres tables. Les taux et moyennes sont des estimations, plus fragiles pour les combinaisons peu peuplées.

### 7.5 Export vers PostgreSQL

Le script `export_gold_to_postgres.py` copie les cinq tables dans le schéma `public` de la base `fraud_db` par JDBC, en mode `overwrite`. PostgreSQL sert ainsi de couche de restitution pour Superset. Cet export est lancé séparément et ne fait pas partie du DAG.

## 8. Machine Learning

### 8.1 Formulation du problème

Il s’agit d’une **classification binaire supervisée** : prédire `is_fraud` à partir des attributs d’une transaction. Le Random Forest a été retenu comme modèle de référence pour sa capacité à capter des relations non linéaires, sa robustesse aux échelles de variables et son implémentation native dans Spark MLlib.

Le job `ml_train.py` lit directement le Silver batch, en prélève environ 25 % (graine 42) et élimine les valeurs manquantes. L’échantillonnage répond aux contraintes de mémoire de l’environnement local.

### 8.2 Feature engineering

| Feature | Construction | Intention |
|---|---|---|
| `amount` | Montant brut | Détecter les montants inhabituels |
| `amount_log` | Prévue comme transformation logarithmique | Réduire l’asymétrie (voir remarque) |
| `hour` | Heure extraite de `timestamp` | Capter un effet horaire |
| `is_night` | 1 si `hour` ≥ 22 ou `hour` ≤ 5 | Signaler les opérations nocturnes |
| `country_ohe` | `StringIndexer` puis `OneHotEncoder` | Encoder le pays |
| `card_type_ohe` | Idem | Encoder le type de carte |
| `merchant_ohe` | Idem | Encoder le marchand |

> **Remarque sur le code actuel.** La colonne `amount_log` est définie par `col("amount")` : aucun logarithme n’est appliqué et elle duplique `amount`. La correction est `log1p(col("amount"))`. Son effet sur un modèle à base d’arbres devrait être faible, puisque les arbres sont peu sensibles aux transformations monotones, mais le nom doit correspondre au contenu.

```python
indexers = [StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep")
            for c in ["country", "card_type", "merchant"]]
encoders = [OneHotEncoder(inputCol=c + "_idx", outputCol=c + "_ohe")
            for c in ["country", "card_type", "merchant"]]
assembler = VectorAssembler(
    inputCols=["amount", "amount_log", "hour", "is_night",
               "country_ohe", "card_type_ohe", "merchant_ohe"],
    outputCol="features")
```

L’ensemble est réuni dans un `Pipeline` Spark, ce qui garantit que les mêmes transformations seront appliquées à l’inférence. L’option `handleInvalid="keep"` tolère une modalité inconnue.

### 8.3 Entraînement

```python
rf = RandomForestClassifier(labelCol="is_fraud", featuresCol="features",
                            numTrees=50, maxDepth=8, seed=42)
pipeline = Pipeline(stages=indexers + encoders + [assembler, rf])
train, test = df.randomSplit([0.8, 0.2], seed=42)
model = pipeline.fit(train)
```

| Paramètre | Valeur |
|---|---|
| Nombre d’arbres (`numTrees`) | 50 |
| Profondeur maximale (`maxDepth`) | 8 |
| Répartition apprentissage / test | 80 % / 20 % |
| Fraction du Silver utilisée | 25 % |
| Graine aléatoire | 42 |
| Pondération des classes | Aucune |

Le modèle complet est sauvegardé dans `data/gold/fraud_rf_model`.

### 8.4 Évaluation et métriques

| Métrique | Valeur | Définition dans le code |
|---|---|---|
| AUC ROC | **0,911** | `areaUnderROC` |
| Accuracy | 0,9848 | Part des prédictions correctes |
| F1 | 0,9772 | F1 pondéré par le poids des classes |
| Précision | 0,9698 | `weightedPrecision` |
| Rappel | 0,9848 | `weightedRecall` |

**L’AUC** mesure la capacité à classer une fraude au-dessus d’une transaction légitime, indépendamment d’un seuil. La valeur de 0,911 indique que les scores contiennent un signal discriminant utile, cohérent avec les effets de montant et de pays injectés dans les données.

**Les quatre autres métriques sont trompeuses.** La précision, le rappel et le F1 sont des moyennes pondérées, dominées par la classe légitime. Surtout, leurs valeurs correspondent exactement à celles d’un classifieur qui répondrait toujours « non-fraude ». Si *a* désigne la part des transactions légitimes du jeu de test, un tel classifieur obtient :

| Métrique | Formule pour « toujours légitime » | Avec *a* = 0,9848 | Valeur mesurée |
|---|---|---|---|
| Accuracy | *a* | 0,9848 | 0,9848 |
| Précision pondérée | *a*² | 0,9698 | 0,9698 |
| Rappel pondéré | *a* | 0,9848 | 0,9848 |
| F1 pondéré | 2*a*² / (1 + *a*) | 0,9772 | 0,9772 |

La concordance montre que, **au seuil de décision par défaut, le modèle ne signale aucune fraude** sur le jeu de test : le rappel sur la classe frauduleuse est nul. Le déséquilibre des classes, sans pondération, explique ce comportement. Les probabilités restent ordonnées de manière informative, d’où une AUC élevée.

Cette observation n’invalide pas la chaîne technique, mais elle interdit d’utiliser le modèle en l’état pour bloquer des transactions. Le plan de correction est le suivant :

1. pondérer les classes à l’aide de `weightCol`, ou sous-échantillonner la classe majoritaire sur le seul jeu d’apprentissage ;
2. choisir le seuil de décision sur un jeu de validation, selon le coût d’une fraude manquée et d’une fausse alerte ;
3. publier la matrice de confusion, la précision, le rappel et le F1 **de la classe fraude**, ainsi que l’aire sous la courbe précision-rappel (`areaUnderPR`) ;
4. adopter une séparation temporelle entre apprentissage et test.

```python
# Correction proposée (non encore exécutée)
ratio = train.filter("is_fraud = 0").count() / train.filter("is_fraud = 1").count()
train_w = train.withColumn("w", when(col("is_fraud") == 1, ratio).otherwise(1.0))
rf = rf.setWeightCol("w")
model = pipeline.fit(train_w)
model.transform(test).groupBy("is_fraud", "prediction").count().show()
```

Les métriques après correction sont [à compléter].

**[Figure 3 — Courbe ROC, courbe précision-rappel et matrice de confusion : à compléter]**

### 8.5 Suivi avec MLflow

Chaque entraînement crée un run nommé `fraud_rf_baseline` dans l’expérience par défaut, au moyen de l’API REST.

| Point d’accès | Usage |
|---|---|
| `/api/2.0/mlflow/runs/create` | Création du run |
| `/api/2.0/mlflow/runs/log-metric` | `auc`, `accuracy`, `f1`, `precision`, `recall` |
| `/api/2.0/mlflow/runs/log-parameter` | `numTrees`, `maxDepth`, `sample_fraction` |

Deux limites sont à noter. Le bloc de journalisation est protégé par un `try/except` : si le serveur est indisponible, l’entraînement réussit et le suivi est ignoré avec un simple message. De plus, le modèle n’est pas enregistré comme artefact MLflow, le run n’est pas clôturé explicitement, et le disque ne conserve que la dernière version du modèle, écrasée à chaque exécution. L’utilisation du *Model Registry* permettrait de versionner et de promouvoir les modèles.

**[Figure 4 — Capture du run `fraud_rf_baseline` dans MLflow : à insérer]**

## 9. Orchestration MLOps

### 9.1 Le DAG `fraud_pipeline`

**[Figure 5 — Vue Graph du DAG dans Airflow : à insérer]**

```mermaid
flowchart LR
  A[bronze_batch] --> B[silver_batch] --> C[gold_batch] --> D[ml_train]
```

| Tâche | Script | Entrée | Sortie |
|---|---|---|---|
| `bronze_batch` | `bronze_batch.py` | CSV historique | Bronze Delta |
| `silver_batch` | `silver_batch.py` | Bronze | Silver Delta |
| `gold_batch` | `gold_batch.py` | Silver | 5 tables Gold |
| `ml_train` | `ml_train.py` | Silver | Modèle et métriques |

```python
SPARK_SUBMIT = "docker exec spark /opt/spark/bin/spark-submit"
default_args = {"owner": "fraud-team", "depends_on_past": False,
                "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(dag_id="fraud_pipeline", default_args=default_args,
         start_date=datetime(2026, 1, 1),
         schedule_interval="@daily", catchup=False) as dag:
    ...
    bronze_batch >> silver_batch >> gold_batch >> ml_train
```

### 9.2 Enchaînement et reprise

Chaque tâche ne démarre qu’après le succès de la précédente. Une erreur dans `spark-submit` produit un code de retour non nul, qu’Airflow interprète comme un échec. Une nouvelle tentative est alors lancée après deux minutes. Si elle échoue, les tâches en aval ne sont pas exécutées.

La reprise manuelle consiste à consulter le journal de la tâche, à corriger la cause, puis à effacer son état (*Clear*) pour relancer à partir de ce point. Les écritures en mode `overwrite` rendent ces relances idempotentes du point de vue des tables produites.

L’option `catchup=False` évite de créer des exécutions pour les dates passées. La planification quotidienne est démonstrative : en l’absence de nouvelles données historiques, elle recalcule le même fichier. Aucune notification par courriel n’est configurée.

### 9.3 Périmètre et sécurité de l’orchestration

Le DAG couvre la chaîne batch principale. Les jobs de streaming, qui sont des processus continus, sont lancés à part. Le contrôle de qualité, l’export PostgreSQL et le démarrage de MLflow restent également manuels. **Une exécution du DAG ne rafraîchit donc pas les graphiques Superset** tant que l’export n’est pas relancé.

L’accès d’Airflow à Spark repose sur le montage de `/var/run/docker.sock`. Cette solution est simple, mais elle donne à Airflow un contrôle très étendu sur le démon Docker de l’hôte. En production, il faudrait la remplacer par un `SparkSubmitOperator` ou par une soumission sur Kubernetes.

## 10. Restitution et monitoring

### 10.1 Dashboard Superset « Détection de fraude bancaire »

Le dashboard interroge les tables Gold exportées dans PostgreSQL et comporte quatre graphiques.

| # | Graphique | Type | Table source | Lecture attendue |
|---|---|---|---|---|
| 1 | Montant suspect par pays | Secteurs (pie) | `gold_fraud_by_country` | Répartition de l’exposition financière |
| 2 | Fraudes par marchand | Barres | `gold_fraud_by_merchant` | Comparaison entre marchands |
| 3 | Évolution quotidienne | Courbe | `gold_fraud_daily` | Tendance et pics |
| 4 | Fraudes par pays | Barres | `gold_fraud_by_country` | Classement géographique |

**[Figure 6 — Capture du dashboard Superset : à insérer]**

**Graphique 1 — Montant suspect par pays.** Il met en évidence les pays où se concentrent les montants frauduleux. Le générateur plaçant toutes les fraudes en NG, BR, US et GB, ces quatre pays doivent porter la totalité du montant suspect. Les parts exactes sont [à compléter].

**Graphique 2 — Fraudes par marchand.** Les marchands étant tirés indépendamment de la fraude, on attend des barres de hauteurs voisines. Un écart faible relève de l’aléa et ne justifie pas de qualifier un marchand de risqué. Les valeurs observées sont [à compléter].

**Graphique 3 — Évolution quotidienne.** Il permet de repérer des pics ou une tendance. Sur des données tirées uniformément sur l’année, la courbe devrait fluctuer autour d’un niveau stable, sans saisonnalité. Les jours remarquables sont [à compléter].

**Graphique 4 — Fraudes par pays.** Il complète le premier graphique en volume. La comparaison des deux distingue la fréquence des fraudes de leur poids financier. Le classement observé est [à compléter].

Ces résultats valident surtout la **cohérence de la chaîne** : les signaux injectés à la source doivent se retrouver après toutes les transformations. Ils ne constituent pas des enseignements sur la fraude réelle dans ces pays.

### 10.2 Monitoring Grafana et Prometheus

Prometheus collecte des métriques toutes les 15 secondes. Grafana les affiche dans le dashboard « Monitoring fraude ».

| Métrique | Type | Signification |
|---|---|---|
| `prometheus_tsdb_head_series` | Jauge | Nombre de séries actives dans Prometheus |
| `prometheus_http_requests_total` | Compteur | Cumul des requêtes HTTP reçues par Prometheus |

```yaml
global:
  scrape_interval: 15s
scrape_configs:
  - job_name: prometheus
    static_configs:
      - targets: ["localhost:9090"]
```

**[Figure 7 — Capture du dashboard Grafana « Monitoring fraude » : à insérer]**

Ces deux métriques évoluent en temps réel et prouvent que la chaîne de collecte et d’affichage fonctionne. Elles décrivent cependant **Prometheus lui-même**, seule cible configurée, et non Kafka, Spark ou la fraude.

Une observabilité utile devrait suivre :

| Domaine | Indicateur proposé | Outil possible |
|---|---|---|
| Kafka | Retard du consommateur, débit du topic | Exporter Kafka |
| Spark | Durée des micro-lots, débit traité, mémoire | Métriques Spark |
| Qualité | Taux de rejet, résultat des attentes | Exporter applicatif |
| Métier | Transactions notées, alertes par minute | Exporter applicatif |
| Modèle | Distribution des scores, dérive | Job de surveillance |

## 11. Gouvernance et conformité RGPD

### 11.1 Catalogue de métadonnées

Le document `docs/metadata_catalog.md` recense les tables, leurs sources, leur description et leur niveau de sensibilité.

| Couche | Contenu | Sensibilité |
|---|---|---|
| Bronze | Transactions batch et flux | Pseudonymisée |
| Silver | Transactions nettoyées | Pseudonymisée |
| Gold — agrégats | Pays, marchand, jour, cube | Agrégée |
| Gold — features | Profil par carte | Pseudonymisée |
| Modèle | Algorithme, features, label, métriques | Artefact dérivé |

La traçabilité s’appuie sur le journal `_delta_log/`, sur les colonnes `ingestion_ts`, `source` et `processing_ts`, sur l’historique d’exécution d’Airflow et sur les runs MLflow. Un catalogue actif, tel que DataHub ou OpenMetadata, permettrait d’automatiser le lignage.

### 11.2 Principes RGPD

Les données du projet sont synthétiques et ne concernent aucune personne réelle. L’analyse suivante décrit les principes à respecter pour une mise en situation réelle. Au Maroc, la loi n° 09-08 relative à la protection des données personnelles s’appliquerait également, sous le contrôle de la CNDP ; le RGPD concerne les traitements entrant dans son champ territorial.

| Principe | Approche retenue | État dans le prototype |
|---|---|---|
| Pseudonymisation | Identifiants UUID aléatoires, sans table de correspondance | Appliqué par le générateur |
| Minimisation | Aucune identité réelle ; sélection de six colonnes à l’entraînement | Appliqué |
| Finalité | Détection de la fraude uniquement | Documenté |
| Sécurité | Chiffrement, contrôle d’accès, journalisation | Partiel (journaux d’exécution) |
| Droit à l’effacement | Purge par `client_id` avec un job Spark dédié | **Conçu, non implémenté** |
| Conservation | Bronze 12 mois, Silver et Gold 12 mois glissants, journaux 6 mois | Définie, non automatisée |

Trois précisions sont nécessaires :

- **Pseudonymisation n’est pas anonymisation.** Des données pseudonymisées restent des données personnelles lorsqu’une réidentification est possible, par exemple par recoupement. Avec des données réelles, un hachage à clé ou un service de tokenisation serait nécessaire.
- **Delta Lake ne chiffre pas les données par lui-même.** Le chiffrement au repos doit être fourni par le système de stockage ou le disque, avec une gestion des clés. Il n’est pas configuré dans ce prototype.
- **Une suppression Delta n’est pas immédiatement physique.** Après un `DELETE`, les anciens fichiers restent accessibles par le *time travel* jusqu’à l’exécution d’un `VACUUM` respectant la durée de rétention. La purge devrait aussi couvrir le CSV source, Kafka, l’échantillon de qualité et les exports PostgreSQL.

### 11.3 Gouvernance du modèle

Une décision de blocage a un effet direct sur le client. Un déploiement réel devrait prévoir une revue humaine des cas contestés, l’explication des alertes, le suivi des biais (notamment liés au pays) et un registre des versions du modèle. L’utilisation du pays comme variable exige une vigilance particulière pour ne pas pénaliser systématiquement certains clients.

## 12. Limites et perspectives

### 12.1 Limites constatées

| Domaine | Limite | Conséquence | Évolution proposée |
|---|---|---|---|
| Architecture | Logique batch et speed dupliquée | Divergence des règles | Module de transformation partagé |
| Architecture | Pas de fusion batch/flux en Gold | Dashboards sans données récentes | Gold en streaming ou vue unifiée |
| Détection | Pas de scoring en ligne | Aucune alerte en temps réel | Modèle appliqué avec `foreachBatch` |
| Flux | Pas de déduplication en Silver | Doublons possibles | Watermark et déduplication |
| Modèle | Aucune fraude détectée au seuil par défaut | Inutilisable pour la décision | Pondération des classes, seuil |
| Modèle | `amount_log` identique à `amount` | Feature redondante | `log1p` |
| Modèle | Split aléatoire, pas de profil de carte | Évaluation peu réaliste | Split temporel, features historiques |
| Données | Données synthétiques | Pas de généralisation | Jeux de données plus réalistes |
| Ressources | Mémoire Spark de 2 Go, mode local | Échantillons à 25 % et 10 % | Cluster avec workers |
| Dépendances | NumPy d’abord installé de façon éphémère | Perte à la recréation | **Résolu** par image custom |
| Dépendances | `requirements.txt` contient `kafka-python` et `kafka-python-ng` | Conflit de module possible | Ne garder qu’une bibliothèque |
| Qualité | Great Expectations hors DAG | Pas de barrière automatique | Tâche Airflow dédiée |
| Persistance | Aucun volume pour Superset, Kafka et Prometheus | Perte d’état si les conteneurs sont supprimés | Volumes nommés, export des dashboards |
| Monitoring | Auto-surveillance de Prometheus | Pannes métier invisibles | Exporters et alertes |
| Sécurité | Secrets en clair, pas de TLS | Inacceptable en production | Gestionnaire de secrets, TLS |
| Documentation | `README.md` vide | Prise en main difficile | Reprendre l’annexe A |

### 12.2 Exigences pour une mise en production

- **Sécurité :** TLS et authentification (SASL) pour Kafka, chiffrement au repos avec un **KMS**, gestion des secrets, rôles et moindre privilège, suppression de l’accès au socket Docker.
- **Fiabilité :** plusieurs brokers Kafka répliqués, stockage objet, cluster Spark ou Kubernetes, sauvegardes et plan de reprise.
- **CI/CD :** tests unitaires des transformations, tests d’intégration, analyse des images, déploiement automatisé par environnement.
- **Scoring en ligne :** application du modèle au flux, publication dans un topic `alerts`, mesure de la latence de bout en bout et traitement des alertes.
- **MLOps :** registre de modèles, validation avant promotion, détection de dérive, réentraînement contrôlé, collecte des retours des analystes.
- **Conformité :** registre des traitements, analyse d’impact, désignation d’un DPO lorsque requis, automatisation de la conservation et de l’effacement.

### 12.3 Feuille de route

| Priorité | Action | Critère de réussite |
|---|---|---|
| 1 | Corriger le modèle | Rappel et précision de la classe fraude publiés |
| 2 | Partager les règles Silver et dédupliquer le flux | Mêmes résultats sur un même jeu de test |
| 3 | Noter le flux et produire des alertes | Alertes visibles en direct |
| 4 | Intégrer qualité et export dans le DAG | Dashboard rafraîchi automatiquement |
| 5 | Instrumenter Kafka et Spark | Tableau de bord d’exploitation métier |
| 6 | Sécuriser et industrialiser | Aucun secret en clair, pipeline CI/CD actif |

## 13. Conclusion

Ce projet a permis de construire une plateforme BigData qui relie les principales étapes d’un processus décisionnel : génération et ingestion des données, stockage en couches sur Delta Lake, contrôle de la qualité, agrégation analytique, apprentissage automatique, orchestration, restitution et gouvernance. Les neuf services sont décrits dans un fichier Docker Compose et les traitements sont versionnés sous forme de scripts.

Les réalisations principales sont un historique de 2 000 000 de lignes, un flux Kafka continu, sept contrôles de qualité réussis sur 50 000 lignes, cinq tables Gold, un modèle Random Forest d’AUC 0,911, un DAG Airflow à quatre tâches et des tableaux de bord métier et technique.

Le travail a également mis en évidence des enseignements d’ingénierie : une architecture Lambda exige une discipline stricte pour garder les deux voies cohérentes, une accuracy élevée peut masquer une détection nulle sur une classe rare, et la reproductibilité passe par des images construites plutôt que par des installations manuelles.

**La plateforme est fonctionnelle de bout en bout et démontrable en direct** : les transactions circulent dans Kafka et rejoignent le lakehouse, la chaîne batch s’exécute depuis les données brutes jusqu’au modèle sous le contrôle d’Airflow, et les résultats sont consultables dans Superset après export. Les prochaines étapes, en premier lieu la correction du modèle puis le scoring en ligne, transformeront ce socle en un véritable système d’alerte en temps réel.

## 14. Annexes

### Annexe A — Commandes de lancement

Ces commandes sont reconstituées à partir des fichiers du dépôt ; elles sont à vérifier sur un environnement vierge avant la soutenance.

**Préparation et démarrage**

```bash
pip install -r requirements.txt
mkdir -p data/raw
python scripts/generate_history.py
docker compose up -d --build
```

**Initialisation d’Airflow (première exécution)**

```bash
docker exec postgres psql -U fraud -d fraud_db -c "CREATE DATABASE airflow_db;"
docker exec airflow airflow db migrate
docker exec airflow airflow users create --username admin --password admin \
  --firstname Admin --lastname User --role Admin --email admin@example.com
docker restart airflow airflow-scheduler
```

**Suivi MLflow (terminal séparé, sur l’hôte)**

```bash
mlflow server --host 0.0.0.0 --port 5000
```

**Chaîne batch**

```bash
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/bronze_batch.py
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/silver_batch.py
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/gold_batch.py
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/ml_train.py
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/export_gold_to_postgres.py
```

**Flux temps réel (un terminal par processus continu)**

```bash
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create \
  --if-not-exists --topic transactions --partitions 1 --replication-factor 1
python scripts/kafka_producer.py
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/bronze_stream.py
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/silver_stream.py
```

`silver_stream.py` se lance après la création de la table Bronze stream.

**Qualité**

```bash
docker exec spark /opt/spark/bin/spark-submit /opt/spark-apps/export_silver_sample.py
python quality/great_expectations_check.py
```

**Interfaces**

| Service | Adresse |
|---|---|
| Spark | `http://localhost:8080` |
| Airflow | `http://localhost:8081` |
| Superset | `http://localhost:8088` |
| Grafana | `http://localhost:3000` |
| Prometheus | `http://localhost:9090` |
| MLflow | `http://localhost:5000` |

Les identifiants par défaut sont réservés à la démonstration locale.

### Annexe B — Structure du dépôt

```text
projet_fraud/
├── docker-compose.yml
├── requirements.txt
├── README.md
├── docker/
│   ├── spark.Dockerfile
│   └── airflow.Dockerfile
├── scripts/
│   ├── generate_history.py
│   └── kafka_producer.py
├── spark/
│   ├── bronze_batch.py      ├── bronze_stream.py
│   ├── silver_batch.py      ├── silver_stream.py
│   ├── gold_batch.py        ├── ml_train.py
│   ├── check_bronze.py      ├── check_gold.py
│   ├── export_silver_sample.py
│   ├── export_gold_to_postgres.py
│   ├── conf/spark-defaults.conf
│   └── jars/
├── dags/
│   └── fraud_pipeline.py
├── quality/
│   └── great_expectations_check.py
├── dashboards/
│   └── prometheus/prometheus.yml
└── docs/
    ├── metadata_catalog.md
    ├── rgpd.md
    └── contribution_*.md
```

Le répertoire `data/` est produit à l’exécution. L’archive contient aussi un dossier `dashboards/prometheu/`, doublon non utilisé qu’il convient de supprimer.

### Annexe C — Extraits de configuration

**Kafka dans `docker-compose.yml`**

```yaml
kafka:
  image: confluentinc/cp-kafka:7.5.0
  depends_on: [zookeeper]
  ports: ["9092:9092"]
  environment:
    KAFKA_BROKER_ID: 1
    KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://kafka:29092
```

**Configuration Spark (extrait)**

```properties
spark.sql.extensions            io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.driver.memory             2g
spark.executor.memory           2g
```

**Lecture du flux Kafka**

```python
raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "earliest")
    .load())
```

### Annexe D — Scénario de démonstration proposé

1. Montrer l’état des neuf services avec `docker compose ps`.
2. Lancer le producteur et les deux jobs de streaming, puis montrer la croissance des tables avec `check_bronze.py`.
3. Présenter une exécution réussie du DAG `fraud_pipeline`.
4. Montrer le résultat Great Expectations.
5. Parcourir le dashboard Superset, puis le run MLflow.
6. Terminer par Grafana, en précisant le périmètre actuel du monitoring.

Préparer à l’avance les traitements longs et des captures d’écran de secours. Avec la mémoire disponible, l’exécution simultanée de plusieurs jobs Spark est à tester avant la soutenance.
