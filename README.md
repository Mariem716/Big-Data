# Surveillance intelligente des transactions financières pour une détection proactive de la fraude basée sur le Big Data et le Machine Learning

## 1. Présentation du projet

Ce projet consiste à concevoir et mettre en œuvre une architecture Big Data permettant d'analyser des transactions financières et de détecter les opérations potentiellement frauduleuses.

Il repose sur une architecture Lambda simulant deux traitements complémentaires :

- **Batch Layer :** traitement historique des transactions avec Hadoop HDFS et MapReduce.
- **Speed Layer :** simulation du flux de transactions avec Apache Kafka et détection des fraudes à l'aide de règles et d'un modèle de Machine Learning.

Le dataset utilisé est PaySim, un jeu de données synthétique de transactions financières mobiles.

## 2. Technologies utilisées

| Technologie | Utilisation |
|---|---|
| Python | Préparation des données, scripts et Machine Learning |
| Java | Développement des programmes MapReduce |
| Hadoop HDFS | Stockage distribué des données historiques |
| Hadoop MapReduce | Calcul des profils historiques |
| Apache Kafka | Simulation du flux de transactions |
| SQLite | Stockage et consultation des profils historiques |
| Scikit-learn | Entraînement et évaluation du modèle ML |
| Docker Compose | Déploiement des services |
| Git | Gestion du code source |

## 3. Source des données

Le projet utilise le dataset **Synthetic Financial Datasets For Fraud Detection (PaySim)**.

- Source : [PaySim – Kaggle](https://www.kaggle.com/datasets/ealaxi/paysim1)
- Auteur : Edgar Lopez-Rojas
- Format : CSV
- Nombre de transactions : 6 362 620
- Nombre de transactions frauduleuses : 8 213
- Nombre de colonnes : 11
- Licence : CC BY-SA 4.0

Le fichier original est :

`PS_20174392719_1491204439457_log.csv`

Le dataset original et les fichiers volumineux préparés ne sont pas inclus dans le dépôt Git. Ils doivent être téléchargés depuis la source indiquée.

Les informations détaillées sont disponibles dans `docs/source_donnees.md`.

## 4. Organisation temporelle des données

Les transactions sont réparties chronologiquement en trois ensembles :

| Ensemble | Steps | Nombre de transactions |
|---|---:|---:|
| Train | 1 à 520 | 6 082 007 |
| Validation | 521 à 631 | 191 147 |
| Test | 632 à 743 | 89 466 |
| **Total** | **1 à 743** | **6 362 620** |

Cette séparation temporelle permet de respecter l'ordre chronologique et de limiter les risques de fuite de données.

Le script de découpage est `scripts/decoupage_temporel.py`.

## 5. Architecture et traitements Batch

### 5.1 Stockage HDFS

Les données d'entraînement et de validation sont stockées dans HDFS :

`/p02/raw/history/`

Les données de test ne sont pas intégrées à cet historique.

Les services Hadoop sont déployés avec Docker Compose.

### 5.2 MR1 – Construction des profils par compte et step

Le premier programme MapReduce regroupe les transactions par compte et par step.

Entrée :

`/p02/raw/history/`

Sortie principale :

`/p02/mr1/account_step/`

Les résultats de qualité et les transactions rejetées sont également séparés.

Résultats vérifiés :
- 6 273 107 groupes compte-step.
- Aucune erreur détectée.
- Aucune transaction rejetée.

### 5.3 MR2 – Calcul des caractéristiques historiques

Le deuxième programme MapReduce calcule les caractéristiques historiques de chaque compte.

Il utilise une fenêtre de 24 steps précédents et respecte la règle temporelle :

`steps historiques < step courant`

Les caractéristiques calculées comprennent notamment :
- Nombre d'opérations historiques.
- Somme des montants historiques.
- Moyenne historique.
- Écart entre le montant courant et la moyenne historique.
- Taux de transactions Transfer.
- Taux de transactions Cash Out.
- État de disponibilité de l'historique.

Version du traitement : `v1`

Résultats vérifiés :
- 6 273 107 lignes traitées.
- 6 264 070 groupes de réduction.
- Aucune erreur ni ligne rejetée.
- Durée d'exécution : environ 151 secondes.

Sortie Batch :

`/p02/mr2/batch/v1/`

## 6. Consultation des profils historiques – SQLite

Les résultats de MR2 sont exportés vers une base SQLite afin de permettre leur consultation pendant la détection des transactions.

Fichier :

`results/serving/mr2_batch_v1.sqlite`

Table principale :

`mr2_profiles`

La clé primaire est composée du compte, du step et de la version du profil.

Un index facilite les recherches par step et ensemble de données.

La consultation d'un profil respecte la condition temporelle :

`profile.step < transaction.step`

## 7. Machine Learning

### 7.1 Préparation des caractéristiques

Le script `ml/scripts/prepare_features.py` prépare les fichiers de caractéristiques à partir des transactions et des profils historiques SQLite.

Fichiers générés :
- `train_features.csv`
- `validation_features.csv`
- `test_features.csv`

Les colonnes de solde, `nameOrig`, `nameDest` et `isFlaggedFraud` ne sont pas utilisées comme variables prédictives.

`isFraud` est conservée uniquement comme variable cible.

### 7.2 Entraînement et évaluation

Le script `ml/scripts/train_model.py` entraîne un modèle de classification avec Scikit-learn.

Le modèle utilise notamment :
- Les caractéristiques de la transaction.
- Les caractéristiques historiques.
- Le type de transaction.
- La disponibilité du profil historique.

Le seuil de classification est sélectionné à partir de l'ensemble de validation.

Modèle généré :

`ml/models/fraud_model_v1.joblib`

Résultats d'évaluation :

`ml/results/evaluation_v1.json`

### 7.3 Résultats sur l'ensemble de test

| Mesure | Résultat |
|---|---:|
| Précision | 0,2258 |
| Rappel | 0,2819 |
| F1-score | 0,2508 |
| PR-AUC | 0,2105 |

Ces résultats correspondent au modèle ML seul, avant la combinaison avec la règle métier du Consumer.

## 8. Traitement Streaming avec Kafka

### 8.1 Producteur

Le producteur est développé dans :

`stream/producer/producer.py`

Il lit les transactions de test et les publie dans le topic Kafka :

`paysim-transactions`

Les événements sont envoyés dans l'ordre chronologique des steps.

Chaque événement possède un identifiant unique et les informations nécessaires à son traitement.

Le producteur conserve un journal dans :

`stream/logs/producer_journal.csv`

### 8.2 Consumer et détection

Le Consumer est développé dans :

`stream/consumer/consumer.py`

Pour chaque transaction reçue, il :

1. Consulte le profil historique du compte dans SQLite.
2. Vérifie une règle métier sur les transactions Transfer de montant élevé.
3. Calcule le score avec le modèle ML.
4. Combine la règle et le résultat du modèle.
5. Génère une alerte si au moins un critère est satisfait.
6. Enregistre les événements traités et les alertes.

Les alertes sont enregistrées dans :

`stream/logs/alerts.csv`

Le journal de consommation est enregistré dans :

`stream/logs/consumer_journal.csv`

La base `consumer_state.sqlite` conserve l'état de traitement et permet d'ignorer les événements déjà traités.

### 8.3 Résultats du replay

Le replay complet de l'ensemble de test a donné les résultats suivants :

| Indicateur | Résultat |
|---|---:|
| Transactions publiées | 89 466 |
| Transactions traitées | 89 466 |
| Doublons ignorés | 0 |
| Alertes générées | 6 465 |

Il s'agit d'une simulation de flux en temps réel à partir des transactions historiques de test, et non d'une connexion à un système bancaire réel.

## 9. Structure du dépôt

```text
Big-Data/
├── config/                 # Configuration Hadoop
├── data/                   # Données et manifestes
├── docs/                   # Documentation et captures
├── mapreduce/
│   ├── mr1/                # Traitement MapReduce MR1
│   └── mr2/                # Traitement MapReduce MR2
├── ml/
│   ├── scripts/            # Préparation et entraînement ML
│   ├── models/             # Modèle entraîné
│   ├── data/               # Caractéristiques préparées
│   └── results/            # Résultats d'évaluation
├── results/
│   ├── batch/              # Export des résultats MR2
│   └── serving/             # Base SQLite
├── scripts/                # Scripts de préparation et vérification
├── stream/
│   ├── producer/           # Producteur Kafka
│   ├── consumer/           # Consumer Kafka
│   └── logs/               # Journaux et alertes
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## 10. Installation et exécution

### 10.1 Prérequis

- Windows avec Docker Desktop et WSL 2.
- Python 3.
- Java 17.
- Docker Compose.
- Le dataset PaySim téléchargé depuis Kaggle.

### 10.2 Installation des dépendances Python

Depuis le dossier du projet :

```bash
pip install -r requirements.txt
```

### 10.3 Démarrage des services

```bash
docker compose up -d
```

Vérifier l'état des conteneurs :

```bash
docker compose ps
```

### 10.4 Exécution des scripts Python

Préparation temporelle :

```bash
python scripts/decoupage_temporel.py
```

Vérification des caractéristiques :

```bash
python ml/scripts/verify_features.py
```

### 10.5 Démarrage du Streaming

Lancement du producteur :

```bash
python stream/producer/producer.py
```

Lancement du Consumer :

```bash
python stream/consumer/consumer.py
```

**Remarque :** les traitements MR1 et MR2, la préparation ML et l'entraînement du modèle nécessitent leurs sorties et paramètres préalables. Il ne faut pas relancer ces traitements sur des sorties déjà existantes sans appliquer la procédure de réinitialisation adaptée.

## 11. Reproductibilité et traçabilité

Le projet conserve plusieurs éléments permettant de vérifier les traitements :

- `data/manifest/` : manifestes des données.
- `results/chargement_hdfs.log` : vérifications liées au stockage HDFS.
- `stream/logs/producer_journal.csv` : journal de publication Kafka.
- `stream/logs/consumer_journal.csv` : journal de consommation.
- `stream/logs/alerts.csv` : alertes générées.
- `ml/results/evaluation_v1.json` : résultats d'évaluation du modèle.

Les données volumineuses et les modèles générés sont exclus du dépôt Git selon les règles définies dans `.gitignore`.

## 12. Conclusion

Ce projet met en œuvre une chaîne de traitement combinant Hadoop, MapReduce, SQLite, Kafka et Machine Learning.

L'architecture permet de construire des profils historiques à partir des données passées, puis de les exploiter lors de la réception simulée de nouvelles transactions afin de produire des alertes de fraude.