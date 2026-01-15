# 📊 Monitoring de Cryptomonnaies - Système Complet Kafka + Spark + HDFS

Système complet de monitoring et d'analyse de cryptomonnaies en temps réel utilisant Kafka, Spark Structured Streaming, HDFS et un Dashboard web interactif.

## 🎯 Vue d'ensemble

Ce projet implémente un pipeline de données complet pour :
- **Ingestion** : Collecte de données crypto en temps réel via Kafka
- **Transformation** : Traitement et enrichissement avec Spark
- **Stockage** : Sauvegarde dans HDFS avec structure organisée
- **Analyse** : Calculs de profils de volatilité, détection d'anomalies
- **Visualisation** : Dashboard web interactif avec Flask et Chart.js

## 📋 Prérequis

### Logiciels requis
- **Docker** et **Docker Compose** (pour les services)
- **Python 3.9+**
- **Git**

### Services Docker
- Kafka + Zookeeper
- HDFS (Namenode + Datanode)
- Spark (Master + Worker)
- PySpark Notebook

## 🚀 Installation

### 1. Cloner le dépôt

```bash
git clone https://github.com/Aymanehajli/Monitoring-de-Cryptomonnaies.git
cd Monitoring-de-Cryptomonnaies
```

### 2. Installer les dépendances Python

```bash
pip install -r requirements.txt
```

### 3. Configurer les variables d'environnement (optionnel)

```bash
cp env.example .env
# Éditer .env et ajouter vos clés API Binance si nécessaire
```

### 4. Démarrer les services Docker

```bash
docker-compose up -d
```

Cela démarre :
- Zookeeper (port 2181)
- Kafka (ports 9092, 29092)
- HDFS Namenode (port 9870)
- HDFS Datanode (port 9864)
- Spark Master (port 8080)
- Spark Worker
- PySpark Notebook (port 8888)

Vérifier que tous les services sont démarrés :
```bash
docker ps
```

## 📖 Utilisation

### Architecture du système

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐     ┌─────────────┐
│   Producer  │────▶│  Kafka Topic │────▶│   Spark     │────▶│  Kafka      │
│  (Binance)  │     │ crypto_stream│     │ Transform   │     │ crypto_     │
└─────────────┘     └──────────────┘     └─────────────┘     │ transformed │
                                                              └─────────────┘
                                                                      │
                                                                      ▼
┌─────────────┐     ┌──────────────┐     ┌─────────────┐     ┌─────────────┐
│  Dashboard  │◀────│   Flask API  │◀────│    HDFS     │◀────│   Spark     │
│   Web       │     │              │     │  (Storage)  │     │  Jobs       │
└─────────────┘     └──────────────┘     └─────────────┘     └─────────────┘
```

### Workflow complet

#### Étape 1 : Démarrer le Producer (données temps réel)

Dans un terminal :

```bash
# Producer simple (message statique)
python3 producer_simple.py

# Producer crypto (données Binance en temps réel)
python3 crypto_price.py BTC ETH SOL
```

Le producer envoie les données vers le topic Kafka `crypto_stream`.

#### Étape 2 : Transformer les données avec Spark

Dans un autre terminal :

```bash
./run_spark_transform.sh
```

Ce script :
- Lit depuis `crypto_stream`
- Calcule les alertes de volatilité et de prix
- Écrit dans `crypto_transformed`

#### Étape 3 : Calculer les agrégats (optionnel)

```bash
./run_spark_aggregates.sh --window 5m
```

Calcule des agrégats sur des fenêtres glissantes (1m ou 5m).

#### Étape 4 : Consommer et sauvegarder dans HDFS

```bash
python3 hdfs_consumer.py
```

Consomme `crypto_transformed` et sauvegarde les alertes dans HDFS.

#### Étape 5 : Télécharger les données historiques

```bash
# Télécharger 1 an de données pour BTC
python3 historical_data.py BTC --years 1

# Télécharger pour plusieurs cryptomonnaies
python3 historical_data.py BTC ETH SOL --years 1
```

#### Étape 6 : Calculer les profils de volatilité

```bash
# Générer les profils mensuels
./run_spark_volatility_profile.sh --symbols BTC

# Valider et enrichir les profils
./run_spark_validate_profiles.sh --symbols BTC
```

#### Étape 7 : Calculer les records

```bash
./run_spark_records.sh --symbols BTC
```

#### Étape 8 : Détecter les anomalies (optionnel)

```bash
./run_spark_anomaly_detection.sh
```

Détecte les anomalies en comparant les données temps réel avec les profils historiques.

#### Étape 9 : Démarrer le Dashboard Web

Dans un nouveau terminal :

```bash
python3 dashboard_app.py
```

Le dashboard sera accessible sur : **http://localhost:5001**

Ouvrez votre navigateur et accédez à l'URL ci-dessus.

## 🖥️ Dashboard Web

### Fonctionnalités

Le dashboard offre 6 onglets :

1. **⏱️ Temps Réel**
   - Graphiques de prix et volume en temps réel
   - Indicateurs numériques (prix actuel, volume, variation)
   - Liste des alertes actives
   - Liste des anomalies détectées

2. **📈 Historique**
   - Graphiques de prix sur 1 an
   - Graphiques de volume sur 1 an
   - Données depuis HDFS

3. **📊 Profils**
   - Profils de volatilité mensuels
   - Probabilités d'alerte par mois
   - Tendances saisonnières

4. **🚨 Anomalies**
   - Tableau des anomalies détectées
   - Filtrage par symbole/année/mois
   - Types d'anomalies (pump, dump, high_volatility, etc.)

5. **🏆 Records**
   - Prix le plus haut/bas
   - Volume le plus élevé
   - Plus grande variation 24h

6. **🔀 Comparaisons**
   - Structure prête pour comparaisons multi-crypto

### Interface

- **Thème** : Noir et blanc
- **Mise à jour** : Automatique toutes les 2 secondes pour les données temps réel
- **Responsive** : S'adapte aux écrans mobiles

### Utilisation du Dashboard

1. **Sélectionner une cryptomonnaie** : Utilisez le menu déroulant en haut à droite
2. **Naviguer entre les onglets** : Cliquez sur les onglets pour changer de vue
3. **Observer les données** : Les graphiques se mettent à jour automatiquement

## 📁 Structure du projet

```
Monitoring-de-Cryptomonnaies/
├── docker-compose.yml          # Configuration Docker
├── requirements.txt            # Dépendances Python
├── env.example                 # Exemple de variables d'environnement
│
├── Producers & Consumers
│   ├── producer_simple.py      # Producer simple (Exercice 1)
│   ├── consumer_simple.py      # Consumer simple (Exercice 2)
│   ├── crypto_price.py         # Producer crypto Binance (Exercices 3, 6)
│   └── hdfs_consumer.py        # Consumer HDFS (Exercice 7)
│
├── Spark Jobs
│   ├── spark_transform.py      # Transformation + alertes (Exercice 4)
│   ├── spark_aggregates.py     # Agrégats fenêtres glissantes (Exercice 5)
│   ├── spark_volatility_profile.py  # Profils volatilité (Exercice 11)
│   ├── spark_validate_profiles.py   # Validation profils (Exercice 12)
│   ├── spark_anomaly_detection.py   # Détection anomalies (Exercice 13)
│   └── spark_records.py        # Records de prix (Exercice 10)
│
├── Scripts Shell
│   ├── run_spark_transform.sh
│   ├── run_spark_aggregates.sh
│   ├── run_spark_volatility_profile.sh
│   ├── run_spark_validate_profiles.sh
│   ├── run_spark_anomaly_detection.sh
│   ├── run_spark_records.sh
│   └── stop_spark.sh
│
├── Dashboard Web
│   ├── dashboard_app.py        # Backend Flask
│   ├── templates/
│   │   └── dashboard.html      # Interface HTML
│   └── static/
│       ├── css/
│       │   └── dashboard.css   # Styles (thème noir/blanc)
│       └── js/
│           └── dashboard.js    # Logique JavaScript + Chart.js
│
├── Utilitaires
│   ├── historical_data.py      # Téléchargement données historiques (Exercice 9)
│   ├── visualize_hdfs.py      # Visualisations HDFS (Exercice 8)
│   └── consume_anomalies.py    # Consommer anomalies depuis Kafka
│
└── Documentation
    ├── README.md               # Ce fichier
    └── exo.md                  # Description des exercices
```

## 🔧 Configuration

### Kafka

- **Bootstrap servers** : `localhost:9092` (host) ou `kafka-2:29092` (Docker)
- **Topics** :
  - `crypto_stream` : Données brutes
  - `crypto_transformed` : Données transformées
  - `crypto_aggregates` : Agrégats
  - `crypto_anomalies` : Anomalies détectées
  - `crypto_records` : Records de prix

### HDFS

- **Namenode** : `hdfs://namenode-2:9000`
- **Structure** :
  ```
  /hdfs-data/crypto/
    ├── {symbol}/
    │   ├── alerts/              # Alertes (Exercice 7)
    │   ├── price_history_raw/   # Données historiques (Exercice 9)
    │   ├── price_records/       # Records (Exercice 10)
    │   ├── volatility_profile/  # Profils volatilité (Exercice 11)
    │   ├── volatility_profile_enriched/  # Profils enrichis (Exercice 12)
    │   └── anomalies/           # Anomalies (Exercice 13)
  ```

### Dashboard

- **Port** : 5001
- **URL** : http://localhost:5001
- **API Endpoints** : Tous les endpoints commencent par `/api/`

## 🧪 Tests rapides

### Test 1 : Producer et Consumer simples

```bash
# Terminal 1
python3 producer_simple.py

# Terminal 2
python3 consumer_simple.py crypto_stream
```

### Test 2 : Pipeline complet

```bash
# Terminal 1 : Producer
python3 crypto_price.py BTC

# Terminal 2 : Transformer
./run_spark_transform.sh

# Terminal 3 : Consumer
python3 consumer_simple.py crypto_transformed
```

### Test 3 : Dashboard

```bash
# Démarrer le dashboard
python3 dashboard_app.py

# Dans un autre terminal, démarrer le producer
python3 crypto_price.py BTC ETH SOL
```

## 📊 Exemples d'utilisation

### Scénario 1 : Monitoring temps réel simple

1. Démarrer le producer : `python3 crypto_price.py BTC ETH`
2. Démarrer le transformer : `./run_spark_transform.sh`
3. Démarrer le dashboard : `python3 dashboard_app.py`
4. Ouvrir http://localhost:5001 et observer les données en temps réel

### Scénario 2 : Analyse historique complète

1. Télécharger les données : `python3 historical_data.py BTC --years 1`
2. Générer les profils : `./run_spark_volatility_profile.sh --symbols BTC`
3. Valider les profils : `./run_spark_validate_profiles.sh --symbols BTC`
4. Calculer les records : `./run_spark_records.sh --symbols BTC`
5. Visualiser dans le dashboard (onglet Historique, Profils, Records)

### Scénario 3 : Détection d'anomalies

1. Préparer les profils (voir Scénario 2)
2. Démarrer la détection : `./run_spark_anomaly_detection.sh`
3. Démarrer le producer : `python3 crypto_price.py BTC`
4. Observer les anomalies dans le dashboard (onglet Anomalies)

## 🐛 Dépannage

### Kafka ne démarre pas

```bash
# Vérifier les logs
docker logs kafka-2

# Redémarrer
docker-compose restart kafka-2
```

### HDFS inaccessible

```bash
# Vérifier que les services sont démarrés
docker ps | grep namenode
docker ps | grep datanode

# Vérifier l'accès
docker exec namenode-2 hdfs dfs -ls /
```

### Spark échoue

```bash
# Arrêter tous les processus Spark
./stop_spark.sh

# Nettoyer les checkpoints
rm -rf /tmp/spark-checkpoint-*

# Relancer
./run_spark_transform.sh
```

### Dashboard ne se charge pas

```bash
# Vérifier que Flask est installé
pip install flask flask-cors

# Vérifier le port
lsof -i :5001

# Vérifier les logs
python3 dashboard_app.py
```

### Aucune donnée dans le dashboard

1. Vérifier que le producer est actif
2. Vérifier que le transformer Spark est actif
3. Vérifier la console du navigateur (F12) pour les erreurs
4. Vérifier que Kafka contient des messages :
   ```bash
   python3 consume_anomalies.py --topic crypto_transformed --max-messages 1
   ```

## 📚 Documentation détaillée

Chaque exercice a sa propre documentation dans les fichiers `EXERCISE*_README.md` (si disponibles).

## 🔐 Sécurité

- Ne commitez jamais le fichier `.env` avec vos clés API
- Utilisez `env.example` comme modèle
- Les clés API Binance sont optionnelles (fonctionne sans pour les données publiques)

## 🤝 Contribution

Les contributions sont les bienvenues ! N'hésitez pas à ouvrir une issue ou une pull request.

## 📝 Licence

Ce projet est à des fins éducatives.

## 🎓 Exercices implémentés

- ✅ Exercice 1 : Producer Kafka simple
- ✅ Exercice 2 : Consumer Kafka
- ✅ Exercice 3 : Producer crypto avec API Binance
- ✅ Exercice 4 : Transformation Spark + détection d'alertes
- ✅ Exercice 5 : Agrégats avec fenêtres glissantes
- ✅ Exercice 6 : Support multi-symboles
- ✅ Exercice 7 : Consumer HDFS
- ✅ Exercice 8 : Visualisations
- ✅ Exercice 9 : Données historiques
- ✅ Exercice 10 : Détection de records
- ✅ Exercice 11 : Profils de volatilité
- ✅ Exercice 12 : Validation et enrichissement
- ✅ Exercice 13 : Détection d'anomalies (Batch vs Speed)
- ✅ Exercice 13 Frontend : Dashboard web

## 🚀 Démarrage rapide

```bash
# 1. Démarrer les services
docker-compose up -d

# 2. Installer les dépendances
pip install -r requirements.txt

# 3. Démarrer le producer (terminal 1)
python3 crypto_price.py BTC ETH SOL

# 4. Démarrer le transformer (terminal 2)
./run_spark_transform.sh

# 5. Démarrer le dashboard (terminal 3)
python3 dashboard_app.py

# 6. Ouvrir http://localhost:5001 dans votre navigateur
```

---

**Bon monitoring ! 📈🚀**
