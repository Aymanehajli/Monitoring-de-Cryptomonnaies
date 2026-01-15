# KAFKA - Monitoring de Cryptomonnaies en Temps Réel

## Exercice 1 : Mise en place de Kafka et d'un producteur simple

1. Créez un topic Kafka nommé `crypto_stream`.
2. Envoyez un message statique, par exemple :
```json
{"msg": "Hello Kafka Crypto"}
```

## Exercice 2 : Écriture d'un consommateur Kafka

1. Créez un script Python consommateur qui lit les messages depuis un topic Kafka passé en argument.
2. Affichez les messages reçus en temps réel.

## Exercice 3 : Streaming de données de prix en direct

1. Écrivez un producteur `crypto_price` qui interroge l'API Binance pour un symbole de cryptomonnaie passé en argument (ex: BTC/USDT, ETH/USDT).
2. Envoyez les données reçues dans le topic Kafka `crypto_stream`.
3. Inclure dans chaque message :
   - Symbole (BTC, ETH, etc.)
   - Prix actuel
   - Volume 24h
   - Variation 24h (%)
   - Timestamp

## Exercice 4 : Transformation des données et détection d'alertes

1. Traitez le flux `crypto_stream` en temps réel avec Spark.
2. Produisez un topic Kafka `crypto_transformed` contenant :

**Alertes de volatilité** :
- Volatilité faible (< 5% variation 24h) → `level_0`
- Volatilité modérée (5-15% variation 24h) → `level_1`
- Volatilité élevée (> 15% variation 24h) → `level_2`

**Alertes de prix** :
- Prix stable (< 2% variation) → `level_0`
- Mouvement modéré (2-5% variation) → `level_1`
- Mouvement important (> 5% variation) → `level_2`

3. Ajoutez les colonnes suivantes :
   - `event_time` (timestamp)
   - `price` et `volume` transformés si nécessaire
   - `volatility_alert_level` et `price_alert_level`
   - `price_change_24h` (variation en %)

## Exercice 5 : Agrégats en temps réel avec Spark

**Goal** : Calculer des agrégats en temps réel sur des fenêtres glissantes ou fixes.

1. Implémentez un sliding window (1 ou 5 minutes) sur le flux `crypto_transformed`.
2. Calculez des métriques comme :
   - Nombre d'alertes `level_1` ou `level_2` par type d'alerte (volatilité/prix)
   - Prix moyen, min, max sur la fenêtre
   - Volume total échangé
   - Nombre total d'alertes par cryptomonnaie

## Exercice 6 : Extension du producteur

1. Modifiez les producteurs pour accepter plusieurs symboles de cryptomonnaies comme arguments (ex: BTC, ETH, BNB, SOL).
2. Chaque message produit doit inclure :
   - Symbole de la cryptomonnaie
   - Nom complet (Bitcoin, Ethereum, etc.)
   - Catégorie (DeFi, Layer 1, etc.) si disponible
3. Ces informations permettront le partitionnement par HDFS et les agrégats par catégorie.

## Exercice 7 : Stockage dans HDFS organisé

1. Écrivez un consommateur Kafka qui lit `crypto_transformed`.
2. Sauvegardez les alertes dans HDFS :
   - Structure : `/hdfs-data/crypto/{symbol}/alerts.json`
   - Filtrer uniquement les alertes `level_1` ou `level_2`

## Exercice 8 : Visualisation et agrégation des données crypto

Consommer les logs HDFS et implémentez les visualisations suivantes :
- Évolution du prix au fil du temps
- Évolution du volume échangé
- Nombre d'alertes volatilité et prix par niveau
- Cryptomonnaie la plus volatile par période
- Corrélation entre prix et volume

## Exercice 9 : Récupération de séries historiques longues

1. Téléchargez des données de prix historiques sur 1 an (ou plus) pour une cryptomonnaie donnée (ex. BTC) via l'API Binance Historical Data.
2. Stockez les données brutes dans Kafka (`crypto_history`) et sauvegardez dans HDFS :
   - Structure : `/hdfs-data/crypto/{symbol}/price_history_raw/historical_data.json`
3. Inclure : prix OHLC (Open, High, Low, Close), volume, timestamp

## Exercice 10 : Détection des records de prix

Écrivez un job Spark qui analyse HDFS pour chaque cryptomonnaie :
- Le jour avec le prix le plus haut de la période
- Le jour avec le prix le plus bas de la période
- Le jour avec le volume le plus élevé
- La plus grande variation de prix en 24h (gain/perte)

Émettez ces "records" dans Kafka (`crypto_records`) et sauvegardez dans HDFS :
- Structure : `/hdfs-data/crypto/{symbol}/price_records/records.json`

## Exercice 11 : Profils de volatilité et tendances

Avec Spark, regroupez les données historiques par mois pour chaque cryptomonnaie.
Calculez :
- Prix moyen par mois
- Volatilité moyenne (écart-type des prix)
- Volume moyen échangé
- Probabilité d'alerte (`level_1` ou `level_2`)
- Tendance mensuelle (hausse/baisse moyenne)

Stockez les résultats dans HDFS sous :
- `/hdfs-data/crypto/{symbol}/volatility_profile/`

## Exercice 12 : Validation et enrichissement des profils

1. **Vérification de complétude** :
   - Vérifier que chaque cryptomonnaie possède un profil complet sur 12 mois
   - Détecter les valeurs manquantes

2. **Validation des valeurs** :
   - Vérifier que les prix sont réalistes (pas de valeurs négatives, pas de valeurs aberrantes)
   - Vérifier que les volumes sont cohérents

3. **Calcul de statistiques de dispersion** :
   - Ajouter l'écart-type (std) pour prix et volume
   - Ajouter les valeurs min et max observées par mois
   - Calculer la médiane
   - Ajouter des quantiles (Q25, Q75) pour définir des seuils dynamiques

4. **Sauvegarde dans HDFS** :
   - Stocker les profils validés/enrichis sous :
   - `/hdfs-data/crypto/{symbol}/volatility_profile_enriched/{year}/profile.json`

## Exercice 13 : Détection d'anomalies de prix (Batch vs Speed)

### Ingestion des données de comparaison

1. Lire en temps réel les messages du topic Kafka `crypto_transformed`.
2. Charger depuis HDFS les profils de volatilité (par cryptomonnaie, mois).
   - Exemple : prix moyen, volatilité moyenne, probabilité d'alerte.

### Jointure Batch vs Speed

Associer chaque mesure temps réel à la ligne de référence historique correspondante :
- Clé = `{symbol, month}`
- Colonnes de référence = `price_mean`, `volatility_mean`, `alert_probabilities`.

### Définition des seuils d'anomalie

- **Prix** : considérer comme anomalie si l'écart entre `price_realtime` et `price_mean` est supérieur à un seuil (ex. ±10%).
- **Volatilité** : anomalie si la volatilité réelle dépasse de 2 écarts-types la moyenne historique.
- **Volume** : détecter un volume anormalement élevé (pump) ou faible (dump).

### Détection en streaming avec Spark

1. Implémentez une logique Spark Structured Streaming pour calculer ces écarts en temps réel.
2. Produisez un champ booléen ou textuel : `is_anomaly`, `anomaly_type`.
3. Ajoutez métadonnées utiles : `event_time`, `symbol`, `variable`, `observed_value`, `expected_value`.

### Types d'anomalies

- `pump` : Hausse de prix anormale
- `dump` : Chute de prix anormale
- `high_volatility` : Volatilité anormalement élevée
- `volume_spike` : Pic de volume anormal
- `flash_crash` : Chute brutale et rapide

### Publication des anomalies

Émettre les résultats dans un topic Kafka `crypto_anomalies`.

Exemple de message JSON :
```json
{
  "symbol": "BTC",
  "event_time": "2025-09-23T15:00:00Z",
  "variable": "price",
  "observed_value": 65000,
  "expected_value": 58000,
  "anomaly_type": "pump",
  "deviation_percent": 12.07
}
```

### Sauvegarde et exploitation

Sauvegarder également les anomalies dans HDFS :
- `/hdfs-data/crypto/{symbol}/anomalies/{year}/{month}/anomalies.json`

Ces anomalies seront utilisées par les dashboards du frontend.

## Exercice 13 Frontend : Dashboard global de visualisation crypto

Créer une interface web qui regroupe tous les dashboards et visualisations issus des exercices précédents :

### Fonctionnalités du Dashboard

1. **Temps Réel** :
   - Graphiques de prix en temps réel pour plusieurs cryptomonnaies
   - Graphiques de volume en temps réel
   - Indicateurs techniques (RSI, MACD si implémentés)
   - Alertes de volatilité et de prix

2. **Historique** :
   - Graphiques de prix sur 1 an
   - Graphiques de volume sur 1 an
   - Comparaison entre cryptomonnaies

3. **Profils de Volatilité** :
   - Profils mensuels de volatilité
   - Tendances saisonnières
   - Probabilités d'alertes par mois

4. **Anomalies** :
   - Détection de pumps et dumps
   - Alertes de volatilité anormale
   - Pics de volume
   - Flash crashes

5. **Records** :
   - Prix le plus haut/bas
   - Volume le plus élevé
   - Plus grande variation 24h

6. **Comparaisons** :
   - Comparaison entre plusieurs cryptomonnaies
   - Corrélations de prix
   - Classement par volatilité

### Structure du Dashboard

- **Onglet Temps Réel** : Données en streaming
- **Onglet Historique** : Données sur 1 an
- **Onglet Profils** : Profils de volatilité mensuels
- **Onglet Anomalies** : Détection d'anomalies
- **Onglet Records** : Records de prix
- **Onglet Comparaisons** : Comparaison multi-crypto

### Technologies

- Backend : Flask API (comme pour le projet météo)
- Frontend : HTML/CSS/JavaScript avec Chart.js
- Sources de données : Kafka (temps réel) + HDFS (historique)
- APIs externes : Binance, Coinbase, ou Kraken

---

## Notes d'implémentation

### APIs recommandées

1. **Binance API** :
   - Endpoint : `https://api.binance.com/api/v3/ticker/24hr`
   - Documentation : https://binance-docs.github.io/apidocs/spot/en/

2. **Coinbase API** :
   - Endpoint : `https://api.coinbase.com/v2/exchange-rates`
   - Documentation : https://docs.cloud.coinbase.com/

3. **Kraken API** :
   - Endpoint : `https://api.kraken.com/0/public/Ticker`
   - Documentation : https://docs.kraken.com/rest/

### Calculs techniques (optionnels pour exercices avancés)

- **RSI (Relative Strength Index)** : Indicateur de momentum
- **MACD** : Moving Average Convergence Divergence
- **Bollinger Bands** : Bandes de volatilité
- **Volume Weighted Average Price (VWAP)** : Prix moyen pondéré par volume

### Seuils recommandés

- **Volatilité** :
  - Faible : < 5%
  - Modérée : 5-15%
  - Élevée : > 15%

- **Variation de prix** :
  - Stable : < 2%
  - Modéré : 2-5%
  - Important : > 5%

- **Anomalies** :
  - Écart prix : ±10% de la moyenne
  - Volatilité : > 2 écarts-types
  - Volume : > 3x la moyenne

---

**Bon courage pour l'implémentation !** 🚀📈
