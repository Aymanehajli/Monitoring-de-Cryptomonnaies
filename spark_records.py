#!/usr/bin/env python3
"""
Exercice 10 : Détection des records de prix
Ce job Spark analyse les données historiques dans HDFS pour chaque cryptomonnaie
et détecte les records (prix le plus haut/bas, volume le plus élevé, plus grande variation).
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, max as spark_max, min as spark_min, abs, 
    when, struct, to_json, lit, date_format, to_date
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, TimestampType
)
from functools import reduce
from operator import and_
import sys
import argparse
import subprocess
import json
import os

# Configuration par défaut
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
OUTPUT_TOPIC = 'crypto_records'
HDFS_BASE_PATH = '/hdfs-data/crypto'
HDFS_NAMENODE = 'namenode-2:9000'


def create_spark_session(app_name="CryptoRecords"):
    """Crée une session Spark avec les configurations nécessaires."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.hadoop.fs.defaultFS", f"hdfs://{HDFS_NAMENODE}") \
        .getOrCreate()
    
    # Configurer HDFS comme système de fichiers par défaut
    spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", f"hdfs://{HDFS_NAMENODE}")
    spark.sparkContext._jsc.hadoopConfiguration().set("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem")
    spark.sparkContext._jsc.hadoopConfiguration().set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def define_historical_schema():
    """Définit le schéma pour les données historiques depuis HDFS."""
    return StructType([
        StructField("symbol", StringType(), True),
        StructField("open_time", LongType(), True),
        StructField("open_time_iso", StringType(), True),
        StructField("close_time", LongType(), True),
        StructField("close_time_iso", StringType(), True),
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", DoubleType(), True),
        StructField("quote_volume", DoubleType(), True),
        StructField("trades", LongType(), True),
        StructField("taker_buy_base_volume", DoubleType(), True),
        StructField("taker_buy_quote_volume", DoubleType(), True)
    ])


def get_kafka_bootstrap_servers(bootstrap_servers):
    """
    Ajuste l'adresse Kafka selon l'environnement.
    Si on est dans Docker et que localhost est utilisé, on utilise le nom du service avec le port interne.
    """
    import os
    
    # Vérifier si on est dans Docker
    is_docker = os.path.exists('/.dockerenv') or os.environ.get('DOCKER_CONTAINER')
    
    # Si on est dans Docker et qu'on utilise localhost, utiliser le nom du service avec le port interne
    if is_docker and ('localhost' in bootstrap_servers or '127.0.0.1' in bootstrap_servers):
        # Utiliser le port interne 29092 pour les connexions Docker
        kafka_service = bootstrap_servers.replace('localhost', 'kafka-2').replace('127.0.0.1', 'kafka-2')
        if ':9092' in kafka_service:
            kafka_service = kafka_service.replace(':9092', ':29092')
        return kafka_service
    
    return bootstrap_servers


def list_hdfs_symbols(hdfs_base_path):
    """Liste les symboles disponibles dans HDFS."""
    try:
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-ls', hdfs_base_path],
            capture_output=True,
            timeout=10,
            text=True
        )
        
        if result.returncode != 0:
            return []
        
        symbols = []
        for line in result.stdout.split('\n'):
            if line.strip() and not line.startswith('Found'):
                parts = line.split()
                if len(parts) >= 8:
                    path = parts[-1]
                    if path.startswith(hdfs_base_path + '/'):
                        symbol = path.split('/')[-1]
                        symbols.append(symbol)
        
        return symbols
    except Exception as e:
        print(f"⚠️  Erreur lors de la liste des symboles: {e}")
        return []


def load_historical_data(spark, hdfs_base_path, symbol):
    """
    Charge les données historiques depuis HDFS pour un symbole.
    
    Args:
        spark: SparkSession
        hdfs_base_path: Chemin de base HDFS
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        DataFrame: DataFrame avec les données historiques
    """
    hdfs_path = f"hdfs://{HDFS_NAMENODE}{hdfs_base_path}/{symbol}/price_history_raw/*.json"
    
    try:
        # Les fichiers générés par historical_data.py sont des tableaux JSON (multiLine)
        # => il faut activer multiLine sinon Spark met tout en _corrupt_record.
        print(f"   🔍 Chargement depuis: {hdfs_path}")
        df = spark.read.option("multiLine", "true").json(hdfs_path)
        
        # Si le DataFrame est vide, essayer avec le schéma
        if df.count() == 0:
            print(f"   ⚠️  Aucune donnée trouvée sans schéma, essai avec schéma...")
            df = spark.read.option("multiLine", "true").json(hdfs_path, schema=define_historical_schema())
        
        # Si on a uniquement _corrupt_record, on log un exemple pour diagnostic
        if df.columns == ["_corrupt_record"]:
            sample = df.limit(1).collect()
            if sample:
                print("   ⚠️  Exemple _corrupt_record (début):")
                print(f"      {str(sample[0]['_corrupt_record'])[:200]}")
        
        return df
    except Exception as e:
        print(f"⚠️  Erreur lors du chargement des données pour {symbol}: {e}")
        import traceback
        traceback.print_exc()
        return None


def safe_float(value, default=0.0):
    """Convertit une valeur en float de manière sécurisée."""
    if value is None:
        return default
    try:
        return float(value)
    except (ValueError, TypeError):
        return default


def safe_string(value, default=""):
    """Convertit une valeur en string de manière sécurisée."""
    if value is None:
        return default
    return str(value)

def write_text_to_hdfs(spark, hdfs_uri_path: str, text: str) -> bool:
    """
    Écrit un fichier texte directement dans HDFS via l'API Hadoop (pas besoin de docker/hdfs CLI).
    Exemple: hdfs://namenode-2:9000/hdfs-data/crypto/BTC/price_records/records.json
    """
    try:
        jvm = spark._jvm
        conf = spark._jsc.hadoopConfiguration()
        
        # Utiliser l'URI explicite pour obtenir le bon FileSystem
        uri = jvm.java.net.URI(hdfs_uri_path)
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
        path = jvm.org.apache.hadoop.fs.Path(hdfs_uri_path)

        parent = path.getParent()
        if parent is not None:
            fs.mkdirs(parent)

        out = fs.create(path, True)  # overwrite
        out.write(bytearray(text.encode("utf-8")))
        out.close()
        fs.close()
        return True
    except Exception as e:
        print(f"⚠️  Erreur écriture HDFS (Hadoop FS API): {e}")
        import traceback
        traceback.print_exc()
        return False


def send_records_to_kafka_with_spark(spark, kafka_servers: str, topic: str, records: dict) -> bool:
    """
    Envoie les records dans Kafka via Spark (évite kafka-python dans le conteneur).
    Émet 1 message par record_type (highest_price, lowest_price, etc.).
    """
    try:
        messages = []
        for record_type, record_data in records.items():
            if record_type in ["symbol", "period_start", "period_end", "total_records"]:
                continue
            messages.append({
                "symbol": records["symbol"],
                "record_type": record_type,
                "record_data": record_data,
                "period_start": records["period_start"],
                "period_end": records["period_end"],
            })

        if not messages:
            return True

        df = spark.createDataFrame(messages)
        df_out = df.select(to_json(struct(*df.columns)).alias("value"))

        df_out.selectExpr("CAST(value AS STRING) AS value") \
            .write.format("kafka") \
            .option("kafka.bootstrap.servers", kafka_servers) \
            .option("topic", topic) \
            .save()

        return True
    except Exception as e:
        print(f"⚠️  Erreur envoi Kafka via Spark: {e}")
        return False


def calculate_records(df, symbol):
    """
    Calcule les records pour un symbole.
    
    Args:
        df: DataFrame avec les données historiques
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        dict: Dictionnaire avec les records
    """
    if df is None or df.count() == 0:
        return None
    
    # Afficher les colonnes disponibles pour debug
    print(f"   🔍 Colonnes disponibles: {', '.join(df.columns)}")
    print(f"   🔍 Nombre d'enregistrements avant nettoyage: {df.count()}")
    
    # Vérifier quelles colonnes existent
    available_cols = set(df.columns)
    required_cols = {"high", "low", "open", "close", "volume", "open_time_iso"}
    missing_cols = required_cols - available_cols
    
    if missing_cols:
        print(f"   ⚠️  Colonnes manquantes: {', '.join(missing_cols)}")
        # Essayer avec les colonnes disponibles
        filter_conditions = []
        for col_name in ["high", "low", "open", "close", "volume", "open_time_iso"]:
            if col_name in available_cols:
                filter_conditions.append(col(col_name).isNotNull())
        
        if filter_conditions:
            # Combiner les conditions avec AND
            from functools import reduce
            from operator import and_
            combined_filter = reduce(and_, filter_conditions)
            df_clean = df.filter(combined_filter)
        else:
            print(f"   ❌ Aucune colonne requise trouvée")
            return None
    else:
        # Filtrer les lignes avec des valeurs nulles pour les colonnes critiques
        df_clean = df.filter(
            col("high").isNotNull() &
            col("low").isNotNull() &
            col("open").isNotNull() &
            col("close").isNotNull() &
            col("volume").isNotNull() &
            col("open_time_iso").isNotNull()
        )
    
    clean_count = df_clean.count()
    print(f"   🔍 Nombre d'enregistrements après nettoyage: {clean_count}")
    
    if clean_count == 0:
        # Afficher un échantillon pour debug
        print(f"   🔍 Échantillon de données brutes (première ligne):")
        sample = df.limit(1).collect()
        if sample:
            row = sample[0]
            print(f"      {row.asDict()}")
        print(f"   ⚠️  Aucune donnée valide après nettoyage pour {symbol}")
        return None
    
    # Calculer la variation de prix (gain/perte) en pourcentage
    df_with_change = df_clean.withColumn(
        "price_change_percent",
        when(col("open") != 0, ((col("close") - col("open")) / col("open")) * 100).otherwise(0.0)
    ).withColumn(
        "abs_price_change_percent",
        abs(col("price_change_percent"))
    )
    
    # Trouver les records
    # Prix le plus haut
    max_high_row = df_clean.orderBy(col("high").desc()).first()
    
    # Prix le plus bas
    min_low_row = df_clean.orderBy(col("low").asc()).first()
    
    # Volume le plus élevé
    max_volume_row = df_clean.orderBy(col("volume").desc()).first()
    
    # Plus grande variation (gain)
    max_gain_row = df_with_change.orderBy(col("price_change_percent").desc()).first()
    
    # Plus grande variation (perte)
    max_loss_row = df_with_change.orderBy(col("price_change_percent").asc()).first()
    
    # Plus grande variation absolue
    max_abs_change_row = df_with_change.orderBy(col("abs_price_change_percent").desc()).first()
    
    # Récupérer les périodes
    period_start = df_clean.select(spark_min("open_time_iso")).first()[0]
    period_end = df_clean.select(spark_max("close_time_iso")).first()[0]
    
    records = {
        "symbol": symbol,
        "period_start": safe_string(period_start),
        "period_end": safe_string(period_end),
        "total_records": df_clean.count(),
        "highest_price": {
            "date": safe_string(max_high_row["open_time_iso"]),
            "price": safe_float(max_high_row["high"]),
            "open": safe_float(max_high_row["open"]),
            "close": safe_float(max_high_row["close"]),
            "volume": safe_float(max_high_row["volume"])
        },
        "lowest_price": {
            "date": safe_string(min_low_row["open_time_iso"]),
            "price": safe_float(min_low_row["low"]),
            "open": safe_float(min_low_row["open"]),
            "close": safe_float(min_low_row["close"]),
            "volume": safe_float(min_low_row["volume"])
        },
        "highest_volume": {
            "date": safe_string(max_volume_row["open_time_iso"]),
            "volume": safe_float(max_volume_row["volume"]),
            "price_open": safe_float(max_volume_row["open"]),
            "price_close": safe_float(max_volume_row["close"]),
            "price_high": safe_float(max_volume_row["high"]),
            "price_low": safe_float(max_volume_row["low"])
        },
        "biggest_gain_24h": {
            "date": safe_string(max_gain_row["open_time_iso"]),
            "gain_percent": safe_float(max_gain_row["price_change_percent"]),
            "price_open": safe_float(max_gain_row["open"]),
            "price_close": safe_float(max_gain_row["close"]),
            "volume": safe_float(max_gain_row["volume"])
        },
        "biggest_loss_24h": {
            "date": safe_string(max_loss_row["open_time_iso"]),
            "loss_percent": safe_float(max_loss_row["price_change_percent"]),
            "price_open": safe_float(max_loss_row["open"]),
            "price_close": safe_float(max_loss_row["close"]),
            "volume": safe_float(max_loss_row["volume"])
        },
        "biggest_absolute_change_24h": {
            "date": safe_string(max_abs_change_row["open_time_iso"]),
            "change_percent": safe_float(max_abs_change_row["abs_price_change_percent"]),
            "price_open": safe_float(max_abs_change_row["open"]),
            "price_close": safe_float(max_abs_change_row["close"]),
            "volume": safe_float(max_abs_change_row["volume"])
        }
    }
    
    return records


def save_records_to_hdfs(hdfs_path, records):
    """Sauvegarde les records dans HDFS."""
    try:
        import tempfile
        
        # Préparer les données JSON
        json_data = json.dumps(records, indent=2)
        filename = "records.json"
        hdfs_file_path = f"{hdfs_path}/{filename}"
        
        # Créer un fichier temporaire
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as tmp_file:
            tmp_file.write(json_data)
            tmp_file_path = tmp_file.name
        
        # Copier le fichier dans le conteneur
        subprocess.run(
            ['docker', 'cp', tmp_file_path, f'namenode-2:/tmp/{filename}'],
            check=True,
            timeout=30,
            capture_output=True
        )
        
        # Déplacer vers HDFS
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-put', '-f', f'/tmp/{filename}', hdfs_file_path],
            capture_output=True,
            timeout=30,
            text=True
        )
        
        # Nettoyer
        try:
            os.unlink(tmp_file_path)
            subprocess.run(['docker', 'exec', 'namenode-2', 'rm', '-f', f'/tmp/{filename}'], 
                        capture_output=True, timeout=5)
        except:
            pass
        
        if result.returncode == 0:
            return True, hdfs_file_path
        else:
            print(f"⚠️  Erreur HDFS: {result.stderr}")
            return False, None
            
    except Exception as e:
        print(f"❌ Erreur lors de la sauvegarde dans HDFS: {e}")
        return False, None


def ensure_hdfs_directory(hdfs_path):
    """Crée le répertoire HDFS s'il n'existe pas."""
    try:
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-mkdir', '-p', hdfs_path],
            capture_output=True,
            timeout=5,
            text=True
        )
        return result.returncode == 0 or 'already exists' in result.stderr.lower()
    except Exception as e:
        print(f"⚠️  Erreur lors de la création du répertoire HDFS: {e}")
        return False


def send_to_kafka(records, bootstrap_servers, topic_name):
    """Envoie les records à Kafka."""
    try:
        from kafka import KafkaProducer
        import json
        
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Envoyer chaque record
        for record_type, record_data in records.items():
            if record_type not in ['symbol', 'period_start', 'period_end', 'total_records']:
                message = {
                    "symbol": records["symbol"],
                    "record_type": record_type,
                    "record_data": record_data,
                    "period_start": records["period_start"],
                    "period_end": records["period_end"]
                }
                producer.send(topic_name, value=message)
        
        producer.flush()
        producer.close()
        return True
    except Exception as e:
        print(f"⚠️  Erreur lors de l'envoi à Kafka: {e}")
        return False


def analyze_records(spark, hdfs_base_path, bootstrap_servers, output_topic, symbols=None):
    """
    Analyse les données historiques et calcule les records.
    
    Args:
        spark: SparkSession
        hdfs_base_path: Chemin de base HDFS
        bootstrap_servers: Serveurs Kafka bootstrap
        output_topic: Topic Kafka de sortie
        symbols: Liste de symboles à analyser (None = tous)
    """
    print(f"🚀 Exercice 10 : Détection des records de prix\n")
    
    # Ajuster l'adresse Kafka selon l'environnement
    kafka_servers = get_kafka_bootstrap_servers(bootstrap_servers)
    
    print(f"📊 Configuration:")
    print(f"   Chemin HDFS: {hdfs_base_path}")
    print(f"   Serveur Kafka: {kafka_servers}")
    print(f"   Topic de sortie: {output_topic}\n")
    
    # Lister les symboles disponibles
    if symbols is None:
        symbols = list_hdfs_symbols(hdfs_base_path)
    
    if not symbols:
        print("❌ Aucun symbole trouvé dans HDFS!")
        print(f"   Vérifiez que des données historiques existent dans {hdfs_base_path}")
        return
    
    print(f"📋 Symboles à analyser: {', '.join(symbols)}\n")
    
    all_records = {}
    
    # Analyser chaque symbole
    for symbol in symbols:
        print(f"📊 Analyse de {symbol}...")
        
        # Charger les données historiques
        df = load_historical_data(spark, hdfs_base_path, symbol)
        
        if df is None:
            print(f"   ⚠️  Aucune donnée trouvée pour {symbol}")
            continue
        
        count = df.count()
        print(f"   ✅ {count} enregistrements chargés")
        
        if count == 0:
            print(f"   ⚠️  Aucune donnée valide pour {symbol}")
            continue
        
        # Calculer les records
        records = calculate_records(df, symbol)
        
        if records:
            all_records[symbol] = records
            
            # Afficher les records
            print(f"\n   📈 Records pour {symbol}:")
            print(f"      Période: {records['period_start']} à {records['period_end']}")
            print(f"      Prix le plus haut: ${records['highest_price']['price']:,.2f} le {records['highest_price']['date']}")
            print(f"      Prix le plus bas: ${records['lowest_price']['price']:,.2f} le {records['lowest_price']['date']}")
            print(f"      Volume le plus élevé: {records['highest_volume']['volume']:,.2f} le {records['highest_volume']['date']}")
            print(f"      Plus grand gain 24h: +{records['biggest_gain_24h']['gain_percent']:.2f}% le {records['biggest_gain_24h']['date']}")
            print(f"      Plus grande perte 24h: {records['biggest_loss_24h']['loss_percent']:.2f}% le {records['biggest_loss_24h']['date']}")
            
            # Sauvegarder dans HDFS (fichier unique records.json)
            hdfs_file_uri = f"hdfs://{HDFS_NAMENODE}{hdfs_base_path}/{symbol}/price_records/records.json"
            if write_text_to_hdfs(spark, hdfs_file_uri, json.dumps(records, indent=2)):
                print(f"      ✅ Records sauvegardés dans HDFS: {hdfs_file_uri}")
            else:
                print(f"      ⚠️  Échec de la sauvegarde dans HDFS")

            # Envoyer à Kafka via Spark (pas kafka-python)
            if send_records_to_kafka_with_spark(spark, kafka_servers, output_topic, records):
                print(f"      ✅ Records envoyés à Kafka: {output_topic}")
            else:
                print(f"      ⚠️  Échec de l'envoi à Kafka")
        
        print("-" * 60)
    
    print(f"\n✅ Analyse terminée pour {len(all_records)} cryptomonnaie(s)")


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Détection des records de prix depuis HDFS (Exercice 10)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  # Analyser tous les symboles disponibles
  python spark_records.py
  
  # Analyser un symbole spécifique
  python spark_records.py --symbols BTC
  
  # Analyser plusieurs symboles
  python spark_records.py --symbols BTC ETH SOL
        """
    )
    
    parser.add_argument(
        '--symbols',
        type=str,
        nargs='+',
        default=None,
        help='Symboles à analyser (défaut: tous les symboles disponibles dans HDFS)'
    )
    
    parser.add_argument(
        '--hdfs-path',
        type=str,
        default=HDFS_BASE_PATH,
        help=f'Chemin de base HDFS (défaut: {HDFS_BASE_PATH})'
    )
    
    parser.add_argument(
        '--bootstrap-servers',
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help=f'Serveurs Kafka bootstrap (défaut: {KAFKA_BOOTSTRAP_SERVERS})'
    )
    
    parser.add_argument(
        '--output-topic',
        type=str,
        default=OUTPUT_TOPIC,
        help=f'Topic Kafka de sortie (défaut: {OUTPUT_TOPIC})'
    )
    
    args = parser.parse_args()
    
    # Créer la session Spark
    spark = create_spark_session()
    
    try:
        analyze_records(
            spark,
            args.hdfs_path,
            args.bootstrap_servers,
            args.output_topic,
            args.symbols
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
