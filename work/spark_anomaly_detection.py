#!/usr/bin/env python3
"""
Exercice 13 : Détection d'anomalies de prix (Batch vs Speed)
Ce job Spark Structured Streaming détecte les anomalies en temps réel en comparant
les données streaming avec les profils historiques chargés depuis HDFS.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, abs as spark_abs, struct, to_json, current_timestamp,
    year, month, date_format, to_date, broadcast, expr, from_json, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, BooleanType, TimestampType
)
import sys
import argparse
import subprocess
import json
import os

# Configuration par défaut
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
INPUT_TOPIC = 'crypto_transformed'
OUTPUT_TOPIC = 'crypto_anomalies'
HDFS_BASE_PATH = '/hdfs-data/crypto'
HDFS_NAMENODE = 'namenode-2:9000'
CHECKPOINT_LOCATION = '/tmp/spark-checkpoint-crypto_anomalies'


def get_kafka_bootstrap_servers():
    """Détermine les serveurs Kafka bootstrap selon l'environnement."""
    import os
    if os.path.exists('/.dockerenv'):
        # On est dans Docker
        if 'localhost' in KAFKA_BOOTSTRAP_SERVERS:
            return KAFKA_BOOTSTRAP_SERVERS.replace('localhost', 'kafka-2')
    return KAFKA_BOOTSTRAP_SERVERS


def create_spark_session(app_name="CryptoAnomalyDetection"):
    """Crée une session Spark avec les configurations nécessaires."""
    bootstrap_servers = get_kafka_bootstrap_servers()
    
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


def define_input_schema():
    """Définit le schéma pour les messages crypto_transformed."""
    return StructType([
        StructField("symbol", StringType(), True),
        StructField("full_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("volume_24h", DoubleType(), True),  # Note: volume_24h dans crypto_transformed
        StructField("price_change_24h", DoubleType(), True),
        StructField("volatility_alert_level", StringType(), True),
        StructField("price_alert_level", StringType(), True),
        StructField("event_time", StringType(), True)  # String car format ISO
    ])


def load_volatility_profiles(spark, hdfs_base_path):
    """
    Charge les profils de volatilité enrichis depuis HDFS.
    
    Args:
        spark: SparkSession
        hdfs_base_path: Chemin de base HDFS
    
    Returns:
        DataFrame: DataFrame avec les profils enrichis
    """
    try:
        # Charger tous les profils enrichis depuis tous les symboles
        hdfs_path = f"hdfs://{HDFS_NAMENODE}{hdfs_base_path}/*/volatility_profile_enriched/*/*.json"
        
        print(f"📊 Chargement des profils depuis: {hdfs_path}")
        df = spark.read.json(hdfs_path)
        
        if df.count() == 0:
            print("⚠️  Aucun profil enrichi trouvé dans HDFS")
            return None
        
        # Sélectionner les colonnes nécessaires pour la jointure et la détection
        df_profiles = df.select(
            col("symbol"),
            col("year"),
            col("month"),
            col("avg_price").alias("price_mean"),
            col("price_volatility").alias("volatility_mean"),
            col("price_std_global").alias("price_std"),
            col("volume_std_global").alias("volume_std"),
            col("avg_volume").alias("volume_mean"),
            col("volatility_alert_probability").alias("alert_probability"),
            col("price_min_global").alias("price_min"),
            col("price_max_global").alias("price_max"),
            col("volume_min_global").alias("volume_min"),
            col("volume_max_global").alias("volume_max")
        ).filter(
            (col("symbol").isNotNull()) &
            (col("year").isNotNull()) &
            (col("month").isNotNull()) &
            (col("price_mean").isNotNull())
        )
        
        print(f"✅ {df_profiles.count()} profils chargés")
        return df_profiles
        
    except Exception as e:
        print(f"⚠️  Erreur lors du chargement des profils: {e}")
        import traceback
        traceback.print_exc()
        return None


def detect_anomalies(stream_df, profiles_df):
    """
    Détecte les anomalies en comparant les données streaming avec les profils historiques.
    
    Args:
        stream_df: DataFrame streaming avec les données temps réel
        profiles_df: DataFrame statique avec les profils historiques
    
    Returns:
        DataFrame: DataFrame avec les anomalies détectées
    """
    # Extraire l'année et le mois depuis event_time
    stream_with_date = stream_df.withColumn(
        "event_year",
        year(col("event_time_ts"))
    ).withColumn(
        "event_month",
        month(col("event_time_ts"))
    )
    
    # Jointure avec les profils (clé = symbol, year, month)
    # Utiliser des alias pour éviter les ambiguïtés
    profiles_df_alias = profiles_df.alias("profiles")
    stream_with_date_alias = stream_with_date.alias("stream")
    
    joined_df = stream_with_date_alias.join(
        broadcast(profiles_df_alias),
        (col("stream.symbol") == col("profiles.symbol")) &
        (col("stream.event_year") == col("profiles.year")) &
        (col("stream.event_month") == col("profiles.month")),
        "left"
    )
    
    # Sélectionner les colonnes nécessaires avec qualification explicite
    df_selected = joined_df.select(
        col("stream.symbol").alias("symbol"),
        col("stream.event_time_ts").alias("event_time_ts"),
        col("stream.event_year").alias("event_year"),
        col("stream.event_month").alias("event_month"),
        col("stream.price").alias("price"),
        col("stream.volume").alias("volume"),
        col("stream.price_change_24h").alias("price_change_24h"),
        col("profiles.price_mean").alias("price_mean"),
        col("profiles.volatility_mean").alias("volatility_mean"),
        col("profiles.price_std").alias("price_std"),
        col("profiles.volume_std").alias("volume_std"),
        col("profiles.volume_mean").alias("volume_mean")
    )
    
    # Calculer les écarts et détecter les anomalies
    df_with_deviations = df_selected.withColumn(
        "price_deviation_percent",
        when(
            col("price_mean").isNotNull() & (col("price_mean") != 0),
            ((col("price") - col("price_mean")) / col("price_mean")) * 100
        ).otherwise(0.0)
    ).withColumn(
        "volatility_deviation_std",
        when(
            col("volatility_mean").isNotNull() & 
            col("price_std").isNotNull() & 
            col("price_change_24h").isNotNull() &
            (col("price_std") != 0),
            (spark_abs(col("price_change_24h")) - col("volatility_mean")) / col("price_std")
        ).otherwise(0.0)
    ).withColumn(
        "volume_deviation_percent",
        when(
            col("volume_mean").isNotNull() & (col("volume_mean") != 0),
            ((col("volume") - col("volume_mean")) / col("volume_mean")) * 100
        ).otherwise(0.0)
    )
    
    # Détecter les types d'anomalies
    df_anomalies = df_with_deviations.withColumn(
        "is_anomaly",
        when(
            (spark_abs(col("price_deviation_percent")) > 10) |  # Prix > ±10%
            (col("volatility_deviation_std") > 2) |  # Volatilité > 2 écarts-types
            (spark_abs(col("volume_deviation_percent")) > 50),  # Volume > ±50%
            True
        ).otherwise(False)
    ).withColumn(
        "anomaly_type",
        when(
            (col("price_deviation_percent") > 10) & (col("price_change_24h") > 0),
            lit("pump")  # Hausse de prix anormale
        ).when(
            (col("price_deviation_percent") < -10) & (col("price_change_24h") < 0),
            lit("dump")  # Chute de prix anormale
        ).when(
            (col("volatility_deviation_std") > 2) & (spark_abs(col("price_change_24h")) > 15),
            lit("high_volatility")  # Volatilité anormalement élevée
        ).when(
            col("volume_deviation_percent") > 100,
            lit("volume_spike")  # Pic de volume anormal
        ).when(
            (col("price_deviation_percent") < -20) & (col("price_change_24h") < -10),
            lit("flash_crash")  # Chute brutale et rapide
        ).otherwise(
            lit("normal")
        )
    ).withColumn(
        "variable",
        when(
            spark_abs(col("price_deviation_percent")) > 10,
            lit("price")
        ).when(
            col("volatility_deviation_std") > 2,
            lit("volatility")
        ).when(
            spark_abs(col("volume_deviation_percent")) > 50,
            lit("volume")
        ).otherwise(
            lit("none")
        )
    ).withColumn(
        "observed_value",
        when(
            col("variable") == "price",
            col("price")
        ).when(
            col("variable") == "volume",
            col("volume")
        ).when(
            col("variable") == "volatility",
            spark_abs(col("price_change_24h"))
        ).otherwise(0.0)
    ).withColumn(
        "expected_value",
        when(
            col("variable") == "price",
            col("price_mean")
        ).when(
            col("variable") == "volume",
            col("volume_mean")
        ).when(
            col("variable") == "volatility",
            col("volatility_mean")
        ).otherwise(0.0)
    ).withColumn(
        "deviation_percent",
        when(
            col("variable") == "price",
            col("price_deviation_percent")
        ).when(
            col("variable") == "volume",
            col("volume_deviation_percent")
        ).when(
            col("variable") == "volatility",
            col("volatility_deviation_std") * 100  # Convertir en pourcentage approximatif
        ).otherwise(0.0)
    )
    
    # Filtrer uniquement les anomalies
    df_anomalies_filtered = df_anomalies.filter(
        (col("is_anomaly") == True) &
        (col("anomaly_type") != "normal") &
        (col("symbol").isNotNull()) &
        (col("event_time_ts").isNotNull())
    )
    
    # Sélectionner les colonnes pour le output
    df_output = df_anomalies_filtered.select(
        col("symbol"),
        col("event_time_ts").alias("event_time"),
        col("variable"),
        col("observed_value"),
        col("expected_value"),
        col("anomaly_type"),
        col("deviation_percent"),
        col("price"),
        col("volume"),
        col("price_change_24h"),
        col("event_year"),
        col("event_month")
    )
    
    return df_output


def write_to_kafka(df, bootstrap_servers, output_topic):
    """
    Écrit les anomalies dans Kafka.
    
    Args:
        df: DataFrame avec les anomalies
        bootstrap_servers: Serveurs Kafka bootstrap
        output_topic: Topic Kafka de sortie
    """
    # Convertir event_time en string ISO pour JSON
    df_with_time_str = df.withColumn(
        "event_time_str",
        date_format(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    )
    
    # Convertir en JSON
    df_json = df_with_time_str.select(
        to_json(struct(
            col("symbol"),
            col("event_time_str").alias("event_time"),
            col("variable"),
            col("observed_value"),
            col("expected_value"),
            col("anomaly_type"),
            col("deviation_percent")
        )).alias("value")
    )
    
    # Écrire dans Kafka
    query = df_json.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("topic", output_topic) \
        .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/kafka") \
        .outputMode("append") \
        .start()
    
    return query


def write_to_hdfs(df, hdfs_base_path):
    """
    Écrit les anomalies dans HDFS, organisées par symbol, year, month.
    Structure: /hdfs-data/crypto/{symbol}/anomalies/{year}/{month}/anomalies.json
    
    Args:
        df: DataFrame avec les anomalies
        hdfs_base_path: Chemin de base HDFS
    """
    # Préparer les données avec les colonnes de partitionnement
    df_with_partitions = df.select(
        col("symbol"),
        col("event_year").alias("year"),
        col("event_month").alias("month"),
        col("event_time"),
        col("variable"),
        col("observed_value"),
        col("expected_value"),
        col("anomaly_type"),
        col("deviation_percent"),
        col("price"),
        col("volume"),
        col("price_change_24h")
    )
    
    # Écrire dans HDFS avec partitionnement par symbol, year, month
    # Structure: /hdfs-data/crypto/{symbol}/anomalies/{year}/{month}/
    hdfs_path = f"hdfs://{HDFS_NAMENODE}{hdfs_base_path}/crypto"
    query = df_with_partitions.writeStream \
        .format("json") \
        .option("path", hdfs_path) \
        .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/hdfs") \
        .partitionBy("symbol", "year", "month") \
        .outputMode("append") \
        .start()
    
    return query


def detect_anomalies_streaming(spark, bootstrap_servers, input_topic, output_topic, hdfs_base_path):
    """
    Détecte les anomalies en temps réel en combinant streaming et batch.
    
    Args:
        spark: SparkSession
        bootstrap_servers: Serveurs Kafka bootstrap
        input_topic: Topic Kafka d'entrée
        output_topic: Topic Kafka de sortie
        hdfs_base_path: Chemin de base HDFS
    """
    print(f"🚀 Exercice 13 : Détection d'anomalies de prix (Batch vs Speed)\n")
    
    print(f"📊 Configuration:")
    print(f"   Kafka input: {input_topic}")
    print(f"   Kafka output: {output_topic}")
    print(f"   Bootstrap servers: {bootstrap_servers}")
    print(f"   HDFS base path: {hdfs_base_path}\n")
    
    # 1. Charger les profils historiques depuis HDFS (batch)
    print("📥 Chargement des profils historiques depuis HDFS...")
    profiles_df = load_volatility_profiles(spark, hdfs_base_path)
    
    if profiles_df is None or profiles_df.count() == 0:
        print("❌ Impossible de charger les profils historiques. Arrêt.")
        return None
    
    # 2. Lire les données en streaming depuis Kafka
    print(f"\n📡 Lecture en streaming depuis Kafka topic: {input_topic}")
    stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", input_topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()
    
    # Parser les messages JSON
    schema = define_input_schema()
    stream_parsed = stream_df.select(
        col("timestamp").alias("kafka_timestamp"),
        from_json(col("value").cast("string"), schema).alias("data")
    ).select(
        col("kafka_timestamp"),
        col("data.*")
    ).withColumn(
        "event_time_ts",
        to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
    ).withColumn(
        "volume",
        col("volume_24h")  # Renommer pour cohérence
    )
    
    # 3. Détecter les anomalies
    print(f"\n🔍 Détection des anomalies...")
    anomalies_df = detect_anomalies(stream_parsed, profiles_df)
    
    # 4. Écrire dans Kafka
    print(f"\n📤 Écriture des anomalies dans Kafka topic: {output_topic}")
    kafka_query = write_to_kafka(anomalies_df, bootstrap_servers, output_topic)
    
    # 5. Écrire dans HDFS
    print(f"\n💾 Écriture des anomalies dans HDFS...")
    hdfs_query = write_to_hdfs(anomalies_df, hdfs_base_path)
    
    print(f"\n✅ Détection d'anomalies démarrée!")
    print(f"   - Kafka query: {kafka_query.id}")
    print(f"   - HDFS query: {hdfs_query.id}")
    print(f"\n⏸️  Appuyez sur Ctrl+C pour arrêter...")
    
    # Attendre la fin des queries
    try:
        kafka_query.awaitTermination()
        hdfs_query.awaitTermination()
    except KeyboardInterrupt:
        print("\n🛑 Arrêt des queries...")
        kafka_query.stop()
        hdfs_query.stop()
        print("✅ Queries arrêtées")
    
    return kafka_query, hdfs_query


def ensure_output_topic(bootstrap_servers, output_topic):
    """Crée le topic de sortie s'il n'existe pas déjà."""
    try:
        result = subprocess.run(
            ['docker', 'exec', 'kafka-2', 'kafka-topics.sh', '--create',
             '--bootstrap-server', 'localhost:9092',
             '--topic', output_topic,
             '--partitions', '1',
             '--replication-factor', '1'],
            capture_output=True,
            timeout=10,
            text=True
        )
        
        if result.returncode == 0:
            print(f"✅ Topic {output_topic} créé")
        elif "already exists" in result.stderr.lower():
            print(f"ℹ️  Topic {output_topic} existe déjà")
        else:
            print(f"⚠️  Impossible de créer le topic {output_topic}: {result.stderr}")
    except Exception as e:
        print(f"⚠️  Erreur lors de la création du topic: {e}")


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Détection d\'anomalies en temps réel (Exercice 13)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  # Détection d'anomalies avec paramètres par défaut
  python spark_anomaly_detection.py
  
  # Avec serveurs Kafka personnalisés
  python spark_anomaly_detection.py --kafka-servers kafka-2:29092
        """
    )
    
    parser.add_argument(
        '--kafka-servers',
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help=f'Serveurs Kafka bootstrap (défaut: {KAFKA_BOOTSTRAP_SERVERS})'
    )
    
    parser.add_argument(
        '--input-topic',
        type=str,
        default=INPUT_TOPIC,
        help=f'Topic Kafka d\'entrée (défaut: {INPUT_TOPIC})'
    )
    
    parser.add_argument(
        '--output-topic',
        type=str,
        default=OUTPUT_TOPIC,
        help=f'Topic Kafka de sortie (défaut: {OUTPUT_TOPIC})'
    )
    
    parser.add_argument(
        '--hdfs-path',
        type=str,
        default=HDFS_BASE_PATH,
        help=f'Chemin de base HDFS (défaut: {HDFS_BASE_PATH})'
    )
    
    args = parser.parse_args()
    
    # Créer la session Spark
    spark = create_spark_session()
    
    # Créer le topic de sortie si nécessaire
    bootstrap_servers = get_kafka_bootstrap_servers()
    ensure_output_topic(bootstrap_servers, args.output_topic)
    
    try:
        detect_anomalies_streaming(
            spark,
            bootstrap_servers,
            args.input_topic,
            args.output_topic,
            args.hdfs_path
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
