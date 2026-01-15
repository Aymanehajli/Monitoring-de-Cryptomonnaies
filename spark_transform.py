#!/usr/bin/env python3
"""
Exercice 4 : Transformation des données et détection d'alertes
Ce script traite le flux crypto_stream en temps réel avec Spark
et produit le topic crypto_transformed avec les alertes de volatilité et de prix.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, when, abs, lit, current_timestamp, 
    to_timestamp, struct, to_json, date_format
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)
import sys
import argparse
import subprocess
import time

# Configuration par défaut
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
INPUT_TOPIC = 'crypto_stream'
OUTPUT_TOPIC = 'crypto_transformed'


def create_spark_session(app_name="CryptoTransform", bootstrap_servers="localhost:9092"):
    """Crée une session Spark avec les configurations nécessaires."""
    # Note: Le package spark-sql-kafka doit être chargé via --packages dans spark-submit
    # Ici on configure seulement les autres paramètres
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def define_input_schema():
    """Définit le schéma pour les messages d'entrée depuis crypto_stream."""
    return StructType([
        StructField("symbol", StringType(), True),
        StructField("full_name", StringType(), True),  # Exercice 6
        StructField("category", StringType(), True),    # Exercice 6
        StructField("price", DoubleType(), True),
        StructField("volume_24h", DoubleType(), True),
        StructField("price_change_24h_percent", DoubleType(), True),
        StructField("timestamp", StringType(), True),
        StructField("raw_data", StructType([
            StructField("high_24h", DoubleType(), True),
            StructField("low_24h", DoubleType(), True),
            StructField("open_24h", DoubleType(), True),
            StructField("close_24h", DoubleType(), True),
            StructField("quote_volume_24h", DoubleType(), True)
        ]), True)
    ])


def calculate_volatility_alert_level(price_change_percent):
    """
    Calcule le niveau d'alerte de volatilité basé sur la variation 24h.
    
    - Volatilité faible (< 5%) → level_0
    - Volatilité modérée (5-15%) → level_1
    - Volatilité élevée (> 15%) → level_2
    """
    return when(
        abs(col(price_change_percent)) < 5, lit("level_0")
    ).when(
        abs(col(price_change_percent)) < 15, lit("level_1")
    ).otherwise(lit("level_2"))


def calculate_price_alert_level(price_change_percent):
    """
    Calcule le niveau d'alerte de prix basé sur la variation.
    
    - Prix stable (< 2%) → level_0
    - Mouvement modéré (2-5%) → level_1
    - Mouvement important (> 5%) → level_2
    """
    return when(
        abs(col(price_change_percent)) < 2, lit("level_0")
    ).when(
        abs(col(price_change_percent)) < 5, lit("level_1")
    ).otherwise(lit("level_2"))


def ensure_output_topic(bootstrap_servers, output_topic):
    """Crée le topic de sortie s'il n'existe pas déjà."""
    try:
        # Essayer de créer le topic avec kafka-topics.sh (si disponible)
        result = subprocess.run(
            [
                'kafka-topics.sh',
                '--bootstrap-server', bootstrap_servers,
                '--create',
                '--topic', output_topic,
                '--partitions', '1',
                '--replication-factor', '1',
                '--if-not-exists'
            ],
            capture_output=True,
            timeout=5
        )
        if result.returncode == 0:
            print(f"✅ Topic '{output_topic}' créé ou existe déjà")
        else:
            print(f"ℹ️  Impossible de créer le topic automatiquement (peut-être qu'il existe déjà)")
    except (FileNotFoundError, subprocess.TimeoutExpired):
        # kafka-topics.sh n'est pas disponible, on continue quand même
        print(f"ℹ️  Note: Le topic '{output_topic}' sera créé automatiquement par Kafka si nécessaire")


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
        # Ce port est configuré dans docker-compose.yml pour les connexions internes
        kafka_service = bootstrap_servers.replace('localhost', 'kafka-2').replace('127.0.0.1', 'kafka-2')
        # Remplacer le port 9092 par 29092 pour les connexions Docker internes
        if ':9092' in kafka_service:
            kafka_service = kafka_service.replace(':9092', ':29092')
        print(f"ℹ️  Détection Docker: utilisation de {kafka_service} au lieu de {bootstrap_servers}")
        return kafka_service
    
    return bootstrap_servers


def transform_stream(spark, bootstrap_servers, input_topic, output_topic):
    """Transforme le flux crypto_stream et écrit dans crypto_transformed."""
    
    # Ajuster l'adresse Kafka selon l'environnement
    kafka_servers = get_kafka_bootstrap_servers(bootstrap_servers)
    
    print(f"🚀 Exercice 4 : Transformation des données et détection d'alertes\n")
    print(f"📊 Configuration:")
    print(f"   Serveur Kafka: {kafka_servers}")
    print(f"   Topic d'entrée: {input_topic}")
    print(f"   Topic de sortie: {output_topic}")
    
    # Essayer de créer le topic de sortie
    ensure_output_topic(kafka_servers, output_topic)
    
    checkpoint_location = f"/tmp/spark-checkpoint-{output_topic}"
    print(f"\n💾 Checkpoint: {checkpoint_location}")
    print(f"   (Pour repartir de zéro, supprimez ce dossier)\n")
    
    print(f"⏳ Démarrage du traitement en streaming...\n")
    print("-" * 60)
    
    # Définir le schéma d'entrée
    input_schema = define_input_schema()
    
    # Lire depuis Kafka
    # Note: Si un checkpoint existe, startingOffsets est ignoré
    # failOnDataLoss=false permet de continuer même si des données sont perdues
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", input_topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", 1000) \
        .load()
    
    # Parser les messages JSON
    df_parsed = df.select(
        col("key").cast("string"),
        from_json(col("value").cast("string"), input_schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select(
        col("data.*"),
        col("kafka_timestamp")
    )
    
    # Transformer les données et calculer les alertes
    df_transformed = df_parsed.select(
        col("symbol"),
        col("full_name"),      # Exercice 6
        col("category"),       # Exercice 6
        col("price"),
        col("volume_24h"),
        col("price_change_24h_percent").alias("price_change_24h"),
        date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("event_time"),
        calculate_volatility_alert_level("price_change_24h_percent").alias("volatility_alert_level"),
        calculate_price_alert_level("price_change_24h_percent").alias("price_alert_level")
    )
    
    # Convertir en JSON pour l'écriture dans Kafka
    df_output = df_transformed.select(
        to_json(struct([
            col("symbol"),
            col("full_name"),      # Exercice 6
            col("category"),       # Exercice 6
            col("price"),
            col("volume_24h"),
            col("price_change_24h"),
            col("event_time"),
            col("volatility_alert_level"),
            col("price_alert_level")
        ])).alias("value")
    )
    
    # Écrire dans Kafka
    query = df_output \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("topic", output_topic) \
        .option("checkpointLocation", f"/tmp/spark-checkpoint-{output_topic}") \
        .outputMode("append") \
        .start()
    
    print("✅ Streaming démarré avec succès!")
    print("   Le traitement est en cours...")
    print("   Appuyez sur Ctrl+C pour arrêter\n")
    
    # Afficher les résultats en console pour le debug (optionnel)
    # query_console = df_transformed \
    #     .writeStream \
    #     .outputMode("append") \
    #     .format("console") \
    #     .option("truncate", "false") \
    #     .start()
    
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n\n✅ Arrêt du streaming...")
        query.stop()
        # query_console.stop()


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Transformation Spark - Traite crypto_stream et produit crypto_transformed',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  python spark_transform.py
  python spark_transform.py --bootstrap-servers localhost:9092
  python spark_transform.py --input-topic crypto_stream --output-topic crypto_transformed
        """
    )
    
    parser.add_argument(
        '--bootstrap-servers',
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
    
    args = parser.parse_args()
    
    # Créer la session Spark
    spark = create_spark_session("CryptoTransform", args.bootstrap_servers)
    
    try:
        transform_stream(
            spark, 
            args.bootstrap_servers, 
            args.input_topic, 
            args.output_topic
        )
    except Exception as e:
        print(f"❌ Erreur: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
