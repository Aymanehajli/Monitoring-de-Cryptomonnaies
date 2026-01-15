#!/usr/bin/env python3
"""
Exercice 5 : Agrégats en temps réel avec Spark
Ce script calcule des agrégats sur des fenêtres glissantes depuis le flux crypto_transformed.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_json, struct, window, count, avg, min as spark_min, 
    max as spark_max, sum as spark_sum, when, current_timestamp, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)
import sys
import argparse

# Configuration par défaut
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
INPUT_TOPIC = 'crypto_transformed'
OUTPUT_TOPIC = 'crypto_aggregates'
WINDOW_DURATION = '5 minutes'  # Par défaut 5 minutes, peut être changé à 1 minute


def create_spark_session(app_name="CryptoAggregates", bootstrap_servers="localhost:9092"):
    """Crée une session Spark avec les configurations nécessaires."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def define_input_schema():
    """Définit le schéma pour les messages d'entrée depuis crypto_transformed."""
    return StructType([
        StructField("symbol", StringType(), True),
        StructField("full_name", StringType(), True),      # Exercice 6
        StructField("category", StringType(), True),       # Exercice 6
        StructField("price", DoubleType(), True),
        StructField("volume_24h", DoubleType(), True),
        StructField("price_change_24h", DoubleType(), True),
        StructField("event_time", StringType(), True),
        StructField("volatility_alert_level", StringType(), True),
        StructField("price_alert_level", StringType(), True)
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
        # Remplacer le port 9092 par 29092 pour les connexions Docker internes
        if ':9092' in kafka_service:
            kafka_service = kafka_service.replace(':9092', ':29092')
        print(f"ℹ️  Détection Docker: utilisation de {kafka_service} au lieu de {bootstrap_servers}")
        return kafka_service
    
    return bootstrap_servers


def calculate_aggregates(spark, bootstrap_servers, input_topic, output_topic, window_duration):
    """Calcule les agrégats en temps réel sur des fenêtres glissantes."""
    
    # Ajuster l'adresse Kafka selon l'environnement
    kafka_servers = get_kafka_bootstrap_servers(bootstrap_servers)
    
    print(f"🚀 Exercice 5 : Agrégats en temps réel avec Spark\n")
    print(f"📊 Configuration:")
    print(f"   Serveur Kafka: {kafka_servers}")
    print(f"   Topic d'entrée: {input_topic}")
    print(f"   Topic de sortie: {output_topic}")
    print(f"   Fenêtre glissante: {window_duration}\n")
    
    checkpoint_location = f"/tmp/spark-checkpoint-{output_topic}"
    print(f"💾 Checkpoint: {checkpoint_location}")
    print(f"   (Pour repartir de zéro, supprimez ce dossier)\n")
    
    print(f"⏳ Démarrage du traitement en streaming...\n")
    print("-" * 60)
    
    # Définir le schéma d'entrée
    input_schema = define_input_schema()
    
    # Lire depuis Kafka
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
        from_json(col("value").cast("string"), input_schema).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select(
        col("data.*"),
        col("kafka_timestamp")
    )
    
    # Convertir event_time en timestamp pour les fenêtres
    df_with_timestamp = df_parsed.withColumn(
        "event_timestamp",
        to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
    ).withColumn(
        "processing_time",
        col("kafka_timestamp")
    )
    
    # Créer des colonnes pour compter les alertes level_1 et level_2
    df_with_alerts = df_with_timestamp.withColumn(
        "volatility_alert_high",
        when((col("volatility_alert_level") == "level_1") | (col("volatility_alert_level") == "level_2"), 1).otherwise(0)
    ).withColumn(
        "price_alert_high",
        when((col("price_alert_level") == "level_1") | (col("price_alert_level") == "level_2"), 1).otherwise(0)
    ).withColumn(
        "total_alerts",
        when((col("volatility_alert_level") == "level_1") | (col("volatility_alert_level") == "level_2") |
             (col("price_alert_level") == "level_1") | (col("price_alert_level") == "level_2"), 1).otherwise(0)
    )
    
    # Calculer les agrégats par fenêtre glissante et par symbole/catégorie
    # Utiliser event_timestamp pour les fenêtres basées sur le temps de l'événement
    # Définir le slide en fonction de la durée de la fenêtre
    if window_duration == "1 minute":
        slide_duration = "30 seconds"
        watermark_duration = "2 minutes"
    else:  # 5 minutes
        slide_duration = "1 minute"
        watermark_duration = "10 minutes"
    
    df_aggregated = df_with_alerts \
        .withWatermark("event_timestamp", watermark_duration) \
        .groupBy(
            window(col("event_timestamp"), window_duration, slide_duration),  # Fenêtre glissante
            col("symbol"),
            col("category")  # Exercice 6: Agrégation par catégorie
        ) \
        .agg(
            # Nombre d'alertes level_1 ou level_2 par type
            spark_sum("volatility_alert_high").alias("volatility_alerts_high_count"),
            spark_sum("price_alert_high").alias("price_alerts_high_count"),
            
            # Prix moyen, min, max sur la fenêtre
            avg("price").alias("avg_price"),
            spark_min("price").alias("min_price"),
            spark_max("price").alias("max_price"),
            
            # Volume total échangé (somme des volumes)
            spark_sum("volume_24h").alias("total_volume"),
            
            # Nombre total d'alertes par cryptomonnaie
            spark_sum("total_alerts").alias("total_alerts_count"),
            
            # Nombre total de messages dans la fenêtre
            count("*").alias("message_count")
        )
    
    # Ajouter les informations de la fenêtre
    df_final = df_aggregated.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("symbol"),
        col("category"),  # Exercice 6: Catégorie pour partitionnement HDFS
        col("volatility_alerts_high_count"),
        col("price_alerts_high_count"),
        col("avg_price"),
        col("min_price"),
        col("max_price"),
        col("total_volume"),
        col("total_alerts_count"),
        col("message_count"),
        current_timestamp().alias("computed_at")
    )
    
    # Convertir en JSON pour l'écriture dans Kafka
    df_output = df_final.select(
        to_json(struct([
            col("window_start"),
            col("window_end"),
            col("symbol"),
            col("category"),  # Exercice 6
            col("volatility_alerts_high_count"),
            col("price_alerts_high_count"),
            col("avg_price"),
            col("min_price"),
            col("max_price"),
            col("total_volume"),
            col("total_alerts_count"),
            col("message_count"),
            col("computed_at")
        ])).alias("value")
    )
    
    # Écrire dans Kafka
    query = df_output \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("topic", output_topic) \
        .option("checkpointLocation", checkpoint_location) \
        .outputMode("update") \
        .trigger(processingTime='30 seconds') \
        .start()
    
    print("✅ Streaming démarré avec succès!")
    print("   Le traitement des agrégats est en cours...")
    print("   Appuyez sur Ctrl+C pour arrêter\n")
    
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n\n✅ Arrêt du streaming...")
        query.stop()


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(description='Calculer des agrégats en temps réel sur crypto_transformed')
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
    parser.add_argument(
        '--window-duration',
        type=str,
        default=WINDOW_DURATION,
        choices=['1 minute', '5 minutes'],
        help=f'Durée de la fenêtre glissante (défaut: {WINDOW_DURATION})'
    )
    
    args = parser.parse_args()
    
    # Créer la session Spark
    spark = create_spark_session("CryptoAggregates", args.bootstrap_servers)
    
    try:
        # Calculer les agrégats
        calculate_aggregates(
            spark,
            args.bootstrap_servers,
            args.input_topic,
            args.output_topic,
            args.window_duration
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
