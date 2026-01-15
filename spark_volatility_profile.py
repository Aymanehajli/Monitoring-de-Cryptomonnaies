#!/usr/bin/env python3
"""
Exercice 11 : Profils de volatilité et tendances
Ce job Spark analyse les données historiques par mois pour chaque cryptomonnaie
et calcule des profils de volatilité mensuels.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, stddev, mean, count, when, sum as spark_sum,
    year, month, to_date, date_format, abs as spark_abs, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)
import sys
import argparse
import subprocess
import json
import os

# Configuration par défaut
HDFS_BASE_PATH = '/hdfs-data/crypto'
HDFS_NAMENODE = 'namenode-2:9000'


def create_spark_session(app_name="CryptoVolatilityProfile"):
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


def calculate_volatility_alert_level(price_change_percent):
    """
    Calcule le niveau d'alerte de volatilité basé sur la variation de prix.
    - level_0 : < 5% (volatilité faible)
    - level_1 : 5-15% (volatilité modérée)
    - level_2 : > 15% (volatilité élevée)
    """
    return when(
        spark_abs(price_change_percent) < 5, lit("level_0")
    ).when(
        spark_abs(price_change_percent) < 15, lit("level_1")
    ).otherwise(lit("level_2"))


def calculate_price_alert_level(price_change_percent):
    """
    Calcule le niveau d'alerte de prix basé sur la variation de prix.
    - level_0 : < 2% (prix stable)
    - level_1 : 2-5% (mouvement modéré)
    - level_2 : > 5% (mouvement important)
    """
    return when(
        spark_abs(price_change_percent) < 2, lit("level_0")
    ).when(
        spark_abs(price_change_percent) < 5, lit("level_1")
    ).otherwise(lit("level_2"))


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
        print(f"   🔍 Chargement depuis: {hdfs_path}")
        # Les fichiers sont des tableaux JSON (multiLine)
        df = spark.read.option("multiLine", "true").json(hdfs_path)
        
        if df.count() == 0:
            print(f"   ⚠️  Aucune donnée trouvée sans schéma, essai avec schéma...")
            df = spark.read.option("multiLine", "true").json(hdfs_path, schema=define_historical_schema())
        
        return df
    except Exception as e:
        print(f"⚠️  Erreur lors du chargement des données pour {symbol}: {e}")
        import traceback
        traceback.print_exc()
        return None


def calculate_volatility_profiles(df, symbol):
    """
    Calcule les profils de volatilité mensuels pour un symbole.
    
    Args:
        df: DataFrame avec les données historiques
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        DataFrame: DataFrame avec les profils mensuels
    """
    if df is None or df.count() == 0:
        return None
    
    # Filtrer les données valides
    df_clean = df.filter(
        col("high").isNotNull() &
        col("low").isNotNull() &
        col("open").isNotNull() &
        col("close").isNotNull() &
        col("volume").isNotNull() &
        col("open_time_iso").isNotNull()
    )
    
    if df_clean.count() == 0:
        return None
    
    # Convertir open_time_iso en date et extraire année/mois
    df_with_date = df_clean.withColumn(
        "date",
        to_date(col("open_time_iso"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    ).withColumn(
        "year",
        year(col("date"))
    ).withColumn(
        "month",
        month(col("date"))
    ).withColumn(
        "year_month",
        date_format(col("date"), "yyyy-MM")
    )
    
    # Calculer la variation de prix en pourcentage
    df_with_change = df_with_date.withColumn(
        "price_change_percent",
        when(col("open") != 0, ((col("close") - col("open")) / col("open")) * 100).otherwise(0.0)
    )
    
    # Calculer les niveaux d'alerte
    df_with_alerts = df_with_change.withColumn(
        "volatility_alert_level",
        calculate_volatility_alert_level(col("price_change_percent"))
    ).withColumn(
        "price_alert_level",
        calculate_price_alert_level(col("price_change_percent"))
    )
    
    # Grouper par mois et calculer les métriques
    df_profiles = df_with_alerts.groupBy("symbol", "year", "month", "year_month").agg(
        # Prix moyen par mois
        avg("close").alias("avg_price"),
        avg("open").alias("avg_open_price"),
        avg("high").alias("avg_high_price"),
        avg("low").alias("avg_low_price"),
        
        # Volatilité moyenne (écart-type des prix)
        stddev("close").alias("price_volatility"),
        stddev("price_change_percent").alias("change_volatility"),
        
        # Volume moyen échangé
        avg("volume").alias("avg_volume"),
        spark_sum("volume").alias("total_volume"),
        
        # Nombre total de jours dans le mois
        count("*").alias("days_count"),
        
        # Probabilité d'alerte (level_1 ou level_2)
        # Pour volatilité
        spark_sum(
            when((col("volatility_alert_level") == "level_1") | (col("volatility_alert_level") == "level_2"), 1).otherwise(0)
        ).alias("volatility_alerts_high_count"),
        # Pour prix
        spark_sum(
            when((col("price_alert_level") == "level_1") | (col("price_alert_level") == "level_2"), 1).otherwise(0)
        ).alias("price_alerts_high_count"),
        
        # Tendance mensuelle (hausse/baisse moyenne)
        avg("price_change_percent").alias("avg_price_change_percent"),
        spark_sum(
            when(col("price_change_percent") > 0, 1).otherwise(0)
        ).alias("days_up"),
        spark_sum(
            when(col("price_change_percent") < 0, 1).otherwise(0)
        ).alias("days_down")
    )
    
    # Calculer les probabilités
    df_final = df_profiles.withColumn(
        "volatility_alert_probability",
        (col("volatility_alerts_high_count") / col("days_count")) * 100
    ).withColumn(
        "price_alert_probability",
        (col("price_alerts_high_count") / col("days_count")) * 100
    ).withColumn(
        "trend_direction",
        when(col("avg_price_change_percent") > 0, "hausse").otherwise("baisse")
    ).select(
        col("symbol"),
        col("year"),
        col("month"),
        col("year_month"),
        col("avg_price"),
        col("avg_open_price"),
        col("avg_high_price"),
        col("avg_low_price"),
        col("price_volatility"),
        col("change_volatility"),
        col("avg_volume"),
        col("total_volume"),
        col("days_count"),
        col("volatility_alerts_high_count"),
        col("price_alerts_high_count"),
        col("volatility_alert_probability"),
        col("price_alert_probability"),
        col("avg_price_change_percent"),
        col("days_up"),
        col("days_down"),
        col("trend_direction")
    ).orderBy("year", "month")
    
    return df_final


def save_profiles_to_hdfs(spark, hdfs_path, profiles_df):
    """
    Sauvegarde les profils de volatilité dans HDFS.
    
    Args:
        spark: SparkSession
        hdfs_path: Chemin HDFS pour sauvegarder
        profiles_df: DataFrame avec les profils
    
    Returns:
        bool: True si succès
    """
    try:
        hdfs_uri = f"hdfs://{HDFS_NAMENODE}{hdfs_path}"
        
        # Sauvegarder en JSON
        profiles_df.coalesce(1).write.mode("overwrite").json(hdfs_uri)
        
        return True
    except Exception as e:
        print(f"⚠️  Erreur lors de la sauvegarde dans HDFS: {e}")
        import traceback
        traceback.print_exc()
        return False


def write_text_to_hdfs(spark, hdfs_uri_path: str, text: str) -> bool:
    """
    Écrit un fichier texte directement dans HDFS via l'API Hadoop.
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
        print(f"⚠️  Erreur écriture HDFS: {e}")
        return False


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


def analyze_volatility_profiles(spark, hdfs_base_path, symbols=None):
    """
    Analyse les données historiques et calcule les profils de volatilité mensuels.
    
    Args:
        spark: SparkSession
        hdfs_base_path: Chemin de base HDFS
        symbols: Liste de symboles à analyser (None = tous)
    """
    print(f"🚀 Exercice 11 : Profils de volatilité et tendances\n")
    
    print(f"📊 Configuration:")
    print(f"   Chemin HDFS: {hdfs_base_path}\n")
    
    # Lister les symboles disponibles
    if symbols is None:
        symbols = list_hdfs_symbols(hdfs_base_path)
    
    if not symbols:
        print("❌ Aucun symbole trouvé dans HDFS!")
        print(f"   Vérifiez que des données historiques existent dans {hdfs_base_path}")
        return
    
    print(f"📋 Symboles à analyser: {', '.join(symbols)}\n")
    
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
        
        # Calculer les profils de volatilité
        profiles_df = calculate_volatility_profiles(df, symbol)
        
        if profiles_df is None:
            print(f"   ⚠️  Impossible de calculer les profils pour {symbol}")
            continue
        
        profile_count = profiles_df.count()
        print(f"   ✅ {profile_count} profils mensuels calculés")
        
        # Afficher un résumé
        if profile_count > 0:
            print(f"\n   📈 Résumé des profils pour {symbol}:")
            profiles_list = profiles_df.collect()
            for profile in profiles_list[:3]:  # Afficher les 3 premiers mois
                print(f"      {profile['year_month']}:")
                print(f"         Prix moyen: ${profile['avg_price']:,.2f}")
                print(f"         Volatilité: {profile['price_volatility']:.2f}")
                print(f"         Volume moyen: {profile['avg_volume']:,.2f}")
                print(f"         Probabilité alerte volatilité: {profile['volatility_alert_probability']:.1f}%")
                print(f"         Tendance: {profile['trend_direction']} ({profile['avg_price_change_percent']:+.2f}%)")
            if profile_count > 3:
                print(f"      ... et {profile_count - 3} autre(s) mois")
        
        # Sauvegarder dans HDFS
        hdfs_path = f"{hdfs_base_path}/{symbol}/volatility_profile"
        if save_profiles_to_hdfs(spark, hdfs_path, profiles_df):
            print(f"      ✅ Profils sauvegardés dans HDFS: hdfs://{HDFS_NAMENODE}{hdfs_path}")
        else:
            print(f"      ⚠️  Échec de la sauvegarde dans HDFS")
        
        print("-" * 60)
    
    print(f"\n✅ Analyse terminée pour {len(symbols)} cryptomonnaie(s)")


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Calcul des profils de volatilité mensuels depuis HDFS (Exercice 11)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  # Analyser tous les symboles disponibles
  python spark_volatility_profile.py
  
  # Analyser un symbole spécifique
  python spark_volatility_profile.py --symbols BTC
  
  # Analyser plusieurs symboles
  python spark_volatility_profile.py --symbols BTC ETH SOL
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
    
    args = parser.parse_args()
    
    # Créer la session Spark
    spark = create_spark_session()
    
    try:
        analyze_volatility_profiles(
            spark,
            args.hdfs_path,
            args.symbols
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
