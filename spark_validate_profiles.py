#!/usr/bin/env python3
"""
Exercice 12 : Validation et enrichissement des profils
Ce job Spark valide et enrichit les profils de volatilité avec des statistiques supplémentaires.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, stddev, min as spark_min, max as spark_max, count,
    when, year, month, date_format, to_date, lit, collect_list,
    percentile_approx, expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, ArrayType
)
import sys
import argparse
import subprocess
import json
import os

# Configuration par défaut
HDFS_BASE_PATH = '/hdfs-data/crypto'
HDFS_NAMENODE = 'namenode-2:9000'


def create_spark_session(app_name="CryptoValidateProfiles"):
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


def load_volatility_profiles(spark, hdfs_base_path, symbol):
    """
    Charge les profils de volatilité depuis HDFS pour un symbole.
    
    Args:
        spark: SparkSession
        hdfs_base_path: Chemin de base HDFS
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        DataFrame: DataFrame avec les profils de volatilité
    """
    hdfs_path = f"hdfs://{HDFS_NAMENODE}{hdfs_base_path}/{symbol}/volatility_profile/*.json"
    
    try:
        print(f"   🔍 Chargement depuis: {hdfs_path}")
        df = spark.read.json(hdfs_path)
        
        if df.count() == 0:
            print(f"   ⚠️  Aucun profil trouvé pour {symbol}")
            return None
        
        return df
    except Exception as e:
        print(f"⚠️  Erreur lors du chargement des profils pour {symbol}: {e}")
        import traceback
        traceback.print_exc()
        return None


def check_completeness(df, symbol):
    """
    Vérifie la complétude des profils (12 mois complets).
    
    Args:
        df: DataFrame avec les profils
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        dict: Informations sur la complétude
    """
    if df is None or df.count() == 0:
        return {
            "is_complete": False,
            "total_months": 0,
            "expected_months": 12,
            "missing_months": [],
            "years_covered": []
        }
    
    # Compter les mois par année
    months_by_year = df.groupBy("year").agg(
        count("*").alias("month_count"),
        collect_list("month").alias("months")
    ).collect()
    
    total_months = df.count()
    years_covered = sorted([row["year"] for row in months_by_year])
    
    # Vérifier si on a 12 mois pour chaque année
    is_complete = True
    missing_months = []
    
    for row in months_by_year:
        year_val = row["year"]
        months = sorted(row["months"])
        expected_months = list(range(1, 13))
        missing = [m for m in expected_months if m not in months]
        
        if missing:
            is_complete = False
            missing_months.append({
                "year": year_val,
                "missing": missing,
                "present": months
            })
    
    return {
        "is_complete": is_complete,
        "total_months": total_months,
        "expected_months": len(years_covered) * 12,
        "missing_months": missing_months,
        "years_covered": years_covered
    }


def validate_values(df):
    """
    Valide les valeurs des profils (prix réalistes, volumes cohérents).
    
    Args:
        df: DataFrame avec les profils
    
    Returns:
        DataFrame: DataFrame avec des colonnes de validation ajoutées
    """
    if df is None or df.count() == 0:
        return None
    
    # Ajouter des flags de validation
    df_validated = df.withColumn(
        "price_valid",
        when(
            (col("avg_price") > 0) &
            (col("avg_price") < 1000000) &  # Prix max raisonnable
            (col("avg_high_price") >= col("avg_low_price")),  # Cohérence high >= low
            True
        ).otherwise(False)
    ).withColumn(
        "volume_valid",
        when(
            (col("avg_volume") >= 0) &
            (col("total_volume") >= 0) &
            (col("total_volume") >= col("avg_volume") * col("days_count") * 0.8),  # Cohérence approximative
            True
        ).otherwise(False)
    ).withColumn(
        "volatility_valid",
        when(
            (col("price_volatility") >= 0) &
            (col("change_volatility") >= 0),
            True
        ).otherwise(False)
    ).withColumn(
        "is_valid",
        col("price_valid") & col("volume_valid") & col("volatility_valid")
    )
    
    return df_validated


def enrich_with_statistics(df):
    """
    Enrichit les profils avec des statistiques de dispersion.
    
    Args:
        df: DataFrame avec les profils validés
    
    Returns:
        DataFrame: DataFrame enrichi avec statistiques
    """
    if df is None or df.count() == 0:
        return None
    
    # Calculer les statistiques globales pour référence
    # (pour chaque symbole, sur toutes les années)
    df_with_stats = df.withColumn(
        # Écart-type déjà présent (price_volatility, change_volatility)
        # Ajouter min et max par mois (déjà dans les données historiques, mais on peut calculer sur les moyennes)
        "price_min_monthly",
        spark_min("avg_price").over()
    ).withColumn(
        "price_max_monthly",
        spark_max("avg_price").over()
    ).withColumn(
        "volume_min_monthly",
        spark_min("avg_volume").over()
    ).withColumn(
        "volume_max_monthly",
        spark_max("avg_volume").over()
    )
    
    # Pour chaque symbole, calculer les quantiles globaux
    # On va utiliser les valeurs mensuelles pour calculer les quantiles
    from pyspark.sql.window import Window
    
    # Calculer les quantiles approximatifs pour chaque symbole
    # Note: percentile_approx nécessite une colonne numérique
    # On va calculer les quantiles sur les prix moyens et volumes moyens
    
    # Calculer la médiane et les quantiles par symbole
    # Utiliser une approche avec collect_list et calculer les quantiles en Python
    # ou utiliser percentile_approx de Spark
    
    # Pour simplifier, on va calculer les statistiques globales par symbole
    # et les joindre aux profils mensuels
    
    return df_with_stats


def calculate_quantiles_for_symbol(spark, df, symbol):
    """
    Calcule les quantiles (Q25, médiane Q50, Q75) pour un symbole.
    
    Args:
        spark: SparkSession
        df: DataFrame avec les profils
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        dict: Dictionnaire avec les quantiles
    """
    if df is None or df.count() == 0:
        return None
    
    # Filtrer pour le symbole
    df_symbol = df.filter(col("symbol") == symbol)
    
    if df_symbol.count() == 0:
        return None
    
    # Calculer les quantiles approximatifs
    # Note: percentile_approx fonctionne sur une colonne, on doit le faire pour chaque métrique
    quantiles = {}
    
    metrics = ["avg_price", "avg_volume", "price_volatility", "change_volatility"]
    
    for metric in metrics:
        try:
            # Vérifier que la colonne existe
            if metric not in df_symbol.columns:
                quantiles[metric] = {"q25": 0.0, "median": 0.0, "q75": 0.0}
                continue
            
            # Calculer Q25, Q50 (médiane), Q75
            # percentile_approx(col, probability, accuracy=10000)
            q25_result = df_symbol.select(percentile_approx(col(metric), 0.25, 10000).alias("q25")).first()
            q50_result = df_symbol.select(percentile_approx(col(metric), 0.50, 10000).alias("q50")).first()
            q75_result = df_symbol.select(percentile_approx(col(metric), 0.75, 10000).alias("q75")).first()
            
            q25 = q25_result["q25"] if q25_result else None
            q50 = q50_result["q50"] if q50_result else None
            q75 = q75_result["q75"] if q75_result else None
            
            quantiles[metric] = {
                "q25": float(q25) if q25 is not None else 0.0,
                "median": float(q50) if q50 is not None else 0.0,
                "q75": float(q75) if q75 is not None else 0.0
            }
        except Exception as e:
            print(f"   ⚠️  Erreur calcul quantiles pour {metric}: {e}")
            quantiles[metric] = {"q25": 0.0, "median": 0.0, "q75": 0.0}
    
    return quantiles


def enrich_profiles_with_quantiles(df, quantiles):
    """
    Enrichit les profils avec les quantiles calculés.
    
    Args:
        df: DataFrame avec les profils
        quantiles: Dictionnaire avec les quantiles
    
    Returns:
        DataFrame: DataFrame enrichi
    """
    if df is None or quantiles is None:
        return df
    
    df_enriched = df
    
    # Ajouter les quantiles comme colonnes (pour référence globale)
    for metric, q_values in quantiles.items():
        df_enriched = df_enriched.withColumn(
            f"{metric}_q25_global",
            lit(q_values["q25"])
        ).withColumn(
            f"{metric}_median_global",
            lit(q_values["median"])
        ).withColumn(
            f"{metric}_q75_global",
            lit(q_values["q75"])
        )
    
    return df_enriched


def save_enriched_profiles(spark, hdfs_path, df, symbol):
    """
    Sauvegarde les profils enrichis dans HDFS, organisés par année.
    Structure: /hdfs-data/crypto/{symbol}/volatility_profile_enriched/{year}/profile.json
    
    Args:
        spark: SparkSession
        hdfs_path: Chemin de base HDFS
        df: DataFrame avec les profils enrichis
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        bool: True si succès
    """
    try:
        # Grouper par année et sauvegarder séparément
        years = df.select("year").distinct().collect()
        
        for year_row in years:
            year_val = year_row["year"]
            df_year = df.filter(col("year") == year_val).orderBy("month")
            
            # Chemin HDFS pour cette année
            year_path = f"{hdfs_path}/{symbol}/volatility_profile_enriched/{year_val}"
            hdfs_uri = f"hdfs://{HDFS_NAMENODE}{year_path}"
            
            # Sauvegarder en JSON (un fichier par année)
            df_year.coalesce(1).write.mode("overwrite").json(hdfs_uri)
            
            # Renommer le fichier en profile.json si possible
            # Note: Spark écrit généralement part-*.json, on peut le laisser tel quel
            # ou utiliser une autre méthode pour créer un fichier unique
            
            print(f"      ✅ Profils {year_val} sauvegardés: {year_path}")
        
        return True
    except Exception as e:
        print(f"⚠️  Erreur lors de la sauvegarde: {e}")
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
        
        uri = jvm.java.net.URI(hdfs_uri_path)
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
        path = jvm.org.apache.hadoop.fs.Path(hdfs_uri_path)

        parent = path.getParent()
        if parent is not None:
            fs.mkdirs(parent)

        out = fs.create(path, True)
        out.write(bytearray(text.encode("utf-8")))
        out.close()
        fs.close()
        return True
    except Exception as e:
        print(f"⚠️  Erreur écriture HDFS: {e}")
        return False


def list_hdfs_symbols(hdfs_base_path):
    """Liste les symboles disponibles dans HDFS avec des profils de volatilité."""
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
                        # Vérifier si ce symbole a des profils de volatilité
                        profile_check = subprocess.run(
                            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-test', '-d', f"{hdfs_base_path}/{symbol}/volatility_profile"],
                            capture_output=True,
                            timeout=5
                        )
                        if profile_check.returncode == 0:
                            symbols.append(symbol)
        
        return symbols
    except Exception as e:
        print(f"⚠️  Erreur lors de la liste des symboles: {e}")
        return []


def validate_and_enrich_profiles(spark, hdfs_base_path, symbols=None):
    """
    Valide et enrichit les profils de volatilité.
    
    Args:
        spark: SparkSession
        hdfs_base_path: Chemin de base HDFS
        symbols: Liste de symboles à analyser (None = tous)
    """
    print(f"🚀 Exercice 12 : Validation et enrichissement des profils\n")
    
    print(f"📊 Configuration:")
    print(f"   Chemin HDFS: {hdfs_base_path}\n")
    
    # Lister les symboles disponibles
    if symbols is None:
        symbols = list_hdfs_symbols(hdfs_base_path)
    
    if not symbols:
        print("❌ Aucun symbole avec profils de volatilité trouvé dans HDFS!")
        print(f"   Vérifiez que des profils existent dans {hdfs_base_path}/*/volatility_profile/")
        return
    
    print(f"📋 Symboles à valider: {', '.join(symbols)}\n")
    
    # Analyser chaque symbole
    for symbol in symbols:
        print(f"📊 Validation de {symbol}...")
        
        # Charger les profils de volatilité
        df = load_volatility_profiles(spark, hdfs_base_path, symbol)
        
        if df is None:
            print(f"   ⚠️  Aucun profil trouvé pour {symbol}")
            continue
        
        count = df.count()
        print(f"   ✅ {count} profils chargés")
        
        # 1. Vérification de complétude
        print(f"\n   📋 Vérification de complétude...")
        completeness = check_completeness(df, symbol)
        
        print(f"      Total de mois: {completeness['total_months']}")
        print(f"      Années couvertes: {', '.join(map(str, completeness['years_covered']))}")
        
        if completeness['is_complete']:
            print(f"      ✅ Profil complet (12 mois par année)")
        else:
            print(f"      ⚠️  Profil incomplet:")
            for missing in completeness['missing_months']:
                print(f"         Année {missing['year']}: mois manquants {missing['missing']}")
        
        # 2. Validation des valeurs
        print(f"\n   ✅ Validation des valeurs...")
        df_validated = validate_values(df)
        
        if df_validated is None:
            print(f"      ⚠️  Impossible de valider les valeurs")
            continue
        
        # Compter les profils valides/invalides
        valid_count = df_validated.filter(col("is_valid") == True).count()
        invalid_count = df_validated.filter(col("is_valid") == False).count()
        
        print(f"      Profils valides: {valid_count}")
        if invalid_count > 0:
            print(f"      ⚠️  Profils invalides: {invalid_count}")
            # Afficher les profils invalides
            invalid_profiles = df_validated.filter(col("is_valid") == False).select(
                "year_month", "price_valid", "volume_valid", "volatility_valid"
            ).collect()
            for profile in invalid_profiles[:5]:  # Limiter à 5
                print(f"         {profile['year_month']}: prix={profile['price_valid']}, volume={profile['volume_valid']}, volatilité={profile['volatility_valid']}")
        
        # 3. Calcul de statistiques de dispersion
        print(f"\n   📈 Calcul de statistiques de dispersion...")
        
        # Calculer les quantiles globaux pour ce symbole
        quantiles = calculate_quantiles_for_symbol(spark, df_validated, symbol)
        
        if quantiles:
            print(f"      Quantiles calculés:")
            for metric, q_values in quantiles.items():
                print(f"         {metric}: Q25={q_values['q25']:.2f}, Médiane={q_values['median']:.2f}, Q75={q_values['q75']:.2f}")
        
        # Enrichir avec les quantiles
        df_enriched = enrich_profiles_with_quantiles(df_validated, quantiles)
        
        # Calculer les statistiques globales (min, max, médiane) pour référence
        # Min et max globaux (sur tous les mois)
        price_min_global = df_enriched.select(spark_min("avg_price").alias("min")).first()["min"]
        price_max_global = df_enriched.select(spark_max("avg_price").alias("max")).first()["max"]
        volume_min_global = df_enriched.select(spark_min("avg_volume").alias("min")).first()["min"]
        volume_max_global = df_enriched.select(spark_max("avg_volume").alias("max")).first()["max"]
        
        # Médiane globale (approximative via percentile_approx)
        median_price_result = df_enriched.select(percentile_approx("avg_price", 0.5, 10000).alias("median")).first()
        median_volume_result = df_enriched.select(percentile_approx("avg_volume", 0.5, 10000).alias("median")).first()
        
        median_price = median_price_result["median"] if median_price_result else None
        median_volume = median_volume_result["median"] if median_volume_result else None
        
        # Écart-type global
        price_std_global = df_enriched.select(stddev("avg_price").alias("std")).first()["std"]
        volume_std_global = df_enriched.select(stddev("avg_volume").alias("std")).first()["std"]
        
        # Ajouter toutes les statistiques globales
        df_enriched = df_enriched.withColumn(
            "price_min_global",
            lit(float(price_min_global) if price_min_global is not None else 0.0)
        ).withColumn(
            "price_max_global",
            lit(float(price_max_global) if price_max_global is not None else 0.0)
        ).withColumn(
            "volume_min_global",
            lit(float(volume_min_global) if volume_min_global is not None else 0.0)
        ).withColumn(
            "volume_max_global",
            lit(float(volume_max_global) if volume_max_global is not None else 0.0)
        ).withColumn(
            "price_median_global",
            lit(float(median_price) if median_price is not None else 0.0)
        ).withColumn(
            "volume_median_global",
            lit(float(median_volume) if median_volume is not None else 0.0)
        ).withColumn(
            "price_std_global",
            lit(float(price_std_global) if price_std_global is not None else 0.0)
        ).withColumn(
            "volume_std_global",
            lit(float(volume_std_global) if volume_std_global is not None else 0.0)
        )
        
        print(f"      ✅ Profils enrichis avec statistiques")
        
        # 4. Sauvegarder dans HDFS
        print(f"\n   💾 Sauvegarde dans HDFS...")
        hdfs_path = hdfs_base_path
        if save_enriched_profiles(spark, hdfs_path, df_enriched, symbol):
            print(f"      ✅ Profils enrichis sauvegardés")
        else:
            print(f"      ⚠️  Échec de la sauvegarde")
        
        print("-" * 60)
    
    print(f"\n✅ Validation et enrichissement terminés pour {len(symbols)} cryptomonnaie(s)")


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Validation et enrichissement des profils de volatilité (Exercice 12)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  # Valider tous les symboles disponibles
  python spark_validate_profiles.py
  
  # Valider un symbole spécifique
  python spark_validate_profiles.py --symbols BTC
  
  # Valider plusieurs symboles
  python spark_validate_profiles.py --symbols BTC ETH SOL
        """
    )
    
    parser.add_argument(
        '--symbols',
        type=str,
        nargs='+',
        default=None,
        help='Symboles à valider (défaut: tous les symboles avec profils disponibles)'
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
        validate_and_enrich_profiles(
            spark,
            args.hdfs_path,
            args.symbols
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
