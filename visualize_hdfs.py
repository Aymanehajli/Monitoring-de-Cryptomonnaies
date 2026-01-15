#!/usr/bin/env python3
"""
Exercice 8 : Visualisation et agrégation des données crypto
Ce script lit les données depuis HDFS et génère des visualisations :
- Évolution du prix au fil du temps
- Évolution du volume échangé
- Nombre d'alertes volatilité et prix par niveau
- Cryptomonnaie la plus volatile par période
- Corrélation entre prix et volume
"""

import json
import sys
import argparse
import subprocess
import os
from datetime import datetime
from collections import defaultdict
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import numpy as np

# Configuration par défaut
HDFS_BASE_PATH = '/hdfs-data/crypto'
HDFS_NAMENODE = 'namenode-2:9000'
OUTPUT_DIR = './visualizations'


def check_hdfs_connection():
    """Vérifie si HDFS est accessible."""
    try:
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-ls', '/'],
            capture_output=True,
            timeout=5,
            text=True
        )
        return result.returncode == 0
    except Exception:
        return False


def list_hdfs_files(hdfs_path):
    """
    Liste les fichiers dans un répertoire HDFS.
    
    Args:
        hdfs_path: Chemin HDFS
    
    Returns:
        list: Liste des chemins de fichiers
    """
    try:
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-ls', hdfs_path],
            capture_output=True,
            timeout=10,
            text=True
        )
        
        if result.returncode != 0:
            return []
        
        files = []
        for line in result.stdout.split('\n'):
            if line.strip() and not line.startswith('Found'):
                parts = line.split()
                if len(parts) >= 8:
                    file_path = parts[-1]
                    if file_path.endswith('.json'):
                        files.append(file_path)
        
        return files
    except Exception as e:
        print(f"⚠️  Erreur lors de la liste des fichiers: {e}")
        return []


def read_hdfs_file(hdfs_file_path):
    """
    Lit un fichier depuis HDFS.
    
    Args:
        hdfs_file_path: Chemin HDFS du fichier
    
    Returns:
        list: Données JSON ou None en cas d'erreur
    """
    try:
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-cat', hdfs_file_path],
            capture_output=True,
            timeout=10,
            text=True
        )
        
        if result.returncode == 0:
            return json.loads(result.stdout)
        else:
            return None
    except json.JSONDecodeError as e:
        print(f"⚠️  Erreur de parsing JSON pour {hdfs_file_path}: {e}")
        return None
    except Exception as e:
        print(f"⚠️  Erreur lors de la lecture de {hdfs_file_path}: {e}")
        return None


def load_all_alerts(hdfs_base_path):
    """
    Charge toutes les alertes depuis HDFS.
    
    Args:
        hdfs_base_path: Chemin de base HDFS
    
    Returns:
        list: Liste de tous les enregistrements d'alertes
    """
    print("📂 Chargement des données depuis HDFS...")
    
    all_alerts = []
    
    # Lister les symboles disponibles
    symbols_result = subprocess.run(
        ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-ls', hdfs_base_path],
        capture_output=True,
        timeout=10,
        text=True
    )
    
    if symbols_result.returncode != 0:
        print(f"❌ Impossible de lister les symboles dans {hdfs_base_path}")
        return []
    
    symbols = []
    for line in symbols_result.stdout.split('\n'):
        if line.strip() and not line.startswith('Found'):
            parts = line.split()
            if len(parts) >= 8:
                path = parts[-1]
                if path.startswith(hdfs_base_path + '/'):
                    symbol = path.split('/')[-1]
                    symbols.append(symbol)
    
    print(f"   Symboles trouvés: {', '.join(symbols) if symbols else 'Aucun'}")
    
    # Charger les fichiers pour chaque symbole
    for symbol in symbols:
        symbol_path = f"{hdfs_base_path}/{symbol}"
        files = list_hdfs_files(symbol_path)
        
        print(f"   📁 {symbol}: {len(files)} fichier(s)")
        
        for file_path in files:
            data = read_hdfs_file(file_path)
            if data and isinstance(data, list):
                all_alerts.extend(data)
    
    print(f"✅ {len(all_alerts)} alertes chargées\n")
    return all_alerts


def prepare_dataframe(alerts):
    """
    Convertit les alertes en DataFrame pandas.
    
    Args:
        alerts: Liste des alertes
    
    Returns:
        pd.DataFrame: DataFrame avec les données nettoyées
    """
    if not alerts:
        return pd.DataFrame()
    
    df = pd.DataFrame(alerts)
    
    # Afficher les colonnes disponibles pour debug
    print(f"   Colonnes disponibles: {', '.join(df.columns)}")
    
    # Convertir event_time en datetime
    if 'event_time' in df.columns:
        df['event_time'] = pd.to_datetime(df['event_time'], errors='coerce')
    
    # S'assurer que les colonnes numériques sont bien numériques
    numeric_columns = ['price', 'volume_24h', 'price_change_24h']
    for col in numeric_columns:
        if col in df.columns:
            # Convertir en numérique, en gérant les cas où c'est déjà un nombre
            df[col] = pd.to_numeric(df[col], errors='coerce')
            # Vérifier les valeurs invalides
            invalid_count = df[col].isna().sum()
            if invalid_count > 0:
                print(f"   ⚠️  {invalid_count} valeurs invalides dans '{col}'")
    
    # Vérifier les prix
    if 'price' in df.columns:
        print(f"   Prix - Min: {df['price'].min():,.2f}, Max: {df['price'].max():,.2f}, Mean: {df['price'].mean():,.2f}")
        # Afficher quelques exemples de prix par symbole
        for symbol in df['symbol'].unique()[:5]:  # Limiter à 5 pour ne pas surcharger
            symbol_prices = df[df['symbol'] == symbol]['price']
            if len(symbol_prices) > 0:
                print(f"      {symbol}: {len(symbol_prices)} points, prix range ${symbol_prices.min():,.2f} - ${symbol_prices.max():,.2f}")
    
    # Trier par date
    if 'event_time' in df.columns:
        df = df.sort_values('event_time')
    
    return df


def plot_price_evolution(df, output_dir):
    """
    Visualise l'évolution du prix au fil du temps.
    
    Args:
        df: DataFrame avec les données
        output_dir: Répertoire de sortie
    """
    if df.empty or 'price' not in df.columns or 'event_time' not in df.columns:
        print("⚠️  Données insuffisantes pour l'évolution du prix")
        return
    
    # Vérifier et nettoyer les données de prix
    df_price = df[['symbol', 'event_time', 'price']].copy()
    df_price = df_price.dropna(subset=['price', 'event_time'])
    df_price = df_price[df_price['price'] > 0]  # Exclure les prix invalides
    
    if df_price.empty:
        print("⚠️  Aucune donnée de prix valide trouvée")
        return
    
    # Afficher des statistiques de debug
    print(f"   📊 Statistiques des prix:")
    for symbol in df_price['symbol'].unique():
        symbol_prices = df_price[df_price['symbol'] == symbol]['price']
        print(f"      {symbol}: min=${symbol_prices.min():,.2f}, max=${symbol_prices.max():,.2f}, mean=${symbol_prices.mean():,.2f}, count={len(symbol_prices)}")
    
    # Créer des sous-graphiques pour chaque cryptomonnaie (meilleure visibilité)
    symbols = sorted(df_price['symbol'].unique())
    n_symbols = len(symbols)
    
    if n_symbols == 0:
        return
    
    # Utiliser un seul graphique avec des échelles adaptées
    fig, ax = plt.subplots(figsize=(16, 10))
    
    # Grouper par symbole et tracer
    colors = plt.cm.tab10(np.linspace(0, 1, n_symbols))
    
    for i, symbol in enumerate(symbols):
        symbol_df = df_price[df_price['symbol'] == symbol].copy()
        symbol_df = symbol_df.sort_values('event_time')
        
        if len(symbol_df) > 0:
            ax.plot(
                symbol_df['event_time'],
                symbol_df['price'],
                marker='o',
                markersize=4,
                label=f'{symbol} (${symbol_df["price"].mean():,.0f} avg)',
                linewidth=2,
                alpha=0.8,
                color=colors[i]
            )
    
    ax.set_xlabel('Temps', fontsize=12)
    ax.set_ylabel('Prix (USD)', fontsize=12)
    ax.set_title('Évolution du prix au fil du temps', fontsize=14, fontweight='bold')
    ax.legend(title='Cryptomonnaie', loc='best', fontsize=10)
    ax.grid(True, alpha=0.3)
    plt.xticks(rotation=45)
    
    # Formater l'axe Y avec des labels lisibles
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, p: f'${x:,.0f}'))
    
    plt.tight_layout()
    
    output_path = os.path.join(output_dir, 'price_evolution.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✅ Graphique sauvegardé: {output_path}")
    plt.close()


def plot_volume_evolution(df, output_dir):
    """
    Visualise l'évolution du volume échangé.
    
    Args:
        df: DataFrame avec les données
        output_dir: Répertoire de sortie
    """
    if df.empty or 'volume_24h' not in df.columns or 'event_time' not in df.columns:
        print("⚠️  Données insuffisantes pour l'évolution du volume")
        return
    
    plt.figure(figsize=(14, 8))
    
    # Grouper par symbole
    for symbol in df['symbol'].unique():
        symbol_df = df[df['symbol'] == symbol].copy()
        symbol_df = symbol_df.sort_values('event_time')
        
        plt.plot(
            symbol_df['event_time'],
            symbol_df['volume_24h'],
            marker='s',
            markersize=3,
            label=symbol,
            linewidth=1.5,
            alpha=0.7
        )
    
    plt.xlabel('Temps', fontsize=12)
    plt.ylabel('Volume 24h', fontsize=12)
    plt.title('Évolution du volume échangé', fontsize=14, fontweight='bold')
    plt.legend(title='Cryptomonnaie', loc='best')
    plt.grid(True, alpha=0.3)
    plt.xticks(rotation=45)
    plt.yscale('log')  # Échelle logarithmique pour le volume
    plt.tight_layout()
    
    output_path = os.path.join(output_dir, 'volume_evolution.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✅ Graphique sauvegardé: {output_path}")
    plt.close()


def plot_alert_counts(df, output_dir):
    """
    Visualise le nombre d'alertes par niveau (volatilité et prix).
    
    Args:
        df: DataFrame avec les données
        output_dir: Répertoire de sortie
    """
    if df.empty:
        print("⚠️  Données insuffisantes pour les comptages d'alertes")
        return
    
    fig, axes = plt.subplots(1, 2, figsize=(16, 6))
    
    # Alertes de volatilité
    if 'volatility_alert_level' in df.columns:
        volatility_counts = df['volatility_alert_level'].value_counts()
        axes[0].bar(volatility_counts.index, volatility_counts.values, color='skyblue', alpha=0.7)
        axes[0].set_xlabel('Niveau d\'alerte', fontsize=12)
        axes[0].set_ylabel('Nombre d\'alertes', fontsize=12)
        axes[0].set_title('Alertes de volatilité par niveau', fontsize=13, fontweight='bold')
        axes[0].grid(True, alpha=0.3, axis='y')
    
    # Alertes de prix
    if 'price_alert_level' in df.columns:
        price_counts = df['price_alert_level'].value_counts()
        axes[1].bar(price_counts.index, price_counts.values, color='coral', alpha=0.7)
        axes[1].set_xlabel('Niveau d\'alerte', fontsize=12)
        axes[1].set_ylabel('Nombre d\'alertes', fontsize=12)
        axes[1].set_title('Alertes de prix par niveau', fontsize=13, fontweight='bold')
        axes[1].grid(True, alpha=0.3, axis='y')
    
    plt.tight_layout()
    
    output_path = os.path.join(output_dir, 'alert_counts.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✅ Graphique sauvegardé: {output_path}")
    plt.close()


def plot_most_volatile(df, output_dir):
    """
    Visualise la cryptomonnaie la plus volatile par période.
    
    Args:
        df: DataFrame avec les données
        output_dir: Répertoire de sortie
    """
    if df.empty or 'price_change_24h' not in df.columns or 'symbol' not in df.columns:
        print("⚠️  Données insuffisantes pour la volatilité")
        return
    
    # Calculer la volatilité moyenne par symbole (valeur absolue de la variation)
    df['abs_price_change'] = df['price_change_24h'].abs()
    volatility_by_symbol = df.groupby('symbol')['abs_price_change'].mean().sort_values(ascending=False)
    
    plt.figure(figsize=(12, 8))
    
    colors = plt.cm.viridis(np.linspace(0, 1, len(volatility_by_symbol)))
    bars = plt.barh(volatility_by_symbol.index, volatility_by_symbol.values, color=colors, alpha=0.7)
    
    plt.xlabel('Volatilité moyenne (|variation %|)', fontsize=12)
    plt.ylabel('Cryptomonnaie', fontsize=12)
    plt.title('Cryptomonnaie la plus volatile (moyenne)', fontsize=14, fontweight='bold')
    plt.grid(True, alpha=0.3, axis='x')
    
    # Ajouter les valeurs sur les barres
    for i, (symbol, value) in enumerate(volatility_by_symbol.items()):
        plt.text(value, i, f'{value:.2f}%', va='center', ha='left', fontsize=10)
    
    plt.tight_layout()
    
    output_path = os.path.join(output_dir, 'most_volatile.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✅ Graphique sauvegardé: {output_path}")
    plt.close()


def plot_price_volume_correlation(df, output_dir):
    """
    Visualise la corrélation entre prix et volume.
    
    Args:
        df: DataFrame avec les données
        output_dir: Répertoire de sortie
    """
    if df.empty or 'price' not in df.columns or 'volume_24h' not in df.columns:
        print("⚠️  Données insuffisantes pour la corrélation")
        return
    
    plt.figure(figsize=(14, 8))
    
    # Créer un scatter plot par symbole
    for symbol in df['symbol'].unique():
        symbol_df = df[df['symbol'] == symbol]
        
        plt.scatter(
            symbol_df['price'],
            symbol_df['volume_24h'],
            label=symbol,
            alpha=0.6,
            s=50
        )
    
    plt.xlabel('Prix (USD)', fontsize=12)
    plt.ylabel('Volume 24h', fontsize=12)
    plt.title('Corrélation entre prix et volume', fontsize=14, fontweight='bold')
    plt.legend(title='Cryptomonnaie', loc='best')
    plt.grid(True, alpha=0.3)
    plt.yscale('log')
    plt.tight_layout()
    
    # Calculer et afficher la corrélation
    if len(df) > 1:
        correlation = df['price'].corr(df['volume_24h'])
        plt.text(0.05, 0.95, f'Corrélation: {correlation:.3f}', 
                transform=plt.gca().transAxes, fontsize=12,
                verticalalignment='top', bbox=dict(boxstyle='round', facecolor='wheat', alpha=0.5))
    
    output_path = os.path.join(output_dir, 'price_volume_correlation.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✅ Graphique sauvegardé: {output_path}")
    plt.close()


def generate_all_visualizations(hdfs_base_path, output_dir, namenode=None):
    """
    Génère toutes les visualisations.
    
    Args:
        hdfs_base_path: Chemin de base HDFS
        output_dir: Répertoire de sortie
        namenode: Namenode HDFS (optionnel)
    """
    print("🚀 Exercice 8 : Visualisation et agrégation des données crypto\n")
    
    # Vérifier la connexion HDFS
    print("🔍 Vérification de la connexion à HDFS...")
    if not check_hdfs_connection():
        print("❌ Impossible de se connecter à HDFS!")
        print("\n💡 Solutions possibles:")
        print("   1. Vérifiez que HDFS est démarré: docker-compose ps")
        print("   2. Vérifiez que le conteneur namenode-2 est en cours d'exécution")
        sys.exit(1)
    print("✅ Connexion à HDFS établie!\n")
    
    # Créer le répertoire de sortie
    os.makedirs(output_dir, exist_ok=True)
    print(f"📁 Répertoire de sortie: {output_dir}\n")
    
    # Charger les données
    alerts = load_all_alerts(hdfs_base_path)
    
    if not alerts:
        print("❌ Aucune donnée trouvée dans HDFS!")
        print(f"   Vérifiez que des alertes ont été sauvegardées dans {hdfs_base_path}")
        sys.exit(1)
    
    # Préparer le DataFrame
    print("📊 Préparation des données...")
    df = prepare_dataframe(alerts)
    
    if df.empty:
        print("❌ Aucune donnée valide trouvée!")
        sys.exit(1)
    
    print(f"   {len(df)} enregistrements valides")
    print(f"   Symboles: {', '.join(df['symbol'].unique())}")
    print(f"   Période: {df['event_time'].min()} à {df['event_time'].max()}\n")
    
    # Générer les visualisations
    print("📈 Génération des visualisations...\n")
    
    plot_price_evolution(df, output_dir)
    plot_volume_evolution(df, output_dir)
    plot_alert_counts(df, output_dir)
    plot_most_volatile(df, output_dir)
    plot_price_volume_correlation(df, output_dir)
    
    print(f"\n✅ Toutes les visualisations ont été générées dans: {output_dir}")


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Visualisation et agrégation des données crypto depuis HDFS (Exercice 8)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  python visualize_hdfs.py
  python visualize_hdfs.py --output-dir ./charts
  python visualize_hdfs.py --hdfs-path /hdfs-data/crypto
        """
    )
    
    parser.add_argument(
        '--hdfs-path',
        type=str,
        default=HDFS_BASE_PATH,
        help=f'Chemin de base HDFS (défaut: {HDFS_BASE_PATH})'
    )
    
    parser.add_argument(
        '--output-dir',
        type=str,
        default=OUTPUT_DIR,
        help=f'Répertoire de sortie (défaut: {OUTPUT_DIR})'
    )
    
    parser.add_argument(
        '--hdfs-namenode',
        type=str,
        default=HDFS_NAMENODE,
        help=f'Namenode HDFS (défaut: {HDFS_NAMENODE})'
    )
    
    args = parser.parse_args()
    
    generate_all_visualizations(args.hdfs_path, args.output_dir, args.hdfs_namenode)


if __name__ == "__main__":
    main()
