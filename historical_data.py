#!/usr/bin/env python3
"""
Exercice 9 : Récupération de séries historiques longues
Ce script télécharge des données historiques depuis l'API Binance, les envoie à Kafka,
et les sauvegarde dans HDFS avec la structure /hdfs-data/crypto/{symbol}/price_history_raw/historical_data.json
"""

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import requests
import json
import sys
import argparse
import time
from datetime import datetime, timedelta
from dotenv import load_dotenv
import os
import subprocess

# Charger les variables d'environnement
load_dotenv()

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
HISTORY_TOPIC = 'crypto_history'

# Configuration API Binance
BINANCE_API_BASE = 'https://api.binance.com/api/v3'
BINANCE_API_KEY = os.getenv('BINANCE_API_KEY', None)
BINANCE_API_SECRET = os.getenv('BINANCE_API_SECRET', None)

# Configuration HDFS
HDFS_BASE_PATH = '/hdfs-data/crypto'
HDFS_NAMENODE = 'namenode-2:9000'


def check_kafka_connection(bootstrap_servers):
    """Vérifie si Kafka est accessible."""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='historical_data_check',
            request_timeout_ms=3000
        )
        admin_client.list_topics()
        admin_client.close()
        return True
    except Exception:
        return False


def ensure_topic_exists(bootstrap_servers, topic_name):
    """Crée le topic Kafka s'il n'existe pas déjà."""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='historical_data_topic_creator'
        )
        
        topic = NewTopic(
            name=topic_name,
            num_partitions=1,
            replication_factor=1
        )
        
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"✅ Topic '{topic_name}' créé avec succès!")
        
    except TopicAlreadyExistsError:
        pass  # Le topic existe déjà, c'est OK
    except Exception as e:
        print(f"⚠️  Erreur lors de la création du topic: {e}")
    finally:
        if 'admin_client' in locals():
            admin_client.close()


def get_binance_klines(symbol, interval='1d', start_time=None, end_time=None, limit=1000):
    """
    Récupère les données de klines (candlesticks) depuis l'API Binance.
    
    Args:
        symbol: Symbole de la cryptomonnaie (ex: 'BTCUSDT')
        interval: Intervalle des klines (1m, 5m, 1h, 1d, etc.) - défaut: '1d'
        start_time: Timestamp de début (en millisecondes)
        end_time: Timestamp de fin (en millisecondes)
        limit: Nombre maximum de klines à récupérer (max 1000)
    
    Returns:
        list: Liste de klines ou None en cas d'erreur
    """
    url = f"{BINANCE_API_BASE}/klines"
    params = {
        'symbol': symbol.upper(),
        'interval': interval,
        'limit': min(limit, 1000)  # Binance limite à 1000
    }
    
    if start_time:
        params['startTime'] = start_time
    if end_time:
        params['endTime'] = end_time
    
    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur lors de l'appel à l'API Binance: {e}")
        return None


def format_kline_data(klines, symbol):
    """
    Formate les données de klines en format structuré.
    
    Format Binance kline: [Open time, Open, High, Low, Close, Volume, Close time, ...]
    
    Args:
        klines: Liste de klines brutes depuis Binance
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        list: Liste de dictionnaires formatés
    """
    formatted_data = []
    
    for kline in klines:
        try:
            formatted = {
                'symbol': symbol,
                'open_time': int(kline[0]),
                'open_time_iso': datetime.fromtimestamp(kline[0] / 1000).isoformat() + 'Z',
                'close_time': int(kline[6]),
                'close_time_iso': datetime.fromtimestamp(kline[6] / 1000).isoformat() + 'Z',
                'open': float(kline[1]),
                'high': float(kline[2]),
                'low': float(kline[3]),
                'close': float(kline[4]),
                'volume': float(kline[5]),
                'quote_volume': float(kline[7]),
                'trades': int(kline[8]),
                'taker_buy_base_volume': float(kline[9]),
                'taker_buy_quote_volume': float(kline[10])
            }
            formatted_data.append(formatted)
        except (IndexError, ValueError, TypeError) as e:
            print(f"⚠️  Erreur lors du formatage d'une kline: {e}")
            continue
    
    return formatted_data


def send_to_kafka(producer, topic_name, message):
    """Envoie un message au topic Kafka."""
    try:
        future = producer.send(topic_name, value=message)
        record_metadata = future.get(timeout=10)
        return True, record_metadata
    except Exception as e:
        print(f"❌ Erreur lors de l'envoi à Kafka: {e}")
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


def save_to_hdfs(hdfs_path, data):
    """Sauvegarde les données dans HDFS."""
    try:
        import tempfile
        
        # Préparer les données JSON
        json_data = json.dumps(data, indent=2)
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        filename = f"historical_data_{timestamp}.json"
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
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-put', f'/tmp/{filename}', hdfs_file_path],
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


def fetch_historical_data(symbol, years=1, interval='1d', bootstrap_servers=None, topic_name=None):
    """
    Télécharge les données historiques et les envoie à Kafka + HDFS.
    
    Args:
        symbol: Symbole de la cryptomonnaie (ex: 'BTC', 'ETH')
        years: Nombre d'années de données à récupérer
        interval: Intervalle des klines (1d, 1h, etc.)
        bootstrap_servers: Serveurs Kafka bootstrap
        topic_name: Nom du topic Kafka
    """
    if bootstrap_servers is None:
        bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS
    if topic_name is None:
        topic_name = HISTORY_TOPIC
    
    print(f"🚀 Exercice 9 : Récupération de séries historiques longues\n")
    
    # Vérifier la connexion Kafka
    print("🔍 Vérification de la connexion à Kafka...")
    if not check_kafka_connection(bootstrap_servers):
        print("❌ Impossible de se connecter à Kafka!")
        sys.exit(1)
    print("✅ Connexion à Kafka établie!\n")
    
    # S'assurer que le topic existe
    ensure_topic_exists(bootstrap_servers, topic_name)
    
    # Normaliser le symbole
    normalized_symbol = symbol.upper().replace('/', '')
    if not normalized_symbol.endswith('USDT'):
        normalized_symbol += 'USDT'
    
    base_symbol = normalized_symbol.replace('USDT', '')
    
    # Calculer les timestamps
    end_time = datetime.utcnow()
    start_time = end_time - timedelta(days=years * 365)
    
    print(f"📊 Configuration:")
    print(f"   Symbole: {base_symbol}")
    print(f"   Symbole API: {normalized_symbol}")
    print(f"   Période: {start_time.date()} à {end_time.date()}")
    print(f"   Intervalle: {interval}")
    print(f"   Topic Kafka: {topic_name}")
    print(f"   Chemin HDFS: {HDFS_BASE_PATH}/{base_symbol}/price_history_raw/\n")
    
    # Créer le producteur Kafka
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    except Exception as e:
        print(f"❌ Erreur lors de la création du producteur Kafka: {e}")
        sys.exit(1)
    
    # Récupérer les données par lots (Binance limite à 1000 klines par requête)
    all_klines = []
    current_start = int(start_time.timestamp() * 1000)
    end_timestamp = int(end_time.timestamp() * 1000)
    
    print("📥 Téléchargement des données historiques...")
    batch_count = 0
    
    try:
        while current_start < end_timestamp:
            batch_count += 1
            current_end = min(current_start + (1000 * 24 * 60 * 60 * 1000), end_timestamp)  # ~1000 jours max
            
            print(f"   Lot #{batch_count}: {datetime.fromtimestamp(current_start/1000).date()} à {datetime.fromtimestamp(current_end/1000).date()}")
            
            klines = get_binance_klines(
                normalized_symbol,
                interval=interval,
                start_time=current_start,
                end_time=current_end,
                limit=1000
            )
            
            if klines:
                all_klines.extend(klines)
                print(f"      ✅ {len(klines)} klines récupérées")
                
                # Envoyer chaque kline à Kafka
                formatted_klines = format_kline_data(klines, base_symbol)
                for formatted_kline in formatted_klines:
                    send_to_kafka(producer, topic_name, formatted_kline)
                
                # Mettre à jour le timestamp de début pour le prochain lot
                if len(klines) > 0:
                    current_start = klines[-1][6] + 1  # Close time + 1ms
                else:
                    break
                
                # Respecter les limites de rate de l'API Binance
                time.sleep(0.2)
            else:
                print(f"      ⚠️  Aucune donnée récupérée")
                break
        
        print(f"\n✅ {len(all_klines)} klines au total récupérées\n")
        
        # Formater toutes les données
        print("📝 Formatage des données...")
        all_formatted_data = format_kline_data(all_klines, base_symbol)
        print(f"✅ {len(all_formatted_data)} enregistrements formatés\n")
        
        # Sauvegarder dans HDFS
        print("💾 Sauvegarde dans HDFS...")
        hdfs_path = f"{HDFS_BASE_PATH}/{base_symbol}/price_history_raw"
        
        if ensure_hdfs_directory(hdfs_path):
            success, hdfs_file_path = save_to_hdfs(hdfs_path, all_formatted_data)
            
            if success:
                print(f"✅ Données sauvegardées dans HDFS: {hdfs_file_path}")
            else:
                print(f"❌ Échec de la sauvegarde dans HDFS")
        else:
            print(f"❌ Impossible de créer le répertoire HDFS")
        
        print(f"\n📊 Statistiques finales:")
        print(f"   Klines récupérées: {len(all_klines)}")
        print(f"   Enregistrements formatés: {len(all_formatted_data)}")
        print(f"   Messages envoyés à Kafka: {len(all_formatted_data)}")
        print(f"   Période couverte: {datetime.fromtimestamp(all_klines[0][0]/1000).date()} à {datetime.fromtimestamp(all_klines[-1][6]/1000).date()}")
        
    except KeyboardInterrupt:
        print(f"\n\n🛑 Arrêt demandé...")
    except Exception as e:
        print(f"❌ Erreur inattendue: {e}")
        import traceback
        traceback.print_exc()
    finally:
        producer.flush()
        producer.close()


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Récupération de séries historiques longues depuis Binance (Exercice 9)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  # Récupérer 1 an de données pour BTC
  python historical_data.py BTC
  
  # Récupérer 2 ans de données pour ETH avec intervalle horaire
  python historical_data.py ETH --years 2 --interval 1h
  
  # Récupérer 6 mois de données pour SOL
  python historical_data.py SOL --years 0.5
        """
    )
    
    parser.add_argument(
        'symbol',
        help='Symbole de la cryptomonnaie (ex: BTC, ETH, SOL)'
    )
    
    parser.add_argument(
        '--years',
        type=float,
        default=1.0,
        help='Nombre d\'années de données à récupérer (défaut: 1.0)'
    )
    
    parser.add_argument(
        '--interval',
        type=str,
        default='1d',
        choices=['1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '8h', '12h', '1d', '3d', '1w', '1M'],
        help='Intervalle des klines (défaut: 1d)'
    )
    
    parser.add_argument(
        '--bootstrap-servers',
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help=f'Serveurs Kafka bootstrap (défaut: {KAFKA_BOOTSTRAP_SERVERS})'
    )
    
    args = parser.parse_args()
    
    fetch_historical_data(
        args.symbol,
        args.years,
        args.interval,
        args.bootstrap_servers,
        HISTORY_TOPIC
    )


if __name__ == "__main__":
    main()
