#!/usr/bin/env python3
"""
Exercice 3 : Streaming de données de prix en direct
Ce script interroge l'API Binance pour obtenir les prix de cryptomonnaies
et envoie les données dans le topic Kafka crypto_stream.
"""

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, KafkaError, NodeNotReadyError
import requests
import json
import sys
import argparse
import time
from datetime import datetime
from dotenv import load_dotenv
import os
import threading
from concurrent.futures import ThreadPoolExecutor

# Charger les variables d'environnement
load_dotenv()

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_NAME = 'crypto_stream'

# Configuration API Binance
BINANCE_API_BASE = 'https://api.binance.com/api/v3'
BINANCE_API_KEY = os.getenv('BINANCE_API_KEY', None)
BINANCE_API_SECRET = os.getenv('BINANCE_API_SECRET', None)

# Mapping des cryptomonnaies : symbole -> (nom_complet, catégorie)
CRYPTO_INFO = {
    'BTC': ('Bitcoin', 'Layer 1'),
    'ETH': ('Ethereum', 'Layer 1'),
    'BNB': ('Binance Coin', 'Exchange Token'),
    'SOL': ('Solana', 'Layer 1'),
    'ADA': ('Cardano', 'Layer 1'),
    'XRP': ('Ripple', 'Payment'),
    'DOT': ('Polkadot', 'Layer 1'),
    'DOGE': ('Dogecoin', 'Meme'),
    'AVAX': ('Avalanche', 'Layer 1'),
    'MATIC': ('Polygon', 'Layer 2'),
    'LINK': ('Chainlink', 'Oracle'),
    'UNI': ('Uniswap', 'DeFi'),
    'ATOM': ('Cosmos', 'Layer 1'),
    'ETC': ('Ethereum Classic', 'Layer 1'),
    'LTC': ('Litecoin', 'Payment'),
    'ALGO': ('Algorand', 'Layer 1'),
    'NEAR': ('NEAR Protocol', 'Layer 1'),
    'FTM': ('Fantom', 'Layer 1'),
    'AAVE': ('Aave', 'DeFi'),
    'SUSHI': ('SushiSwap', 'DeFi'),
    'COMP': ('Compound', 'DeFi'),
    'MKR': ('Maker', 'DeFi'),
    'CRV': ('Curve', 'DeFi'),
    'YFI': ('Yearn Finance', 'DeFi'),
    'SNX': ('Synthetix', 'DeFi'),
    '1INCH': ('1inch', 'DeFi'),
    'CAKE': ('PancakeSwap', 'DeFi'),
    'SAND': ('The Sandbox', 'Metaverse'),
    'MANA': ('Decentraland', 'Metaverse'),
    'AXS': ('Axie Infinity', 'Gaming'),
    'ENJ': ('Enjin', 'Gaming'),
    'GALA': ('Gala', 'Gaming'),
    'FLOW': ('Flow', 'Layer 1'),
    'ICP': ('Internet Computer', 'Layer 1'),
    'THETA': ('Theta Network', 'Media'),
    'FIL': ('Filecoin', 'Storage'),
    'AR': ('Arweave', 'Storage'),
    'STORJ': ('Storj', 'Storage'),
}


def check_kafka_connection(bootstrap_servers):
    """Vérifie si Kafka est accessible."""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='crypto_price_check',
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
            client_id='crypto_price_admin'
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


def get_binance_ticker(symbol):
    """
    Récupère les données de ticker 24h depuis l'API Binance.
    
    Args:
        symbol: Symbole de la cryptomonnaie (ex: 'BTCUSDT', 'ETHUSDT')
    
    Returns:
        dict: Données du ticker ou None en cas d'erreur
    """
    url = f"{BINANCE_API_BASE}/ticker/24hr"
    params = {'symbol': symbol.upper()}
    
    try:
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur lors de l'appel à l'API Binance: {e}")
        return None


def get_crypto_info(symbol):
    """
    Récupère les informations complètes d'une cryptomonnaie (nom, catégorie).
    
    Args:
        symbol: Symbole de la cryptomonnaie (ex: 'BTC', 'ETH')
    
    Returns:
        tuple: (nom_complet, catégorie) ou (symbol, 'Unknown') si non trouvé
    """
    base_symbol = symbol.upper().replace('USDT', '').replace('/', '')
    return CRYPTO_INFO.get(base_symbol, (base_symbol, 'Unknown'))


def format_crypto_message(ticker_data, symbol):
    """
    Formate les données du ticker en message pour Kafka.
    
    Args:
        ticker_data: Données brutes de l'API Binance
        symbol: Symbole de la cryptomonnaie (ex: 'BTC', 'ETH')
    
    Returns:
        dict: Message formaté pour Kafka
    """
    try:
        # Extraire le symbole de base (BTC, ETH, etc.)
        base_symbol = symbol.replace('USDT', '').replace('/', '')
        
        # Récupérer le nom complet et la catégorie
        full_name, category = get_crypto_info(base_symbol)
        
        # Calculer la variation 24h en pourcentage
        price_change_percent = float(ticker_data.get('priceChangePercent', 0))
        
        message = {
            'symbol': base_symbol,
            'full_name': full_name,
            'category': category,
            'price': float(ticker_data.get('lastPrice', 0)),
            'volume_24h': float(ticker_data.get('volume', 0)),
            'price_change_24h_percent': price_change_percent,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'raw_data': {
                'high_24h': float(ticker_data.get('highPrice', 0)),
                'low_24h': float(ticker_data.get('lowPrice', 0)),
                'open_24h': float(ticker_data.get('openPrice', 0)),
                'close_24h': float(ticker_data.get('prevClosePrice', 0)),
                'quote_volume_24h': float(ticker_data.get('quoteVolume', 0))
            }
        }
        return message
    except (KeyError, ValueError, TypeError) as e:
        print(f"❌ Erreur lors du formatage des données: {e}")
        return None


def send_to_kafka(producer, topic_name, message):
    """Envoie un message au topic Kafka."""
    try:
        future = producer.send(topic_name, value=message)
        record_metadata = future.get(timeout=10)
        return True, record_metadata
    except Exception as e:
        print(f"❌ Erreur lors de l'envoi à Kafka: {e}")
        return False, None


def stream_single_crypto(symbol, producer, bootstrap_servers, topic_name, interval=5, stop_event=None):
    """
    Stream les prix d'une seule cryptomonnaie depuis Binance vers Kafka.
    
    Args:
        symbol: Symbole de la cryptomonnaie (ex: 'BTC', 'ETH')
        producer: Producteur Kafka partagé
        bootstrap_servers: Serveurs Kafka
        topic_name: Nom du topic Kafka
        interval: Intervalle entre les requêtes en secondes
        stop_event: Event pour arrêter le thread
    """
    # Normaliser le symbole (BTC/USDT -> BTCUSDT)
    normalized_symbol = symbol.upper().replace('/', '')
    if not normalized_symbol.endswith('USDT'):
        normalized_symbol += 'USDT'
    
    base_symbol = normalized_symbol.replace('USDT', '')
    full_name, category = get_crypto_info(base_symbol)
    
    message_count = 0
    
    try:
        while not (stop_event and stop_event.is_set()):
            # Récupérer les données depuis Binance
            ticker_data = get_binance_ticker(normalized_symbol)
            
            if ticker_data:
                # Formater le message
                message = format_crypto_message(ticker_data, base_symbol)
                
                if message:
                    # Envoyer à Kafka
                    success, metadata = send_to_kafka(producer, topic_name, message)
                    
                    if success:
                        message_count += 1
                        print(f"\n📤 [{base_symbol}] Message #{message_count} envoyé")
                        print(f"   Nom: {full_name}")
                        print(f"   Catégorie: {category}")
                        print(f"   Prix: ${message['price']:,.2f}")
                        print(f"   Volume 24h: {message['volume_24h']:,.2f}")
                        print(f"   Variation 24h: {message['price_change_24h_percent']:+.2f}%")
                        if metadata:
                            print(f"   Offset: {metadata.offset}")
                        print("-" * 60)
                    else:
                        print(f"⚠️  [{base_symbol}] Échec de l'envoi du message")
            else:
                print(f"⚠️  [{base_symbol}] Impossible de récupérer les données")
            
            # Attendre avant la prochaine requête
            time.sleep(interval)
            
    except Exception as e:
        print(f"❌ [{base_symbol}] Erreur: {e}")
    
    return message_count


def stream_crypto_prices(symbols, bootstrap_servers, topic_name, interval=5):
    """
    Stream les prix de plusieurs cryptomonnaies depuis Binance vers Kafka.
    
    Args:
        symbols: Liste de symboles de cryptomonnaies (ex: ['BTC', 'ETH', 'BNB'])
        bootstrap_servers: Serveurs Kafka bootstrap
        topic_name: Nom du topic Kafka
        interval: Intervalle entre les requêtes en secondes (défaut: 5)
    """
    print(f"🚀 Exercice 6 : Extension du producteur - Multi-symboles\n")
    
    # Vérifier la connexion Kafka
    print("🔍 Vérification de la connexion à Kafka...")
    if not check_kafka_connection(bootstrap_servers):
        print("❌ Impossible de se connecter à Kafka!")
        print(f"   Serveur: {bootstrap_servers}")
        print("\n💡 Solutions possibles:")
        print("   1. Vérifiez que Kafka est démarré")
        print("   2. Vérifiez que le serveur Kafka écoute sur localhost:9092")
        sys.exit(1)
    print("✅ Connexion à Kafka établie!\n")
    
    # S'assurer que le topic existe
    ensure_topic_exists(bootstrap_servers, topic_name)
    
    # Normaliser les symboles
    normalized_symbols = []
    for symbol in symbols:
        normalized = symbol.upper().replace('/', '')
        if not normalized.endswith('USDT'):
            normalized += 'USDT'
        base = normalized.replace('USDT', '')
        normalized_symbols.append(base)
    
    # Afficher les informations des cryptomonnaies
    print(f"📊 Configuration:")
    print(f"   Symboles: {', '.join(normalized_symbols)}")
    print(f"   Topic Kafka: {topic_name}")
    print(f"   Intervalle: {interval} secondes")
    print(f"\n📋 Cryptomonnaies:")
    for sym in normalized_symbols:
        full_name, category = get_crypto_info(sym)
        print(f"   - {sym}: {full_name} ({category})")
    print(f"\n⏳ Démarrage du streaming... (Ctrl+C pour arrêter)\n")
    print("-" * 60)
    
    # Créer le producteur Kafka (partagé entre tous les threads)
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    except Exception as e:
        print(f"❌ Erreur lors de la création du producteur Kafka: {e}")
        sys.exit(1)
    
    # Event pour arrêter tous les threads
    stop_event = threading.Event()
    threads = []
    total_messages = 0
    
    try:
        # Créer un thread pour chaque symbole
        for symbol in normalized_symbols:
            thread = threading.Thread(
                target=stream_single_crypto,
                args=(symbol, producer, bootstrap_servers, topic_name, interval, stop_event),
                daemon=True
            )
            thread.start()
            threads.append(thread)
            # Délai entre le démarrage de chaque thread pour éviter les requêtes simultanées
            time.sleep(0.5)
        
        # Attendre que tous les threads se terminent (ou Ctrl+C)
        for thread in threads:
            thread.join()
            
    except KeyboardInterrupt:
        print(f"\n\n🛑 Arrêt demandé...")
        stop_event.set()
        
        # Attendre que tous les threads se terminent
        for thread in threads:
            thread.join(timeout=2)
        
        print(f"\n📊 Statistiques:")
        print(f"   Symboles traités: {len(normalized_symbols)}")
        print(f"✅ Arrêt du streaming...")
    except Exception as e:
        print(f"❌ Erreur inattendue: {e}")
        import traceback
        traceback.print_exc()
        stop_event.set()
    finally:
        producer.flush()
        producer.close()


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Producteur de prix crypto - Stream les prix depuis Binance vers Kafka (Exercice 6: Multi-symboles)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  # Un seul symbole
  python crypto_price.py BTC
  python crypto_price.py ETH/USDT
  
  # Plusieurs symboles (Exercice 6)
  python crypto_price.py BTC ETH BNB SOL
  python crypto_price.py BTC ETH --interval 10
  python crypto_price.py BTC ETH BNB SOL --bootstrap-servers localhost:9092
        """
    )
    
    parser.add_argument(
        'symbols',
        nargs='+',
        help='Un ou plusieurs symboles de cryptomonnaies (ex: BTC, ETH, BTC/USDT, BTCUSDT)'
    )
    
    parser.add_argument(
        '--interval',
        type=int,
        default=5,
        help='Intervalle entre les requêtes en secondes (défaut: 5)'
    )
    
    parser.add_argument(
        '--bootstrap-servers',
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help=f'Serveurs Kafka bootstrap (défaut: {KAFKA_BOOTSTRAP_SERVERS})'
    )
    
    args = parser.parse_args()
    
    stream_crypto_prices(args.symbols, args.bootstrap_servers, TOPIC_NAME, args.interval)


if __name__ == "__main__":
    main()
