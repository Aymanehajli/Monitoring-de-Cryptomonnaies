#!/usr/bin/env python3
"""
Exercice 7 : Stockage dans HDFS organisé
Ce script consomme les messages depuis crypto_transformed, filtre les alertes level_1 ou level_2,
et les sauvegarde dans HDFS avec la structure /hdfs-data/crypto/{symbol}/alerts.json
"""

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import json
import sys
import argparse
import os
import subprocess
from datetime import datetime
from collections import defaultdict

# Configuration par défaut
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
INPUT_TOPIC = 'crypto_transformed'
HDFS_BASE_PATH = '/hdfs-data/crypto'
HDFS_NAMENODE = 'namenode-2:9000'


def check_hdfs_connection(namenode=None):
    """Vérifie si HDFS est accessible."""
    if namenode is None:
        namenode = HDFS_NAMENODE
    
    try:
        # Essayer de lister le répertoire racine
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-ls', '/'],
            capture_output=True,
            timeout=5,
            text=True
        )
        return result.returncode == 0
    except (subprocess.TimeoutExpired, FileNotFoundError, subprocess.SubprocessError):
        # Si docker n'est pas disponible ou si le conteneur n'existe pas, on essaie pyarrow
        try:
            import pyarrow.fs as fs
            host, port = namenode.split(':') if ':' in namenode else (namenode, '9000')
            hdfs = fs.HadoopFileSystem(host=host, port=int(port))
            hdfs.get_file_info('/')
            return True
        except Exception:
            return False


def ensure_hdfs_directory(symbol):
    """
    Crée le répertoire HDFS pour un symbole s'il n'existe pas.
    
    Args:
        symbol: Symbole de la cryptomonnaie
    
    Returns:
        str: Chemin HDFS du répertoire
    """
    hdfs_path = f"{HDFS_BASE_PATH}/{symbol}"
    
    try:
        # Essayer avec docker exec
        result = subprocess.run(
            ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-mkdir', '-p', hdfs_path],
            capture_output=True,
            timeout=5,
            text=True
        )
        if result.returncode == 0 or 'already exists' in result.stderr.lower():
            return hdfs_path
    except (subprocess.TimeoutExpired, FileNotFoundError, subprocess.SubprocessError):
        pass
    
    # Essayer avec pyarrow
    try:
        import pyarrow.fs as fs
        hdfs = fs.HadoopFileSystem(host='namenode-2', port=9000)
        hdfs.create_dir(hdfs_path, recursive=True)
        return hdfs_path
    except Exception as e:
        print(f"⚠️  Impossible de créer le répertoire HDFS {hdfs_path}: {e}")
        return None
    
    return hdfs_path


def save_to_hdfs(symbol, alerts_data, hdfs_path):
    """
    Sauvegarde les alertes dans HDFS.
    
    Args:
        symbol: Symbole de la cryptomonnaie
        alerts_data: Liste des alertes à sauvegarder
        hdfs_path: Chemin HDFS du répertoire
    
    Returns:
        bool: True si succès, False sinon
    """
    if not alerts_data:
        return False
    
    # Créer le nom de fichier avec timestamp
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"alerts_{timestamp}.json"
    hdfs_file_path = f"{hdfs_path}/{filename}"
    
    # Préparer les données JSON
    json_data = json.dumps(alerts_data, indent=2)
    
    try:
        # Méthode 1: Utiliser un fichier temporaire et docker cp (plus fiable)
        try:
            import tempfile
            with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as tmp_file:
                tmp_file.write(json_data)
                tmp_file_path = tmp_file.name
            
            # Copier le fichier dans le conteneur
            subprocess.run(
                ['docker', 'cp', tmp_file_path, f'namenode-2:/tmp/{filename}'],
                check=True,
                timeout=10,
                capture_output=True
            )
            
            # Déplacer vers HDFS
            result = subprocess.run(
                ['docker', 'exec', 'namenode-2', 'hdfs', 'dfs', '-put', f'/tmp/{filename}', hdfs_file_path],
                capture_output=True,
                timeout=10,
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
                return True
            else:
                print(f"⚠️  Erreur HDFS: {result.stderr}")
        except (subprocess.TimeoutExpired, FileNotFoundError, subprocess.SubprocessError) as e:
            print(f"⚠️  Erreur avec docker exec: {e}")
        except Exception as e:
            print(f"⚠️  Erreur avec fichier temporaire: {e}")
        
        # Méthode 2: Utiliser pyarrow (si disponible)
        try:
            import pyarrow.fs as fs
            host, port = HDFS_NAMENODE.split(':') if ':' in HDFS_NAMENODE else (HDFS_NAMENODE, '9000')
            hdfs = fs.HadoopFileSystem(host=host, port=int(port))
            with hdfs.open_output_stream(hdfs_file_path) as f:
                f.write(json_data.encode('utf-8'))
            return True
        except ImportError:
            pass  # pyarrow non installé
        except Exception as e:
            print(f"⚠️  Erreur avec pyarrow: {e}")
        
        return False
        
    except Exception as e:
        print(f"❌ Erreur lors de la sauvegarde dans HDFS: {e}")
        return False


def is_high_alert(message):
    """
    Vérifie si un message contient une alerte level_1 ou level_2.
    
    Args:
        message: Message décodé depuis Kafka
    
    Returns:
        bool: True si alerte level_1 ou level_2
    """
    try:
        volatility_level = message.get('volatility_alert_level', '')
        price_level = message.get('price_alert_level', '')
        
        return volatility_level in ['level_1', 'level_2'] or price_level in ['level_1', 'level_2']
    except:
        return False


def consume_and_save_to_hdfs(bootstrap_servers, topic_name, batch_size=10, batch_timeout=30, namenode=None):
    """
    Consomme les messages depuis Kafka et sauvegarde les alertes dans HDFS.
    
    Args:
        bootstrap_servers: Serveurs Kafka bootstrap
        topic_name: Nom du topic Kafka
        batch_size: Nombre de messages à accumuler avant sauvegarde
        batch_timeout: Timeout en secondes pour sauvegarder même si batch incomplet
        namenode: Namenode HDFS (optionnel)
    """
    if namenode is None:
        namenode = HDFS_NAMENODE
    
    print(f"🚀 Exercice 7 : Stockage dans HDFS organisé\n")
    
    # Vérifier la connexion HDFS
    print("🔍 Vérification de la connexion à HDFS...")
    if not check_hdfs_connection(namenode):
        print("❌ Impossible de se connecter à HDFS!")
        print(f"   Namenode: {namenode}")
        print("\n💡 Solutions possibles:")
        print("   1. Vérifiez que HDFS est démarré: docker-compose ps")
        print("   2. Vérifiez que le conteneur namenode-2 est en cours d'exécution")
        print("   3. Installez pyarrow: pip install pyarrow")
        sys.exit(1)
    print("✅ Connexion à HDFS établie!\n")
    
    print(f"📊 Configuration:")
    print(f"   Topic Kafka: {topic_name}")
    print(f"   Serveur Kafka: {bootstrap_servers}")
    print(f"   Chemin HDFS: {HDFS_BASE_PATH}/{{symbol}}/alerts.json")
    print(f"   Taille de batch: {batch_size} messages")
    print(f"   Timeout de batch: {batch_timeout} secondes")
    print(f"\n⏳ Démarrage de la consommation... (Ctrl+C pour arrêter)\n")
    print("-" * 60)
    
    # Créer le consommateur Kafka
    try:
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')) if isinstance(m, bytes) else m,
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='hdfs-consumer-group'
        )
    except Exception as e:
        print(f"❌ Erreur lors de la création du consommateur Kafka: {e}")
        sys.exit(1)
    
    # Buffer pour accumuler les alertes par symbole
    alerts_buffer = defaultdict(list)
    last_save_time = {}
    message_count = 0
    alerts_saved = 0
    
    try:
        for message in consumer:
            message_count += 1
            msg_data = message.value
            
            # Si le message est une string, essayer de le parser
            if isinstance(msg_data, str):
                try:
                    msg_data = json.loads(msg_data)
                except json.JSONDecodeError:
                    print(f"⚠️  Impossible de parser le message #{message_count} comme JSON")
                    continue
            
            # Debug: Afficher les premiers messages pour comprendre la structure
            if message_count <= 3:
                print(f"\n🔍 Debug message #{message_count}:")
                print(f"   Type: {type(msg_data)}")
                if isinstance(msg_data, dict):
                    print(f"   Clés: {list(msg_data.keys())}")
                    print(f"   Volatilité: {msg_data.get('volatility_alert_level', 'MISSING')}")
                    print(f"   Prix alerte: {msg_data.get('price_alert_level', 'MISSING')}")
                    print(f"   Prix: {msg_data.get('price', 'MISSING')}")
                    print(f"   Variation: {msg_data.get('price_change_24h', 'MISSING')}")
                else:
                    print(f"   Contenu: {str(msg_data)[:200]}")
            
            # Vérifier si c'est une alerte level_1 ou level_2
            if is_high_alert(msg_data):
                symbol = msg_data.get('symbol', 'UNKNOWN')
                
                # Ajouter au buffer
                alerts_buffer[symbol].append(msg_data)
                
                print(f"\n📥 Alerte détectée [{symbol}]")
                print(f"   Volatilité: {msg_data.get('volatility_alert_level', 'N/A')}")
                print(f"   Alerte prix: {msg_data.get('price_alert_level', 'N/A')}")
                print(f"   Prix: ${msg_data.get('price', 0):,.2f}")
                print(f"   Variation: {msg_data.get('price_change_24h', 0):+.2f}%")
                
                # Vérifier si on doit sauvegarder (batch complet ou timeout)
                should_save = False
                current_time = datetime.utcnow()
                
                if len(alerts_buffer[symbol]) >= batch_size:
                    should_save = True
                    print(f"   💾 Batch complet ({len(alerts_buffer[symbol])} alertes)")
                elif symbol in last_save_time:
                    time_since_last_save = (current_time - last_save_time[symbol]).total_seconds()
                    if time_since_last_save >= batch_timeout:
                        should_save = True
                        print(f"   💾 Timeout atteint ({time_since_last_save:.0f}s)")
                else:
                    # Première alerte pour ce symbole
                    last_save_time[symbol] = current_time
                
                if should_save:
                    # Créer le répertoire HDFS si nécessaire
                    hdfs_path = ensure_hdfs_directory(symbol)
                    
                    if hdfs_path:
                        # Sauvegarder dans HDFS
                        if save_to_hdfs(symbol, alerts_buffer[symbol], hdfs_path):
                            alerts_saved += len(alerts_buffer[symbol])
                            print(f"   ✅ {len(alerts_buffer[symbol])} alertes sauvegardées dans HDFS")
                            print(f"   📁 Chemin: {hdfs_path}/alerts_*.json")
                            alerts_buffer[symbol] = []  # Vider le buffer
                            last_save_time[symbol] = current_time
                        else:
                            print(f"   ❌ Échec de la sauvegarde dans HDFS")
                    else:
                        print(f"   ⚠️  Impossible de créer le répertoire HDFS")
                
                print("-" * 60)
            else:
                # Message sans alerte élevée, on l'ignore
                # Debug: Afficher pourquoi ce n'est pas une alerte (pour les premiers messages)
                if message_count <= 5 and isinstance(msg_data, dict):
                    vol_level = msg_data.get('volatility_alert_level', 'MISSING')
                    price_level = msg_data.get('price_alert_level', 'MISSING')
                    print(f"   ⚠️  Message #{message_count} ignoré: volatilité={vol_level}, prix={price_level}")
                
                if message_count % 10 == 0:
                    print(f"📊 Messages traités: {message_count} (alertes sauvegardées: {alerts_saved})")
    
    except KeyboardInterrupt:
        print(f"\n\n🛑 Arrêt demandé...")
        
        # Sauvegarder les buffers restants
        print("💾 Sauvegarde des alertes restantes...")
        for symbol, alerts in alerts_buffer.items():
            if alerts:
                hdfs_path = ensure_hdfs_directory(symbol)
                if hdfs_path and save_to_hdfs(symbol, alerts, hdfs_path):
                    alerts_saved += len(alerts)
                    print(f"   ✅ {len(alerts)} alertes de {symbol} sauvegardées")
        
        print(f"\n📊 Statistiques finales:")
        print(f"   Messages traités: {message_count}")
        print(f"   Alertes sauvegardées: {alerts_saved}")
        print(f"✅ Arrêt du consommateur...")
    
    except Exception as e:
        print(f"❌ Erreur inattendue: {e}")
        import traceback
        traceback.print_exc()
    finally:
        consumer.close()


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Consommateur Kafka qui sauvegarde les alertes dans HDFS (Exercice 7)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  python hdfs_consumer.py
  python hdfs_consumer.py --bootstrap-servers localhost:9092
  python hdfs_consumer.py --batch-size 5 --batch-timeout 60
        """
    )
    
    parser.add_argument(
        '--bootstrap-servers',
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help=f'Serveurs Kafka bootstrap (défaut: {KAFKA_BOOTSTRAP_SERVERS})'
    )
    
    parser.add_argument(
        '--topic',
        type=str,
        default=INPUT_TOPIC,
        help=f'Topic Kafka d\'entrée (défaut: {INPUT_TOPIC})'
    )
    
    parser.add_argument(
        '--batch-size',
        type=int,
        default=10,
        help='Nombre de messages à accumuler avant sauvegarde (défaut: 10)'
    )
    
    parser.add_argument(
        '--batch-timeout',
        type=int,
        default=30,
        help='Timeout en secondes pour sauvegarder même si batch incomplet (défaut: 30)'
    )
    
    parser.add_argument(
        '--hdfs-namenode',
        type=str,
        default=HDFS_NAMENODE,
        help=f'Namenode HDFS (défaut: {HDFS_NAMENODE})'
    )
    
    args = parser.parse_args()
    
    consume_and_save_to_hdfs(
        args.bootstrap_servers,
        args.topic,
        args.batch_size,
        args.batch_timeout,
        args.hdfs_namenode
    )


if __name__ == "__main__":
    main()
