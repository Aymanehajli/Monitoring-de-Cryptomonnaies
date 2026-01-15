#!/usr/bin/env python3
"""
Exercice 2 : Écriture d'un consommateur Kafka
Ce script lit les messages depuis un topic Kafka passé en argument et les affiche en temps réel.
"""

from kafka import KafkaConsumer
from kafka.errors import KafkaError
import json
import sys
import argparse
import signal

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'


def create_consumer(topic_name, bootstrap_servers, group_id=None, from_beginning=False):
    """Crée un consommateur Kafka pour le topic spécifié."""
    try:
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest' if from_beginning else 'latest',
            enable_auto_commit=True,
            group_id=group_id if group_id else f'consumer-group-{topic_name}'
            # Pas de timeout pour attendre indéfiniment les messages
        )
        return consumer
    except Exception as e:
        print(f"❌ Erreur lors de la création du consommateur: {e}")
        sys.exit(1)


def consume_messages(topic_name, bootstrap_servers, group_id=None, from_beginning=False):
    """Consomme et affiche les messages du topic en temps réel."""
    print(f"🚀 Exercice 2 : Consommateur Kafka\n")
    print(f"📡 Connexion au topic: {topic_name}")
    print(f"   Serveur: {bootstrap_servers}")
    if group_id:
        print(f"   Groupe: {group_id}")
    if from_beginning:
        print(f"   Mode: Depuis le début (from-beginning)")
    else:
        print(f"   Mode: Nouveaux messages uniquement")
    print(f"\n⏳ En attente de messages... (Ctrl+C pour arrêter)\n")
    print("-" * 60)
    
    consumer = None
    message_count = 0
    
    def signal_handler(sig, frame):
        """Gère l'interruption Ctrl+C."""
        print(f"\n\n📊 Statistiques:")
        print(f"   Messages reçus: {message_count}")
        print(f"✅ Arrêt du consommateur...")
        if consumer:
            consumer.close()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    
    try:
        consumer = create_consumer(topic_name, bootstrap_servers, group_id, from_beginning)
        
        # Boucle infinie pour consommer les messages (sans timeout)
        for message in consumer:
            message_count += 1
            print(f"\n📨 Message #{message_count}")
            print(f"   Topic: {message.topic}")
            print(f"   Partition: {message.partition}")
            print(f"   Offset: {message.offset}")
            if hasattr(message, 'timestamp') and message.timestamp:
                print(f"   Timestamp: {message.timestamp}")
            print(f"   Contenu:")
            
            # Afficher le message formaté
            if isinstance(message.value, dict):
                print(json.dumps(message.value, indent=6, ensure_ascii=False))
            else:
                print(f"      {message.value}")
            print("-" * 60)
            
    except KeyboardInterrupt:
        signal_handler(None, None)
    except KafkaError as e:
        print(f"❌ Erreur Kafka: {e}")
        sys.exit(1)
    except StopIteration:
        # Le consommateur s'est arrêté (normalement ne devrait pas arriver sans timeout)
        print("\n⚠️  Le consommateur s'est arrêté (aucun message disponible)")
        signal_handler(None, None)
    except Exception as e:
        print(f"❌ Erreur inattendue: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
    finally:
        if consumer:
            consumer.close()


def main():
    """Fonction principale."""
    parser = argparse.ArgumentParser(
        description='Consommateur Kafka - Lit les messages depuis un topic',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Exemples:
  python consumer_simple.py crypto_stream
  python consumer_simple.py crypto_stream --from-beginning
  python consumer_simple.py crypto_stream --group-id my-consumer-group
        """
    )
    
    parser.add_argument(
        'topic',
        help='Nom du topic Kafka à consommer'
    )
    
    parser.add_argument(
        '--group-id',
        type=str,
        default=None,
        help='ID du groupe de consommateurs (par défaut: auto-généré)'
    )
    
    parser.add_argument(
        '--from-beginning',
        action='store_true',
        help='Lire les messages depuis le début du topic'
    )
    
    parser.add_argument(
        '--bootstrap-servers',
        type=str,
        default=KAFKA_BOOTSTRAP_SERVERS,
        help=f'Serveurs Kafka bootstrap (défaut: {KAFKA_BOOTSTRAP_SERVERS})'
    )
    
    args = parser.parse_args()
    
    consume_messages(args.topic, args.bootstrap_servers, args.group_id, args.from_beginning)


if __name__ == "__main__":
    main()
