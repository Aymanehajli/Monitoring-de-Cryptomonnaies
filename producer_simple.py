#!/usr/bin/env python3
"""
Exercice 1 : Mise en place de Kafka et d'un producteur simple
Ce script crée un topic Kafka et envoie un message statique.
"""

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, KafkaError, NodeNotReadyError
import json
import sys
import socket

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_NAME = 'crypto_stream'


def check_kafka_connection():
    """Vérifie si Kafka est accessible."""
    try:
        host, port = KAFKA_BOOTSTRAP_SERVERS.split(':')
        port = int(port)
        
        # Vérifier la connexion TCP
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2)
        result = sock.connect_ex((host, port))
        sock.close()
        
        if result != 0:
            return False
        
        # Vérifier avec KafkaAdminClient
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='crypto_connection_check',
            request_timeout_ms=3000
        )
        admin_client.list_topics()
        admin_client.close()
        return True
        
    except Exception as e:
        return False


def create_topic():
    """Crée le topic Kafka s'il n'existe pas déjà."""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='crypto_admin'
        )
        
        topic = NewTopic(
            name=TOPIC_NAME,
            num_partitions=1,
            replication_factor=1
        )
        
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"✅ Topic '{TOPIC_NAME}' créé avec succès!")
        
    except TopicAlreadyExistsError:
        print(f"ℹ️  Le topic '{TOPIC_NAME}' existe déjà.")
    except (NodeNotReadyError, KafkaError) as e:
        print(f"❌ Erreur de connexion à Kafka: {e}")
        print("\n💡 Solutions possibles:")
        print("   1. Vérifiez que Kafka est démarré")
        print("   2. Vérifiez que le serveur Kafka écoute sur localhost:9092")
        print("   3. Si Kafka est dans Docker, vérifiez que le conteneur est en cours d'exécution")
        print("\n   Pour démarrer Kafka localement:")
        print("   - Avec Docker: docker-compose up -d")
        print("   - Localement: kafka-server-start.sh config/server.properties")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Erreur lors de la création du topic: {e}")
        print(f"   Type d'erreur: {type(e).__name__}")
        sys.exit(1)
    finally:
        if 'admin_client' in locals():
            admin_client.close()


def send_message():
    """Envoie un message statique au topic Kafka."""
    try:
        # Créer le producteur Kafka
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Message statique
        message = {"msg": "Hello Kafka Crypto"}
        
        # Envoyer le message
        future = producer.send(TOPIC_NAME, value=message)
        
        # Attendre la confirmation
        record_metadata = future.get(timeout=10)
        
        print(f"✅ Message envoyé avec succès!")
        print(f"   Topic: {record_metadata.topic}")
        print(f"   Partition: {record_metadata.partition}")
        print(f"   Offset: {record_metadata.offset}")
        print(f"   Message: {json.dumps(message, indent=2)}")
        
        producer.flush()
        producer.close()
        
    except Exception as e:
        print(f"❌ Erreur lors de l'envoi du message: {e}")
        sys.exit(1)


if __name__ == "__main__":
    print("🚀 Exercice 1 : Mise en place de Kafka et d'un producteur simple\n")
    
    # Vérifier la connexion Kafka
    print("🔍 Vérification de la connexion à Kafka...")
    if not check_kafka_connection():
        print("❌ Impossible de se connecter à Kafka!")
        print(f"   Serveur: {KAFKA_BOOTSTRAP_SERVERS}")
        print("\n💡 Solutions possibles:")
        print("   1. Vérifiez que Kafka est démarré")
        print("   2. Vérifiez que le serveur Kafka écoute sur localhost:9092")
        print("   3. Si Kafka est dans Docker, vérifiez que le conteneur est en cours d'exécution")
        print("\n   Pour démarrer Kafka localement:")
        print("   - Avec Docker: docker-compose up -d")
        print("   - Localement: kafka-server-start.sh config/server.properties")
        sys.exit(1)
    print("✅ Connexion à Kafka établie!\n")
    
    # Étape 1 : Créer le topic
    print("📝 Étape 1 : Création du topic Kafka...")
    create_topic()
    
    # Étape 2 : Envoyer le message
    print("\n📤 Étape 2 : Envoi du message statique...")
    send_message()
    
    print("\n✨ Exercice 1 terminé avec succès!")
