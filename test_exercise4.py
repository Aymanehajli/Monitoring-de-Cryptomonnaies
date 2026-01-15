#!/usr/bin/env python3
"""
Script de test pour l'Exercice 4
Teste le flux complet : producteur -> Kafka -> Spark -> Kafka transformé -> consommateur
"""

from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import json
import time
import sys

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
INPUT_TOPIC = 'crypto_stream'
OUTPUT_TOPIC = 'crypto_transformed'


def create_topics():
    """Crée les topics nécessaires."""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='test_admin'
        )
        
        topics = [
            NewTopic(name=INPUT_TOPIC, num_partitions=1, replication_factor=1),
            NewTopic(name=OUTPUT_TOPIC, num_partitions=1, replication_factor=1)
        ]
        
        admin_client.create_topics(new_topics=topics, validate_only=False)
        print(f"✅ Topics créés: {INPUT_TOPIC}, {OUTPUT_TOPIC}")
    except TopicAlreadyExistsError:
        print(f"ℹ️  Les topics existent déjà")
    except Exception as e:
        print(f"⚠️  Erreur lors de la création des topics: {e}")
    finally:
        if 'admin_client' in locals():
            admin_client.close()


def send_test_messages():
    """Envoie des messages de test avec différentes variations."""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    test_messages = [
        {
            "symbol": "BTC",
            "price": 45000.0,
            "volume_24h": 1000000.0,
            "price_change_24h_percent": 1.5,  # level_0 pour prix, level_0 pour volatilité
            "timestamp": "2025-01-13T15:00:00Z",
            "raw_data": {
                "high_24h": 46000.0,
                "low_24h": 44000.0,
                "open_24h": 44500.0,
                "close_24h": 45000.0,
                "quote_volume_24h": 50000000.0
            }
        },
        {
            "symbol": "ETH",
            "price": 3000.0,
            "volume_24h": 500000.0,
            "price_change_24h_percent": 3.5,  # level_1 pour prix, level_0 pour volatilité
            "timestamp": "2025-01-13T15:01:00Z",
            "raw_data": {
                "high_24h": 3100.0,
                "low_24h": 2900.0,
                "open_24h": 2950.0,
                "close_24h": 3000.0,
                "quote_volume_24h": 25000000.0
            }
        },
        {
            "symbol": "BNB",
            "price": 400.0,
            "volume_24h": 200000.0,
            "price_change_24h_percent": 7.5,  # level_2 pour prix, level_1 pour volatilité
            "timestamp": "2025-01-13T15:02:00Z",
            "raw_data": {
                "high_24h": 420.0,
                "low_24h": 380.0,
                "open_24h": 390.0,
                "close_24h": 400.0,
                "quote_volume_24h": 10000000.0
            }
        },
        {
            "symbol": "SOL",
            "price": 100.0,
            "volume_24h": 300000.0,
            "price_change_24h_percent": 18.5,  # level_2 pour prix, level_2 pour volatilité
            "timestamp": "2025-01-13T15:03:00Z",
            "raw_data": {
                "high_24h": 120.0,
                "low_24h": 85.0,
                "open_24h": 90.0,
                "close_24h": 100.0,
                "quote_volume_24h": 15000000.0
            }
        }
    ]
    
    print(f"\n📤 Envoi de {len(test_messages)} messages de test...")
    for i, message in enumerate(test_messages, 1):
        future = producer.send(INPUT_TOPIC, value=message)
        record_metadata = future.get(timeout=10)
        print(f"   Message {i} envoyé: {message['symbol']} - Variation: {message['price_change_24h_percent']}%")
        print(f"      → Prix alert: {get_price_level(message['price_change_24h_percent'])}, "
              f"Volatility alert: {get_volatility_level(message['price_change_24h_percent'])}")
    
    producer.flush()
    producer.close()
    print("✅ Tous les messages ont été envoyés\n")


def get_price_level(change):
    """Calcule le niveau d'alerte de prix."""
    abs_change = abs(change)
    if abs_change < 2:
        return "level_0"
    elif abs_change < 5:
        return "level_1"
    else:
        return "level_2"


def get_volatility_level(change):
    """Calcule le niveau d'alerte de volatilité."""
    abs_change = abs(change)
    if abs_change < 5:
        return "level_0"
    elif abs_change < 15:
        return "level_1"
    else:
        return "level_2"


def consume_transformed_messages(timeout=30):
    """Consomme les messages transformés et vérifie leur format."""
    consumer = KafkaConsumer(
        OUTPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        consumer_timeout_ms=timeout * 1000
    )
    
    print(f"📥 Lecture des messages transformés depuis {OUTPUT_TOPIC}...\n")
    messages_received = []
    
    try:
        for message in consumer:
            msg_data = message.value
            messages_received.append(msg_data)
            
            print(f"📨 Message reçu:")
            print(f"   Symbole: {msg_data.get('symbol')}")
            print(f"   Prix: ${msg_data.get('price'):,.2f}")
            print(f"   Volume 24h: {msg_data.get('volume_24h'):,.2f}")
            print(f"   Variation 24h: {msg_data.get('price_change_24h'):+.2f}%")
            print(f"   Event time: {msg_data.get('event_time')}")
            print(f"   Volatility alert: {msg_data.get('volatility_alert_level')}")
            print(f"   Price alert: {msg_data.get('price_alert_level')}")
            print("-" * 60)
            
    except Exception as e:
        print(f"⚠️  Erreur lors de la consommation: {e}")
    finally:
        consumer.close()
    
    return messages_received


def validate_messages(messages):
    """Valide que les messages transformés contiennent tous les champs requis."""
    print(f"\n🔍 Validation des messages transformés...\n")
    
    required_fields = ['symbol', 'price', 'volume_24h', 'price_change_24h', 
                      'event_time', 'volatility_alert_level', 'price_alert_level']
    
    all_valid = True
    for i, msg in enumerate(messages, 1):
        print(f"Message {i}:")
        missing_fields = []
        for field in required_fields:
            if field not in msg:
                missing_fields.append(field)
                all_valid = False
            else:
                print(f"   ✅ {field}: {msg[field]}")
        
        if missing_fields:
            print(f"   ❌ Champs manquants: {missing_fields}")
        print()
    
    return all_valid


def main():
    """Fonction principale de test."""
    print("🧪 Test de l'Exercice 4 : Transformation des données et détection d'alertes\n")
    print("=" * 60)
    
    # Étape 1 : Créer les topics
    print("\n📝 Étape 1 : Création des topics Kafka...")
    create_topics()
    time.sleep(2)
    
    # Étape 2 : Envoyer des messages de test
    print("\n📤 Étape 2 : Envoi de messages de test...")
    send_test_messages()
    time.sleep(2)
    
    # Étape 3 : Instructions pour lancer Spark
    print("\n⚡ Étape 3 : Lancement de Spark Transform")
    print("   Dans un autre terminal, lancez:")
    print("   ./run_spark_docker.sh")
    print("\n   OU")
    print("   docker exec -it pyspark-notebook-2 bash -c 'cd /home/jovyan/work && \\")
    print("     spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\")
    print("     --master local[*] spark_transform.py --bootstrap-servers kafka-2:9092'")
    print("\n   Attendez que Spark démarre, puis appuyez sur Entrée ici pour continuer...")
    input()
    
    # Étape 4 : Consommer les messages transformés
    print("\n📥 Étape 4 : Lecture des messages transformés...")
    time.sleep(5)  # Attendre que Spark traite les messages
    messages = consume_transformed_messages(timeout=20)
    
    # Étape 5 : Valider les messages
    if messages:
        print(f"\n✅ {len(messages)} message(s) transformé(s) reçu(s)")
        is_valid = validate_messages(messages)
        
        if is_valid:
            print("\n✅✅✅ TOUS LES TESTS SONT PASSÉS! ✅✅✅")
            print("\nLes messages transformés contiennent tous les champs requis:")
            print("  - symbol")
            print("  - price")
            print("  - volume_24h")
            print("  - price_change_24h")
            print("  - event_time")
            print("  - volatility_alert_level")
            print("  - price_alert_level")
        else:
            print("\n❌ Certains messages ne contiennent pas tous les champs requis")
            sys.exit(1)
    else:
        print("\n⚠️  Aucun message transformé reçu")
        print("   Vérifiez que Spark est en cours d'exécution et traite les messages")
        sys.exit(1)


if __name__ == "__main__":
    main()
