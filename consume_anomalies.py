#!/usr/bin/env python3
"""
Script simple pour consommer et afficher les anomalies depuis Kafka.
"""

from kafka import KafkaConsumer
import json
import sys

def consume_anomalies(bootstrap_servers='localhost:9092', topic='crypto_anomalies', max_messages=10):
    """Consomme les anomalies depuis Kafka."""
    try:
        print(f"🔍 Consommation des anomalies depuis Kafka...")
        print(f"   Topic: {topic}")
        print(f"   Bootstrap servers: {bootstrap_servers}")
        print(f"   Max messages: {max_messages}\n")
        
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            consumer_timeout_ms=5000,  # Timeout de 5 secondes
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        count = 0
        for message in consumer:
            anomaly = message.value
            count += 1
            
            print(f"📊 Anomalie #{count}:")
            print(f"   Symbol: {anomaly.get('symbol', 'N/A')}")
            print(f"   Event time: {anomaly.get('event_time', 'N/A')}")
            print(f"   Type: {anomaly.get('anomaly_type', 'N/A')}")
            print(f"   Variable: {anomaly.get('variable', 'N/A')}")
            print(f"   Observed: {anomaly.get('observed_value', 'N/A')}")
            print(f"   Expected: {anomaly.get('expected_value', 'N/A')}")
            print(f"   Deviation: {anomaly.get('deviation_percent', 'N/A'):.2f}%")
            print("-" * 60)
            
            if count >= max_messages:
                break
        
        if count == 0:
            print("⚠️  Aucune anomalie trouvée dans le topic.")
            print("   Cela peut signifier :")
            print("   - Le streaming vient de démarrer et aucune anomalie n'a encore été détectée")
            print("   - Aucune anomalie ne correspond aux seuils définis")
            print("   - Le topic est vide")
        else:
            print(f"\n✅ {count} anomalie(s) trouvée(s)")
        
        consumer.close()
        
    except Exception as e:
        print(f"❌ Erreur lors de la consommation: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    return True


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Consommer les anomalies depuis Kafka')
    parser.add_argument('--bootstrap-servers', default='localhost:9092', help='Serveurs Kafka bootstrap')
    parser.add_argument('--topic', default='crypto_anomalies', help='Topic Kafka')
    parser.add_argument('--max-messages', type=int, default=10, help='Nombre maximum de messages à consommer')
    
    args = parser.parse_args()
    
    consume_anomalies(args.bootstrap_servers, args.topic, args.max_messages)
