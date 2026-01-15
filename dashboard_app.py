#!/usr/bin/env python3
"""
Exercice 13 Frontend : Dashboard global de visualisation crypto
Backend Flask API pour servir les données depuis Kafka et HDFS.
"""

from flask import Flask, render_template, jsonify, request
from flask_cors import CORS
from kafka import KafkaConsumer, KafkaProducer
import json
import subprocess
import os
from datetime import datetime, timedelta
import threading
import time
from collections import deque

app = Flask(__name__)
CORS(app)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
HDFS_NAMENODE = 'namenode-2'
HDFS_BASE_PATH = '/hdfs-data/crypto'

# Cache pour les données temps réel
realtime_cache = {
    'prices': deque(maxlen=100),
    'volumes': deque(maxlen=100),
    'alerts': deque(maxlen=50),
    'anomalies': deque(maxlen=50)
}

# Thread pour consommer Kafka en arrière-plan
kafka_thread = None
kafka_running = False


def read_hdfs_file(hdfs_path):
    """Lit un fichier depuis HDFS."""
    try:
        result = subprocess.run(
            ['docker', 'exec', HDFS_NAMENODE, 'hdfs', 'dfs', '-cat', hdfs_path],
            capture_output=True,
            timeout=10,
            text=True
        )
        if result.returncode == 0:
            return result.stdout
        return None
    except Exception as e:
        print(f"Erreur lecture HDFS {hdfs_path}: {e}")
        return None


def list_hdfs_files(hdfs_dir):
    """Liste les fichiers dans un répertoire HDFS."""
    try:
        result = subprocess.run(
            ['docker', 'exec', HDFS_NAMENODE, 'hdfs', 'dfs', '-ls', hdfs_dir],
            capture_output=True,
            timeout=10,
            text=True
        )
        if result.returncode == 0:
            files = []
            for line in result.stdout.split('\n'):
                if line.strip() and not line.startswith('Found'):
                    parts = line.split()
                    if len(parts) >= 8:
                        files.append(parts[-1])
            return files
        return []
    except Exception as e:
        print(f"Erreur liste HDFS {hdfs_dir}: {e}")
        return []


def load_json_from_hdfs(hdfs_path):
    """Charge un fichier JSON depuis HDFS."""
    content = read_hdfs_file(hdfs_path)
    if content:
        try:
            # Gérer les fichiers JSON multi-lignes
            lines = content.strip().split('\n')
            data = []
            for line in lines:
                if line.strip():
                    data.append(json.loads(line))
            return data if len(data) > 1 else (data[0] if data else None)
        except json.JSONDecodeError:
            # Essayer de parser comme un seul objet JSON
            try:
                return json.loads(content)
            except:
                return None
    return None


def consume_kafka_realtime():
    """Consomme les données Kafka en temps réel et met à jour le cache."""
    global kafka_running
    kafka_running = True
    
    try:
        # Consumer pour crypto_transformed
        consumer_transformed = KafkaConsumer(
            'crypto_transformed',
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            consumer_timeout_ms=1000,
            auto_offset_reset='latest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Consumer pour crypto_anomalies
        consumer_anomalies = KafkaConsumer(
            'crypto_anomalies',
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            consumer_timeout_ms=1000,
            auto_offset_reset='latest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        while kafka_running:
            # Lire crypto_transformed
            for message in consumer_transformed:
                data = message.value
                timestamp = datetime.now().isoformat()
                
                price = data.get('price', 0)
                volume = data.get('volume_24h', data.get('volume', 0))
                change_24h = data.get('price_change_24h', data.get('price_change_24h', 0))
                
                realtime_cache['prices'].append({
                    'symbol': data.get('symbol', 'N/A'),
                    'price': price,
                    'volume': volume,
                    'change_24h': change_24h,
                    'timestamp': timestamp,
                    'volatility_alert': data.get('volatility_alert_level', 'level_0'),
                    'price_alert': data.get('price_alert_level', 'level_0')
                })
                
                # Ajouter aussi aux volumes pour le graphique séparé
                realtime_cache['volumes'].append({
                    'symbol': data.get('symbol', 'N/A'),
                    'volume': volume,
                    'timestamp': timestamp
                })
                
                # Ajouter aux alertes si level_1 ou level_2
                if data.get('volatility_alert_level') in ['level_1', 'level_2']:
                    realtime_cache['alerts'].append({
                        'type': 'volatility',
                        'symbol': data.get('symbol', 'N/A'),
                        'level': data.get('volatility_alert_level', 'level_0'),
                        'change': data.get('price_change_24h', 0),
                        'timestamp': timestamp
                    })
                
                if data.get('price_alert_level') in ['level_1', 'level_2']:
                    realtime_cache['alerts'].append({
                        'type': 'price',
                        'symbol': data.get('symbol', 'N/A'),
                        'level': data.get('price_alert_level', 'level_0'),
                        'change': data.get('price_change_24h', 0),
                        'timestamp': timestamp
                    })
            
            # Lire crypto_anomalies
            for message in consumer_anomalies:
                data = message.value
                realtime_cache['anomalies'].append({
                    'symbol': data.get('symbol', 'N/A'),
                    'type': data.get('anomaly_type', 'unknown'),
                    'variable': data.get('variable', 'unknown'),
                    'observed': data.get('observed_value', 0),
                    'expected': data.get('expected_value', 0),
                    'deviation': data.get('deviation_percent', 0),
                    'timestamp': data.get('event_time', datetime.now().isoformat())
                })
            
            time.sleep(0.1)  # Petite pause pour éviter la surcharge
            
    except Exception as e:
        print(f"Erreur consommation Kafka: {e}")
    finally:
        consumer_transformed.close()
        consumer_anomalies.close()


@app.route('/')
def index():
    """Page principale du dashboard."""
    return render_template('dashboard.html')


# ========== API Endpoints ==========

@app.route('/api/realtime/prices')
def get_realtime_prices():
    """Retourne les prix en temps réel."""
    return jsonify(list(realtime_cache['prices']))


@app.route('/api/realtime/volumes')
def get_realtime_volumes():
    """Retourne les volumes en temps réel."""
    return jsonify(list(realtime_cache['volumes']))


@app.route('/api/realtime/alerts')
def get_realtime_alerts():
    """Retourne les alertes en temps réel."""
    return jsonify(list(realtime_cache['alerts']))


@app.route('/api/realtime/anomalies')
def get_realtime_anomalies():
    """Retourne les anomalies en temps réel."""
    return jsonify(list(realtime_cache['anomalies']))


@app.route('/api/historical/prices')
def get_historical_prices():
    """Retourne les prix historiques depuis HDFS."""
    symbol = request.args.get('symbol', 'BTC')
    hdfs_path = f"{HDFS_BASE_PATH}/{symbol}/price_history_raw"
    
    files = list_hdfs_files(hdfs_path)
    all_data = []
    
    for file_path in files[:5]:  # Limiter à 5 fichiers pour performance
        data = load_json_from_hdfs(file_path)
        if data:
            if isinstance(data, list):
                all_data.extend(data)
            else:
                all_data.append(data)
    
    # Trier par timestamp
    all_data.sort(key=lambda x: x.get('open_time', 0))
    
    return jsonify(all_data[:1000])  # Limiter à 1000 points


@app.route('/api/profiles/volatility')
def get_volatility_profiles():
    """Retourne les profils de volatilité depuis HDFS."""
    symbol = request.args.get('symbol', 'BTC')
    hdfs_path = f"{HDFS_BASE_PATH}/{symbol}/volatility_profile_enriched"
    
    files = list_hdfs_files(hdfs_path)
    all_profiles = []
    
    for file_path in files:
        if file_path.endswith('.json'):
            data = load_json_from_hdfs(file_path)
            if data:
                if isinstance(data, list):
                    all_profiles.extend(data)
                else:
                    all_profiles.append(data)
    
    # Trier par année et mois
    all_profiles.sort(key=lambda x: (x.get('year', 0), x.get('month', 0)))
    
    return jsonify(all_profiles)


@app.route('/api/anomalies/historical')
def get_historical_anomalies():
    """Retourne les anomalies historiques depuis HDFS."""
    symbol = request.args.get('symbol', 'BTC')
    year = request.args.get('year', '2025')
    month = request.args.get('month', '1')
    
    hdfs_path = f"{HDFS_BASE_PATH}/{symbol}/anomalies/{year}/{month}"
    
    files = list_hdfs_files(hdfs_path)
    all_anomalies = []
    
    for file_path in files:
        if file_path.endswith('.json'):
            data = load_json_from_hdfs(file_path)
            if data:
                if isinstance(data, list):
                    all_anomalies.extend(data)
                else:
                    all_anomalies.append(data)
    
    return jsonify(all_anomalies)


@app.route('/api/records')
def get_records():
    """Retourne les records depuis HDFS."""
    symbol = request.args.get('symbol', 'BTC')
    hdfs_path = f"{HDFS_BASE_PATH}/{symbol}/price_records"
    
    files = list_hdfs_files(hdfs_path)
    records = None
    
    for file_path in files:
        if file_path.endswith('.json'):
            data = load_json_from_hdfs(file_path)
            if data:
                records = data if isinstance(data, dict) else (data[0] if isinstance(data, list) else None)
                break
    
    # Transformer la structure imbriquée en structure plate pour le frontend
    if records and isinstance(records, dict):
        flat_records = {
            'symbol': records.get('symbol', symbol),
            'period_start': records.get('period_start', 'N/A'),
            'period_end': records.get('period_end', 'N/A'),
            'total_records': records.get('total_records', 0)
        }
        
        # Highest price
        if 'highest_price' in records and isinstance(records['highest_price'], dict):
            flat_records['highest_price'] = records['highest_price'].get('price', 0)
            flat_records['highest_price_date'] = records['highest_price'].get('date', 'N/A')
        else:
            flat_records['highest_price'] = 0
            flat_records['highest_price_date'] = 'N/A'
        
        # Lowest price
        if 'lowest_price' in records and isinstance(records['lowest_price'], dict):
            flat_records['lowest_price'] = records['lowest_price'].get('price', 0)
            flat_records['lowest_price_date'] = records['lowest_price'].get('date', 'N/A')
        else:
            flat_records['lowest_price'] = 0
            flat_records['lowest_price_date'] = 'N/A'
        
        # Highest volume
        if 'highest_volume' in records and isinstance(records['highest_volume'], dict):
            flat_records['highest_volume'] = records['highest_volume'].get('volume', 0)
            flat_records['highest_volume_date'] = records['highest_volume'].get('date', 'N/A')
        else:
            flat_records['highest_volume'] = 0
            flat_records['highest_volume_date'] = 'N/A'
        
        # Biggest gain
        if 'biggest_gain_24h' in records and isinstance(records['biggest_gain_24h'], dict):
            flat_records['biggest_gain'] = records['biggest_gain_24h'].get('gain_percent', 0)
            flat_records['biggest_gain_date'] = records['biggest_gain_24h'].get('date', 'N/A')
        else:
            flat_records['biggest_gain'] = 0
            flat_records['biggest_gain_date'] = 'N/A'
        
        # Biggest loss
        if 'biggest_loss_24h' in records and isinstance(records['biggest_loss_24h'], dict):
            flat_records['biggest_loss'] = abs(records['biggest_loss_24h'].get('loss_percent', 0))
            flat_records['biggest_loss_date'] = records['biggest_loss_24h'].get('date', 'N/A')
        else:
            flat_records['biggest_loss'] = 0
            flat_records['biggest_loss_date'] = 'N/A'
        
        return jsonify(flat_records)
    
    return jsonify({})


@app.route('/api/symbols')
def get_symbols():
    """Retourne la liste des symboles disponibles dans HDFS."""
    try:
        result = subprocess.run(
            ['docker', 'exec', HDFS_NAMENODE, 'hdfs', 'dfs', '-ls', HDFS_BASE_PATH],
            capture_output=True,
            timeout=10,
            text=True
        )
        
        symbols = []
        if result.returncode == 0:
            for line in result.stdout.split('\n'):
                if line.strip() and not line.startswith('Found'):
                    parts = line.split()
                    if len(parts) >= 8:
                        path = parts[-1]
                        if path.startswith(HDFS_BASE_PATH + '/'):
                            symbol = path.split('/')[-1]
                            symbols.append(symbol)
        
        return jsonify(symbols)
    except Exception as e:
        return jsonify(['BTC', 'ETH', 'SOL', 'BNB']), 500


@app.route('/api/aggregates')
def get_aggregates():
    """Retourne les agrégats depuis Kafka (si disponible)."""
    # Cette fonction pourrait consommer crypto_aggregates
    # Pour l'instant, retourner des données vides
    return jsonify([])


if __name__ == '__main__':
    # Démarrer le thread Kafka
    kafka_thread = threading.Thread(target=consume_kafka_realtime, daemon=True)
    kafka_thread.start()
    
    print("🚀 Dashboard démarré sur http://localhost:5001")
    print("📊 Accédez au dashboard dans votre navigateur")
    
    app.run(host='0.0.0.0', port=5001, debug=True)
