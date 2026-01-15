#!/bin/bash

# Script de test complet pour l'Exercice 4
# Ce script teste le flux complet : producteur -> Spark -> consommateur

set -e

echo "🧪 Test complet du flux Exercice 4"
echo "===================================="
echo ""

# Couleurs
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Vérifier que Kafka est accessible
echo "1️⃣  Vérification de Kafka..."
if python3 -c "from kafka import KafkaAdminClient; c = KafkaAdminClient(bootstrap_servers='localhost:9092', request_timeout_ms=3000); c.list_topics(); c.close()" 2>/dev/null; then
    echo -e "${GREEN}✅ Kafka est accessible${NC}"
else
    echo -e "${RED}❌ Kafka n'est pas accessible. Démarrez Kafka avec: docker-compose up -d${NC}"
    exit 1
fi

# Vérifier que les conteneurs Docker sont en cours d'exécution
echo ""
echo "2️⃣  Vérification des conteneurs Docker..."
if docker ps --format '{{.Names}}' | grep -q "pyspark-notebook-2"; then
    echo -e "${GREEN}✅ Conteneur pyspark-notebook-2 est en cours d'exécution${NC}"
else
    echo -e "${RED}❌ Conteneur pyspark-notebook-2 n'est pas en cours d'exécution${NC}"
    exit 1
fi

# Supprimer le checkpoint si nécessaire
echo ""
echo "3️⃣  Nettoyage du checkpoint..."
if docker exec pyspark-notebook-2 test -d /tmp/spark-checkpoint-crypto_transformed 2>/dev/null; then
    echo -e "${YELLOW}⚠️  Checkpoint existant détecté. Suppression...${NC}"
    docker exec pyspark-notebook-2 rm -rf /tmp/spark-checkpoint-crypto_transformed
    echo -e "${GREEN}✅ Checkpoint supprimé${NC}"
else
    echo -e "${GREEN}✅ Pas de checkpoint à supprimer${NC}"
fi

# Vérifier que le script Spark est présent
echo ""
echo "4️⃣  Vérification du script Spark..."
if [ -f "work/spark_transform.py" ]; then
    echo -e "${GREEN}✅ Script Spark présent${NC}"
else
    echo -e "${RED}❌ Script Spark non trouvé dans work/spark_transform.py${NC}"
    exit 1
fi

# Instructions pour le test manuel
echo ""
echo "===================================="
echo -e "${GREEN}✅ Toutes les vérifications sont passées!${NC}"
echo ""
echo "Pour tester le flux complet, ouvrez 3 terminaux:"
echo ""
echo "Terminal 1 - Lancer Spark Transform:"
echo "  ./run_spark_docker.sh"
echo ""
echo "Terminal 2 - Envoyer des données crypto:"
echo "  python3 crypto_price.py BTC --interval 5"
echo ""
echo "Terminal 3 - Consommer les messages transformés:"
echo "  python3 consumer_simple.py crypto_transformed"
echo ""
echo "Vous devriez voir des messages avec:"
echo "  - symbol, price, volume_24h, price_change_24h"
echo "  - event_time"
echo "  - volatility_alert_level (level_0, level_1, ou level_2)"
echo "  - price_alert_level (level_0, level_1, ou level_2)"
echo ""
