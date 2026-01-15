#!/bin/bash
# Script pour arrêter proprement les processus Spark en cours

CONTAINER_NAME="pyspark-notebook-2"

echo "🛑 Arrêt des processus Spark..."

if ! docker ps --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
    echo "❌ Le conteneur ${CONTAINER_NAME} n'est pas en cours d'exécution"
    exit 1
fi

# Arrêter les processus Spark
docker exec ${CONTAINER_NAME} bash -c "
    # Arrêter les processus Python Spark
    pkill -f 'spark_transform.py' 2>/dev/null
    pkill -f 'spark_aggregates.py' 2>/dev/null
    
    # Arrêter les processus SparkSubmit
    pkill -f 'SparkSubmit.*spark_transform' 2>/dev/null
    pkill -f 'SparkSubmit.*spark_aggregates' 2>/dev/null
    
    # Attendre un peu
    sleep 2
    
    # Vérifier s'il reste des processus
    if ps aux | grep -i spark | grep -v grep > /dev/null; then
        echo '⚠️  Certains processus Spark sont encore en cours'
        ps aux | grep -i spark | grep -v grep
    else
        echo '✅ Tous les processus Spark ont été arrêtés'
    fi
"

# Nettoyer les checkpoints si demandé
if [ "$1" == "--clean-checkpoints" ]; then
    echo ""
    echo "🧹 Nettoyage des checkpoints..."
    docker exec ${CONTAINER_NAME} bash -c "
        rm -rf /tmp/spark-checkpoint-crypto_transformed
        rm -rf /tmp/spark-checkpoint-crypto_aggregates
        echo '✅ Checkpoints supprimés'
    "
fi

echo ""
echo "✅ Terminé"
