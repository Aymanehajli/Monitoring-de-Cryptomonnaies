#!/bin/bash
# Script pour exécuter la transformation Spark
# Peut être exécuté localement ou dans le conteneur Docker

SPARK_HOME=${SPARK_HOME:-/opt/spark}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Vérifier si on est dans Docker
if [ -f /.dockerenv ] || [ -n "$DOCKER_CONTAINER" ]; then
    echo "🐳 Exécution dans Docker"
        spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
        --master local[*] \
        "${SCRIPT_DIR}/spark_transform.py" "$@"
else
    # Exécution locale - nécessite Spark installé
    if [ -z "$SPARK_HOME" ] || [ ! -d "$SPARK_HOME" ]; then
        echo "❌ SPARK_HOME n'est pas défini ou Spark n'est pas installé localement"
        echo ""
        
        # Vérifier si Docker est disponible et si le conteneur est en cours d'exécution
        if command -v docker &> /dev/null; then
            if docker ps --format '{{.Names}}' | grep -q "pyspark-notebook-2"; then
                echo "✅ Conteneur Docker pyspark-notebook-2 détecté!"
                echo "🐳 Exécution dans Docker..."
                echo ""
                docker exec -it pyspark-notebook-2 bash -c "cd /home/jovyan/work && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 --master local[*] spark_transform.py $*"
                exit $?
            else
                echo "⚠️  Le conteneur pyspark-notebook-2 n'est pas en cours d'exécution"
                echo "💡 Démarrez les conteneurs avec: docker-compose up -d"
            fi
        else
            echo "⚠️  Docker n'est pas disponible"
        fi
        
        echo ""
        echo "💡 Options:"
        echo "   1. Installer Spark localement et définir SPARK_HOME"
        echo "   2. Démarrer Docker et exécuter:"
        echo "      docker exec -it pyspark-notebook-2 bash -c 'cd /home/jovyan/work && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.0.1 --master local[*] spark_transform.py'"
        exit 1
    fi
    
    echo "💻 Exécution locale"
    "${SPARK_HOME}/bin/spark-submit" \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
        --master local[*] \
        "${SCRIPT_DIR}/spark_transform.py" "$@"
fi
