#!/bin/bash
# Script simplifié pour exécuter la transformation Spark dans Docker

CONTAINER_NAME="pyspark-notebook-2"
SCRIPT_NAME="spark_transform.py"

echo "🐳 Exécution de la transformation Spark dans Docker..."
echo ""

# Vérifier si le conteneur est en cours d'exécution
if ! docker ps --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
    echo "❌ Le conteneur ${CONTAINER_NAME} n'est pas en cours d'exécution"
    echo "💡 Démarrez les conteneurs avec: docker-compose up -d"
    exit 1
fi

# Vérifier s'il y a déjà un processus Spark en cours
if docker exec ${CONTAINER_NAME} bash -c "ps aux | grep -i 'spark_transform.py' | grep -v grep" > /dev/null 2>&1; then
    echo "⚠️  Un processus Spark est déjà en cours d'exécution"
    echo "💡 Pour arrêter les processus existants, utilisez: ./stop_spark.sh"
    read -p "Voulez-vous arrêter les processus existants et continuer? (y/N): " -n 1 -r
    echo ""
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        echo "🛑 Arrêt des processus existants..."
        docker exec ${CONTAINER_NAME} bash -c "pkill -f 'spark_transform.py' && pkill -f 'SparkSubmit.*spark_transform' && sleep 2" 2>/dev/null
        echo "✅ Processus arrêtés"
        echo ""
    else
        echo "❌ Opération annulée"
        exit 1
    fi
fi

# Copier le script dans le conteneur si nécessaire
echo "📋 Vérification du script dans le conteneur..."
if [ ! -f "work/${SCRIPT_NAME}" ]; then
    echo "❌ Le script ${SCRIPT_NAME} n'existe pas dans work/"
    echo "💡 Assurez-vous que le script est présent dans le répertoire work/"
    exit 1
fi

docker exec ${CONTAINER_NAME} test -f /home/jovyan/work/${SCRIPT_NAME} || {
    echo "📤 Copie du script dans le conteneur..."
    docker cp work/${SCRIPT_NAME} ${CONTAINER_NAME}:/home/jovyan/work/
}

# Exécuter le script avec spark-submit
echo "🚀 Lancement de la transformation Spark..."
echo ""
docker exec -it ${CONTAINER_NAME} bash -c "cd /home/jovyan/work && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 --master local[*] ${SCRIPT_NAME} $@"
