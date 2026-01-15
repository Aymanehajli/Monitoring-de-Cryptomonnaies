#!/bin/bash

# Script pour exécuter spark_validate_profiles.py dans Docker

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT_NAME="spark_validate_profiles.py"
CONTAINER_NAME="pyspark-notebook-2"
SCRIPT_PATH_IN_CONTAINER="/home/jovyan/work/${SCRIPT_NAME}"

echo "🚀 Exécution du job Spark pour la validation et l'enrichissement des profils"
echo ""

# Vérifier si le conteneur Docker est en cours d'exécution
if ! docker ps | grep -q "$CONTAINER_NAME"; then
    echo "❌ Le conteneur $CONTAINER_NAME n'est pas en cours d'exécution"
    echo "   Démarrez-le avec: docker-compose up -d pyspark-notebook-2"
    exit 1
fi

# Copier le script dans le conteneur si nécessaire
if [ ! -f "$SCRIPT_DIR/work/$SCRIPT_NAME" ]; then
    echo "📋 Copie du script dans le conteneur..."
    cp "$SCRIPT_DIR/$SCRIPT_NAME" "$SCRIPT_DIR/work/$SCRIPT_NAME"
fi

# Exécuter le script Spark
echo "⚡ Exécution du job Spark..."
echo ""

docker exec -it "$CONTAINER_NAME" spark-submit \
    "$SCRIPT_PATH_IN_CONTAINER" \
    "$@"

EXIT_CODE=$?

if [ $EXIT_CODE -eq 0 ]; then
    echo ""
    echo "✅ Job Spark terminé avec succès"
else
    echo ""
    echo "❌ Erreur lors de l'exécution du job Spark (code: $EXIT_CODE)"
    exit $EXIT_CODE
fi
