#!/bin/bash

# Script pour réinitialiser le checkpoint Spark
# Utile si vous avez des erreurs liées aux offsets Kafka

CHECKPOINT_DIR="/tmp/spark-checkpoint-crypto_transformed"
CONTAINER_NAME="pyspark-notebook-2"

echo "🔄 Réinitialisation du checkpoint Spark"
echo ""

# Vérifier si Docker est utilisé
if docker ps --format '{{.Names}}' | grep -q "^${CONTAINER_NAME}$"; then
    echo "🐳 Détection du conteneur Docker: $CONTAINER_NAME"
    echo "⚠️  Attention: Cela supprimera le checkpoint dans le conteneur Docker"
    echo "   Checkpoint: $CHECKPOINT_DIR"
    echo ""
    
    read -p "Voulez-vous continuer? (y/N): " -n 1 -r
    echo ""
    
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        echo "🗑️  Suppression du checkpoint dans Docker..."
        if docker exec "$CONTAINER_NAME" test -d "$CHECKPOINT_DIR"; then
            docker exec "$CONTAINER_NAME" rm -rf "$CHECKPOINT_DIR"
            echo "✅ Checkpoint supprimé avec succès dans Docker!"
        else
            echo "ℹ️  Le checkpoint n'existe pas encore dans Docker."
        fi
    else
        echo "❌ Opération annulée."
    fi
else
    echo "💻 Mode local (pas de Docker détecté)"
    echo "⚠️  Attention: Cela supprimera le checkpoint et Spark repartira depuis le début"
    echo "   Checkpoint: $CHECKPOINT_DIR"
    echo ""
    
    read -p "Voulez-vous continuer? (y/N): " -n 1 -r
    echo ""
    
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        if [ -d "$CHECKPOINT_DIR" ]; then
            echo "🗑️  Suppression du checkpoint..."
            rm -rf "$CHECKPOINT_DIR"
            echo "✅ Checkpoint supprimé avec succès!"
        else
            echo "ℹ️  Le checkpoint n'existe pas encore."
        fi
    else
        echo "❌ Opération annulée."
    fi
fi
