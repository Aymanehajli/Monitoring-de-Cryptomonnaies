#!/bin/bash

# Script pour pousser le code vers GitHub

echo "🚀 Push vers GitHub..."
echo ""

cd "$(dirname "$0")"

# Vérifier la connexion
if ! ping -c 1 github.com > /dev/null 2>&1; then
    echo "❌ Erreur: Impossible de se connecter à GitHub"
    echo "   Vérifiez votre connexion internet"
    exit 1
fi

# Force push pour écraser l'ancien push
echo "📤 Envoi du code vers GitHub..."
git push --force origin main

if [ $? -eq 0 ]; then
    echo ""
    echo "✅ Code poussé avec succès vers GitHub!"
    echo "   Dépôt: https://github.com/Aymanehajli/Monitoring-de-Cryptomonnaies"
else
    echo ""
    echo "❌ Erreur lors du push"
    exit 1
fi
