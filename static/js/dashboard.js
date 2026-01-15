// Dashboard JavaScript pour la visualisation crypto

let charts = {};
let updateInterval = null;
let currentSymbol = 'BTC';

// Initialisation
document.addEventListener('DOMContentLoaded', function() {
    initializeTabs();
    initializeCharts();
    loadSymbols();
    startRealtimeUpdates();
    
    // Écouter les changements de symbole
    document.getElementById('symbol-select').addEventListener('change', function() {
        currentSymbol = this.value;
        loadAllData();
    });
    
    // Initialiser les graphiques de comparaison
    initializeComparisonCharts();
});

// Gestion des onglets
function initializeTabs() {
    const tabButtons = document.querySelectorAll('.tab-button');
    const tabContents = document.querySelectorAll('.tab-content');
    
    tabButtons.forEach(button => {
        button.addEventListener('click', function() {
            const targetTab = this.getAttribute('data-tab');
            
            // Désactiver tous les onglets
            tabButtons.forEach(btn => btn.classList.remove('active'));
            tabContents.forEach(content => content.classList.remove('active'));
            
            // Activer l'onglet sélectionné
            this.classList.add('active');
            document.getElementById(targetTab + '-tab').classList.add('active');
            
            // Charger les données de l'onglet
            loadTabData(targetTab);
        });
    });
}

// Initialiser les graphiques de comparaison
function initializeComparisonCharts() {
    // Les graphiques de comparaison sont initialisés dans initializeCharts()
    // Cette fonction est appelée pour s'assurer qu'ils sont prêts
}

// Initialiser les graphiques
function initializeCharts() {
    // Graphique prix temps réel
    charts.realtimePrice = new Chart(document.getElementById('realtime-price-chart'), {
        type: 'line',
        data: {
            labels: [],
            datasets: [{
                label: 'Prix (USD)',
                data: [],
                borderColor: '#ffffff',
                backgroundColor: 'rgba(255, 255, 255, 0.1)',
                tension: 0.4,
                borderWidth: 2
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: false,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique volume temps réel
    charts.realtimeVolume = new Chart(document.getElementById('realtime-volume-chart'), {
        type: 'bar',
        data: {
            labels: [],
            datasets: [{
                label: 'Volume 24h',
                data: [],
                backgroundColor: 'rgba(255, 255, 255, 0.6)',
                borderColor: '#ffffff',
                borderWidth: 1
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: true,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique prix historique
    charts.historicalPrice = new Chart(document.getElementById('historical-price-chart'), {
        type: 'line',
        data: {
            labels: [],
            datasets: [{
                label: 'Prix (USD)',
                data: [],
                borderColor: '#ffffff',
                backgroundColor: 'rgba(255, 255, 255, 0.1)',
                tension: 0.4,
                borderWidth: 2
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: false,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique volume historique
    charts.historicalVolume = new Chart(document.getElementById('historical-volume-chart'), {
        type: 'bar',
        data: {
            labels: [],
            datasets: [{
                label: 'Volume',
                data: [],
                backgroundColor: 'rgba(255, 255, 255, 0.6)',
                borderColor: '#ffffff',
                borderWidth: 1
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: true,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique profils de volatilité
    charts.volatilityProfile = new Chart(document.getElementById('volatility-profile-chart'), {
        type: 'bar',
        data: {
            labels: [],
            datasets: [{
                label: 'Volatilité moyenne',
                data: [],
                backgroundColor: 'rgba(255, 255, 255, 0.6)',
                borderColor: '#ffffff',
                borderWidth: 1
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: true,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique comparaison multi-crypto
    charts.comparison = new Chart(document.getElementById('comparison-chart'), {
        type: 'line',
        data: {
            labels: [],
            datasets: []
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: false,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique comparaison volumes
    charts.volumeComparison = new Chart(document.getElementById('volume-comparison-chart'), {
        type: 'bar',
        data: {
            labels: [],
            datasets: []
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: true,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique classement volatilité
    charts.volatilityRanking = new Chart(document.getElementById('volatility-ranking-chart'), {
        type: 'bar',
        data: {
            labels: [],
            datasets: [{
                label: 'Volatilité moyenne',
                data: [],
                backgroundColor: 'rgba(255, 255, 255, 0.6)',
                borderColor: '#ffffff',
                borderWidth: 1
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            indexAxis: 'y',
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    beginAtZero: true,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
    
    // Graphique probabilités d'alerte
    charts.alertProbability = new Chart(document.getElementById('alert-probability-chart'), {
        type: 'line',
        data: {
            labels: [],
            datasets: [
                {
                    label: 'Probabilité alerte volatilité',
                    data: [],
                    borderColor: '#ffffff',
                    backgroundColor: 'rgba(255, 255, 255, 0.1)',
                    tension: 0.4,
                    borderWidth: 2
                },
                {
                    label: 'Probabilité alerte prix',
                    data: [],
                    borderColor: '#999999',
                    backgroundColor: 'rgba(153, 153, 153, 0.1)',
                    tension: 0.4,
                    borderWidth: 2
                }
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: {
                    labels: {
                        color: '#ffffff'
                    }
                }
            },
            scales: {
                x: {
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                },
                y: {
                    beginAtZero: true,
                    max: 100,
                    ticks: {
                        color: '#ffffff'
                    },
                    grid: {
                        color: '#333333'
                    }
                }
            }
        }
    });
}

// Charger les symboles disponibles
async function loadSymbols() {
    try {
        const response = await fetch('/api/symbols');
        const symbols = await response.json();
        
        const select = document.getElementById('symbol-select');
        select.innerHTML = '';
        
        symbols.forEach(symbol => {
            const option = document.createElement('option');
            option.value = symbol;
            option.textContent = symbol;
            select.appendChild(option);
        });
    } catch (error) {
        console.error('Erreur chargement symboles:', error);
    }
}

// Démarrer les mises à jour temps réel
function startRealtimeUpdates() {
    updateRealtimeData();
    updateInterval = setInterval(updateRealtimeData, 2000); // Mise à jour toutes les 2 secondes
}

// Mettre à jour les données temps réel
async function updateRealtimeData() {
    try {
        // Prix
        const pricesResponse = await fetch('/api/realtime/prices');
        const prices = await pricesResponse.json();
        updateRealtimePriceChart(prices);
        updateRealtimeVolumeChart(prices); // Mettre à jour le volume aussi
        
        // Alertes
        const alertsResponse = await fetch('/api/realtime/alerts');
        const alerts = await alertsResponse.json();
        updateAlertsList(alerts);
        
        // Anomalies
        const anomaliesResponse = await fetch('/api/realtime/anomalies');
        const anomalies = await anomaliesResponse.json();
        updateAnomaliesList(anomalies);
    } catch (error) {
        console.error('Erreur mise à jour temps réel:', error);
    }
}

// Mettre à jour le graphique prix temps réel
function updateRealtimePriceChart(data) {
    const filtered = data.filter(d => d.symbol === currentSymbol).slice(-20);
    
    if (filtered.length > 0) {
        const latest = filtered[filtered.length - 1];
        
        // Mettre à jour les statistiques en temps réel
        document.getElementById('current-price').textContent = `$${latest.price.toFixed(2)}`;
        document.getElementById('current-volume').textContent = latest.volume.toLocaleString();
        document.getElementById('current-change').textContent = `${latest.change_24h >= 0 ? '+' : ''}${latest.change_24h.toFixed(2)}%`;
        document.getElementById('price-change').textContent = `${latest.change_24h >= 0 ? '+' : ''}${latest.change_24h.toFixed(2)}%`;
        document.getElementById('volatility-alert').textContent = latest.volatility_alert || 'level_0';
        
        // Couleur selon la variation
        const changeElement = document.getElementById('current-change');
        const priceChangeElement = document.getElementById('price-change');
        if (latest.change_24h >= 0) {
            changeElement.className = 'stat-value positive';
            priceChangeElement.className = 'stat-change positive';
        } else {
            changeElement.className = 'stat-value negative';
            priceChangeElement.className = 'stat-change negative';
        }
        
        // Statut volatilité
        const volatilityStatus = document.getElementById('volatility-status');
        if (latest.volatility_alert === 'level_2') {
            volatilityStatus.textContent = 'Élevée';
            volatilityStatus.className = 'stat-change negative';
        } else if (latest.volatility_alert === 'level_1') {
            volatilityStatus.textContent = 'Modérée';
            volatilityStatus.className = 'stat-change';
        } else {
            volatilityStatus.textContent = 'Stable';
            volatilityStatus.className = 'stat-change positive';
        }
    }
    
    charts.realtimePrice.data.labels = filtered.map(d => {
        const date = new Date(d.timestamp);
        return date.toLocaleTimeString();
    });
    charts.realtimePrice.data.datasets[0].data = filtered.map(d => d.price);
    charts.realtimePrice.update('none');
}

// Mettre à jour le graphique volume temps réel
function updateRealtimeVolumeChart(data) {
    const filtered = data.filter(d => d.symbol === currentSymbol).slice(-20);
    
    if (filtered.length > 0 && charts.realtimeVolume) {
        charts.realtimeVolume.data.labels = filtered.map(d => {
            const date = new Date(d.timestamp);
            return date.toLocaleTimeString();
        });
        charts.realtimeVolume.data.datasets[0].data = filtered.map(d => d.volume || 0);
        charts.realtimeVolume.update('none');
    }
}

// Mettre à jour la liste des alertes
function updateAlertsList(alerts) {
    const container = document.getElementById('alerts-list');
    const recent = alerts.slice(-10).reverse();
    
    if (recent.length === 0) {
        container.innerHTML = '<div class="loading">Aucune alerte active</div>';
        return;
    }
    
    container.innerHTML = recent.map(alert => `
        <div class="alert-item ${alert.level}">
            <strong>${alert.symbol}</strong> - ${alert.type === 'volatility' ? 'Volatilité' : 'Prix'}
            <br>
            <small>Niveau: ${alert.level} | Variation: ${alert.change.toFixed(2)}%</small>
            <br>
            <small>${new Date(alert.timestamp).toLocaleString()}</small>
        </div>
    `).join('');
}

// Mettre à jour la liste des anomalies
function updateAnomaliesList(anomalies) {
    const container = document.getElementById('anomalies-list');
    const recent = anomalies.slice(-10).reverse();
    
    if (recent.length === 0) {
        container.innerHTML = '<div class="loading">Aucune anomalie détectée</div>';
        return;
    }
    
    container.innerHTML = recent.map(anomaly => `
        <div class="anomaly-item ${anomaly.type}">
            <strong>${anomaly.symbol}</strong> - ${anomaly.type}
            <br>
            <small>Variable: ${anomaly.variable} | Écart: ${anomaly.deviation.toFixed(2)}%</small>
            <br>
            <small>Obs: ${anomaly.observed.toFixed(2)} | Exp: ${anomaly.expected.toFixed(2)}</small>
        </div>
    `).join('');
}

// Charger les données selon l'onglet
async function loadTabData(tab) {
    switch(tab) {
        case 'historical':
            await loadHistoricalData();
            break;
        case 'profiles':
            await loadProfilesData();
            break;
        case 'anomalies':
            await loadAnomaliesData();
            break;
        case 'records':
            await loadRecordsData();
            break;
        case 'comparisons':
            await loadComparisonsData();
            break;
    }
}

// Charger les données historiques
async function loadHistoricalData() {
    try {
        const response = await fetch(`/api/historical/prices?symbol=${currentSymbol}`);
        const data = await response.json();
        
        // Mettre à jour le graphique prix
        const prices = data.map(d => ({
            x: new Date(d.open_time_iso || d.open_time),
            y: d.close || d.price || 0
        })).filter(d => d.y > 0);
        
        charts.historicalPrice.data.labels = prices.map(d => d.x.toLocaleDateString());
        charts.historicalPrice.data.datasets[0].data = prices.map(d => d.y);
        charts.historicalPrice.update();
        
        // Mettre à jour le graphique volume
        const volumes = data.map(d => ({
            x: new Date(d.open_time_iso || d.open_time),
            y: d.volume || 0
        })).filter(d => d.y > 0);
        
        charts.historicalVolume.data.labels = volumes.map(d => d.x.toLocaleDateString());
        charts.historicalVolume.data.datasets[0].data = volumes.map(d => d.y);
        charts.historicalVolume.update();
    } catch (error) {
        console.error('Erreur chargement historique:', error);
    }
}

// Charger les profils de volatilité
async function loadProfilesData() {
    try {
        const response = await fetch(`/api/profiles/volatility?symbol=${currentSymbol}`);
        const profiles = await response.json();
        
        if (profiles.length === 0) {
            return;
        }
        
        // Graphique volatilité
        charts.volatilityProfile.data.labels = profiles.map(p => `${p.year}-${String(p.month).padStart(2, '0')}`);
        charts.volatilityProfile.data.datasets[0].data = profiles.map(p => p.price_volatility || 0);
        charts.volatilityProfile.update();
        
        // Graphique probabilités
        charts.alertProbability.data.labels = profiles.map(p => `${p.year}-${String(p.month).padStart(2, '0')}`);
        charts.alertProbability.data.datasets[0].data = profiles.map(p => p.volatility_alert_probability || 0);
        charts.alertProbability.data.datasets[1].data = profiles.map(p => p.price_alert_probability || 0);
        charts.alertProbability.update();
    } catch (error) {
        console.error('Erreur chargement profils:', error);
    }
}

// Charger les anomalies
async function loadAnomaliesData() {
    try {
        const response = await fetch(`/api/anomalies/historical?symbol=${currentSymbol}&year=2025&month=1`);
        const anomalies = await response.json();
        
        const container = document.getElementById('anomalies-table');
        
        if (anomalies.length === 0) {
            container.innerHTML = '<div class="loading">Aucune anomalie historique trouvée</div>';
            return;
        }
        
        container.innerHTML = `
            <table>
                <thead>
                    <tr>
                        <th>Date</th>
                        <th>Type</th>
                        <th>Variable</th>
                        <th>Observé</th>
                        <th>Attendu</th>
                        <th>Écart %</th>
                    </tr>
                </thead>
                <tbody>
                    ${anomalies.map(a => `
                        <tr>
                            <td>${new Date(a.event_time || a.timestamp).toLocaleString()}</td>
                            <td>${a.anomaly_type || 'N/A'}</td>
                            <td>${a.variable || 'N/A'}</td>
                            <td>${(a.observed_value || 0).toFixed(2)}</td>
                            <td>${(a.expected_value || 0).toFixed(2)}</td>
                            <td>${(a.deviation_percent || 0).toFixed(2)}%</td>
                        </tr>
                    `).join('')}
                </tbody>
            </table>
        `;
    } catch (error) {
        console.error('Erreur chargement anomalies:', error);
    }
}

// Charger les records
async function loadRecordsData() {
    try {
        const response = await fetch(`/api/records?symbol=${currentSymbol}`);
        const records = await response.json();
        
        const container = document.getElementById('records-display');
        
        if (!records || Object.keys(records).length === 0 || records.total_records === 0) {
            container.innerHTML = `
                <div class="loading">
                    <p>Aucun record trouvé pour ${currentSymbol}</p>
                    <p style="margin-top: 10px; font-size: 0.9em; color: #999;">
                        Pour générer les records, exécutez :<br>
                        <code>./run_spark_records.sh --symbols ${currentSymbol}</code>
                    </p>
                </div>
            `;
            return;
        }
        
        // Formater les dates
        const formatDate = (dateStr) => {
            if (!dateStr || dateStr === 'N/A') return 'N/A';
            try {
                const date = new Date(dateStr);
                return date.toLocaleDateString('fr-FR', { 
                    year: 'numeric', 
                    month: 'long', 
                    day: 'numeric',
                    hour: '2-digit',
                    minute: '2-digit'
                });
            } catch {
                return dateStr;
            }
        };
        
        container.innerHTML = `
            <div style="margin-bottom: 20px; padding: 15px; background: #0d0d0d; border-radius: 8px; border: 1px solid #333;">
                <strong>Période analysée:</strong> ${formatDate(records.period_start)} → ${formatDate(records.period_end)}<br>
                <strong>Total d'enregistrements:</strong> ${records.total_records?.toLocaleString() || 0}
            </div>
            <div class="record-card">
                <h3>💰 Prix le plus haut</h3>
                <div class="record-value">$${(records.highest_price || 0).toLocaleString('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2})}</div>
                <div class="record-date">${formatDate(records.highest_price_date)}</div>
            </div>
            <div class="record-card">
                <h3>📉 Prix le plus bas</h3>
                <div class="record-value">$${(records.lowest_price || 0).toLocaleString('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2})}</div>
                <div class="record-date">${formatDate(records.lowest_price_date)}</div>
            </div>
            <div class="record-card">
                <h3>📊 Volume le plus élevé</h3>
                <div class="record-value">${(records.highest_volume || 0).toLocaleString('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2})}</div>
                <div class="record-date">${formatDate(records.highest_volume_date)}</div>
            </div>
            <div class="record-card">
                <h3>🚀 Plus grande hausse 24h</h3>
                <div class="record-value" style="color: #ffffff;">+${(records.biggest_gain || 0).toFixed(2)}%</div>
                <div class="record-date">${formatDate(records.biggest_gain_date)}</div>
            </div>
            <div class="record-card">
                <h3>💥 Plus grande chute 24h</h3>
                <div class="record-value" style="color: #999999;">-${(records.biggest_loss || 0).toFixed(2)}%</div>
                <div class="record-date">${formatDate(records.biggest_loss_date)}</div>
            </div>
        `;
    } catch (error) {
        console.error('Erreur chargement records:', error);
        const container = document.getElementById('records-display');
        container.innerHTML = `
            <div class="error">
                Erreur lors du chargement des records: ${error.message}
                <br><br>
                Vérifiez que les records ont été générés avec :<br>
                <code>./run_spark_records.sh --symbols ${currentSymbol}</code>
            </div>
        `;
    }
}

// Charger les comparaisons
async function loadComparisonsData() {
    await updateComparisonCharts();
    
    // Ajouter l'écouteur pour le bouton de mise à jour
    const updateBtn = document.getElementById('update-comparison-btn');
    if (updateBtn) {
        updateBtn.onclick = updateComparisonCharts;
    }
}

// Mettre à jour les graphiques de comparaison
async function updateComparisonCharts() {
    try {
        // Récupérer les symboles sélectionnés
        const select = document.getElementById('comparison-symbols');
        const selectedSymbols = Array.from(select.selectedOptions).map(opt => opt.value);
        
        if (selectedSymbols.length === 0) {
            document.getElementById('comparison-table').innerHTML = '<div class="loading">Sélectionnez au moins une cryptomonnaie</div>';
            return;
        }
        
        // Charger les données historiques pour chaque symbole
        const comparisonData = {};
        const volatilityData = {};
        
        for (const symbol of selectedSymbols) {
            try {
                // Données historiques
                const histResponse = await fetch(`/api/historical/prices?symbol=${symbol}`);
                const histData = await histResponse.json();
                
                if (histData && histData.length > 0) {
                    // Prendre les 30 derniers points pour la comparaison
                    const recent = histData.slice(-30);
                    comparisonData[symbol] = {
                        prices: recent.map(d => d.close || d.price || 0),
                        volumes: recent.map(d => d.volume || 0),
                        dates: recent.map(d => {
                            const date = new Date(d.open_time_iso || d.open_time);
                            return date.toLocaleDateString('fr-FR', { month: 'short', day: 'numeric' });
                        })
                    };
                }
                
                // Profils de volatilité
                const profileResponse = await fetch(`/api/profiles/volatility?symbol=${symbol}`);
                const profiles = await profileResponse.json();
                
                if (profiles && profiles.length > 0) {
                    // Calculer la volatilité moyenne
                    const volatilities = profiles.map(p => p.price_volatility || 0).filter(v => v > 0);
                    if (volatilities.length > 0) {
                        const avgVolatility = volatilities.reduce((a, b) => a + b, 0) / volatilities.length;
                        volatilityData[symbol] = avgVolatility;
                    }
                }
            } catch (error) {
                console.error(`Erreur chargement ${symbol}:`, error);
            }
        }
        
        // Mettre à jour le graphique de comparaison des prix
        if (Object.keys(comparisonData).length > 0) {
            const firstSymbol = Object.keys(comparisonData)[0];
            const dates = comparisonData[firstSymbol].dates;
            
            charts.comparison.data.labels = dates;
            charts.comparison.data.datasets = selectedSymbols.map((symbol, index) => {
                const colors = ['#ffffff', '#cccccc', '#999999', '#666666'];
                const data = comparisonData[symbol] ? comparisonData[symbol].prices : [];
                return {
                    label: symbol,
                    data: data,
                    borderColor: colors[index % colors.length],
                    backgroundColor: `rgba(255, 255, 255, ${0.1 + index * 0.1})`,
                    tension: 0.4,
                    borderWidth: 2
                };
            });
            charts.comparison.update();
            
            // Mettre à jour le graphique de comparaison des volumes
            charts.volumeComparison.data.labels = dates;
            charts.volumeComparison.data.datasets = selectedSymbols.map((symbol, index) => {
                const colors = ['#ffffff', '#cccccc', '#999999', '#666666'];
                const data = comparisonData[symbol] ? comparisonData[symbol].volumes : [];
                return {
                    label: symbol,
                    data: data,
                    backgroundColor: `rgba(255, 255, 255, ${0.3 + index * 0.2})`,
                    borderColor: colors[index % colors.length],
                    borderWidth: 1
                };
            });
            charts.volumeComparison.update();
        }
        
        // Mettre à jour le classement par volatilité
        if (Object.keys(volatilityData).length > 0) {
            const sorted = Object.entries(volatilityData)
                .sort((a, b) => b[1] - a[1])
                .slice(0, 10); // Top 10
            
            charts.volatilityRanking.data.labels = sorted.map(([symbol]) => symbol);
            charts.volatilityRanking.data.datasets[0].data = sorted.map(([, vol]) => vol);
            charts.volatilityRanking.update();
        }
        
        // Mettre à jour le tableau comparatif
        updateComparisonTable(comparisonData, volatilityData, selectedSymbols);
        
    } catch (error) {
        console.error('Erreur chargement comparaisons:', error);
    }
}

// Mettre à jour le tableau comparatif
function updateComparisonTable(comparisonData, volatilityData, symbols) {
    const container = document.getElementById('comparison-table');
    
    if (Object.keys(comparisonData).length === 0) {
        container.innerHTML = '<div class="loading">Aucune donnée disponible pour la comparaison</div>';
        return;
    }
    
    let tableHTML = `
        <table>
            <thead>
                <tr>
                    <th>Symbole</th>
                    <th>Prix actuel</th>
                    <th>Prix min (30j)</th>
                    <th>Prix max (30j)</th>
                    <th>Volume moyen</th>
                    <th>Volatilité</th>
                </tr>
            </thead>
            <tbody>
    `;
    
    symbols.forEach(symbol => {
        const data = comparisonData[symbol];
        if (data && data.prices.length > 0) {
            const prices = data.prices.filter(p => p > 0);
            const volumes = data.volumes.filter(v => v > 0);
            const currentPrice = prices[prices.length - 1] || 0;
            const minPrice = Math.min(...prices);
            const maxPrice = Math.max(...prices);
            const avgVolume = volumes.length > 0 ? volumes.reduce((a, b) => a + b, 0) / volumes.length : 0;
            const volatility = volatilityData[symbol] || 0;
            
            tableHTML += `
                <tr>
                    <td><strong>${symbol}</strong></td>
                    <td>$${currentPrice.toLocaleString('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2})}</td>
                    <td>$${minPrice.toLocaleString('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2})}</td>
                    <td>$${maxPrice.toLocaleString('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2})}</td>
                    <td>${avgVolume.toLocaleString('fr-FR', {minimumFractionDigits: 2, maximumFractionDigits: 2})}</td>
                    <td>${volatility.toFixed(2)}</td>
                </tr>
            `;
        }
    });
    
    tableHTML += `
            </tbody>
        </table>
    `;
    
    container.innerHTML = tableHTML;
}

// Charger toutes les données
function loadAllData() {
    const activeTab = document.querySelector('.tab-content.active');
    if (activeTab) {
        const tabId = activeTab.id.replace('-tab', '');
        loadTabData(tabId);
    }
}
