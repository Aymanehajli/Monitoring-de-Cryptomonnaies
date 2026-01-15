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
        
        if (!records || Object.keys(records).length === 0) {
            container.innerHTML = '<div class="loading">Aucun record trouvé</div>';
            return;
        }
        
        container.innerHTML = `
            <div class="record-card">
                <h3>💰 Prix le plus haut</h3>
                <div class="record-value">$${records.highest_price?.toFixed(2) || 'N/A'}</div>
                <div class="record-date">${records.highest_price_date || 'N/A'}</div>
            </div>
            <div class="record-card">
                <h3>📉 Prix le plus bas</h3>
                <div class="record-value">$${records.lowest_price?.toFixed(2) || 'N/A'}</div>
                <div class="record-date">${records.lowest_price_date || 'N/A'}</div>
            </div>
            <div class="record-card">
                <h3>📊 Volume le plus élevé</h3>
                <div class="record-value">${records.highest_volume?.toFixed(2) || 'N/A'}</div>
                <div class="record-date">${records.highest_volume_date || 'N/A'}</div>
            </div>
            <div class="record-card">
                <h3>🚀 Plus grande hausse</h3>
                <div class="record-value">+${records.biggest_gain?.toFixed(2) || 'N/A'}%</div>
                <div class="record-date">${records.biggest_gain_date || 'N/A'}</div>
            </div>
            <div class="record-card">
                <h3>💥 Plus grande chute</h3>
                <div class="record-value">${records.biggest_loss?.toFixed(2) || 'N/A'}%</div>
                <div class="record-date">${records.biggest_loss_date || 'N/A'}</div>
            </div>
        `;
    } catch (error) {
        console.error('Erreur chargement records:', error);
    }
}

// Charger les comparaisons
async function loadComparisonsData() {
    // TODO: Implémenter les comparaisons multi-crypto
    console.log('Comparaisons à implémenter');
}

// Charger toutes les données
function loadAllData() {
    const activeTab = document.querySelector('.tab-content.active');
    if (activeTab) {
        const tabId = activeTab.id.replace('-tab', '');
        loadTabData(tabId);
    }
}
