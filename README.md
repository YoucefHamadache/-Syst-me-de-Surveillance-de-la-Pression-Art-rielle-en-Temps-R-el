# 🩺 Surveillance de la Pression Artérielle en Temps Réel  
## Architecture Kafka – Elasticsearch – Kibana avec Docker

---

# 📖 Présentation du projet

Ce projet met en place une architecture **Big Data en streaming** permettant de surveiller en temps réel la **pression artérielle de patients** à partir de données médicales au format **FHIR (HL7)**.

## 🎯 Objectifs

- Générer des observations médicales (systolique / diastolique)
- Transmettre les données via Kafka
- Détecter automatiquement les anomalies
- Indexer les cas anormaux dans Elasticsearch
- Visualiser les résultats dans Kibana
- Stocker les données normales en fichiers JSON

---

# 🏗️ Architecture du système

## 🔁 Pipeline de traitement

### 1️⃣ Producer (Python)

- Génère des ressources FHIR `Observation`
- Envoie les données sur le topic Kafka `bp_fhir`
- Fonctionne en envoi continu (1 message/seconde)

### 2️⃣ Kafka

- Broker de messages
- Transporte les données en temps réel

### 3️⃣ Consumer (Python)

- Consomme les messages depuis Kafka
- Extrait les valeurs systolique et diastolique
- Classe les observations (normal / anomalie)
- Indexe les anomalies dans Elasticsearch
- Sauvegarde les données normales en JSON

### 4️⃣ Elasticsearch

- Stockage des anomalies
- Indexation et recherche rapide

### 5️⃣ Kibana

- Création de dashboards
- Visualisation des anomalies et statistiques

---

# 📊 Détection des anomalies

## 🟥 Hypertension

- Systolique > 140  
- OU Diastolique > 90  

## 🟦 Hypotension

- Systolique < 90  
- OU Diastolique < 60  

---

# 🚨 Niveaux de sévérité

## 🔴 Critical

- Systolique ≥ 180 ou ≤ 80  
- Diastolique ≥ 110 ou ≤ 50  

## 🟡 Follow_up

- Anomalies modérées nécessitant une surveillance

---

# 🐳 Déploiement avec Docker

## 📦 Services inclus

- Zookeeper  
- Kafka  
- Elasticsearch  
- Kibana  
- Producer (Python)  
- Consumer (Python)  

## 🔌 Ports utilisés

| Service        | Port |
|---------------|------|
| Kafka         | 9092 |
| Elasticsearch | 9200 |
| Kibana        | 5601 |

---

# ⚙️ Variables d’environnement

## Producer

- `KAFKA_BOOTSTRAP` (défaut : kafka:9092)
- `TOPIC` (défaut : bp_fhir)

## Consumer

- `KAFKA_BOOTSTRAP`
- `TOPIC`
- `ES_URL`
- `ES_INDEX` (défaut : bp_anomalies)
- `NORMAL_OUT` (dossier des fichiers JSON normaux)

---

# ▶️ Lancement du projet

## 📌 Prérequis

- Docker  
- Docker Compose  

## 🚀 Démarrage

```bash
docker compose up --build
```

Le producer démarre automatiquement et envoie les données.  
Le consumer traite les messages en temps réel.

## ⏹️ Arrêt

```bash
docker compose down
```

---

# 📂 Données générées

## ✅ Données normales

- Sauvegardées en fichiers JSON  
- Stockées dans `./normal_data`

## ⚠️ Données anormales

- Indexées dans Elasticsearch (`bp_anomalies`)
- Visualisables dans Kibana

---

# 📈 Visualisation avec Kibana

## 🌐 Accès

http://localhost:5601

## 🛠️ Étapes

1. Créer un **Data View** sur `bp_anomalies`
2. Sélectionner `@timestamp` comme champ temporel
3. Créer des dashboards :
   - Répartition des anomalies
   - Évolution temporelle
   - Analyse des niveaux de sévérité

---

# 🧠 Améliorations possibles

- Système d’alertes automatiques (email / SMS)
- Intégration de Machine Learning
- Ajout de nouveaux indicateurs médicaux
- Gestion avancée des erreurs (retry / dead-letter queue)

---

# 👤 Auteur

**Youcef**
