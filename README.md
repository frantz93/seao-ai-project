# seao-ai-project
Development of an AI agent for analysing insights from the SEAO tenders data.

## Architecture du Projet

Le **seao-ai-project** est conçu pour développer agent IA qui permet d'analyser et de valoriser les données du Système électronique d'appel d'offre du gouvernement du Québec. L'architecture suit une approche modulaire avec séparation claire des responsabilités.

### Structure Principale

```
seao-ai-project/
├── README.md
├── .gitignore
├── pipelines/
│   └── ingestion/
│       ├── explorations/
│       │   ├── test
│       │   └── prepare_silver
│       └── transformations/
│           ├── main.py
│           ├── bronze/
│           │   ├── bronze.py
│           │   └── __init__.py
│           └── silver/
│               ├── silver.py
│               └── __init__.py
└── jobs/
    ├── 01_start_data_ingestion
    ├── 02_complete_data_ingestion
    └── dependances/
        ├── download_avis_descriptions
        ├── create_update_bronze_and_silver_tables
        ├── create_update_gold_tables
        └── create_description_vector_search
```

### 1. Module Pipelines

#### Ingestion (`/pipelines/ingestion`)

**Explorations** - Notebooks de développement et tests
- `test` - Tests et expérimentations
- `prepare_silver` - Préparation des transformations Silver

**Transformations** - Architecture Medallion (Bronze → Silver → Gold)
- `main.py` - Point d'entrée principal du pipeline
- **Bronze** - Couche de données brutes
  - `bronze.py` - Logique d'ingestion initiale des données sources
- **Silver** - Couche de données nettoyées et standardisées
  - `silver.py` - Transformations, nettoyage, normalisation et augmentation des données

### 2. Module Jobs

#### Orchestration Principale

- **01_start_data_ingestion** - Démarrage du processus d'ingestion
  - Configuration de l'environnement (catalog, schema, volume)
  - Téléchargement des métadonnées SEAO
  - Extraction des fichiers resources
  - Identification des itemids à traiter
  - Initialisation de la table de tracking `raw_complement_avis`

- **02_complete_data_ingestion** - Finalisation de l'ingestion des données

#### Dépendances (`/dependances`)

Composants réutilisables pour les différentes étapes du pipeline :

- **download_avis_descriptions** - Téléchargement des descriptions d'avis depuis le web
- **create_update_bronze_and_silver_tables** - Création / mise à jour des couches Bronze et Silver
- **create_update_gold_tables** - Création / mise à jour de la couche Gold (données enrichies pour l'analyse)
- **create_description_vector_search** - Création de l'index vectoriel pour recherche sémantique

### Architecture de Données : Medallion

Le projet utilise l'architecture Medallion de Databricks pour organiser les données :

1. **Bronze (Brut)** - Données ingérées telles quelles depuis les sources
   - Fichiers XML/JSON du SEAO
   - Métadonnées des ressources
   - Descriptions HTML des avis

2. **Silver (Nettoyé)** - Données transformées et standardisées
   - Nettoyage et validation des données
   - Normalisation des formats
   - Jointures et enrichissements

3. **Gold (Enrichi)** - Données optimisées pour l'analyse et le ML
   - Commentaires pertinents sur les colonnes
   - Optimisation des tables pour l'utilisation par l'IA
   - Index vectoriel pour recherche sémantique

### Technologies Utilisées

- **Databricks** - Plateforme de traitement de données
- **Apache Spark** - Traitement distribué des données
- **Delta Lake** - Stockage de données avec transactions ACID
- **Unity Catalog** - Gouvernance des données (catalog: `seao`, schema: `db`)
- **Vector Search** - Recherche sémantique sur les descriptions d'avis
- **Python** - Langage principal pour les transformations et l'orchestration

### Flux de Données

1. **Extraction** : Téléchargement des données depuis l'API Données Québec
2. **Chargement Bronze** : Stockage des données brutes dans Unity Catalog
3. **Transformation Silver** : Nettoyage, standardisation, augmentation
4. **Optimisation Gold** : Préparation pour l'utilisation dans l'espace Genie
5. **Indexation Vectorielle** : Création d'index pour recherche sémantique
6. **Espaces Genie** : Interfaces conversationnels soutenus par l'IA générative

### Points Clés

- **Modularité** : Séparation claire entre pipelines de transformation et jobs d'orchestration
- **Incrémental** : Mise à jour intelligente des données (tracking des modifications)
- **Scalabilité** : Utilisation de Spark pour traiter de gros volumes
- **Traçabilité** : Suivi complet des opérations (métadonnées, status, tentatives)
- **IA Générative** : Utilisation de vector search pour améliorer les recommandations