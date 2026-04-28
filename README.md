# TP Airflow — Pipeline météo Open-Meteo 🌦️

Pipeline de données météo construit avec **Apache Airflow 3.2.1** et **Docker**.  
Il récupère les prévisions Open-Meteo pour 5 villes, transforme les données brutes en structure exploitable, et les valide avant chargement.

---

## Structure du projet

```
airflow-tp/
├── dags/
│   └── weather_pipeline.py    ← DAG principal (extract → transform → validate)
├── data/                      ← Données générées (gitignorées)
│   ├── raw_Paris.json         │  Réponse brute de l'API par ville
│   ├── raw_Tokyo.json         │
│   └── weather_prepared.json  │  Données transformées, prêtes pour la table cible
├── logs/                      ← Logs Airflow (gitignorés)
├── plugins/                   ← (vide pour ce TP)
├── docker-compose.yml
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Prérequis

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installé et lancé
- Au moins **4 Go de RAM** alloués à Docker (Settings → Resources → Memory)
- Port **8081** libre sur ta machine

---

## Lancer le projet

### 1. Créer les dossiers nécessaires

**Windows (PowerShell) :**
```powershell
New-Item -ItemType Directory -Force -Path dags, logs, plugins, data
```

**Linux / Mac :**
```bash
mkdir -p dags logs plugins data
echo "AIRFLOW_UID=$(id -u)" > .env
```

### 2. Démarrer les conteneurs

```powershell
docker compose up -d
```

L'initialisation prend **2 à 5 minutes** (migration de la base + création du user admin).  
Tu peux suivre la progression avec :

```powershell
docker compose logs -f airflow-init
```

### 3. Accéder à l'interface

Une fois tous les conteneurs démarrés, ouvre :

```
http://localhost:8081
```

| Identifiant | Valeur |
|---|---|
| Login | `admin` |
| Mot de passe | `admin` |

> Airflow 3.x dispose d'une nouvelle interface entièrement redessinée.

### 4. Déclencher le DAG

1. Dans la liste des DAGs, cherche **`weather_pipeline`**
2. Clique sur le bouton **▶ Trigger DAG** (en haut à droite)
3. Observe les 3 tâches passer au vert en séquence

### 5. Voir les résultats

```powershell
# Windows
type data\weather_prepared.json

# Ou depuis le conteneur
docker compose exec airflow-scheduler cat /opt/airflow/data/weather_prepared.json
```

---

## Architecture Docker (Airflow 3.x)

Airflow 3.x introduit une architecture plus modulaire qu'en 2.x :

| Conteneur | Rôle |
|---|---|
| `postgres` | Base de données des métadonnées Airflow |
| `airflow-init` | Migration DB + création du compte admin (s'arrête après) |
| `airflow-scheduler` | Planifie et exécute les tâches |
| `airflow-dag-processor` | **Nouveau en v3** — parse et valide les fichiers DAG séparément |
| `airflow-api-server` | **Remplace le webserver** — sert la nouvelle UI et l'API REST |

---

## Structure du DAG

```
extract_raw_weather  →  transform_to_prepared  →  validate_prepared_data
```

| Tâche | Couche | Rôle |
|---|---|---|
| `extract_raw_weather` | RAW | Appelle l'API Open-Meteo pour 5 villes, sauvegarde la réponse JSON brute sans modification |
| `transform_to_prepared` | PREPARED | Sélectionne les champs utiles, renomme, traduit les codes WMO, restructure en enregistrements horaires |
| `validate_prepared_data` | QA | Vérifie que le fichier est non vide et que les champs requis sont présents |

### Villes couvertes

| Ville | Latitude | Longitude | Timezone |
|---|---|---|---|
| Paris | 48.8566 | 2.3522 | Europe/Paris |
| Tokyo | 35.6762 | 139.6503 | Asia/Tokyo |
| New York | 40.7128 | -74.0060 | America/New_York |
| Sydney | -33.8688 | 151.2093 | Australia/Sydney |
| Nairobi | -1.2921 | 36.8219 | Africa/Nairobi |

---

## Champs retenus et justification

### Champs conservés

| Champ préparé | Source API | Justification |
|---|---|---|
| `city` | Ajouté par le pipeline | Clé de partitionnement principale |
| `datetime_local` | `hourly.time` | Axe temporel de toute analyse |
| `temperature_c` | `hourly.temperature_2m` | KPI météo principal, en °C (standard SI) |
| `humidity_pct` | `hourly.relative_humidity_2m` | Confort ressenti, alertes canicule |
| `precipitation_mm` | `hourly.precipitation` | Alertes inondation, planification événements |
| `wind_speed_kmh` | `hourly.wind_speed_10m` | Alertes tempête, transports |
| `weather_code` | `hourly.weather_code` | Code WMO standard, filtrable en SQL |
| `weather_label` | Traduit depuis `weather_code` | Lisibilité humaine pour dashboards et rapports |
| `extracted_at_utc` | Ajouté par le pipeline | Traçabilité — non fourni par l'API |
| `latitude` / `longitude` | `latitude` / `longitude` | Jointure SIG possible |
| `timezone` | `timezone` | Correction des décalages horaires |

### Champs écartés

| Champ API | Raison |
|---|---|
| `elevation` | Constante par ville, inutile à chaque heure |
| `generationtime_ms` | Métadonnée technique interne à l'API |
| `utc_offset_seconds` | Redondant avec `timezone` |
| `hourly_units` | Unités fixes, documentées ici une fois pour toutes |
| Prévisions J+1 à J+6 | Hors scope du TP (on traite J uniquement) |

---

## Aperçu des données préparées

Exemple d'un enregistrement dans `weather_prepared.json` :

```json
{
  "city": "Paris",
  "datetime_local": "2024-01-15T08:00",
  "temperature_c": 4.2,
  "humidity_pct": 87,
  "precipitation_mm": 0.1,
  "wind_speed_kmh": 12.5,
  "weather_code": 61,
  "weather_label": "Pluie légère",
  "extracted_at_utc": "2024-01-15T06:01:32Z",
  "latitude": 48.8566,
  "longitude": 2.3522,
  "timezone": "Europe/Paris"
}
```

---

## Schéma de la table cible (SQL)

```sql
CREATE TABLE weather_hourly (
    id               SERIAL PRIMARY KEY,
    city             VARCHAR(100)   NOT NULL,
    datetime_local   TIMESTAMP      NOT NULL,
    temperature_c    NUMERIC(5,2),
    humidity_pct     SMALLINT,
    precipitation_mm NUMERIC(6,2),
    wind_speed_kmh   NUMERIC(6,2),
    weather_code     SMALLINT,
    weather_label    VARCHAR(100),
    extracted_at_utc TIMESTAMP      NOT NULL,
    latitude         NUMERIC(8,5),
    longitude        NUMERIC(8,5),
    timezone         VARCHAR(50),
    UNIQUE (city, datetime_local)   -- évite les doublons en cas de re-run
);
```

---

## Séparation extraction / transformation

Le DAG applique le principe de **séparation des responsabilités** :

- **`extract_raw_weather`** — ne fait que des appels HTTP et sauvegarde la réponse brute telle quelle. Aucune logique métier. Si l'API change de format, seule cette fonction est touchée.

- **`transform_to_prepared`** — lit les fichiers raw, sans rien savoir de l'API. Contient toute la logique métier (sélection des champs, renommage, traduction des codes WMO). Si le besoin métier évolue, seule cette fonction est modifiée.

Cette séparation permet le **rejeu** : en cas d'erreur de transformation, on relance uniquement `transform_to_prepared` sans refaire les appels API.

---

## Commandes utiles

```powershell
# Voir l'état des conteneurs
docker compose ps

# Suivre les logs en temps réel
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-api-server

# Arrêter sans supprimer les données
docker compose down

# Arrêter ET supprimer la base de données (reset complet)
docker compose down -v

# Nettoyage Docker (libérer de l'espace disque)
docker system prune -a --volumes
```

---

## API Open-Meteo

- **URL** : `https://api.open-meteo.com/v1/forecast`
- **Authentification** : aucune (API gratuite et publique)
- **Documentation** : https://open-meteo.com/en/docs