from datetime import datetime, timedelta
import json
import logging
import os
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

CITIES = [
    {"name": "Paris",    "latitude": 48.8566, "longitude": 2.3522,   "timezone": "Europe/Paris"},
    {"name": "Tokyo",    "latitude": 35.6762, "longitude": 139.6503, "timezone": "Asia/Tokyo"},
    {"name": "New York", "latitude": 40.7128, "longitude": -74.0060, "timezone": "America/New_York"},
    {"name": "Sydney",   "latitude": -33.8688,"longitude": 151.2093, "timezone": "Australia/Sydney"},
    {"name": "Nairobi",  "latitude": -1.2921, "longitude": 36.8219,  "timezone": "Africa/Nairobi"},
]

# Champs souhaités depuis l'API (hourly)
HOURLY_VARIABLES = [
    "temperature_2m",        # Température à 2m (°C)
    "relative_humidity_2m",  # Humidité relative (%)
    "precipitation",         # Précipitations (mm)
    "wind_speed_10m",        # Vitesse du vent à 10m (km/h)
    "weather_code",          # Code WMO (état du ciel)
]

OUTPUT_DIR = "/opt/airflow/data"
BASE_URL   = "https://api.open-meteo.com/v1/forecast"

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

def extract_raw_weather(**context) -> None:
    """
    Appelle l'API Open-Meteo pour chaque ville.
    Persiste la réponse JSON brute dans data/raw_<city>.json.
    Pousse la liste des chemins de fichiers dans XCom.
    """
    raw_paths = []

    for city in CITIES:
        params = {
            "latitude":          city["latitude"],
            "longitude":         city["longitude"],
            "hourly":            ",".join(HOURLY_VARIABLES),
            "timezone":          city["timezone"],
            "forecast_days":     1,   # Aujourd'hui uniquement
        }

        logger.info("Appel API Open-Meteo pour %s …", city["name"])
        response = requests.get(BASE_URL, params=params, timeout=15)
        response.raise_for_status()

        raw_payload = response.json()

        raw_payload["_city_name"] = city["name"]
        raw_payload["_extracted_at"] = datetime.utcnow().isoformat() + "Z"

        raw_file = os.path.join(OUTPUT_DIR, f"raw_{city['name'].replace(' ', '_')}.json")
        with open(raw_file, "w", encoding="utf-8") as f:
            json.dump(raw_payload, f, ensure_ascii=False, indent=2)

        logger.info("Données brutes sauvegardées → %s", raw_file)
        raw_paths.append(raw_file)

    # Partage des chemins vers la tâche de transformation via XCom
    context["ti"].xcom_push(key="raw_paths", value=raw_paths)

WMO_CODE_LABELS = {
    0: "Ciel dégagé",
    1: "Quasi dégagé", 2: "Partiellement nuageux", 3: "Couvert",
    45: "Brouillard", 48: "Brouillard givrant",
    51: "Bruine légère", 53: "Bruine modérée", 55: "Bruine dense",
    61: "Pluie légère", 63: "Pluie modérée", 65: "Pluie forte",
    71: "Neige légère", 73: "Neige modérée", 75: "Neige forte",
    80: "Averses légères", 81: "Averses modérées", 82: "Averses violentes",
    95: "Orage", 96: "Orage avec grêle légère", 99: "Orage avec grêle forte",
}

def _label_weather(code: int) -> str:
    return WMO_CODE_LABELS.get(code, f"Code inconnu ({code})")

def transform_to_prepared(**context) -> None:
    raw_paths = context["ti"].xcom_pull(key="raw_paths", task_ids="extract_raw_weather")

    all_records = []

    for raw_file in raw_paths:
        with open(raw_file, "r", encoding="utf-8") as f:
            raw = json.load(f)

        city_name    = raw["_city_name"]
        extracted_at = raw["_extracted_at"]
        hourly       = raw.get("hourly", {})

        timestamps   = hourly.get("time", [])
        temperatures = hourly.get("temperature_2m", [])
        humidities   = hourly.get("relative_humidity_2m", [])
        precipitations = hourly.get("precipitation", [])
        wind_speeds  = hourly.get("wind_speed_10m", [])
        weather_codes = hourly.get("weather_code", [])

        # On garde uniquement l'heure courante (indice le plus proche de now())
        # Pour le TP, on prend toutes les heures du jour — adapte selon le besoin.
        for i, ts in enumerate(timestamps):
            record = {
                # ── Clés d'identification ──────────────────────────────────
                "city":                city_name,
                "datetime_local":      ts,                    # ISO 8601, heure locale

                # ── Météo — champs retenus ─────────────────────────────────
                "temperature_c":       temperatures[i]   if i < len(temperatures)   else None,
                "humidity_pct":        humidities[i]     if i < len(humidities)     else None,
                "precipitation_mm":    precipitations[i] if i < len(precipitations) else None,
                "wind_speed_kmh":      wind_speeds[i]    if i < len(wind_speeds)    else None,
                "weather_code":        weather_codes[i]  if i < len(weather_codes)  else None,
                "weather_label":       _label_weather(weather_codes[i])
                                       if i < len(weather_codes) else None,

                # ── Métadonnées pipeline ───────────────────────────────────
                "extracted_at_utc":    extracted_at,
                "latitude":            raw.get("latitude"),
                "longitude":           raw.get("longitude"),
                "timezone":            raw.get("timezone"),
            }
            all_records.append(record)

    prepared_file = os.path.join(OUTPUT_DIR, "weather_prepared.json")
    with open(prepared_file, "w", encoding="utf-8") as f:
        json.dump(all_records, f, ensure_ascii=False, indent=2)

    logger.info(
        "Transformation terminée : %d enregistrements → %s",
        len(all_records), prepared_file,
    )

    # Aperçu console (5 premiers enregistrements)
    logger.info("Aperçu des données préparées :\n%s", json.dumps(all_records[:5], indent=2))

def validate_prepared_data(**context) -> None:
    prepared_file = os.path.join(OUTPUT_DIR, "weather_prepared.json")

    with open(prepared_file, "r", encoding="utf-8") as f:
        records = json.load(f)

    assert len(records) > 0, "Fichier préparé vide !"

    # Vérifie que chaque enregistrement possède les champs clés
    required_fields = {"city", "datetime_local", "temperature_c", "humidity_pct"}
    for rec in records[:10]:
        missing = required_fields - rec.keys()
        assert not missing, f"Champs manquants : {missing}"

    cities_found = {r["city"] for r in records}
    logger.info("Villes présentes : %s", cities_found)
    logger.info("Total enregistrements validés : %d", len(records))
    logger.info("Validation OK ✓")

with DAG(
    dag_id="weather_pipeline",
    description="Pipeline Open-Meteo : extract → transform → validate",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 6 * * *",   # Tous les jours à 6h UTC
    catchup=False,
    tags=["météo", "open-meteo", "tp"],
) as dag:

    extract = PythonOperator(
        task_id="extract_raw_weather",
        python_callable=extract_raw_weather,
    )

    transform = PythonOperator(
        task_id="transform_to_prepared",
        python_callable=transform_to_prepared,
    )

    validate = PythonOperator(
        task_id="validate_prepared_data",
        python_callable=validate_prepared_data,
    )

    # Dépendances : extraction → transformation → validation
    extract >> transform >> validate