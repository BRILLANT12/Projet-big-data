"""
config.py — Configuration centrale du pipeline Football Datalake
"""

# ── API Keys ──────────────────────────────────────────────────────────────────
FOOTBALL_DATA_API_KEY = "be8b92b3a5e8482fba59ebdcb251fc04"   # https://www.football-data.org/client/register
# API-Football (RapidAPI) optionnelle pour stats joueurs live
RAPIDAPI_KEY = "758bf16d148a7d843c8e30b3dde74e55"

# ── LocalStack S3 ─────────────────────────────────────────────────────────────
S3_ENDPOINT_URL    = "http://localhost:4566"   # LocalStack par défaut
S3_BUCKET          = "football-datalake"
AWS_ACCESS_KEY_ID  = "test"                    # valeurs fictives pour LocalStack
AWS_SECRET_KEY     = "test"
AWS_REGION         = "eu-west-1"

# ── Structure Datalake (convention data/<layer>/<group>/<entity>/) ─────────────
LAYERS = {
    "raw":       "data/raw",
    "formatted": "data/formatted",
    "usage":     "data/usage",
}

# ── Compétitions à suivre (codes football-data.org) ───────────────────────────
COMPETITIONS = {
    "CL": "UEFA Champions League"
}

OPEN_FOOTBALL_COMPETITIONS = {
    "PL":  "en.1",
    "FL1": "fr.1",
    "PD":  "es.1",
    "BL1": "de.1",
    "SA":  "it.1",
}

# ── Elasticsearch ─────────────────────────────────────────────────────────────
ES_HOST  = "http://localhost:9200"
ES_INDEX = "football-kpis"

# ── Open Football (historique — GitHub dataset) ───────────────────────────────
OPEN_FOOTBALL_BASE = "https://raw.githubusercontent.com/openfootball/football.json/master"
OPEN_FOOTBALL_SEASONS = ["2022-23", "2023-24"]
