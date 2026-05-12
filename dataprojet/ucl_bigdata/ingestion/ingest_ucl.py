"""
UCL Big Data Project - Script d'Ingestion
Architecture Datalake - Couche RAW
Sources :
  1. football-data.org  → matchs, classements, equipes UCL (CL)
  2. Open Football (GitHub) → historique matchs saisons precedentes
  3. api-football (RapidAPI) → top buteurs & stats joueurs
"""

import os
import json
import sys
import time
from datetime import datetime
import requests

# Import config centrale
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    FOOTBALL_DATA_API_KEY, RAPIDAPI_KEY,
    LAYERS, COMPETITIONS, OPEN_FOOTBALL_BASE, OPEN_FOOTBALL_SEASONS,
    OPEN_FOOTBALL_COMPETITIONS
)

def log(msg):
    print(msg, flush=True)

DATE_VERSION = datetime.today().strftime("%Y-%m-%d")
RAW_PATH     = LAYERS["raw"]   # "data/raw"

# ── Headers ──────────────────────────────────────────────
FD_HEADERS    = {"X-Auth-Token": FOOTBALL_DATA_API_KEY}
FD_BASE       = "https://api.football-data.org/v4"
FD_UCL_CODE   = "CL"   # code UCL chez football-data.org

RAPID_HOST    = "api-football-v1.p.rapidapi.com"
RAPID_HEADERS = {"X-RapidAPI-Key": RAPIDAPI_KEY, "X-RapidAPI-Host": RAPID_HOST}
RAPID_BASE    = f"https://{RAPID_HOST}"
UCL_LEAGUE_ID = 2
SEASON        = 2024


def save_raw(data, source, entity, filename):
    """Sauvegarde JSON brut dans data/raw/<source>/<entity>/<date>/"""
    path = f"{RAW_PATH}/{source}/{entity}/{DATE_VERSION}"
    os.makedirs(path, exist_ok=True)
    filepath = f"{path}/{filename}.json"
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    # Comptage adaptatif selon la structure
    if isinstance(data, list):
        count = len(data)
    elif "matches" in data:
        count = len(data["matches"])
    elif "response" in data:
        count = len(data["response"])
    elif "standings" in data:
        count = len(data.get("standings", [{}])[0].get("table", []) if data.get("standings") else [])
    else:
        count = 1
    log(f"  OK {filepath} ({count} elements)")


def fetch_fd(endpoint):
    url = f"{FD_BASE}/{endpoint}"
    try:
        r = requests.get(url, headers=FD_HEADERS, timeout=30)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.RequestException as e:
        log(f"  ERREUR football-data [{endpoint}] : {e}")
        return {}


def fetch_rapid(endpoint, params=None):
    url = f"{RAPID_BASE}/{endpoint}"
    try:
        r = requests.get(url, headers=RAPID_HEADERS, params=params, timeout=30)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.RequestException as e:
        log(f"  ERREUR api-football [{endpoint}] : {e}")
        return {"response": []}


def fetch_open_football(season, competition_code):
    code = OPEN_FOOTBALL_COMPETITIONS.get(competition_code, "en.1")
    # Format saison : "2023-24" -> dossier "2023-24"
    url = f"{OPEN_FOOTBALL_BASE}/{season}/{code}.json"
    try:
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        return r.json()
    except requests.exceptions.RequestException as e:
        log(f"  ERREUR open-football [{season}/{code}] : {e}")
        return {}


# ─────────────────────────────────────────
# SOURCE 1 : football-data.org
# ─────────────────────────────────────────

def ingest_fd_matches():
    log("[1/6] football-data.org → Matchs UCL 2024-25...")
    data = fetch_fd(f"competitions/{FD_UCL_CODE}/matches?season=2024")
    if data:
        save_raw(data, "football-data", "matches", "matches_2024")


def ingest_fd_standings():
    log("[2/6] football-data.org → Classements UCL 2024-25...")
    data = fetch_fd(f"competitions/{FD_UCL_CODE}/standings?season=2024")
    if data:
        save_raw(data, "football-data", "standings", "standings_2024")


def ingest_fd_teams():
    log("[3/6] football-data.org → Equipes UCL 2024-25...")
    data = fetch_fd(f"competitions/{FD_UCL_CODE}/teams?season=2024")
    if data:
        save_raw(data, "football-data", "teams", "teams_2024")


# ─────────────────────────────────────────
# SOURCE 2 : Open Football (historique)
# ─────────────────────────────────────────

def ingest_open_football():
    log("[4/6] Open Football (GitHub) → Historique matchs PL...")
    for season in OPEN_FOOTBALL_SEASONS:
        log(f"  Saison {season}...")
        data = fetch_open_football(season, "PL")
        if data:
            filename = f"matches_{season.replace('-', '_')}"
            save_raw(data, "open-football", "matches", filename)
        time.sleep(0.5)


# ─────────────────────────────────────────
# SOURCE 3 : api-football (RapidAPI)
# ─────────────────────────────────────────

def ingest_rapid_topscorers():
    log("[5/6] api-football (RapidAPI) → Top Buteurs UCL...")
    data = fetch_rapid("players/topscorers", params={
        "league": UCL_LEAGUE_ID,
        "season": SEASON
    })
    save_raw(data, "api-football", "players", "topscorers_2024")


def ingest_rapid_standings():
    log("[6/6] api-football (RapidAPI) → Classements UCL detailles...")
    time.sleep(1)
    data = fetch_rapid("standings", params={
        "league": UCL_LEAGUE_ID,
        "season": SEASON
    })
    save_raw(data, "api-football", "standings", "standings_2024")


# ─────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────
if __name__ == "__main__":
    log("=" * 55)
    log("  INGESTION UCL - Datalake RAW Layer")
    log(f"  Date     : {DATE_VERSION}")
    log(f"  RAW path : {RAW_PATH}")
    log("=" * 55 + "\n")

    errors = []

    steps = [
        ("Matchs UCL (football-data)",      ingest_fd_matches),
        ("Classements UCL (football-data)", ingest_fd_standings),
        ("Equipes UCL (football-data)",     ingest_fd_teams),
        ("Historique (open-football)",      ingest_open_football),
        ("Top buteurs (api-football)",      ingest_rapid_topscorers),
        ("Classements (api-football)",      ingest_rapid_standings),
    ]

    for label, fn in steps:
        try:
            fn()
        except Exception as e:
            log(f"  ERREUR [{label}] : {e}")
            errors.append(label)
        print()

    log("=" * 55)
    if errors:
        log(f"  Termine avec {len(errors)} erreur(s) : {errors}")
    else:
        log("  Ingestion complete - 0 erreur !")
    log(f"  Donnees dans : {RAW_PATH}/")
    log("=" * 55)