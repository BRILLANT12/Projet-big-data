"""
UCL Big Data Project - Script d'Indexing
Architecture Datalake - Couche INDEX
data/usage/ -> Elasticsearch -> Kibana
"""

import sys
import os
import time
from datetime import datetime
import pandas as pd
import requests

def log(msg):
    print(msg, flush=True)

log("Demarrage Indexing Elasticsearch...")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import LAYERS, ES_HOST

DATE_VERSION = datetime.today().strftime("%Y-%m-%d")
USAGE_PATH   = LAYERS["usage"]   # data/usage
ES_URL       = ES_HOST           # http://localhost:9200


def create_index(index_name, mapping):
    """Supprime et recrée l'index avec le bon mapping."""
    requests.delete(f"{ES_URL}/{index_name}")
    r = requests.put(
        f"{ES_URL}/{index_name}",
        json=mapping,
        headers={"Content-Type": "application/json"}
    )
    status = "OK" if r.status_code in [200, 201] else f"ERREUR {r.status_code}"
    log(f"  Index '{index_name}' cree : {status}")


def index_dataframe(df, index_name, id_col):
    """Indexe un DataFrame pandas dans Elasticsearch."""
    success, errors = 0, 0
    for _, row in df.iterrows():
        doc = {}
        for col in df.columns:
            val = row[col]
            try:
                if pd.isna(val):
                    doc[col] = None
                    continue
            except (TypeError, ValueError):
                pass
            if hasattr(val, "isoformat"):
                doc[col] = val.isoformat()
            elif hasattr(val, "item"):
                doc[col] = val.item()
            else:
                doc[col] = val

        doc_id = str(doc.get(id_col, f"doc_{success}"))
        r = requests.put(
            f"{ES_URL}/{index_name}/_doc/{doc_id}",
            json=doc,
            headers={"Content-Type": "application/json"}
        )
        if r.status_code in [200, 201]:
            success += 1
        else:
            errors += 1
            if errors <= 3:
                log(f"  WARN doc {doc_id} : {r.status_code} {r.text[:100]}")

    log(f"  -> {success} indexes | {errors} erreurs")
    return success


# ─────────────────────────────────────────
# INDEX 1 : MATCH INSIGHTS
# ─────────────────────────────────────────
log("\n[1/3] Indexation Match Insights UCL...")

match_mapping = {
    "mappings": {"properties": {
        "match_id":         {"type": "integer"},
        "match_date":       {"type": "date"},
        "match_date_utc":   {"type": "date"},
        "match_hour":       {"type": "integer"},
        "status":           {"type": "keyword"},
        "matchday":         {"type": "integer"},
        "stage":            {"type": "keyword"},
        "home_team":        {"type": "keyword"},
        "away_team":        {"type": "keyword"},
        "home_team_short":  {"type": "keyword"},
        "away_team_short":  {"type": "keyword"},
        "goals_home":       {"type": "integer"},
        "goals_away":       {"type": "integer"},
        "total_goals":      {"type": "integer"},
        "winner":           {"type": "keyword"},
        "is_draw":          {"type": "boolean"},
        "home_win":         {"type": "boolean"},
        "away_win":         {"type": "boolean"},
        "home_country":     {"type": "keyword"},
        "away_country":     {"type": "keyword"},
        "home_venue":       {"type": "keyword"},
        "home_coach":       {"type": "keyword"},
        "home_rank":        {"type": "integer"},
        "away_rank":        {"type": "integer"},
        "home_points":      {"type": "integer"},
        "away_points":      {"type": "integer"},
        "home_win_rate":    {"type": "float"},
        "away_win_rate":    {"type": "float"},
        "home_form":        {"type": "keyword"},
        "away_form":        {"type": "keyword"},
        "rank_diff":        {"type": "integer"},
        "is_upset":         {"type": "boolean"},
        "match_label":      {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
        "score_label":      {"type": "keyword"},
        "snapshot_date":    {"type": "keyword"},
    }}
}

create_index("ucl_match_insights", match_mapping)
df_matches = pd.read_parquet(f"{USAGE_PATH}/match_insights/{DATE_VERSION}")
log(f"  {len(df_matches)} matchs charges depuis Parquet")
index_dataframe(df_matches, "ucl_match_insights", "match_id")


# ─────────────────────────────────────────
# INDEX 2 : TEAM PERFORMANCE
# ─────────────────────────────────────────
log("\n[2/3] Indexation Team Performance...")

team_mapping = {
    "mappings": {"properties": {
        "team_id":              {"type": "integer"},
        "team_name":            {"type": "keyword"},
        "team_short":           {"type": "keyword"},
        "team_tla":             {"type": "keyword"},
        "country":              {"type": "keyword"},
        "venue":                {"type": "keyword"},
        "coach_name":           {"type": "keyword"},
        "founded":              {"type": "integer"},
        "rank":                 {"type": "integer"},
        "points":               {"type": "integer"},
        "played":               {"type": "integer"},
        "wins":                 {"type": "integer"},
        "draws":                {"type": "integer"},
        "losses":               {"type": "integer"},
        "goals_for":            {"type": "integer"},
        "goals_against":        {"type": "integer"},
        "goal_diff":            {"type": "integer"},
        "goals_per_game":       {"type": "float"},
        "win_rate":             {"type": "float"},
        "points_per_game":      {"type": "float"},
        "form":                 {"type": "keyword"},
        "total_goals_scored":   {"type": "integer"},
        "total_goals_conceded": {"type": "integer"},
        "home_advantage":       {"type": "float"},
        "snapshot_date":        {"type": "keyword"},
    }}
}

create_index("ucl_team_performance", team_mapping)
df_teams = pd.read_parquet(f"{USAGE_PATH}/team_performance/{DATE_VERSION}")
log(f"  {len(df_teams)} equipes chargees depuis Parquet")
index_dataframe(df_teams, "ucl_team_performance", "team_id")


# ─────────────────────────────────────────
# INDEX 3 : HISTORICAL COMPARISON
# ─────────────────────────────────────────
log("\n[3/3] Indexation Historical Comparison...")

hist_mapping = {
    "mappings": {"properties": {
        "season":               {"type": "keyword"},
        "competition":          {"type": "keyword"},
        "total_matches":        {"type": "integer"},
        "avg_goals_per_match":  {"type": "float"},
        "total_draws":          {"type": "integer"},
        "max_goals_match":      {"type": "integer"},
        "avg_home_goals":       {"type": "float"},
        "avg_away_goals":       {"type": "float"},
        "home_wins":            {"type": "integer"},
        "away_wins":            {"type": "integer"},
        "draw_rate":            {"type": "float"},
        "home_win_rate":        {"type": "float"},
        "away_win_rate":        {"type": "float"},
        "snapshot_date":        {"type": "keyword"},
    }}
}

create_index("ucl_historical_comparison", hist_mapping)
df_hist = pd.read_parquet(f"{USAGE_PATH}/historical_comparison/{DATE_VERSION}")
log(f"  {len(df_hist)} lignes chargees depuis Parquet")
index_dataframe(df_hist, "ucl_historical_comparison", "season")


# ─────────────────────────────────────────
# VERIFICATION FINALE
# ─────────────────────────────────────────
log("\nVerification des index...")
time.sleep(2)

total = 0
for idx in ["ucl_match_insights", "ucl_team_performance", "ucl_historical_comparison"]:
    r = requests.get(f"{ES_URL}/{idx}/_count")
    count = r.json().get("count", 0)
    total += count
    log(f"  {idx} : {count} documents")

log(f"\nTotal : {total} documents indexes")
log(f"Kibana : http://localhost:5601")
log("Indexing termine !")