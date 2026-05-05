"""
Chess.com - Script d'Indexing Elasticsearch
Architecture Datalake - Couche INDEX
- Lecture des données usage (player_ranking)
- Indexing dans Elasticsearch
"""

import sys
import os
import json

def log(msg):
    print(msg, flush=True)
    sys.stdout.flush()

log("🚀 Démarrage du script d'Indexing...")

import pandas as pd
import pyarrow.parquet as pq
import requests

log("✅ Imports OK")

# ─────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────
DATE_VERSION   = "2026-05-04"
USAGE_PATH     = "usage/chesscom"
ES_URL         = "http://localhost:9200"
INDEX_NAME     = "chess_player_ranking"

# ─────────────────────────────────────────
# 1. LECTURE DES DONNÉES PARQUET
# ─────────────────────────────────────────
log("\n📂 Lecture des données usage...")

parquet_path = f"{USAGE_PATH}/player_ranking/{DATE_VERSION}"
df = pd.read_parquet(parquet_path)

log(f"  → {len(df)} lignes chargées")
log(f"  → Colonnes : {list(df.columns)}\n")

# ─────────────────────────────────────────
# 2. CRÉATION DE L'INDEX ELASTICSEARCH
# ─────────────────────────────────────────
log("🔧 Création de l'index Elasticsearch...")

# Suppression si existe déjà
requests.delete(f"{ES_URL}/{INDEX_NAME}")

# Mapping de l'index
mapping = {
    "mappings": {
        "properties": {
            "username":              {"type": "keyword"},
            "name":                  {"type": "text"},
            "title":                 {"type": "keyword"},
            "country_code":          {"type": "keyword"},
            "best_category":         {"type": "keyword"},
            "best_rank":             {"type": "integer"},
            "best_score":            {"type": "float"},
            "global_rank":           {"type": "integer"},
            "activity_score":        {"type": "float"},
            "followers":             {"type": "integer"},
            "league":                {"type": "keyword"},
            "blitz_rating":          {"type": "integer"},
            "blitz_wins":            {"type": "integer"},
            "blitz_losses":          {"type": "integer"},
            "blitz_draws":           {"type": "integer"},
            "bullet_rating":         {"type": "integer"},
            "rapid_rating":          {"type": "integer"},
            "daily_rating":          {"type": "integer"},
            "tactics_best_rating":   {"type": "integer"},
            "games_this_month":      {"type": "integer"},
            "wins_this_month":       {"type": "integer"},
            "losses_this_month":     {"type": "integer"},
            "draws_this_month":      {"type": "integer"},
            "win_rate_this_month":   {"type": "float"},
            "joined_at_utc":         {"type": "date"},
            "last_online_utc":       {"type": "date"},
            "snapshot_date":         {"type": "date"},
        }
    }
}

r = requests.put(f"{ES_URL}/{INDEX_NAME}", json=mapping,
                 headers={"Content-Type": "application/json"})
log(f"  → Index créé : {r.status_code} {r.json().get('acknowledged', '')}\n")


# ─────────────────────────────────────────
# 3. INDEXING DES DOCUMENTS
# ─────────────────────────────────────────
log("📤 Indexing des documents...")

success = 0
errors  = 0

for _, row in df.iterrows():
    doc = {}
    for col in df.columns:
        val = row[col]
        # Nettoyage des valeurs non-sérialisables
        if pd.isna(val) if not isinstance(val, (list, dict)) else False:
            doc[col] = None
        elif hasattr(val, 'isoformat'):
            doc[col] = val.isoformat()
        elif hasattr(val, 'item'):
            doc[col] = val.item()
        else:
            doc[col] = val

    # Utilisation du username comme ID
    doc_id = doc.get("username", "unknown")

    r = requests.put(
        f"{ES_URL}/{INDEX_NAME}/_doc/{doc_id}",
        json=doc,
        headers={"Content-Type": "application/json"}
    )

    if r.status_code in [200, 201]:
        success += 1
    else:
        errors += 1
        if errors <= 3:
            log(f"  ⚠️ Erreur pour {doc_id}: {r.text[:100]}")

log(f"\n  ✅ {success} documents indexés")
log(f"  ❌ {errors} erreurs\n")


# ─────────────────────────────────────────
# 4. VÉRIFICATION
# ─────────────────────────────────────────
log("🔍 Vérification de l'index...")

import time
time.sleep(2)  # Attendre que ES indexe

r = requests.get(f"{ES_URL}/{INDEX_NAME}/_count")
count = r.json().get("count", 0)
log(f"  → {count} documents dans l'index '{INDEX_NAME}'")

# Exemple de recherche
r = requests.get(f"{ES_URL}/{INDEX_NAME}/_search", json={
    "size": 5,
    "sort": [{"best_rank": {"order": "asc"}}],
    "_source": ["username", "title", "country_code", "best_rank", "blitz_rating"]
})

log("\n🏆 Top 5 joueurs dans Elasticsearch :")
for hit in r.json().get("hits", {}).get("hits", []):
    src = hit["_source"]
    log(f"  #{src.get('best_rank')} {src.get('username')} "
        f"({src.get('title', '-')}) | {src.get('country_code', '-')} "
        f"| Blitz: {src.get('blitz_rating', '-')}")

log(f"\n✅ Indexing terminé !")
log(f"🌐 Kibana disponible sur : http://localhost:5601")