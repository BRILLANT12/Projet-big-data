"""
UCL Big Data Project - Script de Formatting
Architecture Datalake - Couche FORMATTED
raw/ (JSON) -> formatted/ (Parquet normalise, dates UTC)

Sources traitees :
  1. football-data/matches     -> matches UCL normalises
  2. football-data/standings   -> classements UCL
  3. football-data/teams       -> equipes UCL
  4. open-football/matches     -> historique matchs PL
"""

import sys
import os
from datetime import datetime

def log(msg):
    print(msg, flush=True)

log("Demarrage Formatting Spark...")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import LAYERS

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType

log("Imports OK")

DATE_VERSION   = datetime.today().strftime("%Y-%m-%d")
RAW_PATH       = LAYERS["raw"]        # data/raw
FORMATTED_PATH = LAYERS["formatted"]  # data/formatted

spark = SparkSession.builder \
    .appName("UCL_Formatting") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
log("Spark session OK\n")


def save_parquet(df, source, entity):
    path = f"{FORMATTED_PATH}/{source}/{entity}/{DATE_VERSION}"
    os.makedirs(path, exist_ok=True)
    df.write.mode("overwrite").parquet(path)
    log(f"  OK {path} ({df.count()} lignes, {len(df.columns)} colonnes)\n")


# ─────────────────────────────────────────
# 1. MATCHS UCL (football-data.org)
# ─────────────────────────────────────────
def format_ucl_matches():
    log("[1/4] Formatting Matchs UCL (football-data)...")
    raw_path = f"{RAW_PATH}/football-data/matches/{DATE_VERSION}/matches_2024.json"

    raw = spark.read.option("multiline", "true").json(raw_path)

    # Exploser le tableau matches
    df = raw.select(F.explode(F.col("matches")).alias("m")) \
        .select(
            F.col("m.id").alias("match_id"),
            F.col("m.utcDate").alias("match_date_raw"),
            F.col("m.status").alias("status"),
            F.col("m.matchday").cast(IntegerType()).alias("matchday"),
            F.col("m.stage").alias("stage"),
            F.col("m.homeTeam.id").alias("home_team_id"),
            F.col("m.homeTeam.name").alias("home_team"),
            F.col("m.homeTeam.shortName").alias("home_team_short"),
            F.col("m.awayTeam.id").alias("away_team_id"),
            F.col("m.awayTeam.name").alias("away_team"),
            F.col("m.awayTeam.shortName").alias("away_team_short"),
            F.col("m.score.winner").alias("winner"),
            F.col("m.score.fullTime.home").cast(IntegerType()).alias("goals_home"),
            F.col("m.score.fullTime.away").cast(IntegerType()).alias("goals_away"),
            F.col("m.score.halfTime.home").cast(IntegerType()).alias("ht_goals_home"),
            F.col("m.score.halfTime.away").cast(IntegerType()).alias("ht_goals_away"),
            F.col("m.score.duration").alias("duration"),
        ) \
        .withColumn("match_date_utc",
            F.to_timestamp(F.col("match_date_raw"), "yyyy-MM-dd'T'HH:mm:ss'Z'")) \
        .withColumn("match_date", F.to_date(F.col("match_date_utc"))) \
        .withColumn("match_hour", F.hour(F.col("match_date_utc"))) \
        .withColumn("total_goals",
            F.coalesce(F.col("goals_home"), F.lit(0)) +
            F.coalesce(F.col("goals_away"), F.lit(0))) \
        .withColumn("is_draw",
            F.when(F.col("winner") == "DRAW", True).otherwise(False)) \
        .withColumn("home_win",
            F.when(F.col("winner") == "HOME_TEAM", True).otherwise(False)) \
        .withColumn("away_win",
            F.when(F.col("winner") == "AWAY_TEAM", True).otherwise(False)) \
        .withColumn("ingested_at", F.lit(DATE_VERSION)) \
        .drop("match_date_raw") \
        .filter(F.col("status") == "FINISHED") \
        .dropDuplicates(["match_id"])

    save_parquet(df, "football-data", "matches")


# ─────────────────────────────────────────
# 2. CLASSEMENTS UCL (football-data.org)
# ─────────────────────────────────────────
def format_ucl_standings():
    log("[2/4] Formatting Classements UCL (football-data)...")
    raw_path = f"{RAW_PATH}/football-data/standings/{DATE_VERSION}/standings_2024.json"

    raw = spark.read.option("multiline", "true").json(raw_path)

    # standings est un array avec type TOTAL / HOME / AWAY
    df = raw.select(F.explode(F.col("standings")).alias("s")) \
        .filter(F.col("s.type") == "TOTAL") \
        .select(F.explode(F.col("s.table")).alias("row")) \
        .select(
            F.col("row.position").cast(IntegerType()).alias("rank"),
            F.col("row.team.id").alias("team_id"),
            F.col("row.team.name").alias("team_name"),
            F.col("row.team.shortName").alias("team_short"),
            F.col("row.team.tla").alias("team_tla"),
            F.col("row.playedGames").cast(IntegerType()).alias("played"),
            F.col("row.won").cast(IntegerType()).alias("wins"),
            F.col("row.draw").cast(IntegerType()).alias("draws"),
            F.col("row.lost").cast(IntegerType()).alias("losses"),
            F.col("row.points").cast(IntegerType()).alias("points"),
            F.col("row.goalsFor").cast(IntegerType()).alias("goals_for"),
            F.col("row.goalsAgainst").cast(IntegerType()).alias("goals_against"),
            F.col("row.goalDifference").cast(IntegerType()).alias("goal_diff"),
            F.col("row.form").alias("form"),
        ) \
        .withColumn("goals_per_game",
            F.round(F.col("goals_for") /
                F.when(F.col("played") > 0, F.col("played")).otherwise(F.lit(1)), 2)) \
        .withColumn("win_rate",
            F.round(F.col("wins") /
                F.when(F.col("played") > 0, F.col("played")).otherwise(F.lit(1)) * 100, 1)) \
        .withColumn("points_per_game",
            F.round(F.col("points") /
                F.when(F.col("played") > 0, F.col("played")).otherwise(F.lit(1)), 2)) \
        .withColumn("ingested_at", F.lit(DATE_VERSION)) \
        .dropDuplicates(["team_id"])

    save_parquet(df, "football-data", "standings")


# ─────────────────────────────────────────
# 3. EQUIPES UCL (football-data.org)
# ─────────────────────────────────────────
def format_ucl_teams():
    log("[3/4] Formatting Equipes UCL (football-data)...")
    raw_path = f"{RAW_PATH}/football-data/teams/{DATE_VERSION}/teams_2024.json"

    raw = spark.read.option("multiline", "true").json(raw_path)

    df = raw.select(F.explode(F.col("teams")).alias("t")) \
        .select(
            F.col("t.id").alias("team_id"),
            F.col("t.name").alias("team_name"),
            F.col("t.shortName").alias("team_short"),
            F.col("t.tla").alias("team_tla"),
            F.col("t.area.name").alias("country"),
            F.col("t.area.code").alias("country_code"),
            F.col("t.founded").cast(IntegerType()).alias("founded"),
            F.col("t.venue").alias("venue"),
            F.col("t.coach.name").alias("coach_name"),
            F.col("t.coach.nationality").alias("coach_nationality"),
        ) \
        .withColumn("ingested_at", F.lit(DATE_VERSION)) \
        .dropDuplicates(["team_id"])

    save_parquet(df, "football-data", "teams")


# ─────────────────────────────────────────
# 4. HISTORIQUE MATCHS (open-football)
# ─────────────────────────────────────────
def format_open_football():
    log("[4/4] Formatting Historique Matchs (open-football)...")
    seasons = ["2022_23", "2023_24"]
    dfs = []

    for season in seasons:
        raw_path = f"{RAW_PATH}/open-football/matches/{DATE_VERSION}/matches_{season}.json"
        if not os.path.exists(raw_path):
            log(f"  SKIP {season} (fichier absent)")
            continue

        raw = spark.read.option("multiline", "true").json(raw_path)

        # Structure : {"name": "...", "matches": [...]}
        # team1/team2 sont des strings, score.ft est une liste [home, away]
        df = raw.select(
                F.col("name").alias("competition"),
                F.explode(F.col("matches")).alias("m")
            ) \
            .select(
                F.col("competition"),
                F.col("m.round").alias("round_name"),
                F.col("m.date").alias("match_date_raw"),
                F.col("m.team1").alias("home_team"),
                F.col("m.team2").alias("away_team"),
                F.col("m.score.ft")[0].cast(IntegerType()).alias("goals_home"),
                F.col("m.score.ft")[1].cast(IntegerType()).alias("goals_away"),
            ) \
            .withColumn("season", F.lit(season.replace("_", "-"))) \
            .withColumn("match_date", F.to_date(F.col("match_date_raw"), "yyyy-MM-dd")) \
            .withColumn("total_goals",
                F.coalesce(F.col("goals_home"), F.lit(0)) +
                F.coalesce(F.col("goals_away"), F.lit(0))) \
            .withColumn("winner",
                F.when(F.col("goals_home") > F.col("goals_away"), F.col("home_team"))
                 .when(F.col("goals_away") > F.col("goals_home"), F.col("away_team"))
                 .otherwise("DRAW")) \
            .drop("match_date_raw") \
            .withColumn("ingested_at", F.lit(DATE_VERSION)) \
            .filter(F.col("home_team").isNotNull())

        count = df.count()
        dfs.append(df)
        log(f"  {season} : {count} matchs")

    if dfs:
        df_all = dfs[0]
        for d in dfs[1:]:
            df_all = df_all.union(d)
        save_parquet(df_all, "open-football", "matches")
    else:
        log("  Aucune donnee open-football a formater")


# ─────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────
if __name__ == "__main__":
    log("=" * 55)
    log("  FORMATTING UCL - Datalake FORMATTED Layer")
    log(f"  Date : {DATE_VERSION}")
    log(f"  RAW  : {RAW_PATH}")
    log(f"  OUT  : {FORMATTED_PATH}")
    log("=" * 55 + "\n")

    try:
        format_ucl_matches()
        format_ucl_standings()
        format_ucl_teams()
        format_open_football()

        log("Formatting termine !")
        log(f"Parquet dans : {FORMATTED_PATH}/")
    except Exception as e:
        log(f"Erreur : {e}")
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()