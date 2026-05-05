"""
Chess.com - Script de Formatting avec Spark v2
Architecture Datalake - Couche FORMATTED
"""

import sys
import os

# Force l'affichage immédiat
def log(msg):
    print(msg, flush=True)
    sys.stdout.flush()

log("🚀 Démarrage du script...")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

log("✅ Import Spark OK")

# ─────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────
DATE_VERSION   = "2026-05-04"
RAW_PATH       = "raw/chesscom"
FORMATTED_PATH = "formatted/chesscom"

# ─────────────────────────────────────────
# SPARK SESSION
# ─────────────────────────────────────────
log("⏳ Création session Spark...")

spark = SparkSession.builder \
    .appName("ChessCom_Formatting") \
    .master("local[*]") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
log("✅ Spark session créée !\n")


def save_parquet(df, entity):
    path = f"{FORMATTED_PATH}/{entity}/{DATE_VERSION}"
    os.makedirs(path, exist_ok=True)
    df.write.mode("overwrite").parquet(path)
    log(f"  ✅ Sauvegardé : {path}")
    log(f"  → {df.count()} lignes, {len(df.columns)} colonnes\n")


# ─────────────────────────────────────────
# 1. LEADERBOARDS
# ─────────────────────────────────────────
def format_leaderboards():
    log("📊 [1/4] Formatting Leaderboards...")
    raw_path = f"{RAW_PATH}/leaderboards/{DATE_VERSION}/leaderboards.json"
    raw = spark.read.option("multiline", "true").json(raw_path)

    categories = ["daily", "daily960", "live_rapid", "live_blitz",
                  "live_bullet", "live_bughouse", "live_blitz960",
                  "live_threecheck", "tactics", "rush", "battle"]

    dfs = []
    for cat in categories:
        if cat in raw.columns:
            df_cat = raw.select(F.explode(F.col(cat)).alias("player")) \
                .select(
                    F.lower(F.trim(F.col("player.username"))).alias("username"),
                    F.col("player.score").alias("score"),
                    F.col("player.rank").alias("rank"),
                    F.lit(cat).alias("category"),
                    F.lit(DATE_VERSION).alias("ingested_at")
                )
            dfs.append(df_cat)

    if dfs:
        df_all = dfs[0]
        for df in dfs[1:]:
            df_all = df_all.union(df)
        df_final = df_all.dropDuplicates(["username", "category"])
        save_parquet(df_final, "leaderboards")


# ─────────────────────────────────────────
# 2. PROFILS JOUEURS
# ─────────────────────────────────────────
def format_profiles():
    log("👤 [2/4] Formatting Profils Joueurs...")
    raw_path = f"{RAW_PATH}/players/profiles/{DATE_VERSION}/profiles.json"
    raw = spark.read.option("multiline", "true").json(raw_path)

    df = raw
    if "username" in df.columns:
        df = df.withColumn("username", F.lower(F.trim(F.col("username"))))
    if "joined" in df.columns:
        df = df.withColumn("joined_at_utc", F.from_unixtime(F.col("joined")).cast("timestamp")).drop("joined")
    if "last_online" in df.columns:
        df = df.withColumn("last_online_utc", F.from_unixtime(F.col("last_online")).cast("timestamp")).drop("last_online")
    if "country" in df.columns:
        df = df.withColumn("country_code", F.regexp_extract(F.col("country"), r"/([A-Z]{2})$", 1)).drop("country")

    df = df.withColumn("ingested_at", F.lit(DATE_VERSION)).dropDuplicates(["username"])
    save_parquet(df, "players/profiles")


# ─────────────────────────────────────────
# 3. STATS JOUEURS
# ─────────────────────────────────────────
def format_stats():
    log("📈 [3/4] Formatting Stats Joueurs...")
    raw_path = f"{RAW_PATH}/players/stats/{DATE_VERSION}/stats.json"
    raw = spark.read.option("multiline", "true").json(raw_path)

    df = raw
    if "username" in df.columns:
        df = df.withColumn("username", F.lower(F.trim(F.col("username"))))

    df = df.withColumn("ingested_at", F.lit(DATE_VERSION)).dropDuplicates(["username"])
    save_parquet(df, "players/stats")


# ─────────────────────────────────────────
# 4. PARTIES
# ─────────────────────────────────────────
def format_games():
    log("♟️  [4/4] Formatting Parties...")
    raw_path = f"{RAW_PATH}/games/{DATE_VERSION}/games_2026_05.json"
    raw = spark.read.option("multiline", "true").json(raw_path)

    df = raw
    if "end_time" in df.columns:
        df = df.withColumn("end_time_utc", F.from_unixtime(F.col("end_time")).cast("timestamp")) \
               .withColumn("game_date", F.to_date(F.col("end_time_utc"))) \
               .withColumn("game_hour", F.hour(F.col("end_time_utc")))

    if "white" in df.columns and "black" in df.columns:
        df = df.withColumn("rating_diff", F.abs(
            F.coalesce(F.col("white.rating"), F.lit(0)) -
            F.coalesce(F.col("black.rating"), F.lit(0))
        ))

    if "eco" in df.columns:
        df = df.withColumnRenamed("eco", "opening_eco")

    df = df.withColumn("ingested_at", F.lit(DATE_VERSION))
    if "url" in df.columns:
        df = df.dropDuplicates(["url"])

    save_parquet(df, "games")


# ─────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────
if __name__ == "__main__":
    log("=" * 55)
    log("  🔥 FORMATTING Spark - Datalake FORMATTED Layer")
    log(f"  📅 Date : {DATE_VERSION}")
    log("=" * 55 + "\n")

    try:
        format_leaderboards()
        format_profiles()
        format_stats()
        format_games()
        log("✅ Formatting terminé !")
        log(f"📁 Données Parquet dans : {FORMATTED_PATH}/")
    except Exception as e:
        log(f"❌ Erreur : {e}")
        import traceback
        traceback.print_exc()
    finally:
        spark.stop()