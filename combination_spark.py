"""
Chess.com - Script de Combination avec Spark v2
Architecture Datalake - Couche USAGE
- Join leaderboards + profils + stats
- Production d'un classement enrichi des meilleurs joueurs
"""

import sys
import os

def log(msg):
    print(msg, flush=True)
    sys.stdout.flush()

log("🚀 Démarrage du script de Combination...")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

log("✅ Import Spark OK")

# ─────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────
DATE_VERSION   = "2026-05-04"
FORMATTED_PATH = "formatted/chesscom"
USAGE_PATH     = "usage/chesscom"

# ─────────────────────────────────────────
# SPARK SESSION
# ─────────────────────────────────────────
log("⏳ Création session Spark...")

spark = SparkSession.builder \
    .appName("ChessCom_Combination") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
log("✅ Spark session créée !\n")


def save_parquet(df, entity):
    path = f"{USAGE_PATH}/{entity}/{DATE_VERSION}"
    os.makedirs(path, exist_ok=True)
    df.write.mode("overwrite").parquet(path)
    log(f"  ✅ Sauvegardé : {path}")
    log(f"  → {df.count()} lignes, {len(df.columns)} colonnes\n")


# ─────────────────────────────────────────
# LECTURE DES DONNÉES FORMATTED
# ─────────────────────────────────────────
log("📂 Lecture des données formatted...")

df_leaderboards = spark.read.parquet(f"{FORMATTED_PATH}/leaderboards/{DATE_VERSION}")
df_profiles     = spark.read.parquet(f"{FORMATTED_PATH}/players/profiles/{DATE_VERSION}")
df_stats        = spark.read.parquet(f"{FORMATTED_PATH}/players/stats/{DATE_VERSION}")
df_games        = spark.read.parquet(f"{FORMATTED_PATH}/games/{DATE_VERSION}")

log(f"  → Leaderboards : {df_leaderboards.count()} lignes")
log(f"  → Profils      : {df_profiles.count()} lignes")
log(f"  → Stats        : {df_stats.count()} lignes")
log(f"  → Parties      : {df_games.count()} lignes")
log(f"  → Colonnes games : {df_games.columns}\n")


# ─────────────────────────────────────────
# 1. MEILLEUR RANG PAR JOUEUR
# ─────────────────────────────────────────
log("🔗 [1/4] Calcul du meilleur rang par joueur...")

window_rank = Window.partitionBy("username").orderBy(F.col("rank").asc())

df_best_rank = df_leaderboards \
    .withColumn("row_num", F.row_number().over(window_rank)) \
    .filter(F.col("row_num") == 1) \
    .select("username", "rank", "score", "category") \
    .withColumnRenamed("rank", "best_rank") \
    .withColumnRenamed("score", "best_score") \
    .withColumnRenamed("category", "best_category")

log(f"  → {df_best_rank.count()} joueurs uniques\n")


# ─────────────────────────────────────────
# 2. STATS DE PARTIES PAR JOUEUR
# ─────────────────────────────────────────
log("🔗 [2/4] Calcul des stats de parties du mois...")

games_cols = df_games.columns

# Détection dynamique des noms de colonnes
def get_col(df, *candidates):
    for c in candidates:
        if c in df.columns:
            return F.col(c)
    return F.lit(None)

white_user = get_col(df_games, "white_username", "white.username")
black_user = get_col(df_games, "black_username", "black.username")
white_res  = get_col(df_games, "white_result", "white.result")
black_res  = get_col(df_games, "black_result", "black.result")
time_cls   = get_col(df_games, "time_class")

df_white = df_games.select(
    white_user.alias("username"),
    white_res.alias("result"),
    time_cls.alias("time_class")
)

df_black = df_games.select(
    black_user.alias("username"),
    black_res.alias("result"),
    time_cls.alias("time_class")
)

df_all_games = df_white.union(df_black)

df_game_stats = df_all_games \
    .groupBy("username") \
    .agg(
        F.count("*").alias("games_this_month"),
        F.sum(F.when(F.col("result") == "win", 1).otherwise(0)).alias("wins_this_month"),
        F.sum(F.when(F.col("result") == "lose", 1).otherwise(0)).alias("losses_this_month"),
        F.sum(F.when(F.col("result") == "draw", 1).otherwise(0)).alias("draws_this_month"),
    ) \
    .withColumn("win_rate_this_month",
        F.round(F.col("wins_this_month") / F.col("games_this_month") * 100, 1)
    )

log(f"  → {df_game_stats.count()} joueurs avec des parties ce mois\n")


# ─────────────────────────────────────────
# 3. JOIN FINAL
# ─────────────────────────────────────────
log("🔗 [3/4] Join final des sources...")

profile_cols = [c for c in ["username", "name", "title", "country_code",
                              "followers", "league", "joined_at_utc", "last_online_utc"]
                if c in df_profiles.columns]

stats_cols = [c for c in ["username", "blitz_rating", "blitz_wins", "blitz_losses",
                            "blitz_draws", "bullet_rating", "rapid_rating",
                            "daily_rating", "tactics_best_rating"]
              if c in df_stats.columns]

df_profiles_clean = df_profiles.select(profile_cols)
df_stats_clean    = df_stats.select(stats_cols)

df_combined = df_best_rank \
    .join(df_profiles_clean, on="username", how="left") \
    .join(df_stats_clean,    on="username", how="left") \
    .join(df_game_stats,     on="username", how="left")

log(f"  → {df_combined.count()} joueurs après join\n")


# ─────────────────────────────────────────
# 4. ENRICHISSEMENT & KPIs
# ─────────────────────────────────────────
log("📊 [4/4] Calcul des KPIs finaux...")

df_final = df_combined \
    .withColumn("global_rank", F.rank().over(
        Window.orderBy(F.col("best_rank").asc())
    )) \
    .withColumn("activity_score",
        F.coalesce(F.col("games_this_month"), F.lit(0)) * 10 +
        F.coalesce(F.col("followers"), F.lit(0)) / 100
    ) \
    .withColumn("snapshot_date", F.lit(DATE_VERSION).cast("date")) \
    .orderBy("best_rank")

log("  → KPIs calculés !\n")

# Aperçu
show_cols = [c for c in ["global_rank", "username", "title", "best_category",
                           "best_rank", "blitz_rating", "games_this_month",
                           "win_rate_this_month", "country_code", "followers"]
             if c in df_final.columns]

log("👀 Aperçu du classement final :")
df_final.select(show_cols).show(20, truncate=False)

# Sauvegarde
save_parquet(df_final, "player_ranking")

# Stats globales
log("📈 Statistiques globales :")
agg_cols = [F.count("username").alias("total_players")]
if "blitz_rating" in df_final.columns:
    agg_cols.append(F.avg("blitz_rating").alias("avg_blitz_rating"))
if "win_rate_this_month" in df_final.columns:
    agg_cols.append(F.avg("win_rate_this_month").alias("avg_win_rate"))
if "games_this_month" in df_final.columns:
    agg_cols.append(F.sum("games_this_month").alias("total_games_this_month"))

df_final.agg(*agg_cols).show()

log("✅ Combination terminée !")
log(f"📁 Données dans : {USAGE_PATH}/player_ranking/{DATE_VERSION}/")

spark.stop()