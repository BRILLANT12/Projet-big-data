"""
UCL Big Data Project - Script de Combination
Architecture Datalake - Couche USAGE
Croisement des sources formatted/ -> usage/

Outputs :
  1. match_insights         : matchs UCL enrichis avec stats equipes
  2. team_performance       : KPIs par equipe (classement + historique)
  3. historical_comparison  : comparaison UCL vs historique PL
"""

import sys
import os
from datetime import datetime

def log(msg):
    print(msg, flush=True)

log("Demarrage Combination Spark...")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import LAYERS

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

log("Imports OK")

DATE_VERSION   = datetime.today().strftime("%Y-%m-%d")
FORMATTED_PATH = LAYERS["formatted"]   # data/formatted
USAGE_PATH     = LAYERS["usage"]       # data/usage

spark = SparkSession.builder \
    .appName("UCL_Combination") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
log("Spark session OK\n")


def save_parquet(df, entity):
    path = f"{USAGE_PATH}/{entity}/{DATE_VERSION}"
    os.makedirs(path, exist_ok=True)
    df.write.mode("overwrite").parquet(path)
    log(f"  OK {path} ({df.count()} lignes, {len(df.columns)} colonnes)\n")


# ─────────────────────────────────────────
# LECTURE DES DONNEES FORMATTED
# ─────────────────────────────────────────
log("Lecture des donnees formatted...")

df_matches   = spark.read.parquet(f"{FORMATTED_PATH}/football-data/matches/{DATE_VERSION}")
df_standings = spark.read.parquet(f"{FORMATTED_PATH}/football-data/standings/{DATE_VERSION}")
df_teams     = spark.read.parquet(f"{FORMATTED_PATH}/football-data/teams/{DATE_VERSION}")
df_history   = spark.read.parquet(f"{FORMATTED_PATH}/open-football/matches/{DATE_VERSION}")

log(f"  Matchs UCL      : {df_matches.count()} lignes")
log(f"  Classements     : {df_standings.count()} lignes")
log(f"  Equipes         : {df_teams.count()} lignes")
log(f"  Historique PL   : {df_history.count()} lignes\n")


# ─────────────────────────────────────────
# 1. MATCH INSIGHTS
#    Matchs UCL enrichis avec infos equipes (pays, stade, coach)
# ─────────────────────────────────────────
log("[1/3] Construction Match Insights...")

# Infos equipe domicile
teams_home = df_teams.select(
    F.col("team_id").alias("home_team_id"),
    F.col("country").alias("home_country"),
    F.col("venue").alias("home_venue"),
    F.col("coach_name").alias("home_coach"),
    F.col("founded").alias("home_founded"),
)

# Infos equipe exterieure
teams_away = df_teams.select(
    F.col("team_id").alias("away_team_id"),
    F.col("country").alias("away_country"),
    F.col("venue").alias("away_venue"),
    F.col("coach_name").alias("away_coach"),
)

# Classement equipe domicile
standings_home = df_standings.select(
    F.col("team_id").alias("home_team_id"),
    F.col("rank").alias("home_rank"),
    F.col("points").alias("home_points"),
    F.col("win_rate").alias("home_win_rate"),
    F.col("goals_per_game").alias("home_goals_per_game"),
    F.col("form").alias("home_form"),
)

# Classement equipe exterieure
standings_away = df_standings.select(
    F.col("team_id").alias("away_team_id"),
    F.col("rank").alias("away_rank"),
    F.col("points").alias("away_points"),
    F.col("win_rate").alias("away_win_rate"),
    F.col("goals_per_game").alias("away_goals_per_game"),
    F.col("form").alias("away_form"),
)

df_match_insights = df_matches \
    .join(teams_home,     on="home_team_id", how="left") \
    .join(teams_away,     on="away_team_id", how="left") \
    .join(standings_home, on="home_team_id", how="left") \
    .join(standings_away, on="away_team_id", how="left") \
    .withColumn("rank_diff",
        F.abs(F.col("home_rank") - F.col("away_rank"))) \
    .withColumn("is_upset",
        F.when(
            (F.col("home_win") == True) & (F.col("home_rank") > F.col("away_rank")), True
        ).when(
            (F.col("away_win") == True) & (F.col("away_rank") > F.col("home_rank")), True
        ).otherwise(False)) \
    .withColumn("match_label",
        F.concat_ws(" vs ", F.col("home_team"), F.col("away_team"))) \
    .withColumn("score_label",
        F.concat_ws("-",
            F.coalesce(F.col("goals_home").cast("string"), F.lit("?")),
            F.coalesce(F.col("goals_away").cast("string"), F.lit("?")))) \
    .withColumn("snapshot_date", F.lit(DATE_VERSION))

log(f"  {df_match_insights.count()} matchs enrichis")
save_parquet(df_match_insights, "match_insights")


# ─────────────────────────────────────────
# 2. TEAM PERFORMANCE
#    KPIs consolides par equipe UCL
# ─────────────────────────────────────────
log("[2/3] Construction Team Performance...")

# Buts marques en tant que domicile
home_stats = df_matches.groupBy("home_team_id").agg(
    F.count("match_id").alias("home_games"),
    F.sum("goals_home").alias("home_goals_scored"),
    F.sum("goals_away").alias("home_goals_conceded"),
    F.sum(F.col("home_win").cast("int")).alias("home_wins"),
)

# Buts marques en tant qu exterieur
away_stats = df_matches.groupBy("away_team_id").agg(
    F.count("match_id").alias("away_games"),
    F.sum("goals_away").alias("away_goals_scored"),
    F.sum("goals_home").alias("away_goals_conceded"),
    F.sum(F.col("away_win").cast("int")).alias("away_wins"),
)

df_team_perf = df_standings \
    .join(df_teams.select("team_id", "country", "venue", "coach_name", "founded"),
          on="team_id", how="left") \
    .join(home_stats, df_standings["team_id"] == home_stats["home_team_id"], how="left") \
    .join(away_stats, df_standings["team_id"] == away_stats["away_team_id"], how="left") \
    .withColumn("total_games",
        F.coalesce(F.col("home_games"), F.lit(0)) +
        F.coalesce(F.col("away_games"), F.lit(0))) \
    .withColumn("total_goals_scored",
        F.coalesce(F.col("home_goals_scored"), F.lit(0)) +
        F.coalesce(F.col("away_goals_scored"), F.lit(0))) \
    .withColumn("total_goals_conceded",
        F.coalesce(F.col("home_goals_conceded"), F.lit(0)) +
        F.coalesce(F.col("away_goals_conceded"), F.lit(0))) \
    .withColumn("home_advantage",
        F.round(
            F.coalesce(F.col("home_goals_scored"), F.lit(0)) -
            F.coalesce(F.col("away_goals_scored"), F.lit(0)), 1)) \
    .withColumn("snapshot_date", F.lit(DATE_VERSION)) \
    .drop("home_team_id", "away_team_id")

log(f"  {df_team_perf.count()} equipes enrichies")
save_parquet(df_team_perf, "team_performance")


# ─────────────────────────────────────────
# 3. HISTORICAL COMPARISON
#    Stats agregees par saison (historique PL)
#    pour comparer avec la saison UCL courante
# ─────────────────────────────────────────
log("[3/3] Construction Historical Comparison...")

df_hist_agg = df_history \
    .groupBy("season", "competition") \
    .agg(
        F.count("*").alias("total_matches"),
        F.round(F.avg("total_goals"), 2).alias("avg_goals_per_match"),
        F.sum(F.when(F.col("winner") == "DRAW", 1).otherwise(0)).alias("total_draws"),
        F.max("total_goals").alias("max_goals_match"),
        F.round(F.avg(F.col("goals_home")), 2).alias("avg_home_goals"),
        F.round(F.avg(F.col("goals_away")), 2).alias("avg_away_goals"),
        F.sum(F.when(F.col("goals_home") > F.col("goals_away"), 1).otherwise(0)).alias("home_wins"),
        F.sum(F.when(F.col("goals_away") > F.col("goals_home"), 1).otherwise(0)).alias("away_wins"),
    ) \
    .withColumn("draw_rate",
        F.round(F.col("total_draws") / F.col("total_matches") * 100, 1)) \
    .withColumn("home_win_rate",
        F.round(F.col("home_wins") / F.col("total_matches") * 100, 1)) \
    .withColumn("away_win_rate",
        F.round(F.col("away_wins") / F.col("total_matches") * 100, 1)) \
    .withColumn("snapshot_date", F.lit(DATE_VERSION)) \
    .orderBy("season")

# Ajouter une ligne UCL 2024 pour comparaison
ucl_agg = df_matches.agg(
    F.count("*").alias("total_matches"),
    F.round(F.avg("total_goals"), 2).alias("avg_goals_per_match"),
    F.sum(F.col("is_draw").cast("int")).alias("total_draws"),
    F.max("total_goals").alias("max_goals_match"),
    F.round(F.avg(F.col("goals_home")), 2).alias("avg_home_goals"),
    F.round(F.avg(F.col("goals_away")), 2).alias("avg_away_goals"),
    F.sum(F.col("home_win").cast("int")).alias("home_wins"),
    F.sum(F.col("away_win").cast("int")).alias("away_wins"),
) \
.withColumn("season", F.lit("2024-25")) \
.withColumn("competition", F.lit("UEFA Champions League")) \
.withColumn("draw_rate",
    F.round(F.col("total_draws") / F.col("total_matches") * 100, 1)) \
.withColumn("home_win_rate",
    F.round(F.col("home_wins") / F.col("total_matches") * 100, 1)) \
.withColumn("away_win_rate",
    F.round(F.col("away_wins") / F.col("total_matches") * 100, 1)) \
.withColumn("snapshot_date", F.lit(DATE_VERSION))

df_comparison = df_hist_agg.union(ucl_agg.select(df_hist_agg.columns))

log(f"  {df_comparison.count()} lignes de comparaison")
df_comparison.show(truncate=False)
save_parquet(df_comparison, "historical_comparison")


log("Combination terminee !")
log(f"Usage dans : {USAGE_PATH}/")
spark.stop()