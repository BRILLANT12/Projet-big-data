# ⚽ UCL Big Data Project — UEFA Champions League

## Architecture Datalake (Spark)

```
API (api-football)
      │
      ▼
   RAW Layer          ← JSON brut horodaté
      │
      ▼ (Spark)
FORMATTED Layer       ← Parquet normalisé, dates UTC, colonnes propres
      │
      ▼ (Spark)
  USAGE Layer         ← Combinaison des sources, KPIs enrichis
      │
      ▼
Elasticsearch         ← Indexation
      │
      ▼
   Kibana             ← Dashboard
```

## Structure du projet

```
ucl_bigdata/
├── dags/
│   └── ucl_dag.py               ← DAG Airflow principal
├── ingestion/
│   └── ingest_ucl.py            ← Appels API → raw/
├── formatting/
│   └── formatting_spark.py      ← raw/ → formatted/ (Parquet, Spark)
├── combination/
│   └── combination_spark.py     ← formatted/ → usage/ (Spark, KPIs)
├── indexing/
│   └── indexing_elastic.py      ← usage/ → Elasticsearch
├── raw/                         ← Données brutes (JSON)
│   └── api-football/
│       ├── matches/<date>/
│       ├── standings/<date>/
│       └── players/<date>/
├── formatted/                   ← Données Parquet normalisées
│   └── api-football/
│       ├── matches/<date>/
│       ├── standings/<date>/
│       └── players/<date>/
├── usage/                       ← Données finales enrichies
│   └── api-football/
│       ├── match_insights/<date>/
│       └── top_scorers_enriched/<date>/
├── .env.example
├── requirements.txt
└── README.md
```

## Sources de données

| Source | Endpoint | Fréquence | Entités |
|--------|----------|-----------|---------|
| api-football (RapidAPI) | /fixtures | Quotidienne | Matchs UCL |
| api-football (RapidAPI) | /standings | Quotidienne | Classements groupes |
| api-football (RapidAPI) | /players/topscorers | Quotidienne | Top buteurs |

## Lancement rapide

```bash
pip install -r requirements.txt
cp .env.example .env   # Remplir API_FOOTBALL_KEY
python ingestion/ingest_ucl.py
python formatting/formatting_spark.py
python combination/combination_spark.py
python indexing/indexing_elastic.py
```
