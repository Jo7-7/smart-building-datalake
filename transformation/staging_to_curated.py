"""
Construction de la zone Curated BigQuery a partir de la table Staging longue.

Ce script lit la table Staging unifiee stg_sensor_timeseries (format long, une
ligne par mesure) et produit trois tables analytiques Curated, en respectant les
granularites reelles des donnees :

  1. cur_energy_by_device   : pivot large par (event_time, device), mesures
                              electriques. Sert de table de features au ML.
  2. cur_environment_by_room: pivot large par (event_time, room), temperature,
                              humidite, presence.
  3. cur_daily_summary      : agregats journaliers par entite, plus la qualite
                              d'air exterieure moyenne du jour.

Choix de conception :
  - L'entite agregee GENERAL (famille power_w, valeurs nulles) est EXCLUE de
    cur_energy_by_device, qui ne doit contenir que des appareils individuels.
  - Les variantes de pieces cote motion (Lab Motion, Lab Open colsed door) sont
    normalisees vers une piece canonique pour s'aligner avec temperature/humidite.
  - La qualite d'air (entity OUTDOOR, familles air_*) est un signal exterieur
    unique, rattache au niveau journalier plutot qu'a une entite interne.

Usage:
    python transformation/staging_to_curated.py \
        --dataset-staging staging \
        --dataset-curated curated \
        --staging-table stg_sensor_timeseries \
        --gcp-project-id smart-building-datalake \
        --write-mode WRITE_TRUNCATE
"""

import argparse
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from google.cloud import bigquery
from numba import njit


# Familles electriques pivotees dans cur_energy_by_device (grain = appareil).
DEVICE_METRIC_FAMILIES = [
    "power_w",
    "apparent_power_va",
    "voltage_v",
    "current_a",
    "energy_kwh_today",
    "energy_kwh_total",
]

# Familles environnementales pivotees dans cur_environment_by_room (grain = piece).
ROOM_METRIC_FAMILIES = [
    "temperature_c",
    "humidity_pct",
    "motion_state",
]

# Familles de qualite d'air exterieure (grain = site, signal unique).
AIR_METRIC_FAMILIES = [
    "air_pm2_5",
    "air_pm10",
    "air_carbon_monoxide",
    "air_nitrogen_dioxide",
    "air_ozone",
    "air_european_aqi",
]

# Entite agregee du batiment, a exclure du grain appareil.
GENERAL_ENTITY = "GENERAL"

# Taille de fenetre (nb de points) du z-score glissant sur la puissance.
ROLLING_WINDOW = 12


@njit(cache=True)
def rolling_zscore(values, window):
    """
    Z-score glissant causal : pour chaque point i, standardise values[i] par
    rapport a la moyenne et l'ecart-type des `window` derniers points.

    Boucle numerique compilee en code natif par Numba (Cours 2 §7). Non
    vectorisable proprement a cause de la fenetre glissante et de la gestion
    des NaN. Ignore les NaN dans la fenetre ; renvoie 0.0 si l'ecart-type est
    nul ou si la valeur courante est manquante.

    Parameters
    ----------
    values : np.ndarray[float64]
        Serie temporelle triee (ordre chronologique).
    window : int
        Taille de la fenetre glissante.

    Returns
    -------
    np.ndarray[float64]
        Z-score glissant, meme longueur que values.
    """
    n = len(values)
    out = np.zeros(n)
    for i in range(n):
        lo = i - window + 1
        if lo < 0:
            lo = 0
        s = 0.0
        c = 0
        for j in range(lo, i + 1):
            v = values[j]
            if not np.isnan(v):
                s += v
                c += 1
        if c == 0 or np.isnan(values[i]):
            out[i] = 0.0
            continue
        mu = s / c
        var = 0.0
        for j in range(lo, i + 1):
            v = values[j]
            if not np.isnan(v):
                var += (v - mu) * (v - mu)
        sd = (var / c) ** 0.5
        out[i] = (values[i] - mu) / sd if sd > 0 else 0.0
    return out


def rolling_zscore_naive(values, window):
    """
    Version Python pure du z-score glissant (baseline du benchmark Numba).
    Meme logique que rolling_zscore, mais interpretee ligne a ligne.
    """
    n = len(values)
    out = np.zeros(n)
    for i in range(n):
        lo = max(0, i - window + 1)
        w = [values[j] for j in range(lo, i + 1) if not np.isnan(values[j])]
        if not w or np.isnan(values[i]):
            out[i] = 0.0
            continue
        mu = sum(w) / len(w)
        sd = (sum((x - mu) ** 2 for x in w) / len(w)) ** 0.5
        out[i] = (values[i] - mu) / sd if sd > 0 else 0.0
    return out


def add_rolling_zscore(energy_df, window=ROLLING_WINDOW, column="power_w", func=rolling_zscore):
    """
    Ajoute une colonne '{column}_zscore' a cur_energy_by_device : z-score
    glissant calcule INDEPENDAMMENT PAR APPAREIL.

    energy_df doit etre trie par (device, event_time) — ce que garantit
    build_energy_by_device. On calcule chaque appareil sur ses propres valeurs
    pour juger chaque machine contre son propre comportement, coherent avec la
    logique 'un Isolation Forest par appareil'.

    Parameters
    ----------
    energy_df : pandas.DataFrame
        Table cur_energy_by_device (index 0..n-1, trie par device puis temps).
    window : int
        Taille de la fenetre glissante.
    column : str
        Colonne source (par defaut 'power_w').
    func : callable
        Implementation du z-score glissant (rolling_zscore ou _naive).

    Returns
    -------
    pandas.DataFrame
        Copie enrichie de la colonne '{column}_zscore'.
    """
    df = energy_df.copy()
    values = df[column].to_numpy(dtype=np.float64)
    out = np.zeros(len(df), dtype=np.float64)
    for _, idx in df.groupby("device", sort=False).groups.items():
        positions = np.asarray(idx, dtype=np.int64)
        out[positions] = func(values[positions], window)
    df[f"{column}_zscore"] = out
    return df


def parse_args():
    """
    Parse les arguments de ligne de commande.
    """
    parser = argparse.ArgumentParser(
        description="Construit la zone Curated BigQuery a partir de la Staging longue."
    )
    parser.add_argument("--dataset-staging", type=str, required=True)
    parser.add_argument("--dataset-curated", type=str, required=True)
    parser.add_argument("--staging-table", type=str, default="stg_sensor_timeseries")
    parser.add_argument("--gcp-project-id", type=str, required=True)
    parser.add_argument(
        "--write-mode",
        type=str,
        choices=["WRITE_APPEND", "WRITE_TRUNCATE"],
        default="WRITE_TRUNCATE",
    )
    parser.add_argument(
        "--benchmark",
        action="store_true",
        help="Compare build_daily_summary (vectorisé) vs iterrows, vérifie "
             "l'égalité des résultats et affiche le speedup."
    )
    return parser.parse_args()


def read_staging(client, project_id, dataset, table):
    """
    Charge l'integralite de la table Staging dans un DataFrame pandas.

    Steps
    -----
    1. Construire l'identifiant complet de la table Staging
    2. Executer un SELECT * et materialiser le resultat en DataFrame
    3. Retourner le DataFrame brut pour transformation locale
    """
    table_id = f"{project_id}.{dataset}.{table}"
    query = f"SELECT * FROM `{table_id}`"
    return client.query(query).to_dataframe()


def normalize_room(entity_name):
    """
    Normalise une entite environnementale vers une piece canonique.

    Les capteurs de presence portent des libelles comme 'Lab Motion' ou
    'Lab Open colsed door', alors que temperature et humidite portent 'Lab'.
    On ramene toutes ces variantes a la piece de base pour aligner les mesures.

    Steps
    -----
    1. Detecter le prefixe de piece connu dans le libelle
    2. Retourner la piece canonique correspondante
    3. A defaut, retourner le libelle d'origine nettoye
    """
    name = entity_name.strip()
    for room in ("Lab", "Kitchen", "Mailroom"):
        if name.lower().startswith(room.lower()):
            return room
    return name


def build_energy_by_device(staging_df):
    """
    Construit cur_energy_by_device par pivot des familles electriques.

    Steps
    -----
    1. Filtrer les familles electriques et exclure l'entite GENERAL
    2. Pivoter du format long vers le large sur (event_time, entity_name)
    3. Garantir la presence de toutes les colonnes de mesure attendues
    4. Renommer entity_name en device et trier le resultat
    """
    mask = (
        staging_df["metric_family"].isin(DEVICE_METRIC_FAMILIES)
        & (staging_df["entity_name"] != GENERAL_ENTITY)
    )
    subset = staging_df.loc[mask].copy()

    pivot = subset.pivot_table(
        index=["event_time", "entity_name"],
        columns="metric_family",
        values="metric_value",
        aggfunc="mean",
    ).reset_index()

    for family in DEVICE_METRIC_FAMILIES:
        if family not in pivot.columns:
            pivot[family] = pd.NA

    pivot = pivot.rename(columns={"entity_name": "device"})
    pivot.columns.name = None

    ordered = ["event_time", "device"] + DEVICE_METRIC_FAMILIES
    pivot = pivot[ordered].sort_values(["device", "event_time"]).reset_index(drop=True)
    return pivot


def build_environment_by_room(staging_df):
    """
    Construit cur_environment_by_room par pivot des familles environnementales.

    Steps
    -----
    1. Filtrer les familles environnementales
    2. Normaliser entity_name vers une piece canonique
    3. Pivoter du format long vers le large sur (event_time, room)
    4. Garantir les colonnes attendues, trier le resultat
    """
    subset = staging_df.loc[
        staging_df["metric_family"].isin(ROOM_METRIC_FAMILIES)
    ].copy()

    subset["room"] = subset["entity_name"].apply(normalize_room)

    pivot = subset.pivot_table(
        index=["event_time", "room"],
        columns="metric_family",
        values="metric_value",
        aggfunc="mean",
    ).reset_index()

    for family in ROOM_METRIC_FAMILIES:
        if family not in pivot.columns:
            pivot[family] = pd.NA

    pivot.columns.name = None

    ordered = ["event_time", "room"] + ROOM_METRIC_FAMILIES
    pivot = pivot[ordered].sort_values(["room", "event_time"]).reset_index(drop=True)
    return pivot


def build_daily_summary_iterrows(energy_df, environment_df, staging_df):
    """
    Version historique (baseline) construite ligne par ligne avec iterrows().

    Conservée UNIQUEMENT comme référence de comparaison pour le benchmark de
    vectorisation (Cours 2 §5). En production, on utilise build_daily_summary,
    qui produit exactement le même résultat sans boucle Python.
    """
    rows = []

    # 1. Energie : moyenne et max de puissance par jour et appareil
    energy = energy_df.copy()
    energy["day"] = pd.to_datetime(energy["event_time"]).dt.date
    energy_daily = (
        energy.groupby(["day", "device"])
        .agg(
            avg_power_w=("power_w", "mean"),
            max_power_w=("power_w", "max"),
            avg_current_a=("current_a", "mean"),
        )
        .reset_index()
    )
    for _, r in energy_daily.iterrows():
        rows.append(
            {
                "day": r["day"],
                "scope": "device",
                "entity": r["device"],
                "metric": "avg_power_w",
                "value": r["avg_power_w"],
            }
        )
        rows.append(
            {
                "day": r["day"],
                "scope": "device",
                "entity": r["device"],
                "metric": "max_power_w",
                "value": r["max_power_w"],
            }
        )

    # 2. Environnement : temperature et humidite moyennes par jour et piece
    env = environment_df.copy()
    env["day"] = pd.to_datetime(env["event_time"]).dt.date
    env_daily = (
        env.groupby(["day", "room"])
        .agg(
            avg_temperature_c=("temperature_c", "mean"),
            avg_humidity_pct=("humidity_pct", "mean"),
        )
        .reset_index()
    )
    for _, r in env_daily.iterrows():
        rows.append(
            {
                "day": r["day"],
                "scope": "room",
                "entity": r["room"],
                "metric": "avg_temperature_c",
                "value": r["avg_temperature_c"],
            }
        )
        rows.append(
            {
                "day": r["day"],
                "scope": "room",
                "entity": r["room"],
                "metric": "avg_humidity_pct",
                "value": r["avg_humidity_pct"],
            }
        )

    # 3. Qualite d'air : moyenne journaliere par famille air_*
    air = staging_df.loc[
        staging_df["metric_family"].isin(AIR_METRIC_FAMILIES)
    ].copy()
    if not air.empty:
        air["day"] = pd.to_datetime(air["event_time"]).dt.date
        air_daily = (
            air.groupby(["day", "metric_family"])["metric_value"]
            .mean()
            .reset_index()
        )
        for _, r in air_daily.iterrows():
            rows.append(
                {
                    "day": r["day"],
                    "scope": "outdoor",
                    "entity": "OUTDOOR",
                    "metric": r["metric_family"],
                    "value": r["metric_value"],
                }
            )

    summary = pd.DataFrame(
        rows, columns=["day", "scope", "entity", "metric", "value"]
    )
    summary["day"] = pd.to_datetime(summary["day"])
    summary = summary.sort_values(["day", "scope", "entity", "metric"]).reset_index(
        drop=True
    )
    return summary


def build_daily_summary(energy_df, environment_df, staging_df):
    """
    Construit cur_daily_summary, agregats journaliers multi-grains.

    Version VECTORISEE (Cours 2 §5) : au lieu de construire la table ligne par
    ligne avec iterrows() + append (une opération scalaire Python par mesure et
    par jour), on agrège avec groupby puis on passe du format large au format
    long avec melt. L'ensemble est délégué à l'implémentation C de pandas ; le
    résultat est strictement identique à build_daily_summary_iterrows.

    Steps
    -----
    1. Agreger la consommation par jour et par appareil, puis melt (grain device)
    2. Agreger l'environnement par jour et par piece, puis melt (grain room)
    3. Agreger la qualite d'air exterieure par jour (grain outdoor)
    4. Concatener les trois blocs dans un schema long commun, trier
    """
    parts = []

    # 1. Energie : avg/max de puissance par jour et appareil (grain device).
    energy = energy_df.copy()
    energy["day"] = pd.to_datetime(energy["event_time"]).dt.date
    energy_daily = (
        energy.groupby(["day", "device"])
        .agg(
            avg_power_w=("power_w", "mean"),
            max_power_w=("power_w", "max"),
        )
        .reset_index()
    )
    energy_long = energy_daily.melt(
        id_vars=["day", "device"],
        value_vars=["avg_power_w", "max_power_w"],
        var_name="metric",
        value_name="value",
    )
    energy_long["scope"] = "device"
    energy_long = energy_long.rename(columns={"device": "entity"})
    parts.append(energy_long[["day", "scope", "entity", "metric", "value"]])

    # 2. Environnement : temperature et humidite moyennes par jour et piece.
    env = environment_df.copy()
    env["day"] = pd.to_datetime(env["event_time"]).dt.date
    env_daily = (
        env.groupby(["day", "room"])
        .agg(
            avg_temperature_c=("temperature_c", "mean"),
            avg_humidity_pct=("humidity_pct", "mean"),
        )
        .reset_index()
    )
    env_long = env_daily.melt(
        id_vars=["day", "room"],
        value_vars=["avg_temperature_c", "avg_humidity_pct"],
        var_name="metric",
        value_name="value",
    )
    env_long["scope"] = "room"
    env_long = env_long.rename(columns={"room": "entity"})
    parts.append(env_long[["day", "scope", "entity", "metric", "value"]])

    # 3. Qualite d'air : moyenne journaliere par famille air_* (grain outdoor).
    air = staging_df.loc[
        staging_df["metric_family"].isin(AIR_METRIC_FAMILIES)
    ].copy()
    if not air.empty:
        air["day"] = pd.to_datetime(air["event_time"]).dt.date
        air_daily = (
            air.groupby(["day", "metric_family"])["metric_value"]
            .mean()
            .reset_index()
        )
        air_daily["scope"] = "outdoor"
        air_daily["entity"] = "OUTDOOR"
        air_daily = air_daily.rename(
            columns={"metric_family": "metric", "metric_value": "value"}
        )
        parts.append(air_daily[["day", "scope", "entity", "metric", "value"]])

    if parts:
        summary = pd.concat(parts, ignore_index=True)
    else:
        summary = pd.DataFrame(columns=["day", "scope", "entity", "metric", "value"])

    summary["day"] = pd.to_datetime(summary["day"])
    summary = summary.sort_values(["day", "scope", "entity", "metric"]).reset_index(
        drop=True
    )
    return summary


def load_to_bigquery(client, df, project_id, dataset, table, write_mode):
    """
    Charge un DataFrame dans une table Curated BigQuery (schema auto-detecte).

    Steps
    -----
    1. Construire l'identifiant complet de la table cible
    2. Configurer le job de chargement avec le mode d'ecriture demande
    3. Lancer le chargement et attendre sa fin
    """
    table_id = f"{project_id}.{dataset}.{table}"
    job_config = bigquery.LoadJobConfig(write_disposition=write_mode)
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()


def main():
    """
    Point d'entree principal du script.

    Steps
    -----
    1. Lire la table Staging complete
    2. Construire les trois DataFrames Curated
    3. Charger chaque table dans le dataset Curated
    4. Recompter et afficher un resume de validation
    """
    args = parse_args()
    started_at = datetime.now(timezone.utc)

    client = bigquery.Client(project=args.gcp_project_id)

    print("=== Staging vers Curated ===")
    print(f"Dataset Staging : {args.dataset_staging}")
    print(f"Dataset Curated : {args.dataset_curated}")
    print(f"Table Staging   : {args.staging_table}")
    print(f"Write mode      : {args.write_mode}")

    staging_df = read_staging(
        client=client,
        project_id=args.gcp_project_id,
        dataset=args.dataset_staging,
        table=args.staging_table,
    )
    print(f"\nLignes Staging lues : {len(staging_df)}")

    energy_df = build_energy_by_device(staging_df)
    environment_df = build_environment_by_room(staging_df)

    if args.benchmark:
        # Baseline iterrows (boucle Python scalaire).
        start = time.perf_counter()
        summary_iter = build_daily_summary_iterrows(
            energy_df, environment_df, staging_df
        )
        t_iterrows = time.perf_counter() - start

        # Version vectorisée (groupby + melt, délégué au C de pandas).
        start = time.perf_counter()
        summary_df = build_daily_summary(energy_df, environment_df, staging_df)
        t_vectorized = time.perf_counter() - start

        # Vérification de non-régression : résultats strictement identiques.
        try:
            pd.testing.assert_frame_equal(
                summary_iter, summary_df, check_dtype=False
            )
            identical = "OUI"
        except AssertionError:
            identical = "NON (écart détecté !)"

        speedup = t_iterrows / t_vectorized if t_vectorized > 0 else float("inf")
        print("\n=== Benchmark vectorisation (Cours 2) ===")
        print(f"iterrows   : {t_iterrows*1000:.1f} ms")
        print(f"vectorisé  : {t_vectorized*1000:.1f} ms")
        print(f"Speedup    : {speedup:.1f}x")
        print(f"Résultats identiques : {identical}")
    else:
        summary_df = build_daily_summary(energy_df, environment_df, staging_df)

    # Enrichissement Numba : z-score glissant de la puissance, par appareil.
    # Ajoute la colonne power_w_zscore a cur_energy_by_device (feature d'anomalie).
    if args.benchmark:
        # Warm-up : le 1er appel @njit compile la fonction (on ne le chronometre pas).
        _ = rolling_zscore(np.zeros(5, dtype=np.float64), ROLLING_WINDOW)

        start = time.perf_counter()
        energy_naive = add_rolling_zscore(energy_df, func=rolling_zscore_naive)
        t_naive = time.perf_counter() - start

        start = time.perf_counter()
        energy_df = add_rolling_zscore(energy_df, func=rolling_zscore)
        t_numba = time.perf_counter() - start

        identical = np.allclose(
            energy_naive["power_w_zscore"].to_numpy(),
            energy_df["power_w_zscore"].to_numpy(),
            equal_nan=True,
        )
        speedup = t_naive / t_numba if t_numba > 0 else float("inf")
        print("\n=== Benchmark Numba (Cours 2) ===")
        print(f"Python pur : {t_naive*1000:.1f} ms")
        print(f"Numba      : {t_numba*1000:.2f} ms")
        print(f"Speedup    : {speedup:.0f}x")
        print(f"Résultats identiques : {'OUI' if identical else 'NON (écart !)'}")
    else:
        energy_df = add_rolling_zscore(energy_df, func=rolling_zscore)

    load_to_bigquery(
        client, energy_df, args.gcp_project_id,
        args.dataset_curated, "cur_energy_by_device", args.write_mode,
    )
    load_to_bigquery(
        client, environment_df, args.gcp_project_id,
        args.dataset_curated, "cur_environment_by_room", args.write_mode,
    )
    load_to_bigquery(
        client, summary_df, args.gcp_project_id,
        args.dataset_curated, "cur_daily_summary", args.write_mode,
    )

    finished_at = datetime.now(timezone.utc)

    # Validation finale : recompte de ce qui a ete produit dans chaque table.
    print("\n=== Resume ===")
    print(f"cur_energy_by_device    : {len(energy_df)} lignes, "
          f"{energy_df['device'].nunique()} appareils")
    print(f"cur_environment_by_room : {len(environment_df)} lignes, "
          f"{environment_df['room'].nunique()} pieces")
    print(f"cur_daily_summary       : {len(summary_df)} lignes")
    print(f"Appareils               : {sorted(energy_df['device'].unique().tolist())}")
    print(f"Pieces                  : {sorted(environment_df['room'].unique().tolist())}")
    print(f"Debut                   : {started_at.isoformat()}")
    print(f"Fin                     : {finished_at.isoformat()}")
    print("Statut                  : success")


if __name__ == "__main__":
    main()