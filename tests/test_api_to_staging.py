"""Verifie que relancer le chargement de l'API ne cree aucun doublon."""
import sys
from pathlib import Path

import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from transformation.api_to_staging import (  # noqa: E402
    BUSINESS_KEY,
    build_merge_sql,
    deduplicate,
    transform_api_payload,
)


def lignes(fichier, heures, valeur):
    """Fabrique les lignes Staging d'un fichier de l'API."""
    payload = {
        "utc_offset_seconds": 0,
        "hourly_units": {"pm10": "ug/m3"},
        "hourly": {"time": heures, "pm10": [valeur] * len(heures)},
    }
    return transform_api_payload(payload, "air_quality", "OUTDOOR", fichier)


FICHIER_1 = lignes("run_1.json", ["2024-01-01T00:00", "2024-01-01T01:00"], 10.0)
FICHIER_2 = lignes("run_2.json", ["2024-01-01T01:00", "2024-01-01T02:00"], 20.0)


def test_deduplicate_garde_la_mesure_la_plus_recente():
    df = deduplicate(pd.concat([FICHIER_1, FICHIER_2], ignore_index=True))

    assert len(df) == 3
    assert not df.duplicated(subset=BUSINESS_KEY).any()
    heure_commune = df[df["event_time"] == pd.Timestamp("2024-01-01T01:00")]
    assert heure_commune["metric_value"].item() == 20.0


def test_relancer_le_merge_ne_cree_aucun_doublon():
    con = duckdb.connect()
    con.register("premier", FICHIER_1)
    con.execute("CREATE TABLE staging AS SELECT * FROM premier")
    nouveau = deduplicate(pd.concat([FICHIER_1, FICHIER_2], ignore_index=True))
    con.register("nouveau", nouveau)

    for _ in range(3):
        con.execute(build_merge_sql("staging", "nouveau"))

    total, uniques = con.execute(
        "SELECT COUNT(*), COUNT(DISTINCT (event_time, metric_family, entity_name)) FROM staging"
    ).fetchone()
    assert total == uniques == 3
