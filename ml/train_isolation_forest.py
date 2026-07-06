"""
Entrainement d'un modele Isolation Forest de detection d'anomalies energetiques.

Ce script lit la table Curated cur_energy_by_device (une ligne par appareil et
par horodatage, avec les mesures electriques en colonnes), entraine un modele
Isolation Forest par appareil sur ses propres features, puis sauvegarde
l'ensemble des modeles dans la zone Raw (MinIO) sous le prefixe models/.

Detecter par appareil permet de juger chaque machine contre son propre
comportement normal : un pic de 200 W est anormal pour une bouilloire au repos
mais routinier pour un frigo en degivrage.

Usage:
    python ml/train_isolation_forest.py \
        --dataset-curated curated \
        --table cur_energy_by_device \
        --gcp-project-id smart-building-datalake \
        --bucket raw \
        --model-prefix models \
        --contamination 0.02 \
        --minio-endpoint minio:9000 \
        --minio-access-key minio \
        --minio-secret-key minio123
"""

import argparse
import io
import pickle
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone

from google.cloud import bigquery
from minio import Minio
from sklearn.ensemble import IsolationForest


# Features electriques utilisees pour le scoring (memes colonnes que Curated).
FEATURE_COLUMNS = [
    "power_w",
    "apparent_power_va",
    "voltage_v",
    "current_a",
    "energy_kwh_today",
    "energy_kwh_total",
]


def parse_args():
    """
    Parse les arguments de ligne de commande.
    """
    parser = argparse.ArgumentParser(
        description="Entraine un Isolation Forest par appareil et sauvegarde les modeles dans MinIO."
    )
    parser.add_argument("--dataset-curated", type=str, required=True)
    parser.add_argument("--table", type=str, default="cur_energy_by_device")
    parser.add_argument("--gcp-project-id", type=str, required=True)
    parser.add_argument("--bucket", type=str, required=True)
    parser.add_argument("--model-prefix", type=str, default="models")
    parser.add_argument("--contamination", type=float, default=0.02)
    parser.add_argument("--minio-endpoint", type=str, required=True)
    parser.add_argument("--minio-access-key", type=str, required=True)
    parser.add_argument("--minio-secret-key", type=str, required=True)
    parser.add_argument("--secure", action="store_true")
    parser.add_argument(
        "--parallel",
        action="store_true",
        help="Entraîne les modèles en parallèle via ProcessPoolExecutor (CPU-bound)."
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=4,
        help="Nombre de processus pour l'entraînement parallèle."
    )
    parser.add_argument(
        "--benchmark",
        action="store_true",
        help="Compare l'entraînement séquentiel et parallèle, puis affiche le speedup."
    )
    return parser.parse_args()


def read_curated_features(client, project_id, dataset, table):
    """
    Charge la table de features Curated dans un DataFrame pandas.

    Steps
    -----
    1. Construire l'identifiant complet de la table
    2. Executer un SELECT * et materialiser le resultat
    3. Retourner le DataFrame pour entrainement local
    """
    table_id = f"{project_id}.{dataset}.{table}"
    query = f"SELECT * FROM `{table_id}`"
    return client.query(query).to_dataframe()


def train_one_model(device_df, contamination):
    """
    Entraine un Isolation Forest sur les features d'un seul appareil.

    Steps
    -----
    1. Selectionner les colonnes de features et remplir les valeurs manquantes
    2. Instancier un Isolation Forest avec le taux de contamination donne
    3. Ajuster le modele sur les features de l'appareil
    4. Retourner le modele entraine
    """
    features = device_df[FEATURE_COLUMNS].fillna(0.0)
    model = IsolationForest(
        contamination=contamination,
        random_state=42,
        n_estimators=100,
    )
    model.fit(features)
    return model


def train_one_device_worker(payload):
    """
    Worker de process : entraîne le modèle d'un appareil et le renvoie.

    Défini au niveau module (donc picklable) car ProcessPoolExecutor sérialise
    la fonction et ses arguments pour les envoyer aux processus enfants — c'est
    le coût de communication du multiprocessing évoqué en cours. Le worker fait
    UNIQUEMENT du calcul (CPU-bound) : pas d'I/O MinIO ici, la sauvegarde reste
    dans le process principal.

    Parameters
    ----------
    payload : tuple
        (device, device_df, contamination)

    Returns
    -------
    tuple
        (device, n_rows, model)
    """
    device, device_df, contamination = payload
    model = train_one_model(device_df, contamination)
    return device, len(device_df), model


def build_training_payloads(df, devices, contamination, min_rows=10):
    """
    Prépare la liste des (device, device_df, contamination) à entraîner,
    en écartant les appareils avec trop peu de données.
    """
    payloads = []
    for device in devices:
        device_df = df[df["device"] == device]
        if len(device_df) < min_rows:
            print(f"[SKIP] {device} : trop peu de donnees ({len(device_df)} lignes)")
            continue
        payloads.append((device, device_df, contamination))
    return payloads


def train_sequential(payloads):
    """
    Entraînement séquentiel (baseline). Retourne [(device, n_rows, model), ...].
    """
    return [train_one_device_worker(p) for p in payloads]


def train_parallel(payloads, max_workers):
    """
    Entraînement parallèle via ProcessPoolExecutor (CPU-bound → multiprocessing,
    contourne le GIL). Chaque appareil est entraîné dans un processus séparé ;
    le modèle est sérialisé pour revenir au process principal.
    """
    with ProcessPoolExecutor(max_workers=max_workers) as executor:
        return list(executor.map(train_one_device_worker, payloads))


def save_model_to_minio(client, bucket, prefix, device, model):
    """
    Serialise un modele et le televerse dans MinIO sous models/<device>.pkl.

    Steps
    -----
    1. Serialiser le modele en memoire avec pickle
    2. Construire la cle objet a partir du nom d'appareil normalise
    3. Televerser l'objet dans le bucket Raw
    """
    payload = pickle.dumps(model)
    safe_device = device.replace(" ", "_")
    object_name = f"{prefix}/{safe_device}.pkl"
    client.put_object(
        bucket_name=bucket,
        object_name=object_name,
        data=io.BytesIO(payload),
        length=len(payload),
        content_type="application/octet-stream",
    )
    return object_name


def main():
    """
    Point d'entree principal du script.

    Steps
    -----
    1. Lire la table de features Curated
    2. Pour chaque appareil, entrainer un Isolation Forest dedie
    3. Sauvegarder chaque modele dans MinIO
    4. Afficher un resume de validation
    """
    args = parse_args()
    started_at = datetime.now(timezone.utc)

    bq_client = bigquery.Client(project=args.gcp_project_id)
    minio_client = Minio(
        endpoint=args.minio_endpoint,
        access_key=args.minio_access_key,
        secret_key=args.minio_secret_key,
        secure=args.secure,
    )

    print("=== Entrainement Isolation Forest (par appareil) ===")
    print(f"Table features : {args.dataset_curated}.{args.table}")
    print(f"Contamination  : {args.contamination}")
    print(f"Bucket modeles : {args.bucket}/{args.model_prefix}")

    df = read_curated_features(
        bq_client, args.gcp_project_id, args.dataset_curated, args.table
    )
    print(f"\nLignes de features lues : {len(df)}")

    devices = sorted(df["device"].unique().tolist())
    payloads = build_training_payloads(df, devices, args.contamination)

    # --- Entraînement : séquentiel, parallèle, ou benchmark des deux ---
    if args.benchmark:
        start = time.perf_counter()
        results_seq = train_sequential(payloads)
        t_sequential = time.perf_counter() - start

        start = time.perf_counter()
        results = train_parallel(payloads, args.max_workers)
        t_parallel = time.perf_counter() - start

        speedup = t_sequential / t_parallel if t_parallel > 0 else float("inf")
        print("\n=== Benchmark entrainement (Cours 2, CPU-bound) ===")
        print(f"Séquentiel : {t_sequential*1000:.1f} ms")
        print(f"Parallèle  : {t_parallel*1000:.1f} ms ({args.max_workers} processus)")
        print(f"Speedup    : {speedup:.2f}x")
        if speedup < 1:
            print("Note : < 1 = le coût de création des processus + sérialisation "
                  "dépasse le temps de calcul (modèles trop petits). Attendu à cette "
                  "échelle ; le multiprocessing paie sur des charges plus lourdes.")
    elif args.parallel:
        results = train_parallel(payloads, args.max_workers)
    else:
        results = train_sequential(payloads)

    # --- Sauvegarde des modèles dans MinIO (I/O, dans le process principal) ---
    trained = []
    for device, n_rows, model in results:
        object_name = save_model_to_minio(
            minio_client, args.bucket, args.model_prefix, device, model
        )
        trained.append((device, n_rows, object_name))
        print(f"[OK] {device} : entraine sur {n_rows} lignes -> {object_name}")

    finished_at = datetime.now(timezone.utc)

    print("\n=== Resume ===")
    print(f"Appareils entraines : {len(trained)}")
    print(f"Mode                : "
          f"{'benchmark' if args.benchmark else ('parallèle' if args.parallel else 'séquentiel')}")
    print(f"Debut               : {started_at.isoformat()}")
    print(f"Fin                 : {finished_at.isoformat()}")
    print("Statut              : success")


if __name__ == "__main__":
    main()