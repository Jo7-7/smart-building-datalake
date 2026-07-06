"""
Client de benchmark pour les endpoints /ingest et /ingest_fast.

Génère des batches de relevés synthétiques, les envoie aux deux endpoints, et
compare les temps d'exécution (mesurés côté serveur) pour les tailles de batch
demandées par le barème (1 et 100). Produit le tableau à reporter dans la doc.

Usage:
    # L'API doit tourner (docker compose up -d, ou uvicorn api.main:app ...)
    python scripts/bench_ingest.py --base-url http://localhost:8000 --repeat 5
"""

import argparse
import statistics
from datetime import datetime, timedelta

import requests


def make_readings(n, devices=("Fridge", "Kettle", "Desktop")):
    """Construit n relevés synthétiques répartis sur quelques appareils."""
    base = datetime(2024, 1, 1)
    readings = []
    for i in range(n):
        device = devices[i % len(devices)]
        readings.append({
            "device": device,
            "event_time": (base + timedelta(minutes=i)).isoformat() + "Z",
            "power_w": 50.0 + (i % 17) * 3.0,
        })
    return readings


def call(base_url, endpoint, readings):
    """Appelle un endpoint et retourne le temps serveur (ms)."""
    resp = requests.post(
        f"{base_url}{endpoint}",
        json={"data": {"readings": readings}},
        timeout=120,
    )
    resp.raise_for_status()
    return resp.json()["processing_time_ms"]


def bench_size(base_url, n, repeat):
    """Mesure /ingest et /ingest_fast pour un batch de taille n, `repeat` fois."""
    readings = make_readings(n)
    call(base_url, "/ingest", readings)        # chauffe
    call(base_url, "/ingest_fast", readings)   # chauffe
    slow = [call(base_url, "/ingest", readings) for _ in range(repeat)]
    fast = [call(base_url, "/ingest_fast", readings) for _ in range(repeat)]
    med_slow = statistics.median(slow)
    med_fast = statistics.median(fast)
    speedup = med_slow / med_fast if med_fast > 0 else float("inf")
    gain_pct = (1 - med_fast / med_slow) * 100 if med_slow > 0 else 0.0
    return med_slow, med_fast, speedup, gain_pct


def main():
    parser = argparse.ArgumentParser(description="Benchmark /ingest vs /ingest_fast.")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--repeat", type=int, default=5,
                        help="Nombre de mesures par point (on garde la médiane).")
    parser.add_argument("--sizes", type=int, nargs="+", default=[1, 100])
    args = parser.parse_args()

    print(f"Benchmark ingestion — {args.base_url} — médiane sur {args.repeat} runs\n")
    print(f"{'batch':>6} | {'/ingest (ms)':>13} | {'/ingest_fast (ms)':>18} | "
          f"{'speedup':>8} | {'gain %':>7}")
    print("-" * 66)
    for n in args.sizes:
        med_slow, med_fast, speedup, gain = bench_size(args.base_url, n, args.repeat)
        print(f"{n:>6} | {med_slow:>13.2f} | {med_fast:>18.2f} | "
              f"{speedup:>7.1f}x | {gain:>6.1f}%")
    print("\nRappel barème : /ingest_fast doit être ≥ 30% plus rapide que /ingest.")


if __name__ == "__main__":
    main()
