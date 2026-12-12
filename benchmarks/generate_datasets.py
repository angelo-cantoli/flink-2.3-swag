"""Generate reproducible CSV datasets (timestamp,key,value) for comparing Polyflow vs Flink SWAG."""

from __future__ import annotations

import argparse
import pathlib
import random


def write_dataset(path: pathlib.Path, rows: list[tuple[int, str, float]], final_watermark: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for ts, key, val in rows:
            f.write(f"{ts},{key},{val}\n")
        f.write(f"{final_watermark},W,0\n")


def generate_small_monotonic() -> tuple[list[tuple[int, str, float]], int]:
    rows = []
    for i in range(9):
        rows.append((1000 + i * 500, "sensoreA", float((i + 1) * 10)))
        rows.append((1100 + i * 500, "sensoreB", float(5 + i * 10)))
    return rows, 9000


def generate_random_uniform(num_events: int = 1000, num_keys: int = 3, seed: int = 42) -> tuple[list[tuple[int, str, float]], int]:
    rng = random.Random(seed)
    keys = [f"key{i}" for i in range(num_keys)]
    rows = []
    ts = 1000
    for _ in range(num_events):
        # Monotonic timestamps with occasional small gaps
        ts += rng.randint(1, 80)
        key = rng.choice(keys)
        val = round(rng.uniform(-500.0, 500.0), 3)
        rows.append((ts, key, val))
    return rows, ts + 20000


def generate_duplicates_and_negatives(num_events: int = 800, num_keys: int = 2, seed: int = 123) -> tuple[list[tuple[int, str, float]], int]:
    rng = random.Random(seed)
    keys = [f"dupKey{i}" for i in range(num_keys)]
    # Small discrete domain forces frequent duplicate values, negatives, and zeros
    domain = [float(x) for x in range(-15, 16)]
    rows = []
    ts = 500
    for _ in range(num_events):
        ts += rng.randint(5, 120)
        key = rng.choice(keys)
        val = rng.choice(domain)
        rows.append((ts, key, val))
    return rows, ts + 20000


def generate_sparse_gaps(seed: int = 7) -> tuple[list[tuple[int, str, float]], int]:
    """Tests bursty arrivals with idle gaps larger than window size (empty windows skipped)."""
    rng = random.Random(seed)
    rows = []
    ts = 1000
    for burst in range(5):
        for _ in range(15):
            ts += rng.randint(10, 150)
            rows.append((ts, "burstKey", round(rng.uniform(0.0, 100.0), 2)))
        # Idle gap larger than typical window size
        ts += 5000
    return rows, ts + 20000


def generate_all(output_dir: pathlib.Path) -> dict[str, pathlib.Path]:
    datasets = {
        "small_monotonic": generate_small_monotonic(),
        "random_uniform": generate_random_uniform(num_events=1000, num_keys=3, seed=42),
        "duplicates_negatives": generate_duplicates_and_negatives(num_events=800, num_keys=2, seed=123),
        "sparse_gaps": generate_sparse_gaps(seed=7),
    }
    paths: dict[str, pathlib.Path] = {}
    for name, (rows, wm) in datasets.items():
        p = output_dir / f"{name}.csv"
        write_dataset(p, rows, wm)
        paths[name] = p
    return paths


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate CSV test datasets for Polyflow vs Flink SWAG.")
    parser.add_argument(
        "--out-dir",
        type=pathlib.Path,
        default=pathlib.Path(__file__).resolve().parent / "datasets",
        help="Output directory for generated CSV files.",
    )
    args = parser.parse_args()
    paths = generate_all(args.out_dir)
    for name, path in paths.items():
        print(f"Generated {name}: {path}")


if __name__ == "__main__":
    main()
