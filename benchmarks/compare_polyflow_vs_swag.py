"""
Validation & comparison suite: Polyflow (Source of Truth) vs Apache Flink 2.3.1 EfficientSWAG.

Tests both holistic median implementations:
  - MEDIAN_DOUBLE_HEAP  (Polyflow DoubleHeapMedianRunner vs Flink SWAG MEDIAN_DOUBLE_HEAP)
  - MEDIAN_SKIP_LIST    (Polyflow SkipListMedianRunner   vs Flink SWAG MEDIAN_SKIP_LIST)

For every dataset and (size, slide) configuration, verifies:
  1. Exact match of keys and number of emitted windows per key
  2. Exact match of element count per window
  3. Exact match of median value per window (within tolerance)
  4. Window timestamp containment (start <= first_ts < end)
  5. Cross-algorithm agreement (Double Heap == Skip List on both engines)
"""

from __future__ import annotations

import argparse
import csv
import math
import os
import pathlib
import re
import subprocess
import sys
import time
from dataclasses import dataclass

from generate_datasets import generate_all

DEFAULT_JAVA_HOME = pathlib.Path(r"C:\Users\angel\.jdks\ms-21.0.11")
DEFAULT_POLYFLOW_DIR = pathlib.Path(r"C:\Users\angel\Documents\DS_Project_main\polyflow")
DEFAULT_FLINK_DIR = pathlib.Path(__file__).resolve().parent.parent

POLYFLOW_WINDOW_RE = re.compile(
    r"^WINDOW key=(?P<key>\S+) start=(?P<start>-?\d+) end=(?P<end>-?\d+) "
    r"median=(?P<median>[-+0-9.eE]+) count=(?P<count>\d+)$"
)
FLINK_TUPLE_RE = re.compile(
    r"^\((?P<k1>[^,]+),(?P<k2>[^,]+),(?P<first_ts>-?\d+),(?P<median>[-+0-9.eE]+),(?P<count>\d+)\)$"
)
BENCHMARK_RE = re.compile(r"BENCHMARK_RESULT\s+(?P<fields>.+)$")

POLYFLOW_MAIN_CLASSES = {
    "MEDIAN_DOUBLE_HEAP": "org.streamreasoning.polyflow.base.holisticimpl.runners.DoubleHeapMedianRunner",
    "MEDIAN_SKIP_LIST": "org.streamreasoning.polyflow.base.holisticimpl.runners.SkipListMedianRunner",
}


@dataclass(frozen=True)
class PolyflowWindow:
    key: str
    start: int
    end: int
    median: float
    count: int


@dataclass(frozen=True)
class FlinkWindow:
    key: str
    first_ts: int
    median: float
    count: int


def resolve_java_exe(java_home: pathlib.Path) -> str:
    candidate = java_home / "bin" / ("java.exe" if os.name == "nt" else "java")
    if candidate.exists():
        return str(candidate)
    return "java"


def build_or_load_classpath(
    cache_file: pathlib.Path,
    pom_path: pathlib.Path,
    extra_entries: list[pathlib.Path],
    java_home: pathlib.Path,
    extra_mvn_args: list[str] | None = None,
    refresh: bool = False,
) -> str:
    cache_file.parent.mkdir(parents=True, exist_ok=True)
    if refresh or not cache_file.exists() or cache_file.stat().st_size == 0:
        env = os.environ.copy()
        if java_home.exists():
            env["JAVA_HOME"] = str(java_home)
            env["PATH"] = str(java_home / "bin") + os.pathsep + env.get("PATH", "")
        mvn_exe = "mvn.cmd" if os.name == "nt" else "mvn"
        cmd = [
            mvn_exe,
            "-o",
            "-q",
            "-f",
            str(pom_path),
            "dependency:build-classpath",
            f"-Dmdep.outputFile={cache_file}",
        ]
        if extra_mvn_args:
            cmd.extend(extra_mvn_args)
        proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
        if proc.returncode != 0:
            # Retry online if offline failed
            cmd.remove("-o")
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
            if proc.returncode != 0:
                raise RuntimeError(
                    f"Failed building classpath for {pom_path}:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
                )
    deps_cp = cache_file.read_text(encoding="utf-8").strip()
    prefix = os.pathsep.join(str(p) for p in extra_entries)
    return f"{prefix}{os.pathsep}{deps_cp}" if deps_cp else prefix


def parse_kv_fields(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for token in text.strip().split():
        if "=" in token:
            k, v = token.split("=", 1)
            out[k] = v
    return out


def run_polyflow(
    java_exe: str,
    classpath: str,
    operator: str,
    csv_path: pathlib.Path,
    size_ms: int,
    slide_ms: int,
) -> tuple[dict[str, list[PolyflowWindow]], dict[str, str], float]:
    main_class = POLYFLOW_MAIN_CLASSES[operator]
    cmd = [
        java_exe,
        "-cp",
        classpath,
        main_class,
        "--input",
        str(csv_path),
        "--size",
        str(size_ms),
        "--slide",
        str(slide_ms),
        "--print",
        "true",
    ]
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    if proc.returncode != 0:
        raise RuntimeError(
            f"Polyflow {operator} failed (code {proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )

    windows_by_key: dict[str, list[PolyflowWindow]] = {}
    metrics: dict[str, str] = {}
    for raw_line in proc.stdout.splitlines():
        line = raw_line.strip()
        m = POLYFLOW_WINDOW_RE.match(line)
        if m:
            w = PolyflowWindow(
                key=m.group("key"),
                start=int(m.group("start")),
                end=int(m.group("end")),
                median=float(m.group("median")),
                count=int(m.group("count")),
            )
            windows_by_key.setdefault(w.key, []).append(w)
            continue
        bm = BENCHMARK_RE.search(line)
        if bm:
            metrics = parse_kv_fields(bm.group("fields"))

    return windows_by_key, metrics, elapsed_ms


def run_flink_swag(
    java_exe: str,
    classpath: str,
    operator: str,
    csv_path: pathlib.Path,
    size_ms: int,
    slide_ms: int,
) -> tuple[dict[str, list[FlinkWindow]], dict[str, str], float]:
    cmd = [
        java_exe,
        "-cp",
        classpath,
        "org.apache.flink.streaming.examples.windowing.SWAGBenchmarkJob",
        "--input",
        str(csv_path),
        "--size",
        str(size_ms),
        "--slide",
        str(slide_ms),
        "--operator",
        operator,
        "--time-mode",
        "event",
        "--parallelism",
        "1",
        "--print",
        "true",
    ]
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    if proc.returncode != 0:
        raise RuntimeError(
            f"Flink SWAG {operator} failed (code {proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )

    windows_by_key: dict[str, list[FlinkWindow]] = {}
    metrics: dict[str, str] = {}
    for raw_line in proc.stdout.splitlines():
        line = raw_line.strip()
        m = FLINK_TUPLE_RE.match(line)
        if m:
            w = FlinkWindow(
                key=m.group("k1").strip(),
                first_ts=int(m.group("first_ts")),
                median=float(m.group("median")),
                count=int(m.group("count")),
            )
            windows_by_key.setdefault(w.key, []).append(w)
            continue
        bm = BENCHMARK_RE.search(line)
        if bm:
            metrics = parse_kv_fields(bm.group("fields"))

    return windows_by_key, metrics, elapsed_ms


def compare_outputs(
    polyflow_by_key: dict[str, list[PolyflowWindow]],
    flink_by_key: dict[str, list[FlinkWindow]],
    tol: float = 1e-9,
) -> tuple[bool, int, list[str]]:
    errors: list[str] = []
    pf_keys = set(polyflow_by_key.keys())
    fl_keys = set(flink_by_key.keys())
    if pf_keys != fl_keys:
        errors.append(f"Key mismatch: polyflow={sorted(pf_keys)} vs flink={sorted(fl_keys)}")

    checked_windows = 0
    for key in sorted(pf_keys & fl_keys):
        pf_wins = polyflow_by_key[key]
        fl_wins = flink_by_key[key]
        if len(pf_wins) != len(fl_wins):
            errors.append(
                f"Key '{key}': window count mismatch (polyflow={len(pf_wins)} vs flink={len(fl_wins)})"
            )
        for idx, (pw, fw) in enumerate(zip(pf_wins, fl_wins)):
            checked_windows += 1
            if pw.count != fw.count:
                errors.append(
                    f"Key '{key}' win#{idx} [{pw.start},{pw.end}): count mismatch "
                    f"(polyflow={pw.count} vs flink={fw.count})"
                )
            if not math.isclose(pw.median, fw.median, rel_tol=tol, abs_tol=tol):
                errors.append(
                    f"Key '{key}' win#{idx} [{pw.start},{pw.end}): median mismatch "
                    f"(polyflow={pw.median} vs flink={fw.median})"
                )
            if not (pw.start <= fw.first_ts < pw.end):
                errors.append(
                    f"Key '{key}' win#{idx} [{pw.start},{pw.end}): flink first_ts={fw.first_ts} outside window"
                )
            if len(errors) >= 15:
                errors.append("... (additional mismatches truncated)")
                return False, checked_windows, errors

    return len(errors) == 0, checked_windows, errors


def compare_polyflow_self(
    dh_by_key: dict[str, list[PolyflowWindow]],
    sl_by_key: dict[str, list[PolyflowWindow]],
    tol: float = 1e-9,
) -> tuple[bool, list[str]]:
    errors: list[str] = []
    if set(dh_by_key.keys()) != set(sl_by_key.keys()):
        return False, ["Polyflow DoubleHeap vs SkipList key mismatch"]
    for key in sorted(dh_by_key.keys()):
        a, b = dh_by_key[key], sl_by_key[key]
        if len(a) != len(b):
            errors.append(f"Polyflow self-check key '{key}': {len(a)} vs {len(b)} windows")
            continue
        for idx, (wa, wb) in enumerate(zip(a, b)):
            if wa.count != wb.count or not math.isclose(wa.median, wb.median, rel_tol=tol, abs_tol=tol):
                errors.append(
                    f"Polyflow self-check key '{key}' win#{idx}: DH=({wa.median},{wa.count}) vs SL=({wb.median},{wb.count})"
                )
                if len(errors) >= 10:
                    return False, errors
    return len(errors) == 0, errors


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate Flink 2.3.1 SWAG (Double Heap & Skip List) using Polyflow as source of truth."
    )
    parser.add_argument("--java-home", type=pathlib.Path, default=DEFAULT_JAVA_HOME)
    parser.add_argument("--polyflow-dir", type=pathlib.Path, default=DEFAULT_POLYFLOW_DIR)
    parser.add_argument("--flink-dir", type=pathlib.Path, default=DEFAULT_FLINK_DIR)
    parser.add_argument("--refresh-cp", action="store_true", help="Rebuild cached Maven classpaths.")
    parser.add_argument("--tol", type=float, default=1e-9, help="Floating-point tolerance for median match.")
    parser.add_argument(
        "--csv-out",
        type=pathlib.Path,
        default=pathlib.Path(__file__).resolve().parent / "comparison_results.csv",
    )
    args = parser.parse_args()

    java_exe = resolve_java_exe(args.java_home)
    cache_dir = pathlib.Path(__file__).resolve().parent / ".cache"

    print("Resolving classpaths...")
    polyflow_cp = build_or_load_classpath(
        cache_file=cache_dir / "polyflow_cp.txt",
        pom_path=args.polyflow_dir / "base" / "pom.xml",
        extra_entries=[
            args.polyflow_dir / "base" / "target" / "classes",
            args.polyflow_dir / "api" / "target" / "classes",
        ],
        java_home=args.java_home,
        refresh=args.refresh_cp,
    )
    flink_cp = build_or_load_classpath(
        cache_file=cache_dir / "flink_cp.txt",
        pom_path=args.flink_dir / "flink-examples" / "flink-examples-streaming" / "pom.xml",
        extra_entries=[
            args.flink_dir / "flink-examples" / "flink-examples-streaming" / "target" / "classes",
            args.flink_dir / "flink-runtime" / "target" / "classes",
            args.flink_dir / "flink-efficient-swag" / "target" / "classes",
        ],
        java_home=args.java_home,
        extra_mvn_args=["-Denforcer.skip=true"],
        refresh=args.refresh_cp,
    )

    datasets_dir = pathlib.Path(__file__).resolve().parent / "datasets"
    dataset_paths = generate_all(datasets_dir)

    test_cases = [
        ("small_monotonic", 2500, 500),
        ("random_uniform", 2000, 500),
        ("random_uniform", 5000, 1000),
        ("duplicates_negatives", 2000, 500),
        ("sparse_gaps", 2000, 500),
    ]
    operators = ["MEDIAN_DOUBLE_HEAP", "MEDIAN_SKIP_LIST"]

    summary_rows: list[dict[str, object]] = []
    all_passed = True

    print("\n" + "=" * 96)
    print(f"{'DATASET':<22} {'WIN(ms)':<12} {'OPERATOR':<20} {'WINDOWS':<9} {'PF(ms)':<9} {'FLINK(ms)':<10} {'STATUS'}")
    print("=" * 96)

    for ds_name, size_ms, slide_ms in test_cases:
        csv_path = dataset_paths[ds_name]
        pf_results_for_case: dict[str, dict[str, list[PolyflowWindow]]] = {}

        for op in operators:
            pf_wins, pf_metrics, pf_wall_ms = run_polyflow(
                java_exe, polyflow_cp, op, csv_path, size_ms, slide_ms
            )
            fl_wins, fl_metrics, fl_wall_ms = run_flink_swag(
                java_exe, flink_cp, op, csv_path, size_ms, slide_ms
            )
            pf_results_for_case[op] = pf_wins

            ok, n_checked, errs = compare_outputs(pf_wins, fl_wins, tol=args.tol)
            status = "PASS" if ok else "FAIL"
            if not ok:
                all_passed = False

            pf_inner_ms = pf_metrics.get("wall_ms", f"{pf_wall_ms:.0f}")
            fl_net_ms = fl_metrics.get("net_runtime_ms", f"{fl_wall_ms:.0f}")
            print(
                f"{ds_name:<22} {f'{size_ms}/{slide_ms}':<12} {op:<20} {n_checked:<9} "
                f"{pf_inner_ms:<9} {fl_net_ms:<10} {status}"
            )
            if errs:
                for e in errs:
                    print(f"    [MISMATCH] {e}")

            summary_rows.append(
                {
                    "dataset": ds_name,
                    "size_ms": size_ms,
                    "slide_ms": slide_ms,
                    "operator": op,
                    "windows_checked": n_checked,
                    "polyflow_inner_ms": pf_inner_ms,
                    "polyflow_proc_ms": round(pf_wall_ms, 1),
                    "flink_net_runtime_ms": fl_net_ms,
                    "flink_proc_ms": round(fl_wall_ms, 1),
                    "status": status,
                    "error_count": len(errs),
                }
            )

        # Cross-check Polyflow Double Heap vs Polyflow Skip List
        self_ok, self_errs = compare_polyflow_self(
            pf_results_for_case["MEDIAN_DOUBLE_HEAP"],
            pf_results_for_case["MEDIAN_SKIP_LIST"],
            tol=args.tol,
        )
        if not self_ok:
            all_passed = False
            for e in self_errs:
                print(f"    [POLYFLOW SELF-CHECK FAIL] {e}")

    print("=" * 96)
    args.csv_out.parent.mkdir(parents=True, exist_ok=True)
    with args.csv_out.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
        writer.writeheader()
        writer.writerows(summary_rows)

    print(f"Saved results CSV: {args.csv_out}")
    print(f"OVERALL VERDICT: {'ALL TESTS PASSED (100% MATCH WITH POLYFLOW)' if all_passed else 'FAILURES DETECTED'}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
