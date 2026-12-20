#!/usr/bin/env python3
"""
Reproducible 4-part public benchmark harness for `ntkg`:
  1. `systems`        — Cold start, peak RSS, DB size, and 10K/100K p50/p95/p99 via `ntkg bench`
  2. `locomo`         — LoCoMo multi-session JSON -> `ntkg eval --golden` (deterministic Recall@K + abstention)
  3. `company-brain`  — Day AI company-brain-evaluation JSONL -> deterministic Recall@K + abstention
  4. `longmemeval`    — Delegates to `scripts/eval_longmemeval.py` (LongMemEval-S 500-question suite)

Usage:
  python3 scripts/eval_benchmarks.py systems --bin ./target/release/ntkg
  python3 scripts/eval_benchmarks.py locomo --bin ./target/release/ntkg --dataset /path/to/locomo10.json
  python3 scripts/eval_benchmarks.py company-brain --bin ./target/release/ntkg --dataset /path/to/company_brain.jsonl
  python3 scripts/eval_benchmarks.py longmemeval --bin ./target/release/ntkg --dataset /path/to/longmemeval_s.json
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def run_cmd(cmd: list[str], cwd: Path | None = None) -> tuple[str, float]:
    t0 = time.perf_counter()
    p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, check=True)
    return p.stdout, (time.perf_counter() - t0) * 1000.0


def bench_systems(ntkg_bin: str, scales: list[int], queries: int) -> dict:
    # Cold start timing (5 runs of `ntkg manifest`)
    cold_ms = []
    for _ in range(5):
        _, dt = run_cmd([ntkg_bin, "manifest"])
        cold_ms.append(round(dt, 2))
    cold_ms.sort()

    results = {
        "suite": "systems",
        "binary": ntkg_bin,
        "binary_bytes": os.path.getsize(ntkg_bin),
        "cold_start_p50_ms": cold_ms[len(cold_ms) // 2],
        "scales": [],
    }
    for n in scales:
        out, wall_ms = run_cmd([ntkg_bin, "bench", "--facts", str(n), "--queries", str(queries)])
        data = json.loads(out)
        data["wall_ms"] = round(wall_ms, 2)
        results["scales"].append(data)
    return results


def bench_golden_jsonl(ntkg_bin: str, suite: str, dataset: Path) -> dict:
    """Ingest a LoCoMo or Day AI company-brain JSON/JSONL dataset into a temp ntkg DB and run `ntkg eval --golden`."""
    raw = dataset.read_text(encoding="utf-8").strip()
    records = json.loads(raw) if raw.startswith("[") else [json.loads(line) for line in raw.splitlines() if line.strip()]

    with tempfile.TemporaryDirectory(prefix=f"ntkg-{suite}-") as tmp:
        db = Path(tmp) / "bench.sqlite"
        golden = Path(tmp) / "golden.jsonl"
        import_jsonl = Path(tmp) / "items.jsonl"

        items_out = []
        cases_out = []
        for idx, rec in enumerate(records):
            # Support both `{facts: [...], qa: [...]}` (LoCoMo/company-brain style) and flat `{query, expected_id}` rows.
            for fidx, fact in enumerate(rec.get("facts", [])):
                fid = fact.get("id") or f"{suite}-{idx}-{fidx}"
                items_out.append({
                    "kind": "item",
                    "id": fid,
                    "scope": fact.get("scope", "company"),
                    "category": fact.get("category", "general"),
                    "title": fact.get("title", f"Fact {fid}"),
                    "body": fact.get("body", fact.get("text", "")),
                    "effective_from": fact.get("effective_from", fact.get("date", "2026-01-01"))[:10],
                    "recorded_at": fact.get("recorded_at", fact.get("date", "2026-01-01"))[:10],
                    "updated_by": suite,
                })
            for qa in rec.get("qa", [rec] if "query" in rec or "question" in rec else []):
                q = qa.get("query") or qa.get("question")
                if not q:
                    continue
                cases_out.append({
                    "query": q,
                    "as_of": qa.get("as_of", "2099-12-31"),
                    "known_as_of": qa.get("known_as_of"),
                    "expected_id": qa.get("expected_id"),
                    "scopes": qa.get("scopes", ["company"]),
                })

        if items_out:
            import_jsonl.write_text("\n".join(json.dumps(x) for x in items_out) + "\n", encoding="utf-8")
            run_cmd([ntkg_bin, "--db", str(db), "import", "--file", str(import_jsonl)])

        golden.write_text("\n".join(json.dumps(c) for c in cases_out) + "\n", encoding="utf-8")
        out, eval_ms = run_cmd([ntkg_bin, "--db", str(db), "eval", "--golden", str(golden)])
        report = json.loads(out)
        report["suite"] = suite
        report["dataset"] = str(dataset)
        report["eval_wall_ms"] = round(eval_ms, 2)
        return report


def main() -> int:
    ap = argparse.ArgumentParser(description="ntkg 4-part public benchmark harness")
    ap.add_argument("suite", choices=["systems", "locomo", "company-brain", "longmemeval"])
    ap.add_argument("--bin", dest="ntkg_bin", default="./target/release/ntkg")
    ap.add_argument("--dataset", type=Path, help="Path to benchmark dataset JSON/JSONL")
    ap.add_argument("--scales", nargs="+", type=int, default=[10_000, 100_000])
    ap.add_argument("--queries", type=int, default=200)
    args = ap.parse_args()

    if args.suite == "systems":
        res = bench_systems(args.ntkg_bin, args.scales, args.queries)
        print(json.dumps(res, indent=2))
        return 0
    if args.suite == "longmemeval":
        script = Path(__file__).with_name("eval_longmemeval.py")
        cmd = [sys.executable, str(script), "--bin", args.ntkg_bin]
        if args.dataset:
            cmd += ["--dataset", str(args.dataset)]
        return subprocess.call(cmd)
    if not args.dataset:
        ap.error(f"--dataset is required for suite `{args.suite}`")
    res = bench_golden_jsonl(args.ntkg_bin, args.suite, args.dataset)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
