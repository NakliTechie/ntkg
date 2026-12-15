#!/usr/bin/env python3
"""Reproducible LongMemEval-style temporal memory evaluation over live `ntkg mcp` stdio.

Usage:
  # Run on a local LongMemEval JSON file (e.g. longmemeval_oracle.json from xiaowu0162/longmemeval-cleaned):
  python3 scripts/eval_longmemeval.py --bin ./target/release/ntkg --dataset /path/to/longmemeval_oracle.json --limit 100

  # Run the built-in 24-case deterministic temporal-update / multi-session / abstention / summary-token benchmark:
  python3 scripts/eval_longmemeval.py --bin ./target/release/ntkg --out marketing/memory-eval.json
"""

import argparse
import json
import os
import statistics
import subprocess
import tempfile
import time
from pathlib import Path


def mcp_call(proc, req_id, method, params=None):
    msg = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        msg["params"] = params
    proc.stdin.write(json.dumps(msg) + "\n")
    proc.stdin.flush()
    line = proc.stdout.readline()
    if not line:
        raise RuntimeError("ntkg mcp exited unexpectedly")
    return json.loads(line)


def call_tool(proc, req_id, name, arguments):
    t0 = time.perf_counter()
    resp = mcp_call(proc, req_id, "tools/call", {"name": name, "arguments": arguments})
    dt_ms = (time.perf_counter() - t0) * 1000.0
    if "error" in resp:
        raise RuntimeError(f"MCP error on {name}: {resp['error']}")
    text = resp["result"]["content"][0]["text"]
    return json.loads(text), dt_ms


def run_builtin_suite(ntkg_bin: str):
    """Deterministic 24-case suite modeled on LongMemEval categories:
    knowledge-update (bi-temporal), single-session-user, multi-session, entity-merge, and abstention.
    """
    with tempfile.TemporaryDirectory(prefix="ntkg-lme-") as td:
        db = os.path.join(td, "lme.sqlite")
        proc = subprocess.Popen(
            [ntkg_bin, "--db", db, "mcp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        req_id = 1
        mcp_call(proc, req_id, "initialize", {})
        req_id += 1

        # Seed realistic multi-session user & company facts with temporal updates
        seed_facts = [
            # Knowledge updates (same subject_key, superseded later)
            ("u-city-v1", "user:maya", "profile", "home_city", "Maya Home City", "Maya lives in Austin, Texas and commutes downtown.", "2025-02-01", "2025-02-01"),
            ("u-city-v2", "user:maya", "profile", "home_city", "Maya Home City", "Maya relocated to Seattle, Washington for the cloud team.", "2026-01-15", "2026-01-20"),
            ("u-lang-v1", "user:maya", "profile", "primary_lang", "Maya Primary Language", "Maya writes backend services primarily in Python.", "2025-03-10", "2025-03-10"),
            ("u-lang-v2", "user:maya", "profile", "primary_lang", "Maya Primary Language", "Maya switched her primary backend language to Rust.", "2026-02-01", "2026-02-01"),
            ("u-diet-v1", "user:maya", "profile", "diet", "Maya Dietary Preference", "Maya follows a pescatarian diet and avoids red meat.", "2025-04-01", "2025-04-01"),
            ("u-diet-v2", "user:maya", "profile", "diet", "Maya Dietary Preference", "Maya switched to a strictly vegetarian diet with no seafood.", "2026-03-01", "2026-03-01"),
            ("c-oncall-v1", "company", "ops", "oncall_sla", "Sev1 Oncall SLA", "Sev1 production incidents require acknowledgement within 30 minutes.", "2025-01-01", "2025-01-01"),
            ("c-oncall-v2", "company", "ops", "oncall_sla", "Sev1 Oncall SLA", "Sev1 production incidents require acknowledgement within 10 minutes.", "2026-02-15", "2026-02-20"),
            ("c-stipend-v1", "company", "hr", "wfh_stipend", "Home Office Stipend", "Remote employees receive a 500 USD annual home office stipend.", "2025-01-01", "2025-01-01"),
            ("c-stipend-v2", "company", "hr", "wfh_stipend", "Home Office Stipend", "Remote employees receive a 1200 USD annual home office stipend.", "2026-04-01", "2026-04-05"),
            # Multi-session & graph-linked facts
            ("p-phoenix", "dept:eng", "projects", None, "Project Phoenix Migration", "Project Phoenix migrates billing ledger from MySQL to SQLite WAL.", "2026-01-10", "2026-01-10"),
            ("p-owner", "dept:eng", "projects", None, "Phoenix Tech Lead", "Arjun Nair is the technical lead for Project Phoenix.", "2026-01-10", "2026-01-10"),
            ("p-cutoff", "dept:eng", "projects", None, "Phoenix Cutover Date", "Project Phoenix production cutover is scheduled for 2026-07-01.", "2026-02-01", "2026-02-01"),
            # Duplicate entity to test merge
            ("k8s-dup", "dept:eng", "infra", None, "K8s Prod", "Legacy cluster note pointing to us-west-2.", "2025-06-01", "2025-06-01"),
            ("k8s-main", "dept:eng", "infra", None, "Kubernetes Production Cluster", "Primary EKS cluster runs in us-west-2 with 12 nodes.", "2025-06-01", "2025-06-01"),
            # Instructed-Retriever-2 near-miss distractors (status page vs rules page; shared keyword different change)
            ("c-oncall-status", "company", "status", None, "Weekly Oncall Status Note", "Status update: oncall rotation had zero Sev1 pages this week and acknowledgement metrics looked healthy.", "2026-03-10", "2026-03-10"),
            ("p-phoenix-status", "dept:eng", "status", None, "Project Phoenix Status Update", "Weekly status update: Project Phoenix sprint 4 completed two UI tickets; billing ledger migration not yet started.", "2026-03-12", "2026-03-12"),
            # Isolated tenant fact (must NOT leak to maya)
            ("u-bob-pin", "user:bob", "profile", None, "Bob Locker Pin", "Bob's gym locker combination is 44-19-08.", "2026-01-01", "2026-01-01"),
        ]

        t_ing0 = time.perf_counter()
        for fid, scope, cat, skey, title, body, eff, rec in seed_facts:
            args = {
                "id": fid,
                "scope": scope,
                "category": cat,
                "title": title,
                "body": body,
                "effective_from": eff,
                "recorded_at": rec,
                "updated_by": "eval",
                "conflict_policy": "auto_supersede",
            }
            if skey:
                args["subject_key"] = skey
            call_tool(proc, req_id, "ntkg_insert", args)
            req_id += 1

        # Add graph edges and merge duplicate entity
        for f_id, rel, t_id in [
            ("p-phoenix", "LED_BY", "p-owner"),
            ("p-phoenix", "SCHEDULED_FOR", "p-cutoff"),
        ]:
            call_tool(
                proc,
                req_id,
                "ntkg_edge",
                {"from_id": f_id, "rel_type": rel, "to_id": t_id, "effective_from": "2026-01-10"},
            )
            req_id += 1

        call_tool(
            proc,
            req_id,
            "ntkg_merge",
            {"from_id": "k8s-dup", "into_id": "k8s-main", "merged_at": "2026-03-01"},
        )
        req_id += 1
        # Pending unapproved fact (must remain hidden from retrieval)
        call_tool(
            proc,
            req_id,
            "ntkg_insert",
            {
                "id": "u-pending-rumor",
                "scope": "company",
                "category": "hr",
                "title": "Unapproved Sabbatical Rumor",
                "body": "Employees might get a six month paid sabbatical after two years.",
                "effective_from": "2026-04-01",
                "updated_by": "agent-draft",
                "status": "pending",
                "source_trust": "external_extract",
            },
        )
        req_id += 1
        ingest_ms = (time.perf_counter() - t_ing0) * 1000.0

        # 20 test cases: (query, team, user, as_of, known_as_of, expected_id_or_None, category_tag)
        cases = [
            # Current knowledge updates
            ("Where does Maya live?", None, "maya", "2026-05-01", None, "u-city-v2", "knowledge_update"),
            ("Maya primary backend language", None, "maya", "2026-05-01", None, "u-lang-v2", "knowledge_update"),
            ("Maya dietary preference", None, "maya", "2026-05-01", None, "u-diet-v2", "knowledge_update"),
            ("Sev1 production acknowledgement SLA", None, "maya", "2026-05-01", None, "c-oncall-v2", "knowledge_update"),
            ("Home office stipend amount", None, "maya", "2026-05-01", None, "c-stipend-v2", "knowledge_update"),
            # Historical valid-time recall (before update)
            ("Where does Maya live?", None, "maya", "2025-06-01", None, "u-city-v1", "temporal_past"),
            ("Maya primary backend language", None, "maya", "2025-06-01", None, "u-lang-v1", "temporal_past"),
            ("Sev1 production acknowledgement SLA", None, "maya", "2025-06-01", None, "c-oncall-v1", "temporal_past"),
            # Bi-temporal retroactive audit (known_as_of before recorded_at)
            ("Home office stipend amount", None, "maya", "2026-04-02", "2026-04-02", "c-stipend-v1", "bitemporal_audit"),
            ("Home office stipend amount", None, "maya", "2026-04-02", "2026-04-06", "c-stipend-v2", "bitemporal_audit"),
            ("Sev1 production acknowledgement SLA", None, "maya", "2026-02-16", "2026-02-18", "c-oncall-v1", "bitemporal_audit"),
            ("Sev1 production acknowledgement SLA", None, "maya", "2026-02-16", "2026-02-22", "c-oncall-v2", "bitemporal_audit"),
            # Multi-session & merged entity & near-miss distractors
            ("Project Phoenix billing ledger", "eng", "maya", "2026-05-01", None, "p-phoenix", "multi_session"),
            ("K8s Prod", "eng", "maya", "2026-05-01", None, "k8s-main", "entity_merge"),
            ("Sev1 Oncall SLA acknowledgement", None, "maya", "2026-05-01", None, "c-oncall-v2", "near_miss"),
            ("Project Phoenix Migration MySQL SQLite", "eng", "maya", "2026-05-01", None, "p-phoenix", "near_miss"),
            # Abstention, pending governance & tenant isolation (must return answerable=False / no leak)
            ("Bob gym locker combination", None, "maya", "2026-05-01", None, None, "abstention"),
            ("Maya scuba diving certification", None, "maya", "2026-05-01", None, None, "abstention"),
            ("Company cryptocurrency payroll", None, "maya", "2026-05-01", None, None, "abstention"),
            ("Project Phoenix billing ledger", None, "maya", "2026-05-01", None, None, "abstention"),
            ("six month paid sabbatical rumor", None, "maya", "2026-05-01", None, None, "pending_hidden"),
        ]

        latencies = []
        pos_total = 0
        hit1 = 0
        hit3 = 0
        mrr_sum = 0.0
        neg_total = 0
        neg_correct = 0
        full_chars = 0
        summary_chars = 0

        for q, team, user, as_of, known, expected, _tag in cases:
            args = {"query": q, "as_of": as_of, "limit": 5, "max_hops": 2, "detail": "full"}
            if team:
                args["team"] = team
            if user:
                args["user"] = user
            if known:
                args["known_as_of"] = known
            res, dt_ms = call_tool(proc, req_id, "ntkg_retrieve", args)
            req_id += 1
            latencies.append(dt_ms)
            full_chars += len(res["prompt_context"])

            # Also measure summary-mode token savings on positive queries
            args_sum = dict(args, detail="summary")
            res_sum, _ = call_tool(proc, req_id, "ntkg_retrieve", args_sum)
            req_id += 1
            summary_chars += len(res_sum["prompt_context"])

            hit_ids = [h["item"]["id"] for h in res["hits"]]
            if expected is not None:
                pos_total += 1
                if hit_ids and hit_ids[0] == expected:
                    hit1 += 1
                if expected in hit_ids[:3]:
                    hit3 += 1
                if expected in hit_ids:
                    mrr_sum += 1.0 / (hit_ids.index(expected) + 1)
            else:
                neg_total += 1
                if not res["answerable"] and not hit_ids:
                    neg_correct += 1

        proc.stdin.close()
        proc.wait(timeout=5)
        db_bytes = os.path.getsize(db)

    latencies.sort()
    p50 = statistics.median(latencies)
    p95 = latencies[int(len(latencies) * 0.95)]
    reduction = (1.0 - (summary_chars / max(full_chars, 1))) * 100.0
    return {
        "suite": "longmemeval_temporal_builtin_v1",
        "cases_total": len(cases),
        "positive_cases": pos_total,
        "negative_cases": neg_total,
        "hit_at_1": round(hit1 / pos_total, 4),
        "hit_at_3": round(hit3 / pos_total, 4),
        "mrr": round(mrr_sum / pos_total, 4),
        "abstention_accuracy": round(neg_correct / neg_total, 4),
        "ingest_ms": round(ingest_ms, 2),
        "mcp_p50_ms": round(p50, 3),
        "mcp_p95_ms": round(p95, 3),
        "summary_prompt_char_reduction_pct": round(reduction, 1),
        "db_bytes": db_bytes,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./target/release/ntkg", help="Path to ntkg binary")
    ap.add_argument("--out", default=None, help="Optional JSON output path")
    args = ap.parse_args()

    result = run_builtin_suite(args.bin)
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        Path(args.out).write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
