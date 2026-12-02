# stela

Single-file bi-temporal knowledge graph, ontology, and stdio MCP server in Rust over SQLite + FTS5. One 2.8 MB binary, one `.sqlite` file, zero external servers, zero vector database required.

## Install

```sh
git clone https://github.com/NakliTechie/stela && cd stela
cargo build --release
./target/release/stela --help
```

Add as a Rust crate dependency (embedded, zero async runtime; enable `http-adapters` for optional `/v1/embeddings` reranking):

```toml
stela = { git = "https://github.com/NakliTechie/stela" }
# Optional Tier-3 semantic reranker (OpenAI-compatible /v1/embeddings or local EmbeddingGemma):
# stela = { git = "https://github.com/NakliTechie/stela", features = ["http-adapters"] }
```

## Quickstart

```sh
# 1. Insert facts with value-level provenance and a scoped alias
stela --db office.sqlite alias --alias pto --canonical "annual leave" --scope company
stela --db office.sqlite insert --id hr-leave-2025 --scope company --category hr \
  --subject-key annual_leave_days --title "Annual leave (2025)" \
  --body "Full-time staff get 18 days annual leave." \
  --source-doc-id handbook-2025 --source-loc "page:4" --effective-from 2025-01-01

# 2. Retroactive bi-temporal update (effective Apr 1, recorded Apr 5)
stela --db office.sqlite insert --id hr-leave-2026 --scope company --category hr \
  --subject-key annual_leave_days --title "Annual leave (2026)" \
  --body "Full-time staff get 24 days annual leave." \
  --effective-from 2026-04-01 --recorded-at 2026-04-05 --conflict-policy auto-supersede

# 3. Query as of valid time AND transaction time
stela --db office.sqlite retrieve "How many PTO days?" --as-of 2026-04-15 --known-as-of 2026-04-02 --context-only
stela --db office.sqlite retrieve "How many PTO days?" --as-of 2026-04-15 --known-as-of 2026-04-06 --context-only

# 4. Inspect store health, version history, contradictions, or LLM-free answerability
stela --db office.sqlite stats
stela --db office.sqlite history --key annual_leave_days
stela --db office.sqlite conflicts
stela --db office.sqlite check-answerable "Can I be reimbursed in Bitcoin?" --as-of 2026-06-01

# 5. Bulk JSONL import/export, retrieval eval, or stdio MCP server (14 tools from one canonical manifest)
stela --db office.sqlite export --file backup.jsonl
stela eval
stela --db office.sqlite mcp
```

## Why

- **One `.sqlite` file, zero daemons:** No Neo4j, Memgraph, FalkorDB, Kuzu, Docker, Python, or Node runtime.
- **Full bi-temporal history:** Tracks valid time (`effective_from`/`retired_at`) and transaction time (`recorded_at`/`retired_recorded_at`), supporting `as_of`, `known_as_of`, `history`, `retire`, and bounded `diff(since, until)`.
- **Deterministic contradiction review:** Optional `subject_key` enforces `reject`, `warn`, or `auto_supersede` per `(scope, category, subject_key)` and feeds `stela conflicts` with zero LLM calls.
- **Multi-tenant ACLs at every hop:** `company`, `dept:<team>`, and `user:<id>` scopes are enforced across FTS5, alias lookup, and cycle-safe 1–3 hop SQLite `WITH RECURSIVE` edge traversal.
- **Agent-ready by design:** Single perception act (`stats`), bounded outputs, verifiable SHA-256 source provenance (`stela source` + quote verification on facts and edges), edge qualifiers, optimistic concurrency (`--expected-active-id`), structured error codes with remedies and CLI exit codes, and a CI-tested 14-tool manifest parity lint.
- **Removable AI:** LLM-free `check_answerable` + `missing_terms`, write-time control-token sanitization, and an optional feature-gated `OpenAiEmbeddingReranker` (`--features http-adapters`) that fails safe to BM25.

## Comparison

| Dimension | `stela` (Rust + SQLite) | `hydra-db/selfgraph` (Python/TS) |
|---|---|---|
| Runtime & storage | Single 2.8 MB binary + one `.sqlite` file | Python 3.10+ / Node 20+ + Kuzu or graph DB server |
| Temporal model | Bi-temporal (`as_of`, `known_as_of`, `history`, `diff`) | Bi-temporal (`as_of`, `diff`) |
| Multi-tenant ACLs | Built-in (`company` / `dept:` / `user:`) at every hop | Not built in |
| Graph traversal | Cycle-safe 1–3 hop SQLite `WITH RECURSIVE` CTE | BFS / PageRank over graph DB |
| LLM / vector deps | Zero in core (optional `--features http-adapters`) | Optional LLM + embeddings (`max` tier) |
| Interfaces | Rust crate, CLI, stdio MCP (14 tools, parity-linted) | Python/TS SDK, CLI, MCP |

## Benchmark

Measured on Apple Silicon (release build, external-content FTS5 + `prepare_cached` + two-phase top-K ranking, 200 scoped bi-temporal queries with 2-hop recursive CTE + `check_answerable`, temp SQLite DB deleted on exit). Reproduce with `stela bench`:

| Scale | Ingest time | Ingest rate | DB size | Query p50 | Query p95 | Query p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 facts | 38.5 ms | 259,450 facts/s | 3.65 MB | 0.81 ms | 4.38 ms | 4.47 ms |
| 100,000 facts | 472.5 ms | 211,640 facts/s | 37.75 MB | 7.78 ms | 45.67 ms | 46.56 ms |

## License & Credits

Apache-2.0. Clean-room Rust implementation inspired by [hydra-db/selfgraph](https://github.com/hydra-db/selfgraph) (see `NOTICE`).
