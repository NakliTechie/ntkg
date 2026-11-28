# stela

Single-file bi-temporal knowledge graph, ontology, and stdio MCP server in Rust over SQLite + FTS5. One 2.6 MB binary, one `.sqlite` file, zero external servers, zero vector database required.

## Install

```sh
git clone https://github.com/NakliTechie/stela && cd stela
cargo build --release
./target/release/stela --help
```

Add as a Rust crate dependency (embedded, zero async runtime):

```toml
stela = { git = "https://github.com/NakliTechie/stela" }
```

## Quickstart

```sh
# 1. Insert facts and a scoped alias
stela --db office.sqlite alias --alias pto --canonical "annual leave" --scope company
stela --db office.sqlite insert --id hr-leave-2025 --scope company --category hr \
  --subject-key annual_leave_days --title "Annual leave (2025)" \
  --body "Full-time staff get 18 days annual leave." --effective-from 2025-01-01

# 2. Retroactive bi-temporal update (effective Apr 1, recorded Apr 5)
stela --db office.sqlite insert --id hr-leave-2026 --scope company --category hr \
  --subject-key annual_leave_days --title "Annual leave (2026)" \
  --body "Full-time staff get 24 days annual leave." \
  --effective-from 2026-04-01 --recorded-at 2026-04-05 --conflict-policy auto-supersede

# 3. Query as of valid time AND transaction time
stela --db office.sqlite retrieve "How many PTO days?" --as-of 2026-04-15 --known-as-of 2026-04-02 --context-only
stela --db office.sqlite retrieve "How many PTO days?" --as-of 2026-04-15 --known-as-of 2026-04-06 --context-only

# 4. LLM-free answerability check (returns missing_terms when unrecorded)
stela --db office.sqlite check-answerable "Can I be reimbursed in Bitcoin?" --as-of 2026-06-01

# 5. Run as a stdio MCP server (8 tools from one canonical manifest)
stela --db office.sqlite mcp
```

## Why

- **One `.sqlite` file, zero daemons:** No Neo4j, Memgraph, FalkorDB, Kuzu, Python, or Node runtime.
- **Full bi-temporal history:** Tracks valid time (`effective_from`/`retired_at`) and transaction time (`recorded_at`/`retired_recorded_at`), supporting `as_of`, `known_as_of`, and `diff(since, until)`.
- **Deterministic contradiction detection:** Optional `subject_key` enforces `reject`, `warn`, or `auto_supersede` per `(scope, category, subject_key)` with zero LLM calls.
- **Multi-tenant ACLs at every hop:** `company`, `dept:<team>`, and `user:<id>` scopes are enforced across FTS5, alias lookup, and cycle-safe 1–3 hop SQLite `WITH RECURSIVE` edge traversal.
- **LLM-free `check_answerable` + sanitizer:** Reports `missing_terms` when a query asks about unrecorded topics, refuses chat-template turn markers on write, and exposes a `SemanticReranker` trait for optional Tier-3 embeddings.

## Comparison

| Dimension | `stela` (Rust + SQLite) | `hydra-db/selfgraph` (Python/TS) |
|---|---|---|
| Runtime & storage | Single 2.6 MB binary + one `.sqlite` file | Python 3.10+ / Node 20+ + Kuzu or graph DB server |
| Temporal model | Bi-temporal (`as_of`, `known_as_of`, `diff`) | Bi-temporal (`as_of`, `diff`) |
| Multi-tenant ACLs | Built-in (`company` / `dept:` / `user:`) at every hop | Not built in |
| Graph traversal | Cycle-safe 1–3 hop SQLite `WITH RECURSIVE` CTE | BFS / PageRank over graph DB |
| LLM / vector deps | Zero in core (optional `SemanticReranker` trait) | Optional LLM + embeddings (`max` tier) |
| Interfaces | Rust crate, CLI, stdio MCP (one manifest) | Python/TS SDK, CLI, MCP |

## Benchmark

Measured on Apple Silicon (release build, `--facts 10000` and `100000`, 200 scoped bi-temporal queries with 2-hop recursive CTE + `check_answerable`, temp SQLite DB deleted on exit). Reproduce with `stela bench`:

| Scale | Ingest time | Ingest rate | DB size | Query p50 | Query p95 | Query p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 facts | 57.2 ms | 174,814 facts/s | 4.79 MB | 2.86 ms | 4.47 ms | 4.56 ms |
| 100,000 facts | 491.8 ms | 203,316 facts/s | 48.41 MB | 31.32 ms | 50.36 ms | 52.03 ms |

## License & Credits

Apache-2.0. Clean-room Rust implementation inspired by [hydra-db/selfgraph](https://github.com/hydra-db/selfgraph) (see `NOTICE`).
