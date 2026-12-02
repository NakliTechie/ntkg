<h1 align="center">ntkg</h1>

<p align="center">
  <strong>ntkg stores bi-temporal facts, typed edges, and SHA-256 source documents in one SQLite file, serving a Rust crate, a CLI, and a stdio MCP server.</strong><br/>
  It ships as one 2.9 MB binary on macOS, Linux, and Windows with no server, no account, and no telemetry.
</p>

<p align="center">
  <img alt="version 0.3.0" src="https://img.shields.io/badge/release-v0.3.0-0f172a?style=flat-square"/>
  <img alt="license Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-0f172a?style=flat-square"/>
  <img alt="single binary 2.9 MB" src="https://img.shields.io/badge/binary-2.9%20MB-0f172a?style=flat-square"/>
  <img alt="no account required" src="https://img.shields.io/badge/account-none-0f172a?style=flat-square"/>
</p>

<p align="center">
  <img src="marketing/social.png" alt="ntkg summary card showing a 2.9 MB Rust binary, 0.81 ms p50 query latency at 10K facts, 7.78 ms at 100K facts, and 14 stdio MCP tools over SQLite and FTS5"/>
</p>

## Install

| Method | Command |
|---|---|
| Source build | `git clone https://github.com/NakliTechie/ntkg && cd ntkg && cargo build --release` |
| Rust crate | `ntkg = { git = "https://github.com/NakliTechie/ntkg" }` |
| Optional embeddings | `ntkg = { git = "https://github.com/NakliTechie/ntkg", features = ["http-adapters"] }` |

Run `ntkg` against any `.sqlite` path; it creates the schema automatically, writes facts with valid and transaction dates, and serves the same 14 operations over CLI or stdio MCP. Point an MCP client at `ntkg --db office.sqlite mcp`, or run your first write and bi-temporal query from the terminal:

```sh
ntkg --db office.sqlite alias --alias pto --canonical "annual leave" --scope company
ntkg --db office.sqlite insert --id hr-2025 --scope company --category hr --subject-key annual_leave \
  --title "Annual leave (2025)" --body "Full-time staff get 18 days annual leave." --effective-from 2025-01-01
ntkg --db office.sqlite retrieve "How many PTO days?" --as-of 2026-04-15 --context-only
```

It requires no config file, no background daemon, and no API key. To try it with zero files on disk, run `ntkg eval` or `ntkg bench --facts 10000 --queries 200`.

## Why

Your agents forget when a policy took effect, overwrite history instead of retiring it, leak one team's notes to another, and cite quotes that never appeared in the source document.

`ntkg` is a deterministic SQLite + FTS5 knowledge graph built for local-first apps and coding or office agents. It tracks valid time and transaction time on every fact, enforces multi-tenant scopes across every graph hop, and verifies quotes against stored SHA-256 source text without calling a language model. Callers supply structured facts rather than raw prose; optional embedding reranking lives behind `--features http-adapters` and falls back to BM25 on error.

## Results

![100K-fact query p50 drops from 149.11 ms to 7.78 ms on Apple Silicon after switching to external-content FTS5, prepared-statement caching, and two-phase top-K ranking](marketing/benchmark.svg)

*100K-fact scoped bi-temporal query p50 drops from 149.11 ms to 7.78 ms (and 10K-fact p50 drops from 13.37 ms to 0.81 ms) on Apple Silicon.*

Reproduce with `ntkg bench --facts 10000 --queries 200 && ntkg bench --facts 100000 --queries 200`; raw measurements live in [marketing/bench-results.json](marketing/bench-results.json).

## Query across valid time and transaction time

When HR updates a policy on April 5 retroactive to April 1, insert the replacement with `--effective-from 2026-04-01 --recorded-at 2026-04-05 --conflict-policy auto-supersede`. Pass `--expected-active-id hr-2025` so two concurrent agents cannot overwrite each other's update.

Query `--as-of 2026-04-15 --known-as-of 2026-04-02` to reconstruct what the organization believed before the update was recorded, or `--known-as-of 2026-04-06` to read the updated rule. Run `ntkg history --key annual_leave` to inspect the full version chain and `ntkg diff --since 2026-04-01 --until 2026-04-10` to audit changes.

## Verify quotes and isolate tenants

Register a verbatim document with `ntkg source --doc-id handbook --content "..." --recorded-at 2026-01-01`. Every subsequent fact or edge referencing `--source-doc-id handbook --source-quote "..."` is checked verbatim against that stored text and rejected with exit code `2` (`quote_mismatch`) if the quote does not exist.

Tag facts and aliases with `company`, `dept:<team>`, or `user:<id>`. Retrieval enforces caller scopes on FTS5 matches, punctuation-preserving alias expansion, and 1–3 hop `WITH RECURSIVE` traversals so an unauthorized intermediate node never bridges to downstream facts.

## Commands

```sh
ntkg insert            # insert a fact with conflict policy, CAS guard, and provenance
ntkg supersede         # atomically retire one fact and insert its replacement
ntkg retire            # retire an active fact without inserting a replacement
ntkg get               # fetch one fact with its incoming and outgoing edges
ntkg history           # list bounded bi-temporal versions for a subject_key or id
ntkg list              # paginate facts filtered by scope, category, and retirement
ntkg conflicts         # list active facts sharing (scope, category, subject_key)
ntkg source            # register a verbatim SHA-256 source document for quote checks
ntkg alias             # register a scoped synonym (supports punctuation and non-Latin)
ntkg edge              # add a temporal directed edge with optional provenance/qualifiers
ntkg retrieve          # run scoped bi-temporal retrieval with multi-hop edge walk
ntkg check-answerable  # run LLM-free answerability check returning missing_terms
ntkg diff              # list bounded additions and retirements in a transaction window
ntkg stats             # print counts, open conflicts, scopes, categories, latest date
ntkg import | export   # atomically import or export JSONL items, aliases, and edges
ntkg bench | eval      # run 10K/100K latency benchmark or 12-case retrieval quality eval
ntkg mcp | manifest    # serve 14 tools over stdio JSON-RPC 2.0 or print canonical schema
```

All 14 operational commands are exposed identically over stdio MCP (`ntkg mcp`) from one canonical manifest (`ntkg manifest`).

## Verify it yourself

```sh
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo run --release -- eval
```

The gate refuses malformed dates, invalid scopes, chat-template control tokens, unverified quotes against registered sources, stale `expected_active_id` writes, and any drift between the CLI, `manifest()`, and MCP `dispatch_tool()`. All 146 unit, integration, edge-case, and parity tests pass alongside a 12-case `ntkg eval` score of `1.0` Hit@1, `1.0` MRR, and `0.0` false-answerable rate.

## License

Apache-2.0. [NOTICE](NOTICE) · [bench-results.json](marketing/bench-results.json)
