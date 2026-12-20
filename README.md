<h1 align="center">ntkg</h1>

<p align="center">
  <strong>ntkg stores bi-temporal facts, bi-temporal edges, and SHA-256 source documents in one SQLite file, serving a Rust crate, a CLI, and a stdio MCP server.</strong><br/>
  It builds from source (Rust 1.89+) into one 3.6 MB binary on macOS, Linux, and Windows with no server, no account, and no telemetry.
</p>

<p align="center">
  <img alt="version 0.14.0" src="https://img.shields.io/badge/release-v0.14.0-0f172a?style=flat-square"/>
  <img alt="license Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-0f172a?style=flat-square"/>
  <img alt="single binary 3.6 MB" src="https://img.shields.io/badge/binary-3.6%20MB-0f172a?style=flat-square"/>
  <img alt="no account required" src="https://img.shields.io/badge/account-none-0f172a?style=flat-square"/>
</p>

<p align="center">
  <img src="marketing/social.png" alt="ntkg summary card showing a single-file Rust binary, millisecond bi-temporal queries over SQLite and FTS5, 1-bit BQ vectors, and 18 stdio MCP tools"/>
</p>

## Install

| Method | Command |
|---|---|
| crates.io CLI | `cargo install ntkg` |
| Prebuilt binary | Download macOS, Linux, or Windows archives + `SHA256SUMS.txt` from [GitHub Releases](https://github.com/NakliTechie/ntkg/releases) |
| Rust crate (default) | `ntkg = "0.14"` |
| Embed with custom SQLite / SQLCipher | `ntkg = { version = "0.14", default-features = false }` + `Ntkg::from_connection(conn)` |
| Optional embeddings / LLM extract | `ntkg = { version = "0.14", features = ["http-adapters", "llm-extract"] }` |

Run `ntkg` against any `.sqlite` path; it initializes the schema automatically, writes facts with valid and transaction dates, and serves the same 18 operations over CLI or stdio MCP. Point an MCP client at `ntkg --db office.sqlite mcp` (or generate ready-to-drop config with `ntkg init-hooks claude|cursor|codex`), or run your first write and query:

```sh
ntkg --db office.sqlite alias --alias pto --canonical "annual leave" --scope company
ntkg --db office.sqlite insert --id hr-2025 --scope company --category hr --subject-key annual_leave \
  --title "Annual leave (2025)" --body "Full-time staff get 18 days annual leave." --effective-from 2025-01-01
ntkg --db office.sqlite retrieve "How many PTO days?" --as-of 2026-04-15 --context-only
```

It requires no config file, no background daemon, and no API key. To try it with zero files on disk, run `ntkg eval` (or `ntkg bench --facts 10000 --queries 200` using a temporary SQLite file).

## Why

Your agents forget when a policy took effect, overwrite history instead of retiring it, mix one team's notes into another team's answers, and cite quotes that never appeared in the source document.

`ntkg` is a deterministic SQLite + FTS5 knowledge graph built for local apps, company knowledge bases, and AI agents. It tracks valid time and transaction time on both facts and edges, enforces hop-level scope filtering across every recursive step, and checks quotes verbatim against stored SHA-256 source text without calling a language model. Callers supply structured facts rather than raw prose; optional embedding reranking lives behind `--features http-adapters` and falls back to BM25 on error.

## Results

![Scoped bi-temporal query latency at 10K and 100K facts showing p50 and p95 before and after external-content FTS5 and two-phase top-K ranking](marketing/benchmark.svg)

*At 100K facts (`v0.4` FTS5 benchmark: 16 topics, 10% retired, 500 2-hop chains, warm cache on Apple Silicon), query p50 is 3.67 ms, p95 is 16.50 ms, p99 is 17.03 ms, and post-checkpoint DB size is 37.91 MB.*

Reproduce with `ntkg bench --facts 10000 --queries 200 && ntkg bench --facts 100000 --queries 200`; raw measurements live in [marketing/bench-results.json](marketing/bench-results.json).

## Query across valid time and transaction time

Bi-temporal means every fact and edge records two independent timelines: **valid time** (when a fact was true in the real world) and **transaction time** (when it was written to the database), so you can query both what is true today and what the system believed on any past date.

When HR updates a policy on April 5 retroactive to April 1, insert the replacement with `--effective-from 2026-04-01 --recorded-at 2026-04-05T10:04:00Z --conflict-policy auto-supersede`, passing `--expected-active-id hr-2025` to serialize concurrent writers with `BEGIN IMMEDIATE`. Query `--as-of 2026-04-15 --known-as-of 2026-04-02` (bare dates expand to `T23:59:59Z`) to reconstruct what the store held before April 5, `--known-as-of 2026-04-06` to read the updated rule, `ntkg history --key annual_leave` or `lineage(id)` for the full chain, and `ntkg diff --since 2026-04-01 --until 2026-04-10` to audit changes.

## Verify quotes and filter scopes

Register a verbatim document with `ntkg source --doc-id handbook --content "..." --recorded-at 2026-01-01`; registered documents refuse silent overwrites unless `--replace` is passed. Every fact or edge citing that `doc_id` with `--source-quote` is checked verbatim and rejected with exit code `2` (`quote_mismatch`) on mismatch (unregistered `doc_id`s remain lightweight references).

Tag facts and aliases with `company` or any lowercase `<kind>:<id>` scope (`dept:eng`, `user:alice`, `project:apollo`, `room:ops`). Retrieval enforces caller scope lists (`--scope` / `CallerContext.scopes`) via `json_each` across FTS5 matches, punctuation-preserving alias expansion, hybrid vectors, and 1–3 hop `WITH RECURSIVE` traversals; pass `--lock-team` or `--lock-user` to `ntkg mcp` when you want server-enforced isolation instead of caller-supplied scope filters.

## Commands

```sh
ntkg insert            # insert a fact with conflict policy, CAS guard, and provenance
ntkg supersede         # atomically retire one fact and insert its replacement
ntkg retire | merge    # retire a fact or atomically merge duplicate fact into canonical fact
ntkg approve | reject  # review pending agent-written facts before they enter retrieval
ntkg promote           # promote or transfer an active fact across scopes (preserving provenance)
ntkg get | history     # fetch one fact with edges or list bounded bi-temporal versions
ntkg list | conflicts  # paginate facts or inspect active contradictions on subject_key
ntkg source | alias    # register SHA-256 source docs or bi-temporal scoped synonyms
ntkg edge | category-rule # add bi-temporal edges or optional per-category write rules
ntkg retrieve          # scoped bi-temporal retrieval (--detail summary|full, --boost-salience)
ntkg check-answerable  # run LLM-free answerability check returning missing_terms
ntkg diff | stats      # audit transaction windows or inspect counts and compaction_ratio
ntkg import | export   # losslessly import or export JSONL sources, items, aliases, edges
ntkg ingest-md <dir>   # 2-level Markdown/Obsidian outlines with byte-range pointers (--changed-only)
ntkg import-okf | export-okf # interoperate with Open Knowledge Format (OKF v0.3) bundles
ntkg import-ttl | export-ttl # interoperate with zero-dependency RDF-Turtle (text/turtle)
ntkg stage | export-html     # buffer session notes or export a zero-server offline HTML explorer
ntkg prompt-prefix | prompt-delta | doctor # byte-stable prompt-cache prefix/delta or DB health check
ntkg confirm | mention | trends | share | preview # salience, trends, cross-graph share, blast-radius dry-run
ntkg init-hooks | embed # print Claude/Cursor/Codex hook config or populate local embeddings
ntkg bench | eval      # 10K/100K latency benchmark, 20-case eval, or --golden <cases.jsonl>
ntkg mcp | manifest    # serve 18 tools over stdio JSON-RPC 2.0 or print canonical schema
```

All 18 operational commands are exposed identically over stdio MCP (`ntkg mcp`) from one canonical manifest (`ntkg manifest`).

## Verify it yourself

```sh
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo run --release -- eval
```

The gate refuses invalid calendar dates, comma-containing IDs, chat-template control tokens, unverified quotes against registered sources, stale `expected_active_id` writes, newer `PRAGMA user_version` databases, invalid MCP `conflict_policy` strings, and CLI/MCP manifest drift. CI runs all 228 tests (including `proptest` stateful bi-temporal + `VACUUM` fuzzing, `eval_golden`, `snapshot_to`, `purge_scope`, `revert_to`, 1-bit BQ + `i8` graph embeddings, temporal salience, multi-graph `NtkgSet`, blast-radius preview, typed evidence contract, trigram fallback, RDF-Turtle, HTML export, and concurrent CAS) and the 37-fact / 20-case `ntkg eval` on Linux, macOS, and Windows.

## License

Apache-2.0. [LICENSE](LICENSE) · [NOTICE](NOTICE) · [bench-results.json](marketing/bench-results.json)
