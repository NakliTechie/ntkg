use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{json, Value};

use ntkg::{
    classify_error, CallerContext, ConflictPolicy, DetailLevel, FactStatus, MemoryEdge,
    NewMemoryItem, Ntkg, RetrieveOptions, SourceTrust,
};

#[derive(Parser)]
#[command(
    name = "ntkg",
    version,
    about = "Single-file bi-temporal knowledge graph and stdio MCP server in Rust over SQLite + FTS5."
)]
struct Cli {
    /// Path to SQLite database file (created if missing).
    #[arg(long, global = true, default_value = "ntkg.sqlite")]
    db: PathBuf,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum PolicyArg {
    Reject,
    Warn,
    AutoSupersede,
}

impl From<PolicyArg> for ConflictPolicy {
    fn from(p: PolicyArg) -> Self {
        match p {
            PolicyArg::Reject => ConflictPolicy::Reject,
            PolicyArg::Warn => ConflictPolicy::Warn,
            PolicyArg::AutoSupersede => ConflictPolicy::AutoSupersede,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum DetailArg {
    Summary,
    Full,
}

impl From<DetailArg> for DetailLevel {
    fn from(d: DetailArg) -> Self {
        match d {
            DetailArg::Summary => DetailLevel::Summary,
            DetailArg::Full => DetailLevel::Full,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum StatusArg {
    Active,
    Pending,
}

impl From<StatusArg> for FactStatus {
    fn from(s: StatusArg) -> Self {
        match s {
            StatusArg::Active => FactStatus::Active,
            StatusArg::Pending => FactStatus::Pending,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum TrustArg {
    UserStated,
    VerifiedSource,
    ExternalExtract,
}

impl From<TrustArg> for SourceTrust {
    fn from(t: TrustArg) -> Self {
        match t {
            TrustArg::UserStated => SourceTrust::UserStated,
            TrustArg::VerifiedSource => SourceTrust::VerifiedSource,
            TrustArg::ExternalExtract => SourceTrust::ExternalExtract,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum HookClient {
    Claude,
    Cursor,
    Codex,
    Agy,
    All,
}

fn resolve_actor(explicit: Option<String>, fallback: &str) -> String {
    if let Some(v) = explicit {
        let t = v.trim();
        if !t.is_empty() {
            return t.to_string();
        }
    }
    if let Ok(env_agent) = std::env::var("NTKG_AGENT") {
        let t = env_agent.trim();
        if !t.is_empty() {
            return t.to_string();
        }
    }
    fallback.to_string()
}

#[derive(Subcommand)]
enum Cmd {
    /// Insert a fact with optional contradiction policy, CAS guard, and provenance.
    Insert {
        #[arg(long)] id: String,
        #[arg(long, default_value = "company")] scope: String,
        #[arg(long)] category: String,
        #[arg(long)] subject_key: Option<String>,
        #[arg(long)] title: String,
        #[arg(long)] body: String,
        #[arg(long)] source_doc_id: Option<String>,
        #[arg(long)] source_quote: Option<String>,
        #[arg(long)] source_loc: Option<String>,
        #[arg(long)] effective_from: String,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long)] updated_by: Option<String>,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
        #[arg(long)] expected_active_id: Option<String>,
        #[arg(long, value_enum, default_value_t = StatusArg::Active)] status: StatusArg,
        #[arg(long, value_enum, default_value_t = TrustArg::UserStated)] source_trust: TrustArg,
    },
    /// Atomically supersede an existing fact.
    Supersede {
        #[arg(long)] old_id: String,
        #[arg(long)] id: String,
        #[arg(long, default_value = "company")] scope: String,
        #[arg(long)] category: String,
        #[arg(long)] subject_key: Option<String>,
        #[arg(long)] title: String,
        #[arg(long)] body: String,
        #[arg(long)] source_doc_id: Option<String>,
        #[arg(long)] source_quote: Option<String>,
        #[arg(long)] source_loc: Option<String>,
        #[arg(long)] effective_from: String,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long)] updated_by: Option<String>,
    },
    /// Retire an active fact without replacing it.
    Retire {
        #[arg(long)] id: String,
        #[arg(long)] retired_at: String,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long)] retired_by: Option<String>,
    },
    /// Atomically merge duplicate active fact `from_id` into canonical active fact `into_id`.
    Merge {
        #[arg(long)] from_id: String,
        #[arg(long)] into_id: String,
        #[arg(long)] merged_at: String,
        #[arg(long)] recorded_at: Option<String>,
    },
    /// Approve a pending fact, running contradiction policy and optional CAS guard.
    Approve {
        #[arg(long)] id: String,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
        #[arg(long)] expected_active_id: Option<String>,
        #[arg(long)] decided_by: Option<String>,
        #[arg(long)] approved_at: Option<String>,
    },
    /// Reject a pending fact while preserving an audit trail.
    Reject {
        #[arg(long)] rejected_at: Option<String>,
        #[arg(long)] id: String,
        #[arg(long)] decided_by: Option<String>,
    },
    /// Atomically promote or transfer an active fact to a new scope (e.g. user:alice -> dept:eng -> company).
    Promote {
        #[arg(long)] id: String,
        #[arg(long)] to_scope: String,
        #[arg(long)] promoted_at: String,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long)] new_id: Option<String>,
    },
    /// Fetch a single fact by ID along with its edges.
    Get {
        #[arg(long)] id: String,
    },
    /// Show bounded bi-temporal version history for a subject_key or item ID.
    History {
        #[arg(long)] key: String,
        #[arg(long)] scope: Option<String>,
        #[arg(long, default_value_t = 50)] limit: usize,
    },
    /// List facts with optional scope/category filters and pagination.
    List {
        #[arg(long)] scope: Option<String>,
        #[arg(long)] category: Option<String>,
        #[arg(long)] include_retired: bool,
        #[arg(long, default_value_t = 50)] limit: usize,
        #[arg(long, default_value_t = 0)] offset: usize,
    },
    /// List open contradictions (active facts sharing scope, category, subject_key).
    Conflicts {
        #[arg(long)] scope: Option<String>,
        #[arg(long, default_value_t = 50)] limit: usize,
    },
    /// Register a verbatim source document (SHA-256) for mechanical quote verification.
    Source {
        #[arg(long)] doc_id: String,
        #[arg(long)] content: String,
        #[arg(long)] recorded_at: String,
        #[arg(long)] replace: bool,
    },
    /// Register a scoped alias/synonym with optional bi-temporal recorded_at.
    Alias {
        #[arg(long)] alias: String,
        #[arg(long)] canonical: String,
        #[arg(long, default_value = "company")] scope: String,
        #[arg(long)] recorded_at: Option<String>,
    },
    /// Add a typed directed bi-temporal edge between two facts with optional provenance and qualifiers.
    Edge {
        #[arg(long)] from_id: String,
        #[arg(long)] rel_type: String,
        #[arg(long)] to_id: String,
        #[arg(long)] effective_from: String,
        #[arg(long)] retired_at: Option<String>,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long)] retired_recorded_at: Option<String>,
        #[arg(long)] source_doc_id: Option<String>,
        #[arg(long)] source_quote: Option<String>,
        #[arg(long)] qualifiers: Option<String>,
    },
    /// Bi-temporal scoped retrieval.
    Retrieve {
        query: String,
        #[arg(long)] team: Option<String>,
        #[arg(long)] user: Option<String>,
        /// Additional caller scopes (repeatable, e.g. `--scope project:apollo --scope room:ops`).
        #[arg(long = "scope")] scopes: Vec<String>,
        #[arg(long)] category: Option<String>,
        #[arg(long, default_value = "2099-12-31")] as_of: String,
        #[arg(long)] known_as_of: Option<String>,
        #[arg(long, default_value_t = 2)] max_hops: usize,
        #[arg(long, default_value_t = 5)] limit: usize,
        #[arg(long, value_enum, default_value_t = DetailArg::Full)] detail: DetailArg,
        #[arg(long)] track_access: bool,
        #[arg(long)] require_single_item_coverage: bool,
        #[arg(long)] boost_salience: bool,
        /// Optional decay half-life in days when `--boost-salience` is enabled.
        #[arg(long)] decay_half_life_days: Option<f64>,
        /// Enable offline character-trigram typo-tolerant fallback when FTS5 finds zero hits.
        #[arg(long)] trigram_fallback: bool,
        /// Attach additional read-only SQLite graphs (`<alias>=<path>`, repeatable).
        #[arg(long = "attach")] attach: Vec<String>,
        #[arg(long)] max_context_chars: Option<usize>,
        #[arg(long)] context_only: bool,
    },
    /// LLM-free answerability check.
    CheckAnswerable {
        #[arg(long)] require_single_item_coverage: bool,
        query: String,
        #[arg(long)] team: Option<String>,
        #[arg(long)] user: Option<String>,
        #[arg(long = "scope")] scopes: Vec<String>,
        #[arg(long)] category: Option<String>,
        #[arg(long, default_value = "2099-12-31")] as_of: String,
        #[arg(long)] known_as_of: Option<String>,
    },
    /// List facts recorded or retired between two dates.
    Diff {
        #[arg(long)] since: String,
        #[arg(long)] until: String,
        #[arg(long, default_value_t = 200)] limit: usize,
    },
    /// One perception act: store health, counts, open conflicts, scopes, and categories.
    Stats,
    /// Atomically import JSONL records from a file or stdin (`-`).
    Import {
        #[arg(long, default_value = "-")] file: String,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
    },
    /// Export all items, aliases, and edges as JSONL to a file or stdout (`-`).
    Export {
        #[arg(long, default_value = "-")] file: String,
    },
    /// Deterministically ingest a folder of Markdown / Obsidian notes (zero LLM calls).
    IngestMd {
        /// Root directory containing `.md` files.
        dir: PathBuf,
        #[arg(long, default_value = "company")] scope: String,
        #[arg(long, default_value = "docs")] category: String,
        #[arg(long, default_value = "2026-01-01")] effective_from: String,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
        /// Skip unchanged files by SHA-256 and retire previous active sections of modified files.
        #[arg(long)] changed_only: bool,
    },
    /// Print ready-to-drop MCP config and session-end capture hook templates for AI coding clients (alias: bind).
    #[command(visible_alias = "bind")]
    InitHooks {
        #[arg(value_enum)] client: HookClient,
        /// Directory of Markdown notes to sync incrementally on session end.
        #[arg(long, default_value = "docs")] notes_dir: String,
    },
    /// Populate local single-file embeddings from an OpenAI-compatible /v1/embeddings endpoint (e.g. Ollama or llama-server).
    Embed {
        #[arg(long, default_value = "http://127.0.0.1:11434/v1/embeddings")] endpoint: String,
        #[arg(long, default_value = "nomic-embed-text")] model: String,
        #[arg(long)] api_key: Option<String>,
        #[arg(long, default_value_t = 32)] batch_size: usize,
    },
    /// Register an optional per-category write rule (required fields and/or allowed edge rel_types).
    CategoryRule {
        #[arg(long)] category: String,
        #[arg(long)] require_subject_key: bool,
        #[arg(long)] require_source_doc: bool,
        #[arg(long)] require_source_quote: bool,
        /// Comma-separated allowed edge rel_types for outgoing edges from this category.
        #[arg(long)] allowed_rel_types: Option<String>,
    },
    /// Export active facts and edges as an Open Knowledge Format (OKF v0.3) Markdown + YAML directory.
    ExportOkf {
        dir: PathBuf,
    },
    /// Deterministically import an Open Knowledge Format (OKF v0.3) Markdown + YAML directory.
    ImportOkf {
        dir: PathBuf,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
        /// Fallback `effective_from` date when a note omits `effective_from`/`date`/`updated`/`created`.
        #[arg(long, default_value = "2026-01-01")] effective_from: String,
    },
    /// Print canonical JSON tool manifest.
    Manifest,
    /// Run a reproducible ingest + query benchmark (deletes temp DB on exit).
    Bench {
        #[arg(long, default_value_t = 10_000)] facts: usize,
        #[arg(long, default_value_t = 200)] queries: usize,
    },
    /// Run deterministic retrieval quality evaluation (built-in 20-case suite, or `--golden <cases.jsonl>` against `--db`).
    Eval {
        /// Optional path to a JSONL file of golden Q&A regression cases to run against `--db`.
        #[arg(long)] golden: Option<PathBuf>,
    },
    /// Buffer, list, or clear raw session notes in `memory_staging` prior to distillation.
    Stage {
        #[arg(long, default_value = "company")] scope: String,
        #[arg(long)] content: Option<String>,
        #[arg(long, default_value = "cli")] author: String,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long)] source_doc_id: Option<String>,
        #[arg(long)] list: bool,
        #[arg(long)] include_distilled: bool,
        #[arg(long)] clear_distilled: bool,
    },
    /// Export all facts and edges as RDF-Turtle (`text/turtle`, `-` for stdout).
    ExportTtl {
        #[arg(long, default_value = "-")] file: String,
    },
    /// Import RDF-Turtle (`text/turtle`) facts and edges (`-` for stdin).
    ImportTtl {
        #[arg(long, default_value = "-")] file: String,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
    },
    /// Export a self-contained, zero-server offline HTML Explorer (`-` for stdout).
    ExportHtml {
        #[arg(long, default_value = "ntkg-explorer.html")] file: String,
    },
    /// Export a byte-stable `<ntkg_base>` snapshot + SHA-256 for LLM prompt caching.
    PromptPrefix {
        #[arg(long)] as_of: String,
        #[arg(long)] known_as_of: Option<String>,
        #[arg(long = "scope")] scopes: Vec<String>,
        #[arg(long)] category: Option<String>,
        #[arg(long)] text_only: bool,
    },
    /// Export an append-only `<ntkg_delta>` block since a cached prompt prefix checkpoint.
    PromptDelta {
        #[arg(long)] since: String,
        #[arg(long)] until: String,
        #[arg(long = "scope")] scopes: Vec<String>,
        #[arg(long)] category: Option<String>,
        #[arg(long)] text_only: bool,
    },
    /// Run local database health, FTS5 parity, BQ backfill, and `byte:` citation checks.
    Doctor {
        /// Automatically backfill NULL BQ blobs and prune orphan embedding rows.
        #[arg(long)] fix: bool,
    },
    /// Refresh a fact's `last_confirmed_at` timestamp and optional importance / decay half-life.
    Confirm {
        #[arg(long)] id: String,
        #[arg(long)] confirmed_at: Option<String>,
        #[arg(long)] importance: Option<f64>,
        #[arg(long)] half_life_days: Option<f64>,
    },
    /// Record an entity mention (person, project, topic) for sliding-window interest tracking.
    Mention {
        #[arg(long)] entity: String,
        #[arg(long, default_value = "company")] scope: String,
        #[arg(long)] mentioned_at: Option<String>,
        #[arg(long)] source_item_id: Option<String>,
    },
    /// Compute sliding-window entity mention trends (rising, steady, fading).
    Trends {
        #[arg(long = "scope")] scopes: Vec<String>,
        #[arg(long, default_value = "2099-12-31")] as_of: String,
        #[arg(long, default_value_t = 30)] window_days: u32,
        #[arg(long, default_value_t = 20)] limit: usize,
    },
    /// Explicitly share one active fact from `--db` into another SQLite graph file (`--to-db`).
    Share {
        #[arg(long)] id: String,
        #[arg(long)] to_db: PathBuf,
        #[arg(long)] to_scope: String,
        #[arg(long)] shared_at: String,
        #[arg(long)] by: String,
        #[arg(long)] new_id: Option<String>,
    },
    /// Dry-run blast-radius preview before approving a pending draft, reverting, or purging a scope.
    Preview {
        /// Preview approving a pending draft ID.
        #[arg(long)] approve: Option<String>,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
        /// Preview reverting to a `known_as_of` checkpoint.
        #[arg(long)] revert_to: Option<String>,
        /// Preview hard-purging a scope.
        #[arg(long)] purge_scope: Option<String>,
    },
    /// Run stdio JSON-RPC 2.0 MCP server over the SQLite file.
    Mcp {
        /// Optional server-bound team scope enforced on retrieval, listing, and mutation calls.
        #[arg(long)] lock_team: Option<String>,
        /// Optional server-bound user scope enforced on retrieval, listing, and mutation calls.
        #[arg(long)] lock_user: Option<String>,
    },
}

fn run_bench(facts: usize, queries: usize) -> Result<()> {
    let tmp_path = std::env::temp_dir().join(format!("ntkg-bench-{}.sqlite", std::process::id()));
    let _ = std::fs::remove_file(&tmp_path);

    let mut store = Ntkg::open(&tmp_path)?;
    store.add_alias("pto", "annual leave", "company")?;
    store.add_alias("wfh", "remote work", "company")?;
    store.add_alias("r&d", "research development", "company")?;

    let categories = ["hr", "holidays", "products", "sales", "it_policy", "finance", "legal", "ops"];
    let scopes = ["company", "dept:sales", "dept:it", "dept:eng", "company", "user:alice"];
    let topics = [
        ("annual leave", "carry forward entitlement vacation"),
        ("travel reimbursement", "domestic economy flight hotel cap"),
        ("discount approval", "sales vp sign-off enterprise pricing"),
        ("usb storage", "mdm encrypted removable device lockdown"),
        ("vpn ssh", "tailscale hardware key mfa production"),
        ("diwali holiday", "office closure calendar festival"),
        ("pilot trial", "thirty day onboarding seats workshop"),
        ("api key rotation", "ninety day credential offboarding"),
        ("remote work", "hybrid stipends ergonomic desk monitor"),
        ("research development", "tax credit engineering prototype grant"),
        ("nda retention", "confidentiality vendor contract clause"),
        ("incident response", "pagerduty sev1 postmortem timeline"),
        ("payroll cycle", "monthly salary disbursement payslip"),
        ("laptop refresh", "thirty six month hardware replacement"),
        ("expense audit", "receipt threshold finance controller"),
        ("conference budget", "speaker travel registration allowance"),
    ];

    let mut batch = Vec::with_capacity(facts);
    for i in 0..facts {
        let (t_name, t_body) = topics[i % topics.len()];
        // 10% of facts are retired historical versions
        let retired_at = if i % 10 == 9 {
            Some("2026-03-01".to_string())
        } else {
            None
        };
        batch.push(NewMemoryItem {
            id: format!("fact-{i:06}"),
            scope: scopes[i % scopes.len()].into(),
            category: categories[i % categories.len()].into(),
            subject_key: None,
            title: format!("Policy {i}: {t_name}"),
            body: format!(
                "Entry {i} governs {t_body} for region {} quarter {}.",
                i % 12,
                (i % 4) + 1
            ),
            source_doc_id: Some(format!("doc-{}", i / 10)),
            source_quote: None,
            source_loc: None,
            effective_from: "2026-01-01".into(),
            recorded_at: Some("2026-01-01".into()),
            retired_at: retired_at.clone(),
            retired_recorded_at: retired_at,
            replaced_by: None,
            updated_by: "bench".into(),
        });
    }

    let t0 = Instant::now();
    store.insert_batch(&batch)?;
    let ingest_ms = t0.elapsed().as_secs_f64() * 1000.0;

    // Add 500 true 2-hop chains (1,000 directed edges: i -> i+1 -> i+2)
    for i in (0..facts.min(1500)).step_by(3) {
        if i + 2 < facts {
            for (a, b, rel) in [(i, i + 1, "DEPENDS_ON"), (i + 1, i + 2, "GOVERNED_BY")] {
                store.add_edge(&MemoryEdge {
                    from_id: format!("fact-{a:06}"),
                    rel_type: rel.into(),
                    to_id: format!("fact-{b:06}"),
                    effective_from: "2026-01-01".into(),
                    retired_at: None,
                    recorded_at: Some("2026-01-01".into()),
                    retired_recorded_at: None,
                    source_doc_id: None,
                    source_quote: None,
                    qualifiers: None,
                })?;
            }
        }
    }

    // Mix of normal, alias, category-filtered, and unanswerable queries
    let sample_queries: [(&str, Option<&str>); 8] = [
        ("How many PTO carry forward days?", None),
        ("domestic flight hotel cap", Some("holidays")),
        ("discount approval enterprise pricing", None),
        ("usb encrypted removable device", None),
        ("tailscale hardware key production", None),
        ("r&d prototype tax credit", None),
        ("pagerduty sev1 postmortem timeline", None),
        ("bitcoin ethereum reimbursement", None),
    ];

    let queries = queries.max(1);
    let mut latencies_ms = Vec::with_capacity(queries);
    let mut by_q: Vec<Vec<f64>> = vec![Vec::new(); sample_queries.len()];
    for i in 0..queries {
        let qi = i % sample_queries.len();
        let (q, cat) = sample_queries[qi];
        let qt0 = Instant::now();
        let _ = store.retrieve_bitemporal(
            q,
            CallerContext {
                team: Some("sales"),
                user: Some("alice"),
                category: cat,
                scopes: &[],
            },
            "2026-06-01",
            None,
            2,
            5,
            None,
        )?;
        let dt = qt0.elapsed().as_secs_f64() * 1000.0;
        latencies_ms.push(dt);
        by_q[qi].push(dt);
    }
    latencies_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = latencies_ms[latencies_ms.len() / 2];
    let p95 = latencies_ms[(latencies_ms.len() * 95) / 100];
    let p99 = latencies_ms[(latencies_ms.len() * 99) / 100];
    let per_query: serde_json::Map<String, Value> = sample_queries
        .iter()
        .enumerate()
        .map(|(idx, (q, _))| {
            let v = &mut by_q[idx];
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let q50 = if v.is_empty() { 0.0 } else { v[v.len() / 2] };
            ((*q).to_string(), json!((q50 * 100.0).round() / 100.0))
        })
        .collect();

    // Checkpoint WAL into main .sqlite file before measuring true on-disk size
    store.checkpoint_truncate()?;
    let db_bytes = std::fs::metadata(&tmp_path).map(|m| m.len()).unwrap_or(0);
    drop(store);
    let _ = std::fs::remove_file(&tmp_path);
    let _ = std::fs::remove_file(tmp_path.with_extension("sqlite-wal"));
    let _ = std::fs::remove_file(tmp_path.with_extension("sqlite-shm"));

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "facts": facts,
            "retired_pct": 10,
            "two_hop_chains": facts.min(1500) / 3,
            "queries": queries,
            "ingest_ms": (ingest_ms * 10.0).round() / 10.0,
            "ingest_facts_per_sec": (facts as f64 / (ingest_ms / 1000.0)).round(),
            "db_size_mb": ((db_bytes as f64 / 1_048_576.0) * 100.0).round() / 100.0,
            "query_p50_ms": (p50 * 100.0).round() / 100.0,
            "query_p95_ms": (p95 * 100.0).round() / 100.0,
            "query_p99_ms": (p99 * 100.0).round() / 100.0,
            "per_query_p50_ms": per_query,
        }))?
    );
    Ok(())
}

fn run_eval() -> Result<()> {
    let mut s = Ntkg::open_in_memory()?;
    s.add_alias("pto", "annual leave", "company")?;
    s.add_alias("r&d", "research development", "company")?;
    s.add_alias("c++", "cpp systems", "dept:eng")?;
    s.add_alias("wfh", "remote work", "company")?;

    let mk = |id: &str, sc: &str, cat: &str, sk: Option<&str>, title: &str, body: &str, eff: &str, rec: Option<&str>| {
        NewMemoryItem {
            id: id.into(),
            scope: sc.into(),
            category: cat.into(),
            subject_key: sk.map(str::to_string),
            title: title.into(),
            body: body.into(),
            source_doc_id: None,
            source_quote: None,
            source_loc: None,
            effective_from: eff.into(),
            recorded_at: rec.map(str::to_string),
            retired_at: None,
            retired_recorded_at: None,
            replaced_by: None,
            updated_by: "eval".into(),
        }
    };

    let seed_items = [
        ("hr-leave-2025", "company", "hr", Some("annual_leave"), "Annual leave (2025)", "18 days annual leave per year", "2025-01-01", None),
        ("hr-travel", "company", "hr", None, "Travel reimbursement", "Economy flights and hotel cap INR 7500", "2026-01-01", None),
        ("fin-travel", "company", "finance", None, "Travel budget code", "Charge domestic flights to cost center 402", "2026-01-01", None),
        ("rd-grant", "company", "finance", None, "Research development credit", "Research and development expenses qualify for tax credit", "2026-01-01", None),
        ("eng-cpp", "dept:eng", "eng", None, "CPP systems style", "Use Cpp20 and address sanitizer on CI", "2026-01-01", None),
        ("sales-disc", "dept:sales", "sales", None, "Discount approval", "Discounts over 20 percent require CFO sign-off", "2026-01-01", None),
        ("user-maya", "user:maya", "personal", None, "Maya timezone", "Maya works in IST mornings", "2026-01-01", None),
        ("wfh-2026", "company", "hr", None, "Remote work stipend", "Remote work ergonomic chair allowance INR 15000", "2026-01-01", None),
        ("svc-gw", "company", "eng", None, "Aurora gateway", "Primary ingress router for Aurora", "2026-01-01", None),
        ("svc-auth", "company", "eng", None, "Token signer", "Ed25519 JWT issuer", "2026-01-01", None),
        ("svc-hsm", "dept:it", "it_policy", None, "HSM key store", "FIPS hardware security module", "2026-01-01", None),
        ("retired-fax", "company", "ops", None, "Fax gateway", "Legacy fax line 555-0199", "2025-01-01", None),
    ];
    for (id, sc, cat, sk, title, body, eff, rec) in seed_items {
        s.insert(&mk(id, sc, cat, sk, title, body, eff, rec))?;
    }
    // Add 24 distractor facts across categories/scopes so retrieval runs against a 37-fact corpus
    for i in 0..24 {
        s.insert(&mk(
            &format!("dist-{i:02}"),
            if i % 3 == 0 { "dept:ops" } else { "company" },
            if i % 2 == 0 { "ops" } else { "general" },
            None,
            &format!("Operational note {i}"),
            &format!("Standard checklist item {i} for quarterly review and audit."),
            "2026-01-01",
            None,
        ))?;
    }
    s.supersede(
        "hr-leave-2025",
        &mk("hr-leave-2026", "company", "hr", Some("annual_leave"), "Annual leave (2026)", "24 days annual leave per year", "2026-04-01", Some("2026-04-05")),
    )?;
    s.retire("retired-fax", "2026-01-01", Some("2026-01-01"))?;

    s.add_edge(&MemoryEdge {
        from_id: "svc-gw".into(), rel_type: "CALLS".into(), to_id: "svc-auth".into(),
        effective_from: "2026-01-01".into(), retired_at: None,
        recorded_at: Some("2026-01-01".into()), retired_recorded_at: None,
        source_doc_id: None, source_quote: None, qualifiers: None,
    })?;
    s.add_edge(&MemoryEdge {
        from_id: "svc-auth".into(), rel_type: "USES".into(), to_id: "svc-hsm".into(),
        effective_from: "2026-01-01".into(), retired_at: None,
        recorded_at: Some("2026-02-01".into()), retired_recorded_at: None,
        source_doc_id: None, source_quote: None, qualifiers: None,
    })?;

    struct Case<'a> {
        query: &'a str,
        team: Option<&'a str>,
        user: Option<&'a str>,
        category: Option<&'a str>,
        as_of: &'a str,
        known_as_of: Option<&'a str>,
        expected_id: Option<&'a str>,
        expected_related: Option<&'a str>,
    }

    let cases = [
        Case { query: "How many PTO days?", team: None, user: None, category: None, as_of: "2026-04-15", known_as_of: Some("2026-04-02"), expected_id: Some("hr-leave-2025"), expected_related: None },
        Case { query: "How many PTO days?", team: None, user: None, category: None, as_of: "2026-04-15", known_as_of: Some("2026-04-06"), expected_id: Some("hr-leave-2026"), expected_related: None },
        Case { query: "r&d tax credit", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("rd-grant"), expected_related: None },
        Case { query: "c++ sanitizer", team: Some("eng"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("eng-cpp"), expected_related: None },
        Case { query: "c++ sanitizer", team: Some("sales"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
        Case { query: "wfh ergonomic chair", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("wfh-2026"), expected_related: None },
        Case { query: "travel flights", team: None, user: None, category: Some("hr"), as_of: "2026-06-01", known_as_of: None, expected_id: Some("hr-travel"), expected_related: None },
        Case { query: "travel flights", team: None, user: None, category: Some("finance"), as_of: "2026-06-01", known_as_of: None, expected_id: Some("fin-travel"), expected_related: None },
        Case { query: "travel flights", team: None, user: None, category: Some("legal"), as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
        Case { query: "discount CFO sign-off", team: Some("sales"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("sales-disc"), expected_related: None },
        Case { query: "discount CFO sign-off", team: Some("eng"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
        Case { query: "Maya timezone IST", team: None, user: Some("maya"), category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("user-maya"), expected_related: None },
        Case { query: "Maya timezone IST", team: None, user: Some("other"), category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
        Case { query: "Aurora ingress router", team: Some("it"), user: None, category: None, as_of: "2026-06-01", known_as_of: Some("2026-03-01"), expected_id: Some("svc-gw"), expected_related: Some("svc-hsm") },
        Case { query: "Aurora ingress router", team: Some("sales"), user: None, category: None, as_of: "2026-06-01", known_as_of: Some("2026-03-01"), expected_id: Some("svc-gw"), expected_related: Some("svc-auth") },
        Case { query: "Legacy fax line", team: None, user: None, category: None, as_of: "2025-06-01", known_as_of: None, expected_id: Some("retired-fax"), expected_related: None },
        Case { query: "Legacy fax line", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
        Case { query: "PTO bitcoin yacht spaceship", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
        Case { query: "Bitcoin reimbursement yacht", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
        Case { query: "quantum toaster warranty", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None, expected_related: None },
    ];

    let mut pos_total = 0usize;
    let mut neg_total = 0usize;
    let mut hit1 = 0usize;
    let mut hit3 = 0usize;
    let mut rr_sum = 0.0f64;
    let mut ans_correct = 0usize;
    let mut false_ans = 0usize;
    let mut hop_ok = true;

    for c in &cases {
        let res = s.retrieve_bitemporal(
            c.query,
            CallerContext {
                team: c.team,
                user: c.user,
                category: c.category,
                scopes: &[],
            },
            c.as_of,
            c.known_as_of,
            2,
            5,
            None,
        )?;
        match c.expected_id {
            Some(exp) => {
                pos_total += 1;
                if res.answerable {
                    ans_correct += 1;
                }
                if let Some(rank) = res.hits.iter().position(|h| h.item.id == exp) {
                    if rank == 0 {
                        hit1 += 1;
                    }
                    if rank < 3 {
                        hit3 += 1;
                    }
                    rr_sum += 1.0 / ((rank + 1) as f64);
                }
                if let Some(rel) = c.expected_related {
                    if !res.related.iter().any(|r| r.item.id == rel) {
                        hop_ok = false;
                    }
                }
            }
            None => {
                neg_total += 1;
                if !res.answerable {
                    ans_correct += 1;
                } else {
                    false_ans += 1;
                }
            }
        }
    }

    let hit_at_1 = hit1 as f64 / pos_total as f64;
    let hit_at_3 = hit3 as f64 / pos_total as f64;
    let mrr = rr_sum / pos_total as f64;
    let answerable_accuracy = ans_correct as f64 / cases.len() as f64;
    let false_answerable_rate = false_ans as f64 / neg_total as f64;

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "corpus_facts": s.stats()?.total_items,
            "cases": cases.len(),
            "positive_cases": pos_total,
            "negative_cases": neg_total,
            "hit_at_1": (hit_at_1 * 1000.0).round() / 1000.0,
            "hit_at_3": (hit_at_3 * 1000.0).round() / 1000.0,
            "mrr": (mrr * 1000.0).round() / 1000.0,
            "answerable_accuracy": (answerable_accuracy * 1000.0).round() / 1000.0,
            "false_answerable_rate": (false_answerable_rate * 1000.0).round() / 1000.0,
            "multihop_ok": hop_ok,
            "passed": hit1 == pos_total && false_ans == 0 && ans_correct == cases.len() && hop_ok,
        }))?
    );
    Ok(())
}

fn run_mcp(
    mut store: Ntkg,
    lock_team: Option<String>,
    lock_user: Option<String>,
) -> Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    for line in stdin.lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32700, "message": e.to_string() } });
                writeln!(stdout, "{err}")?;
                stdout.flush()?;
                continue;
            }
        };
        // JSON-RPC 2.0: notifications have no "id" member and must never receive a response.
        let Some(id) = req.get("id").cloned() else {
            continue;
        };
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        let resp = match method {
            "initialize" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "ntkg", "version": env!("CARGO_PKG_VERSION") }
                }
            }),
            "ping" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {}
            }),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "tools": ntkg::manifest()["tools"] }
            }),
            "tools/call" => {
                let params = req.get("params").cloned().unwrap_or(json!({}));
                let name = params.get("name").and_then(Value::as_str).unwrap_or("");
                let mut args = params.get("arguments").cloned().unwrap_or(json!({}));
                if matches!(name, "ntkg_insert" | "ntkg_supersede") {
                    if let Some(obj) = args.as_object_mut() {
                        let missing = obj
                            .get("updated_by")
                            .and_then(Value::as_str)
                            .map(|s| s.trim().is_empty())
                            .unwrap_or(true);
                        if missing {
                            if let Ok(agent) = std::env::var("NTKG_AGENT") {
                                let t = agent.trim();
                                if !t.is_empty() {
                                    obj.insert("updated_by".into(), json!(t));
                                }
                            }
                        }
                    }
                }
                // Enforce server-bound scopes when --lock-team / --lock-user are configured.
                let locked_scopes: Option<Vec<String>> =
                    if lock_team.is_some() || lock_user.is_some() {
                        let mut allowed = vec!["company".to_string()];
                        if let Some(ref lt) = lock_team {
                            allowed.push(format!("dept:{}", lt.trim().to_lowercase()));
                        }
                        if let Some(ref lu) = lock_user {
                            allowed.push(format!("user:{}", lu.trim().to_lowercase()));
                        }
                        Some(allowed)
                    } else {
                        None
                    };

                if let Some(ref allowed) = locked_scopes {
                    if let Some(obj) = args.as_object_mut() {
                        if matches!(name, "ntkg_retrieve" | "ntkg_check_answerable") {
                            obj.remove("scopes");
                            match lock_team {
                                Some(ref lt) => {
                                    obj.insert("team".into(), json!(lt));
                                }
                                None => {
                                    obj.remove("team");
                                }
                            }
                            match lock_user {
                                Some(ref lu) => {
                                    obj.insert("user".into(), json!(lu));
                                }
                                None => {
                                    obj.remove("user");
                                }
                            }
                        }
                        // Reject explicit out-of-scope filters on read tools under a lock.
                        if matches!(name, "ntkg_list" | "ntkg_history" | "ntkg_conflicts") {
                            if let Some(req_scope) = obj.get("scope").and_then(Value::as_str) {
                                let norm = ntkg::normalize_scope(req_scope)
                                    .unwrap_or_else(|_| req_scope.to_string());
                                if !allowed.contains(&norm) {
                                    let se = ntkg::NtkgError::new(
                                        ntkg::ErrorCode::InvalidScope,
                                        format!("scope \"{norm}\" is outside this MCP server's locked scopes"),
                                        "Query only within the server-locked scopes.",
                                    );
                                    let resp = json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "isError": true,
                                            "content": [{ "type": "text", "text": serde_json::to_string_pretty(&se.to_json())? }]
                                        }
                                    });
                                    writeln!(stdout, "{resp}")?;
                                    stdout.flush()?;
                                    continue;
                                }
                            }
                        }
                    }
                }

                let dispatch_res = if let Some(ref allowed) = locked_scopes {
                    let check_scope_str = |raw: &str| -> Result<()> {
                        let norm = ntkg::normalize_scope(raw)
                            .unwrap_or_else(|_| raw.to_string());
                        if allowed.iter().any(|a| a == &norm) {
                            Ok(())
                        } else {
                            Err(ntkg::NtkgError::new(
                                ntkg::ErrorCode::InvalidScope,
                                format!("scope \"{norm}\" is outside this MCP server's locked scopes"),
                                "Operate only within the server-locked scopes.",
                            )
                            .into())
                        }
                    };
                    let check_item_in_scope = |store: &Ntkg, item_id: &str| -> Result<()> {
                        let not_found = || {
                            ntkg::NtkgError::new(
                                ntkg::ErrorCode::NotFound,
                                "fact not found in locked scopes",
                                "Operate only on facts within the server-locked scopes.",
                            )
                        };
                        let detail = store.get(item_id).map_err(|_| not_found())?;
                        if allowed.iter().any(|a| a == &detail.item.scope) {
                            Ok(())
                        } else {
                            Err(not_found().into())
                        }
                    };

                    match name {
                        "ntkg_list" => {
                            let scope_arg = args.get("scope").and_then(Value::as_str);
                            let scopes_vec: Vec<String> = match scope_arg {
                                Some(s) => vec![s.to_string()],
                                None => allowed.clone(),
                            };
                            let category = args.get("category").and_then(Value::as_str);
                            let include_retired = args
                                .get("include_retired")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            let limit = args
                                .get("limit")
                                .and_then(Value::as_u64)
                                .map(|n| n as usize)
                                .unwrap_or(50);
                            let offset = args
                                .get("offset")
                                .and_then(Value::as_u64)
                                .map(|n| n as usize)
                                .unwrap_or(0);
                            store
                                .query(&ntkg::ItemFilter {
                                    scopes: &scopes_vec,
                                    status: None,
                                    valid_as_of: None,
                                    category,
                                    include_retired,
                                    limit,
                                    offset,
                                })
                                .and_then(|r| Ok(serde_json::to_value(r)?))
                        }
                        "ntkg_get" => store.dispatch_tool(name, &args).and_then(|mut val| {
                            let sc = val
                                .get("item")
                                .and_then(|i| i.get("scope"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            if !allowed.iter().any(|a| a == sc) {
                                return Err(ntkg::NtkgError::new(
                                    ntkg::ErrorCode::NotFound,
                                    "fact not found in locked scopes",
                                    "Query only facts within the server-locked scopes.",
                                )
                                .into());
                            }
                            if let Some(arr) = val
                                .get_mut("outgoing_edges")
                                .and_then(Value::as_array_mut)
                            {
                                arr.retain(|e| {
                                    e.get("to_id")
                                        .and_then(Value::as_str)
                                        .is_some_and(|tid| check_item_in_scope(&store, tid).is_ok())
                                });
                            }
                            if let Some(arr) = val
                                .get_mut("incoming_edges")
                                .and_then(Value::as_array_mut)
                            {
                                arr.retain(|e| {
                                    e.get("from_id")
                                        .and_then(Value::as_str)
                                        .is_some_and(|fid| check_item_in_scope(&store, fid).is_ok())
                                });
                            }
                            Ok(val)
                        }),
                        "ntkg_history" => store.dispatch_tool(name, &args).map(|mut val| {
                            if let Some(arr) =
                                val.get_mut("versions").and_then(Value::as_array_mut)
                            {
                                arr.retain(|v| {
                                    v.get("scope")
                                        .and_then(Value::as_str)
                                        .is_some_and(|sc| allowed.iter().any(|a| a == sc))
                                });
                                let n = arr.len();
                                val["total"] = json!(n);
                            }
                            val
                        }),
                        "ntkg_conflicts" => store.dispatch_tool(name, &args).map(|mut val| {
                            if let Some(arr) = val.get_mut("groups").and_then(Value::as_array_mut) {
                                arr.retain(|g| {
                                    g.get("scope")
                                        .and_then(Value::as_str)
                                        .is_some_and(|sc| allowed.iter().any(|a| a == sc))
                                });
                                let n = arr.len();
                                val["total_groups"] = json!(n);
                            }
                            val
                        }),
                        "ntkg_diff" => store.dispatch_tool(name, &args).map(|mut val| {
                            for key in ["added", "retired"] {
                                if let Some(arr) = val.get_mut(key).and_then(Value::as_array_mut) {
                                    arr.retain(|v| {
                                        v.get("scope")
                                            .and_then(Value::as_str)
                                            .is_some_and(|sc| allowed.iter().any(|a| a == sc))
                                    });
                                }
                            }
                            let na = val["added"].as_array().map_or(0, Vec::len);
                            let nr = val["retired"].as_array().map_or(0, Vec::len);
                            val["total_added"] = json!(na);
                            val["total_retired"] = json!(nr);
                            val
                        }),
                        "ntkg_insert" | "ntkg_alias" => {
                            let req_sc = args.get("scope").and_then(Value::as_str).unwrap_or("");
                            check_scope_str(req_sc).and_then(|()| store.dispatch_tool(name, &args))
                        }
                        "ntkg_promote" => {
                            let item_id = args.get("id").and_then(Value::as_str).unwrap_or("");
                            let to_scope = args.get("to_scope").and_then(Value::as_str).unwrap_or("");
                            check_item_in_scope(&store, item_id)
                                .and_then(|()| check_scope_str(to_scope))
                                .and_then(|()| store.dispatch_tool(name, &args))
                        }
                        "ntkg_supersede" => {
                            let old_id = args.get("old_id").and_then(Value::as_str).unwrap_or("");
                            let new_sc = args
                                .get("item")
                                .and_then(|n| n.get("scope"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            check_item_in_scope(&store, old_id)
                                .and_then(|()| check_scope_str(new_sc))
                                .and_then(|()| store.dispatch_tool(name, &args))
                        }
                        "ntkg_retire" | "ntkg_approve" | "ntkg_reject" => {
                            let item_id = args.get("id").and_then(Value::as_str).unwrap_or("");
                            check_item_in_scope(&store, item_id)
                                .and_then(|()| store.dispatch_tool(name, &args))
                        }
                        "ntkg_merge" => {
                            let from_id = args.get("from_id").and_then(Value::as_str).unwrap_or("");
                            let into_id = args.get("into_id").and_then(Value::as_str).unwrap_or("");
                            check_item_in_scope(&store, from_id)
                                .and_then(|()| check_item_in_scope(&store, into_id))
                                .and_then(|()| store.dispatch_tool(name, &args))
                        }
                        "ntkg_edge" => {
                            let from_id = args.get("from_id").and_then(Value::as_str).unwrap_or("");
                            let to_id = args.get("to_id").and_then(Value::as_str).unwrap_or("");
                            check_item_in_scope(&store, from_id)
                                .and_then(|()| check_item_in_scope(&store, to_id))
                                .and_then(|()| store.dispatch_tool(name, &args))
                        }
                        "ntkg_stats" | "ntkg_source" => Err(
                            ntkg::NtkgError::new(
                                ntkg::ErrorCode::InvalidScope,
                                format!("tool \"{name}\" is disabled when MCP server scope locks are active"),
                                "Run without --lock-team/--lock-user for global administrative tools.",
                            )
                            .into(),
                        ),
                        _ => store.dispatch_tool(name, &args),
                    }
                } else {
                    store.dispatch_tool(name, &args)
                };

                match dispatch_res {
                    Ok(val) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": serde_json::to_string_pretty(&val)? }]
                        }
                    }),
                    Err(e) => {
                        let se = classify_error(&e);
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "isError": true,
                                "content": [{ "type": "text", "text": serde_json::to_string_pretty(&se.to_json())? }]
                            }
                        })
                    }
                }
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("method not found: {method}") }
            }),
        };
        writeln!(stdout, "{resp}")?;
        stdout.flush()?;
    }
    Ok(())
}

fn hook_config_for(client: HookClient, db_str: &str, notes_dir: &str) -> Value {
    let sync_for = |agent: &str| {
        format!(
            "NTKG_AGENT={agent} ntkg --db {db_str} ingest-md {notes_dir} --changed-only --effective-from $(date +%F)"
        )
    };
    match client {
        HookClient::Claude => json!({
            "client": "claude",
            "files": {
                ".mcp.json": {
                    "mcpServers": {
                        "ntkg": {
                            "command": "ntkg",
                            "args": ["--db", db_str, "mcp"],
                            "env": { "NTKG_AGENT": "claude" }
                        }
                    }
                },
                ".claude/settings.json": {
                    "hooks": {
                        "Stop": [
                            {
                                "hooks": [
                                    {
                                        "type": "command",
                                        "command": sync_for("claude")
                                    }
                                ]
                            }
                        ]
                    }
                }
            }
        }),
        HookClient::Cursor => json!({
            "client": "cursor",
            "files": {
                ".cursor/mcp.json": {
                    "mcpServers": {
                        "ntkg": {
                            "command": "ntkg",
                            "args": ["--db", db_str, "mcp"],
                            "env": { "NTKG_AGENT": "cursor" }
                        }
                    }
                },
                ".cursor/hooks.json": {
                    "version": 1,
                    "hooks": {
                        "stop": [
                            { "command": sync_for("cursor") }
                        ]
                    }
                }
            }
        }),
        HookClient::Codex => json!({
            "client": "codex",
            "files": {
                "~/.codex/config.toml": format!(
                    "[mcp_servers.ntkg]\ncommand = \"ntkg\"\nargs = [\"--db\", \"{db_str}\", \"mcp\"]\n\n[mcp_servers.ntkg.env]\nNTKG_AGENT = \"codex\"\n"
                ),
                "post_session_sync": sync_for("codex")
            }
        }),
        HookClient::Agy => json!({
            "client": "agy",
            "files": {
                "mcp_config.json": {
                    "mcpServers": {
                        "ntkg": {
                            "command": "ntkg",
                            "args": ["--db", db_str, "mcp"],
                            "env": { "NTKG_AGENT": "agy" }
                        }
                    }
                },
                "post_session_sync": sync_for("agy")
            }
        }),
        HookClient::All => json!({
            "client": "all",
            "db": db_str,
            "bindings": [
                hook_config_for(HookClient::Claude, db_str, notes_dir),
                hook_config_for(HookClient::Cursor, db_str, notes_dir),
                hook_config_for(HookClient::Codex, db_str, notes_dir),
                hook_config_for(HookClient::Agy, db_str, notes_dir),
            ]
        }),
    }
}

fn run_init_hooks(client: HookClient, db: &std::path::Path, notes_dir: &str) -> Result<()> {
    let db_str = db.to_string_lossy();
    let out = hook_config_for(client, &db_str, notes_dir);
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

fn run_golden_eval(db: &std::path::Path, golden_path: &std::path::Path) -> Result<()> {
    let store = Ntkg::open(db)?;
    let f = File::open(golden_path)?;
    let mut cases = Vec::new();
    for (idx, line) in BufReader::new(f).lines().enumerate() {
        let line = line?;
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        let c: ntkg::GoldenCase = serde_json::from_str(t)
            .map_err(|e| anyhow::anyhow!("golden line {}: {e}", idx + 1))?;
        cases.push(c);
    }
    let report = store.eval_golden(&cases)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn run(cli: Cli) -> Result<()> {
    match cli.cmd {
        Cmd::Manifest => {
            println!("{}", serde_json::to_string_pretty(&ntkg::manifest())?);
            return Ok(());
        }
        Cmd::Bench { facts, queries } => return run_bench(facts, queries),
        Cmd::Eval { golden: None } => return run_eval(),
        Cmd::Eval { golden: Some(path) } => return run_golden_eval(&cli.db, &path),
        Cmd::InitHooks { client, notes_dir } => {
            return run_init_hooks(client, &cli.db, &notes_dir);
        }
        _ => {}
    }

    let mut store = Ntkg::open(&cli.db)?;
    match cli.cmd {
        Cmd::Insert {
            id,
            scope,
            category,
            subject_key,
            title,
            body,
            source_doc_id,
            source_quote,
            source_loc,
            effective_from,
            recorded_at,
            updated_by,
            conflict_policy,
            expected_active_id,
            status,
            source_trust,
        } => {
            let out = store.insert_with_governance(
                &NewMemoryItem {
                    id,
                    scope,
                    category,
                    subject_key,
                    title,
                    body,
                    source_doc_id,
                    source_quote,
                    source_loc,
                    effective_from,
                    recorded_at,
                    retired_at: None,
                    retired_recorded_at: None,
                    replaced_by: None,
                    updated_by: resolve_actor(updated_by, "cli"),
                },
                conflict_policy.into(),
                expected_active_id.as_deref(),
                status.into(),
                source_trust.into(),
            )?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Supersede {
            old_id,
            id,
            scope,
            category,
            subject_key,
            title,
            body,
            source_doc_id,
            source_quote,
            source_loc,
            effective_from,
            recorded_at,
            updated_by,
        } => {
            store.supersede(
                &old_id,
                &NewMemoryItem {
                    id: id.clone(),
                    scope,
                    category,
                    subject_key,
                    title,
                    body,
                    source_doc_id,
                    source_quote,
                    source_loc,
                    effective_from,
                    recorded_at,
                    retired_at: None,
                    retired_recorded_at: None,
                    replaced_by: None,
                    updated_by: resolve_actor(updated_by, "cli"),
                },
            )?;
            println!("{}", json!({ "ok": true, "old_id": old_id, "new_id": id }));
        }
        Cmd::Retire {
            id,
            retired_at,
            recorded_at,
            retired_by,
        } => {
            let out = store.retire_by(
                &id,
                &retired_at,
                recorded_at.as_deref(),
                retired_by.as_deref(),
            )?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Merge {
            from_id,
            into_id,
            merged_at,
            recorded_at,
        } => {
            let out = store.merge(&from_id, &into_id, &merged_at, recorded_at.as_deref())?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Approve {
            id,
            conflict_policy,
            expected_active_id,
            decided_by,
            approved_at,
        } => {
            let out = store.approve_at(
                &id,
                conflict_policy.into(),
                expected_active_id.as_deref(),
                decided_by.as_deref(),
                approved_at.as_deref(),
            )?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Reject { id, decided_by, rejected_at } => {
            let out = match rejected_at {
                Some(ts) => store.reject_at(&id, decided_by.as_deref(), &ts)?,
                None => store.reject_by(&id, decided_by.as_deref())?,
            };
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Promote {
            id,
            to_scope,
            promoted_at,
            recorded_at,
            new_id,
        } => {
            let out = store.promote(
                &id,
                &to_scope,
                &promoted_at,
                recorded_at.as_deref(),
                new_id.as_deref(),
            )?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Get { id } => {
            println!("{}", serde_json::to_string_pretty(&store.get(&id)?)?);
        }
        Cmd::History { key, scope, limit } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&store.history(&key, scope.as_deref(), limit)?)?
            );
        }
        Cmd::List {
            scope,
            category,
            include_retired,
            limit,
            offset,
        } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&store.list(
                    scope.as_deref(),
                    category.as_deref(),
                    include_retired,
                    limit,
                    offset,
                )?)?
            );
        }
        Cmd::Conflicts { scope, limit } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&store.conflicts(scope.as_deref(), limit)?)?
            );
        }
        Cmd::Source {
            doc_id,
            content,
            recorded_at,
            replace,
        } => {
            let out = store.add_source_with_replace(&doc_id, &content, &recorded_at, replace)?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Alias {
            alias,
            canonical,
            scope,
            recorded_at,
        } => {
            store.add_alias_bitemporal(&alias, &canonical, &scope, recorded_at.as_deref())?;
            println!("{}", json!({ "ok": true }));
        }
        Cmd::Edge {
            from_id,
            rel_type,
            to_id,
            effective_from,
            retired_at,
            recorded_at,
            retired_recorded_at,
            source_doc_id,
            source_quote,
            qualifiers,
        } => {
            let quals = match qualifiers {
                Some(ref raw) => Some(serde_json::from_str::<Value>(raw)?),
                None => None,
            };
            store.add_edge(&MemoryEdge {
                from_id,
                rel_type,
                to_id,
                effective_from,
                retired_at,
                recorded_at,
                retired_recorded_at,
                source_doc_id,
                source_quote,
                qualifiers: quals,
            })?;
            println!("{}", json!({ "ok": true }));
        }
        Cmd::Retrieve {
            query,
            team,
            user,
            scopes,
            category,
            as_of,
            known_as_of,
            max_hops,
            limit,
            detail,
            track_access,
            require_single_item_coverage,
            boost_salience,
            decay_half_life_days,
            trigram_fallback,
            attach,
            max_context_chars,
            context_only,
        } => {
            let opts = RetrieveOptions {
                detail: detail.into(),
                track_access,
                require_single_item_coverage,
                boost_salience,
                decay_half_life_days,
                trigram_fallback,
                max_context_chars,
            };
            let ctx = CallerContext {
                team: team.as_deref(),
                user: user.as_deref(),
                category: category.as_deref(),
                scopes: &scopes,
            };
            if attach.is_empty() {
                let res = store.retrieve_with_options(
                    &query,
                    ctx,
                    &as_of,
                    known_as_of.as_deref(),
                    max_hops,
                    limit,
                    None,
                    opts,
                )?;
                if context_only {
                    println!("{}", res.prompt_context);
                } else {
                    println!("{}", serde_json::to_string_pretty(&res)?);
                }
            } else {
                let mut set = ntkg::NtkgSet::new();
                set.attach("primary", store, false)?;
                let mut callers = std::collections::HashMap::new();
                callers.insert("primary".to_string(), ctx.clone());
                for spec in &attach {
                    let Some((alias, path)) = spec.split_once('=') else {
                        return Err(ntkg::NtkgError::new(
                            ntkg::ErrorCode::ValidationError,
                            format!("invalid --attach \"{spec}\""),
                            "Pass `--attach <alias>=<path.sqlite>`.",
                        )
                        .into());
                    };
                    set.attach_path(alias, std::path::Path::new(path), false)?;
                    callers.insert(alias.trim().to_ascii_lowercase(), ctx.clone());
                }
                let res = set.retrieve_all(
                    &query,
                    &callers,
                    &as_of,
                    known_as_of.as_deref(),
                    max_hops,
                    limit,
                    opts,
                )?;
                if context_only {
                    println!("{}", res.prompt_context);
                } else {
                    println!("{}", serde_json::to_string_pretty(&res)?);
                }
            }
        }
        Cmd::CheckAnswerable {
            require_single_item_coverage,
            query,
            team,
            user,
            scopes,
            category,
            as_of,
            known_as_of,
        } => {
            let rep = store.check_answerable_with_options(
                &query,
                CallerContext {
                    team: team.as_deref(),
                    user: user.as_deref(),
                    category: category.as_deref(),
                    scopes: &scopes,
                },
                &as_of,
                known_as_of.as_deref(),
                RetrieveOptions { require_single_item_coverage, ..Default::default() },
            )?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Diff {
            since,
            until,
            limit,
        } => {
            let rep = store.diff_bounded(&since, &until, limit)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Stats => {
            println!("{}", serde_json::to_string_pretty(&store.stats()?)?);
        }
        Cmd::Import {
            file,
            conflict_policy,
        } => {
            let rep = if file == "-" {
                store.import_jsonl(io::stdin().lock(), conflict_policy.into())?
            } else {
                let f = File::open(&file)?;
                store.import_jsonl(BufReader::new(f), conflict_policy.into())?
            };
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Export { file } => {
            let count = if file == "-" {
                store.export_jsonl(io::stdout().lock())?
            } else {
                let f = File::create(&file)?;
                store.export_jsonl(BufWriter::new(f))?
            };
            if file != "-" {
                println!("{}", json!({ "ok": true, "exported": count, "file": file }));
            }
        }
        Cmd::IngestMd {
            dir,
            scope,
            category,
            effective_from,
            conflict_policy,
            changed_only,
        } => {
            let rep = store.ingest_markdown_dir_incremental(
                &dir,
                &scope,
                &category,
                &effective_from,
                conflict_policy.into(),
                changed_only,
            )?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Embed {
            endpoint,
            model,
            api_key,
            batch_size,
        } => {
            #[cfg(feature = "http-adapters")]
            {
                let mut rr = ntkg::rerank::OpenAiEmbeddingReranker::new(&endpoint, &model);
                if let Some(k) = api_key {
                    rr = rr.with_api_key(k);
                }
                let pending = store.list_unembedded_active(&model)?;
                let mut embedded = 0usize;
                for chunk in pending.chunks(batch_size.max(1)) {
                    let inputs: Vec<String> = chunk
                        .iter()
                        .map(|(_, title, body)| format!("{title}\n{body}"))
                        .collect();
                    let Some(vecs) = rr.embed_f32(&inputs) else {
                        anyhow::bail!(
                            "embedding endpoint {endpoint} failed or returned invalid data"
                        );
                    };
                    for ((id, _, _), v) in chunk.iter().zip(vecs.iter()) {
                        store.set_embedding(id, &model, v)?;
                        embedded += 1;
                    }
                }
                println!(
                    "{}",
                    json!({ "ok": true, "model": model, "endpoint": endpoint, "embedded": embedded })
                );
            }
            #[cfg(not(feature = "http-adapters"))]
            {
                let _ = (endpoint, model, api_key, batch_size);
                return Err(ntkg::NtkgError::new(
                    ntkg::ErrorCode::ValidationError,
                    "`ntkg embed` requires building with `--features http-adapters`",
                    "Rebuild with `cargo build --release --features http-adapters` to enable HTTP embeddings.",
                )
                .into());
            }
        }
        Cmd::CategoryRule {
            category,
            require_subject_key,
            require_source_doc,
            require_source_quote,
            allowed_rel_types,
        } => {
            let allowed = allowed_rel_types.map(|s| {
                s.split(',')
                    .map(|p| p.trim().to_string())
                    .filter(|p| !p.is_empty())
                    .collect::<Vec<_>>()
            });
            let rule = ntkg::CategoryRule {
                category,
                require_subject_key,
                require_source_doc,
                require_source_quote,
                allowed_rel_types: allowed,
            };
            store.set_category_rule(&rule)?;
            println!("{}", serde_json::to_string_pretty(&rule)?);
        }
        Cmd::ExportOkf { dir } => {
            let rep = store.export_okf_dir(&dir)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::ImportOkf {
            dir,
            conflict_policy,
            effective_from,
        } => {
            let rep = store.import_okf_dir_with_default_date(
                &dir,
                conflict_policy.into(),
                &effective_from,
            )?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Stage {
            scope,
            content,
            author,
            recorded_at,
            source_doc_id,
            list,
            include_distilled,
            clear_distilled,
        } => {
            if clear_distilled {
                let cleared = store.clear_staged(Some(&scope), true)?;
                println!("{}", json!({ "ok": true, "cleared": cleared }));
            } else if list || content.is_none() {
                let notes = store.list_staged(Some(&scope), include_distilled, 50)?;
                println!("{}", serde_json::to_string_pretty(&notes)?);
            } else {
                let rec = recorded_at.as_deref().unwrap_or("2026-01-01");
                let note = store.stage_note(
                    &scope,
                    content.as_deref().unwrap_or(""),
                    &author,
                    rec,
                    source_doc_id.as_deref(),
                )?;
                println!("{}", serde_json::to_string_pretty(&note)?);
            }
        }
        Cmd::ExportTtl { file } => {
            let rep = if file == "-" {
                store.export_ttl(io::stdout().lock())?
            } else {
                let f = File::create(&file)?;
                store.export_ttl(BufWriter::new(f))?
            };
            if file != "-" {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            }
        }
        Cmd::ImportTtl {
            file,
            conflict_policy,
        } => {
            let rep = if file == "-" {
                store.import_ttl(io::stdin().lock(), conflict_policy.into())?
            } else {
                let f = File::open(&file)?;
                store.import_ttl(BufReader::new(f), conflict_policy.into())?
            };
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::ExportHtml { file } => {
            let rep = if file == "-" {
                store.export_html(io::stdout().lock())?
            } else {
                let f = File::create(&file)?;
                store.export_html(BufWriter::new(f))?
            };
            if file != "-" {
                println!("{}", serde_json::to_string_pretty(&rep)?);
            }
        }
        Cmd::PromptPrefix {
            as_of,
            known_as_of,
            scopes,
            category,
            text_only,
        } => {
            let pref = store.export_prompt_prefix(
                &scopes,
                &as_of,
                known_as_of.as_deref(),
                category.as_deref(),
            )?;
            if text_only {
                println!("{}", pref.text);
            } else {
                println!("{}", serde_json::to_string_pretty(&pref)?);
            }
        }
        Cmd::PromptDelta {
            since,
            until,
            scopes,
            category,
            text_only,
        } => {
            let delta = store.export_prompt_delta(
                &scopes,
                &since,
                &until,
                category.as_deref(),
            )?;
            if text_only {
                println!("{}", delta.text);
            } else {
                println!("{}", serde_json::to_string_pretty(&delta)?);
            }
        }
        Cmd::Doctor { fix } => {
            let rep = store.doctor(fix)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Confirm {
            id,
            confirmed_at,
            importance,
            half_life_days,
        } => {
            if let Some(hl) = half_life_days {
                let imp = match importance {
                    Some(v) => v,
                    None => store.fact_salience(&id)?.importance,
                };
                store.set_fact_salience(&id, imp, Some(hl))?;
            }
            let sal = store.confirm_fact(&id, confirmed_at.as_deref(), importance)?;
            println!("{}", serde_json::to_string_pretty(&sal)?);
        }
        Cmd::Mention {
            entity,
            scope,
            mentioned_at,
            source_item_id,
        } => {
            let row_id = store.record_mention(
                &entity,
                &scope,
                mentioned_at.as_deref(),
                source_item_id.as_deref(),
            )?;
            println!("{}", json!({ "ok": true, "id": row_id }));
        }
        Cmd::Trends {
            scopes,
            as_of,
            window_days,
            limit,
        } => {
            let trends = store.entity_trends(&scopes, &as_of, window_days, limit)?;
            println!("{}", serde_json::to_string_pretty(&trends)?);
        }
        Cmd::Share {
            id,
            to_db,
            to_scope,
            shared_at,
            by,
            new_id,
        } => {
            let mut set = ntkg::NtkgSet::new();
            set.attach("source", store, false)?;
            set.attach_path("target", &to_db, true)?;
            let out = set.share_fact(
                "source",
                &id,
                "target",
                &to_scope,
                &shared_at,
                &by,
                new_id.as_deref(),
            )?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Preview {
            approve,
            conflict_policy,
            revert_to,
            purge_scope,
        } => {
            let rep = if let Some(id) = approve {
                store.preview_approve(&id, conflict_policy.into())?
            } else if let Some(ts) = revert_to {
                store.preview_revert_to(&ts)?
            } else if let Some(sc) = purge_scope {
                store.preview_purge_scope(&sc)?
            } else {
                return Err(ntkg::NtkgError::new(
                    ntkg::ErrorCode::ValidationError,
                    "pass one of --approve <id>, --revert-to <ts>, or --purge-scope <scope>",
                    "Specify which mutation to preview.",
                )
                .into());
            };
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Mcp {
            lock_team,
            lock_user,
        } => run_mcp(store, lock_team, lock_user)?,
        Cmd::Manifest | Cmd::Bench { .. } | Cmd::Eval { .. } | Cmd::InitHooks { .. } => unreachable!(),
    }
    Ok(())
}

fn main() -> ExitCode {
    // Windows defaults the main thread to a 1 MB stack, which unoptimized debug builds can exceed
    // during `clap::Parser::parse()` + `run(cli)`. Always run on an 8 MB stack thread.
    let handle = std::thread::Builder::new()
        .name("ntkg-main".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let cli = Cli::parse();
            match run(cli) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    let se = classify_error(&e);
                    eprintln!(
                        "{}",
                        serde_json::to_string_pretty(&se.to_json())
                            .unwrap_or_else(|_| se.to_string())
                    );
                    ExitCode::from(se.code.exit_code() as u8)
                }
            }
        });
    match handle {
        Ok(h) => h.join().unwrap_or_else(|_| ExitCode::from(1)),
        Err(e) => {
            eprintln!("failed to spawn main thread: {e}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use std::collections::HashSet;

    /// Mechanical manifest parity lint ("two doors, one core"):
    /// every tool declared in `ntkg::manifest()` must have a matching CLI subcommand.
    #[test]
    fn cli_manifest_parity_lint() {
        let cmd = Cli::command();
        let cli_subcommands: HashSet<String> = cmd
            .get_subcommands()
            .map(|s| s.get_name().to_string())
            .collect();

        let manifest = ntkg::manifest();
        let tools = manifest["tools"].as_array().unwrap();
        assert_eq!(tools.len(), ntkg::TOOL_NAMES.len());

        for tool in tools {
            let cli_name = tool["cli"]
                .as_str()
                .expect("every manifest tool must declare a `cli` subcommand name");
            assert!(
                cli_subcommands.contains(cli_name),
                "manifest tool {} declares cli `{cli_name}`, which is missing from Cli",
                tool["name"]
            );
        }
    }
}
