use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::time::Instant;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{json, Value};

use stela::{CallerContext, ConflictPolicy, MemoryEdge, NewMemoryItem, Stela};

#[derive(Parser)]
#[command(name = "stela", version, about = "Single-file bi-temporal knowledge graph, ontology, and MCP server over SQLite + FTS5.")]
struct Cli {
    /// Path to SQLite database file (created if missing).
    #[arg(long, global = true, default_value = "stela.sqlite")]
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

#[derive(Subcommand)]
enum Cmd {
    /// Insert a fact with optional contradiction policy.
    Insert {
        #[arg(long)] id: String,
        #[arg(long, default_value = "company")] scope: String,
        #[arg(long)] category: String,
        #[arg(long)] subject_key: Option<String>,
        #[arg(long)] title: String,
        #[arg(long)] body: String,
        #[arg(long)] source_doc_id: Option<String>,
        #[arg(long)] effective_from: String,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long, default_value = "cli")] updated_by: String,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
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
        #[arg(long)] effective_from: String,
        #[arg(long)] recorded_at: Option<String>,
        #[arg(long, default_value = "cli")] updated_by: String,
    },
    /// Register a scoped alias/synonym.
    Alias {
        #[arg(long)] alias: String,
        #[arg(long)] canonical: String,
        #[arg(long, default_value = "company")] scope: String,
    },
    /// Add a typed directed edge between two facts.
    Edge {
        #[arg(long)] from_id: String,
        #[arg(long)] rel_type: String,
        #[arg(long)] to_id: String,
        #[arg(long)] effective_from: String,
    },
    /// Bi-temporal scoped retrieval.
    Retrieve {
        query: String,
        #[arg(long)] team: Option<String>,
        #[arg(long)] user: Option<String>,
        #[arg(long, default_value = "2099-12-31")] as_of: String,
        #[arg(long)] known_as_of: Option<String>,
        #[arg(long, default_value_t = 2)] max_hops: usize,
        #[arg(long, default_value_t = 5)] limit: usize,
        #[arg(long)] context_only: bool,
    },
    /// LLM-free answerability check.
    CheckAnswerable {
        query: String,
        #[arg(long)] team: Option<String>,
        #[arg(long)] user: Option<String>,
        #[arg(long, default_value = "2099-12-31")] as_of: String,
        #[arg(long)] known_as_of: Option<String>,
    },
    /// List facts recorded or retired between two dates.
    Diff {
        #[arg(long)] since: String,
        #[arg(long)] until: String,
    },
    /// Show store counts.
    Stats,
    /// Print canonical JSON tool manifest.
    Manifest,
    /// Run a reproducible ingest + query benchmark (deletes temp DB on exit).
    Bench {
        #[arg(long, default_value_t = 10_000)] facts: usize,
        #[arg(long, default_value_t = 200)] queries: usize,
    },
    /// Run stdio JSON-RPC 2.0 MCP server over the SQLite file.
    Mcp,
}

fn run_bench(facts: usize, queries: usize) -> Result<()> {
    let tmp_path = std::env::temp_dir().join(format!("stela-bench-{}.sqlite", std::process::id()));
    let _ = std::fs::remove_file(&tmp_path);

    let mut store = Stela::open(&tmp_path)?;
    let categories = ["hr", "holidays", "products", "sales", "it_policy"];
    let scopes = ["company", "dept:sales", "dept:it", "dept:eng", "company"];
    let topics = [
        ("annual leave", "carry forward entitlement policy"),
        ("travel reimbursement", "domestic economy flight hotel cap"),
        ("discount approval", "sales vp sign-off enterprise pricing"),
        ("usb storage", "mdm encrypted removable device rule"),
        ("vpn ssh", "tailscale hardware key mfa production"),
        ("diwali holiday", "office closure calendar festival"),
        ("pilot trial", "thirty day onboarding seats workshop"),
        ("api key rotation", "ninety day credential offboarding"),
    ];

    let mut batch = Vec::with_capacity(facts);
    for i in 0..facts {
        let (t_name, t_body) = topics[i % topics.len()];
        batch.push(NewMemoryItem {
            id: format!("fact-{i:06}"),
            scope: scopes[i % scopes.len()].into(),
            category: categories[i % categories.len()].into(),
            subject_key: None,
            title: format!("Policy {i}: {t_name}"),
            body: format!("Entry {i} governs {t_body} for region {} quarter {}.", i % 12, (i % 4) + 1),
            source_doc_id: Some(format!("doc-{}", i / 10)),
            effective_from: "2026-01-01".into(),
            recorded_at: Some("2026-01-01".into()),
            updated_by: "bench".into(),
        });
    }

    let t0 = Instant::now();
    store.insert_batch(&batch)?;
    let ingest_ms = t0.elapsed().as_secs_f64() * 1000.0;

    // Add 1000 chained edges (2-hop chains)
    for i in (0..facts.min(1000)).step_by(2) {
        if i + 1 < facts {
            store.add_edge(&MemoryEdge {
                from_id: format!("fact-{i:06}"),
                rel_type: "RELATED_TO".into(),
                to_id: format!("fact-{:06}", i + 1),
                effective_from: "2026-01-01".into(),
                retired_at: None,
            })?;
        }
    }

    let sample_queries = [
        "annual leave carry forward",
        "domestic flight hotel cap",
        "discount approval enterprise pricing",
        "usb encrypted removable device",
        "tailscale hardware key production",
        "bitcoin ethereum reimbursement",
    ];

    let mut latencies_ms = Vec::with_capacity(queries);
    for i in 0..queries {
        let q = sample_queries[i % sample_queries.len()];
        let qt0 = Instant::now();
        let _ = store.retrieve_bitemporal(
            q,
            CallerContext { team: Some("sales"), user: None },
            "2026-06-01",
            None,
            2,
            5,
            None,
        )?;
        latencies_ms.push(qt0.elapsed().as_secs_f64() * 1000.0);
    }
    latencies_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = latencies_ms[latencies_ms.len() / 2];
    let p95 = latencies_ms[(latencies_ms.len() * 95) / 100];
    let p99 = latencies_ms[(latencies_ms.len() * 99) / 100];

    let db_bytes = std::fs::metadata(&tmp_path).map(|m| m.len()).unwrap_or(0);
    drop(store);
    let _ = std::fs::remove_file(&tmp_path);
    let _ = std::fs::remove_file(tmp_path.with_extension("sqlite-wal"));
    let _ = std::fs::remove_file(tmp_path.with_extension("sqlite-shm"));

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "facts": facts,
            "queries": queries,
            "ingest_ms": (ingest_ms * 10.0).round() / 10.0,
            "ingest_facts_per_sec": (facts as f64 / (ingest_ms / 1000.0)).round(),
            "db_size_mb": ((db_bytes as f64 / 1_048_576.0) * 100.0).round() / 100.0,
            "query_p50_ms": (p50 * 100.0).round() / 100.0,
            "query_p95_ms": (p95 * 100.0).round() / 100.0,
            "query_p99_ms": (p99 * 100.0).round() / 100.0,
        }))?
    );
    Ok(())
}

fn run_mcp(mut store: Stela) -> Result<()> {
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
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        if method == "notifications/initialized" {
            continue;
        }
        let resp = match method {
            "initialize" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "stela", "version": env!("CARGO_PKG_VERSION") }
                }
            }),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "tools": stela::manifest()["tools"] }
            }),
            "tools/call" => {
                let params = req.get("params").cloned().unwrap_or(json!({}));
                let name = params.get("name").and_then(Value::as_str).unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or(json!({}));
                match store.dispatch_tool(name, &args) {
                    Ok(val) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": serde_json::to_string_pretty(&val)? }]
                        }
                    }),
                    Err(e) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "isError": true,
                            "content": [{ "type": "text", "text": e.to_string() }]
                        }
                    }),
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

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Manifest => {
            println!("{}", serde_json::to_string_pretty(&stela::manifest())?);
            return Ok(());
        }
        Cmd::Bench { facts, queries } => return run_bench(facts, queries),
        _ => {}
    }

    let mut store = Stela::open(&cli.db)?;
    match cli.cmd {
        Cmd::Insert {
            id, scope, category, subject_key, title, body, source_doc_id,
            effective_from, recorded_at, updated_by, conflict_policy,
        } => {
            let out = store.insert_checked(
                &NewMemoryItem {
                    id, scope, category, subject_key, title, body, source_doc_id,
                    effective_from, recorded_at, updated_by,
                },
                conflict_policy.into(),
            )?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Supersede {
            old_id, id, scope, category, subject_key, title, body,
            effective_from, recorded_at, updated_by,
        } => {
            store.supersede(
                &old_id,
                &NewMemoryItem {
                    id: id.clone(), scope, category, subject_key, title, body,
                    source_doc_id: None, effective_from, recorded_at, updated_by,
                },
            )?;
            println!("{}", json!({ "ok": true, "old_id": old_id, "new_id": id }));
        }
        Cmd::Alias { alias, canonical, scope } => {
            store.add_alias(&alias, &canonical, &scope)?;
            println!("{}", json!({ "ok": true }));
        }
        Cmd::Edge { from_id, rel_type, to_id, effective_from } => {
            store.add_edge(&MemoryEdge { from_id, rel_type, to_id, effective_from, retired_at: None })?;
            println!("{}", json!({ "ok": true }));
        }
        Cmd::Retrieve { query, team, user, as_of, known_as_of, max_hops, limit, context_only } => {
            let res = store.retrieve_bitemporal(
                &query,
                CallerContext { team: team.as_deref(), user: user.as_deref() },
                &as_of,
                known_as_of.as_deref(),
                max_hops,
                limit,
                None,
            )?;
            if context_only {
                println!("{}", res.prompt_context);
            } else {
                println!("{}", serde_json::to_string_pretty(&res)?);
            }
        }
        Cmd::CheckAnswerable { query, team, user, as_of, known_as_of } => {
            let rep = store.check_answerable(
                &query,
                CallerContext { team: team.as_deref(), user: user.as_deref() },
                &as_of,
                known_as_of.as_deref(),
            )?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Diff { since, until } => {
            let rep = store.diff(&since, &until)?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        Cmd::Stats => {
            println!("{}", serde_json::to_string_pretty(&store.stats()?)?);
        }
        Cmd::Mcp => run_mcp(store)?,
        Cmd::Manifest | Cmd::Bench { .. } => unreachable!(),
    }
    Ok(())
}
