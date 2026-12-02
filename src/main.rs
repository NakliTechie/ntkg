use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{json, Value};

use stela::{classify_error, CallerContext, ConflictPolicy, MemoryEdge, NewMemoryItem, Stela};

#[derive(Parser)]
#[command(
    name = "stela",
    version,
    about = "Single-file bi-temporal knowledge graph, ontology, and MCP server over SQLite + FTS5."
)]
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
        #[arg(long, default_value = "cli")] updated_by: String,
        #[arg(long, value_enum, default_value_t = PolicyArg::Warn)] conflict_policy: PolicyArg,
        #[arg(long)] expected_active_id: Option<String>,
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
        #[arg(long, default_value = "cli")] updated_by: String,
    },
    /// Retire an active fact without replacing it.
    Retire {
        #[arg(long)] id: String,
        #[arg(long)] retired_at: String,
        #[arg(long)] recorded_at: Option<String>,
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
    },
    /// Register a scoped alias/synonym.
    Alias {
        #[arg(long)] alias: String,
        #[arg(long)] canonical: String,
        #[arg(long, default_value = "company")] scope: String,
    },
    /// Add a typed directed edge between two facts with optional provenance and qualifiers.
    Edge {
        #[arg(long)] from_id: String,
        #[arg(long)] rel_type: String,
        #[arg(long)] to_id: String,
        #[arg(long)] effective_from: String,
        #[arg(long)] retired_at: Option<String>,
        #[arg(long)] source_doc_id: Option<String>,
        #[arg(long)] source_quote: Option<String>,
        #[arg(long)] qualifiers: Option<String>,
    },
    /// Bi-temporal scoped retrieval.
    Retrieve {
        query: String,
        #[arg(long)] team: Option<String>,
        #[arg(long)] user: Option<String>,
        #[arg(long)] category: Option<String>,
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
    /// Print canonical JSON tool manifest.
    Manifest,
    /// Run a reproducible ingest + query benchmark (deletes temp DB on exit).
    Bench {
        #[arg(long, default_value_t = 10_000)] facts: usize,
        #[arg(long, default_value_t = 200)] queries: usize,
    },
    /// Run deterministic retrieval quality evaluation (Hit@1, Hit@3, MRR, false-answerable rate).
    Eval,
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
                source_doc_id: None,
                source_quote: None,
                qualifiers: None,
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
    let mut by_q: Vec<Vec<f64>> = vec![Vec::new(); sample_queries.len()];
    for i in 0..queries {
        let qi = i % sample_queries.len();
        let q = sample_queries[qi];
        let qt0 = Instant::now();
        let _ = store.retrieve_bitemporal(
            q,
            CallerContext {
                team: Some("sales"),
                user: None,
                category: None,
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
        .map(|(idx, q)| {
            let v = &mut by_q[idx];
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let q50 = v[v.len() / 2];
            ((*q).to_string(), json!((q50 * 100.0).round() / 100.0))
        })
        .collect();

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
            "per_query_p50_ms": per_query,
        }))?
    );
    Ok(())
}

fn run_eval() -> Result<()> {
    let mut s = Stela::open_in_memory()?;
    s.add_alias("pto", "annual leave", "company")?;
    s.add_alias("r&d", "research development", "company")?;
    s.add_alias("c++", "cpp systems", "dept:eng")?;

    let seed_items = [
        ("hr-leave-2025", "company", "hr", Some("annual_leave"), "Annual leave (2025)", "18 days annual leave", "2025-01-01", None),
        ("hr-travel", "company", "hr", None, "Travel reimbursement", "Economy flights and hotel cap INR 7500", "2026-01-01", None),
        ("fin-travel", "company", "finance", None, "Travel budget code", "Charge domestic flights to cost center 402", "2026-01-01", None),
        ("rd-grant", "company", "finance", None, "Research development credit", "Research and development expenses qualify for tax credit", "2026-01-01", None),
        ("eng-cpp", "dept:eng", "eng", None, "CPP systems style", "Use Cpp20 and address sanitizer on CI", "2026-01-01", None),
        ("sales-disc", "dept:sales", "sales", None, "Discount approval", "Discounts over 20 percent require CFO sign-off", "2026-01-01", None),
        ("user-maya", "user:maya", "personal", None, "Maya timezone", "Maya works in IST mornings", "2026-01-01", None),
    ];
    for (id, sc, cat, sk, title, body, eff, rec) in seed_items {
        s.insert(&NewMemoryItem {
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
            updated_by: "eval".into(),
        })?;
    }
    s.supersede(
        "hr-leave-2025",
        &NewMemoryItem {
            id: "hr-leave-2026".into(),
            scope: "company".into(),
            category: "hr".into(),
            subject_key: Some("annual_leave".into()),
            title: "Annual leave (2026)".into(),
            body: "24 days annual leave".into(),
            source_doc_id: None,
            source_quote: None,
            source_loc: None,
            effective_from: "2026-04-01".into(),
            recorded_at: Some("2026-04-05".into()),
            updated_by: "eval".into(),
        },
    )?;

    struct Case<'a> {
        query: &'a str,
        team: Option<&'a str>,
        user: Option<&'a str>,
        category: Option<&'a str>,
        as_of: &'a str,
        known_as_of: Option<&'a str>,
        expected_id: Option<&'a str>,
    }

    let cases = [
        Case { query: "How many PTO days?", team: None, user: None, category: None, as_of: "2026-04-15", known_as_of: Some("2026-04-02"), expected_id: Some("hr-leave-2025") },
        Case { query: "How many PTO days?", team: None, user: None, category: None, as_of: "2026-04-15", known_as_of: Some("2026-04-06"), expected_id: Some("hr-leave-2026") },
        Case { query: "r&d tax credit", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("rd-grant") },
        Case { query: "c++ sanitizer", team: Some("eng"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("eng-cpp") },
        Case { query: "c++ sanitizer", team: Some("sales"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None },
        Case { query: "travel flights", team: None, user: None, category: Some("hr"), as_of: "2026-06-01", known_as_of: None, expected_id: Some("hr-travel") },
        Case { query: "travel flights", team: None, user: None, category: Some("finance"), as_of: "2026-06-01", known_as_of: None, expected_id: Some("fin-travel") },
        Case { query: "discount CFO sign-off", team: Some("sales"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("sales-disc") },
        Case { query: "discount CFO sign-off", team: Some("eng"), user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None },
        Case { query: "Maya timezone IST", team: None, user: Some("maya"), category: None, as_of: "2026-06-01", known_as_of: None, expected_id: Some("user-maya") },
        Case { query: "Maya timezone IST", team: None, user: Some("other"), category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None },
        Case { query: "Bitcoin reimbursement yacht", team: None, user: None, category: None, as_of: "2026-06-01", known_as_of: None, expected_id: None },
    ];

    let mut pos_total = 0usize;
    let mut neg_total = 0usize;
    let mut hit1 = 0usize;
    let mut hit3 = 0usize;
    let mut rr_sum = 0.0f64;
    let mut ans_correct = 0usize;
    let mut false_ans = 0usize;

    for c in &cases {
        let res = s.retrieve_bitemporal(
            c.query,
            CallerContext {
                team: c.team,
                user: c.user,
                category: c.category,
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
            "cases": cases.len(),
            "positive_cases": pos_total,
            "negative_cases": neg_total,
            "hit_at_1": (hit_at_1 * 1000.0).round() / 1000.0,
            "hit_at_3": (hit_at_3 * 1000.0).round() / 1000.0,
            "mrr": (mrr * 1000.0).round() / 1000.0,
            "answerable_accuracy": (answerable_accuracy * 1000.0).round() / 1000.0,
            "false_answerable_rate": (false_answerable_rate * 1000.0).round() / 1000.0,
            "passed": hit1 == pos_total && false_ans == 0 && ans_correct == cases.len(),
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

fn run(cli: Cli) -> Result<()> {
    match cli.cmd {
        Cmd::Manifest => {
            println!("{}", serde_json::to_string_pretty(&stela::manifest())?);
            return Ok(());
        }
        Cmd::Bench { facts, queries } => return run_bench(facts, queries),
        Cmd::Eval => return run_eval(),
        _ => {}
    }

    let mut store = Stela::open(&cli.db)?;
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
        } => {
            let out = store.insert_checked_cas(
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
                    updated_by,
                },
                conflict_policy.into(),
                expected_active_id.as_deref(),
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
                    updated_by,
                },
            )?;
            println!("{}", json!({ "ok": true, "old_id": old_id, "new_id": id }));
        }
        Cmd::Retire {
            id,
            retired_at,
            recorded_at,
        } => {
            let out = store.retire(&id, &retired_at, recorded_at.as_deref())?;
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
        } => {
            let out = store.add_source(&doc_id, &content, &recorded_at)?;
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Cmd::Alias {
            alias,
            canonical,
            scope,
        } => {
            store.add_alias(&alias, &canonical, &scope)?;
            println!("{}", json!({ "ok": true }));
        }
        Cmd::Edge {
            from_id,
            rel_type,
            to_id,
            effective_from,
            retired_at,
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
            category,
            as_of,
            known_as_of,
            max_hops,
            limit,
            context_only,
        } => {
            let res = store.retrieve_bitemporal(
                &query,
                CallerContext {
                    team: team.as_deref(),
                    user: user.as_deref(),
                    category: category.as_deref(),
                },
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
        Cmd::CheckAnswerable {
            query,
            team,
            user,
            category,
            as_of,
            known_as_of,
        } => {
            let rep = store.check_answerable(
                &query,
                CallerContext {
                    team: team.as_deref(),
                    user: user.as_deref(),
                    category: category.as_deref(),
                },
                &as_of,
                known_as_of.as_deref(),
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
        Cmd::Mcp => run_mcp(store)?,
        Cmd::Manifest | Cmd::Bench { .. } | Cmd::Eval => unreachable!(),
    }
    Ok(())
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            let se = classify_error(&e);
            eprintln!(
                "{}",
                serde_json::to_string_pretty(&se.to_json()).unwrap_or_else(|_| se.to_string())
            );
            ExitCode::from(se.code.exit_code() as u8)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use std::collections::HashSet;

    /// Mechanical manifest parity lint ("two doors, one core"):
    /// every tool declared in `stela::manifest()` must have a matching CLI subcommand.
    #[test]
    fn cli_manifest_parity_lint() {
        let cmd = Cli::command();
        let cli_subcommands: HashSet<String> = cmd
            .get_subcommands()
            .map(|s| s.get_name().to_string())
            .collect();

        let manifest = stela::manifest();
        let tools = manifest["tools"].as_array().unwrap();
        assert_eq!(tools.len(), stela::TOOL_NAMES.len());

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
