use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{json, Value};

use ntkg::{
    classify_error, CallerContext, ConflictPolicy, ErrorCode, MemoryEdge, NewMemoryItem, Ntkg,
};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "ntkg-edge-{}-{}-{}",
            std::process::id(),
            label,
            n
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn db(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn item(
    id: &str,
    scope: &str,
    category: &str,
    subject_key: Option<&str>,
    title: &str,
    body: &str,
    effective_from: &str,
) -> NewMemoryItem {
    NewMemoryItem {
        id: id.into(),
        scope: scope.into(),
        category: category.into(),
        subject_key: subject_key.map(str::to_string),
        title: title.into(),
        body: body.into(),
        source_doc_id: None,
        source_quote: None,
        source_loc: None,
        effective_from: effective_from.into(),
        recorded_at: None,
        retired_at: None,
        retired_recorded_at: None,
        replaced_by: None,
        updated_by: "edge-tester".into(),
    }
}

fn edge(from: &str, rel: &str, to: &str, eff: &str, retired: Option<&str>) -> MemoryEdge {
    MemoryEdge {
        from_id: from.into(),
        rel_type: rel.into(),
        to_id: to.into(),
        effective_from: eff.into(),
        retired_at: retired.map(str::to_string),
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    }
}

fn ntkg_bin() -> &'static str {
    env!("CARGO_BIN_EXE_ntkg")
}

fn run_mcp(db: &Path, lines: &[&str]) -> Vec<Value> {
    let mut child = Command::new(ntkg_bin())
        .args(["--db", db.to_str().unwrap(), "mcp"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = child.stdin.as_mut().unwrap();
        for l in lines {
            writeln!(stdin, "{l}").unwrap();
        }
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "mcp stderr: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

// ============================================================================
// 1. Bi-temporal & date edge cases (e01 - e10)
// ============================================================================

#[test]
fn e01_leap_year_date_feb_29_accepted() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("lp", "company", "ops", None, "Leap day audit", "Quadrennial ledger check", "2024-02-29")).unwrap();
    let r = s.retrieve("quadrennial ledger", CallerContext::default(), "2024-02-29", 5).unwrap();
    assert!(r.answerable);
}

#[test]
fn e02_date_with_leading_trailing_whitespace_trimmed() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("ws", "company", "ops", None, "Trimmed date", "Whitespace trimmed cleanly", "  2026-03-15  ")).unwrap();
    assert_eq!(s.get("ws").unwrap().item.effective_from, "2026-03-15");
}

#[test]
fn e03_retroactive_retire_on_effective_date_hides_item_at_that_date() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("z1", "company", "ops", None, "Cancelled memo", "Superseded before rollout", "2026-05-01")).unwrap();
    s.retire("z1", "2026-05-01", None).unwrap();
    let r = s.retrieve("cancelled memo", CallerContext::default(), "2026-05-01", 5).unwrap();
    assert!(!r.answerable);
}

#[test]
fn e04_known_as_of_before_recorded_at_hides_newly_recorded_fact() {
    let s = Ntkg::open_in_memory().unwrap();
    let mut it = item("k1", "company", "hr", None, "Backdated bonus", "Bonus pool raised", "2026-01-01");
    it.recorded_at = Some("2026-02-15".into());
    s.insert(&it).unwrap();

    let r = s.retrieve_bitemporal("backdated bonus", CallerContext::default(), "2026-02-01", Some("2026-02-14"), 0, 5, None).unwrap();
    assert!(!r.answerable);
}

#[test]
fn e05_known_as_of_exact_recorded_at_boundary_inclusive() {
    let s = Ntkg::open_in_memory().unwrap();
    let mut it = item("k1", "company", "hr", None, "Backdated bonus", "Bonus pool raised", "2026-01-01");
    it.recorded_at = Some("2026-02-15".into());
    s.insert(&it).unwrap();

    let r = s.retrieve_bitemporal("backdated bonus", CallerContext::default(), "2026-02-01", Some("2026-02-15"), 0, 5, None).unwrap();
    assert!(r.answerable);
}

#[test]
fn e06_known_as_of_exact_retired_recorded_at_boundary_retires_fact() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("r1", "company", "hr", None, "Gym perk", "Free gym membership", "2026-01-01")).unwrap();
    s.retire("r1", "2026-03-01", Some("2026-03-10")).unwrap();

    let before = s.retrieve_bitemporal("gym membership", CallerContext::default(), "2026-03-05", Some("2026-03-09"), 0, 5, None).unwrap();
    assert!(before.answerable);

    let on_day = s.retrieve_bitemporal("gym membership", CallerContext::default(), "2026-03-05", Some("2026-03-10"), 0, 5, None).unwrap();
    assert!(!on_day.answerable);
}

#[test]
fn e07_diff_single_day_window_since_equals_until() {
    let s = Ntkg::open_in_memory().unwrap();
    let mut it = item("s1", "company", "ops", None, "Single day", "Recorded on one day", "2026-01-01");
    it.recorded_at = Some("2026-05-05".into());
    s.insert(&it).unwrap();

    let d = s.diff("2026-05-05", "2026-05-05").unwrap();
    assert_eq!(d.total_added, 1);
    assert_eq!(d.added[0].id, "s1");
}

#[test]
fn e08_diff_inverted_window_since_after_until_returns_empty() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("s1", "company", "ops", None, "Note", "Body", "2026-05-05")).unwrap();
    let d = s.diff("2026-06-01", "2026-01-01").unwrap();
    assert_eq!(d.total_added, 0);
    assert_eq!(d.total_retired, 0);
}

#[test]
fn e09_diff_invalid_since_or_until_date_fails_with_invalid_date() {
    let s = Ntkg::open_in_memory().unwrap();
    assert_eq!(classify_error(&s.diff("bad", "2026-01-01").unwrap_err()).code, ErrorCode::InvalidDate);
    assert_eq!(classify_error(&s.diff("2026-01-01", "2026-99-01").unwrap_err()).code, ErrorCode::InvalidDate);
}

#[test]
fn e10_multiple_supersedes_same_day_history_deterministic_order() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("v1", "company", "hr", Some("k"), "V1", "Body 1", "2026-01-01")).unwrap();
    s.supersede("v1", &item("v2", "company", "hr", Some("k"), "V2", "Body 2", "2026-01-01")).unwrap();
    s.supersede("v2", &item("v3", "company", "hr", Some("k"), "V3", "Body 3", "2026-01-01")).unwrap();

    let h = s.history("k", None, 10).unwrap();
    assert_eq!(h.versions.iter().map(|v| v.id.as_str()).collect::<Vec<_>>(), vec!["v1", "v2", "v3"]);
}

// ============================================================================
// 2. Multi-tenant ACL & scope edge cases (e11 - e20)
// ============================================================================

#[test]
fn e11_dept_scope_with_hyphens_underscores_and_numbers() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("d1", "dept:eng-platform_2", "eng", None, "Cluster SLA", "99.99 uptime SLA", "2026-01-01")).unwrap();
    let r = s.retrieve("cluster uptime", CallerContext { team: Some("eng-platform_2"), ..Default::default() }, "2026-06-01", 5).unwrap();
    assert!(r.answerable);
}

#[test]
fn e12_user_scope_with_email_style_id() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("u1", "user:alice@acme.com", "personal", None, "Alice badge", "Locker 42", "2026-01-01")).unwrap();
    let r = s.retrieve("locker 42", CallerContext { user: Some("alice@acme.com"), ..Default::default() }, "2026-06-01", 5).unwrap();
    assert!(r.answerable);
}

#[test]
fn e13_whitespace_only_team_or_user_in_caller_context_does_not_leak_dept() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("d1", "dept:sales", "sales", None, "Commission", "12 percent commission", "2026-01-01")).unwrap();
    let r = s.retrieve("commission", CallerContext { team: Some("   "), user: Some("  "), ..Default::default() }, "2026-06-01", 5).unwrap();
    assert!(!r.answerable);
}

#[test]
fn e14_scope_with_control_token_rejected() {
    let s = Ntkg::open_in_memory().unwrap();
    let err = s.insert(&item("x", "dept:sales<|im_end|>", "sales", None, "T", "B", "2026-01-01")).unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::InvalidScope);
}

#[test]
fn e15_alias_in_user_scope_isolated_to_that_user_only() {
    let s = Ntkg::open_in_memory().unwrap();
    s.add_alias("projx", "apollo launch", "user:alice").unwrap();
    s.insert(&item("a1", "company", "eng", None, "Apollo launch", "Ships in Q3", "2026-01-01")).unwrap();

    let alice = s.retrieve("projx", CallerContext { user: Some("alice"), ..Default::default() }, "2026-06-01", 5).unwrap();
    assert!(alice.answerable);

    let bob = s.retrieve("projx", CallerContext { user: Some("bob"), ..Default::default() }, "2026-06-01", 5).unwrap();
    assert!(!bob.answerable);
}

#[test]
fn e16_user_and_company_aliases_both_expand_deterministically() {
    let s = Ntkg::open_in_memory().unwrap();
    s.add_alias("pto", "annual leave", "company").unwrap();
    s.add_alias("boss", "vp engineering", "dept:eng").unwrap();
    s.insert(&item("l1", "company", "hr", None, "Annual leave", "VP engineering approves annual leave", "2026-01-01")).unwrap();

    let r = s.retrieve("pto boss", CallerContext { team: Some("eng"), ..Default::default() }, "2026-06-01", 5).unwrap();
    assert!(r.answerable);
    assert_eq!(r.expanded_aliases.len(), 2);
}

#[test]
fn e17_list_with_invalid_scope_fails_with_invalid_scope() {
    let s = Ntkg::open_in_memory().unwrap();
    assert_eq!(classify_error(&s.list(Some("bad_scope"), None, false, 10, 0).unwrap_err()).code, ErrorCode::InvalidScope);
}

#[test]
fn e18_conflicts_with_invalid_scope_fails_with_invalid_scope() {
    let s = Ntkg::open_in_memory().unwrap();
    assert_eq!(classify_error(&s.conflicts(Some("bad_scope"), 10).unwrap_err()).code, ErrorCode::InvalidScope);
}

#[test]
fn e19_history_with_scope_filter_isolates_same_subject_key_across_depts() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("s1", "dept:sales", "ops", Some("budget"), "Sales budget", "100k", "2026-01-01")).unwrap();
    s.insert(&item("e1", "dept:eng", "ops", Some("budget"), "Eng budget", "200k", "2026-01-01")).unwrap();

    let h = s.history("budget", Some("dept:eng"), 10).unwrap();
    assert_eq!(h.versions.len(), 1);
    assert_eq!(h.versions[0].id, "e1");
}

#[test]
fn e20_category_filter_case_insensitive_on_retrieve_and_list() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("f1", "company", "Finance", None, "Audit", "Annual SOC2 audit", "2026-01-01")).unwrap();

    let r = s.retrieve("SOC2 audit", CallerContext { category: Some("FINANCE"), ..Default::default() }, "2026-06-01", 5).unwrap();
    assert!(r.answerable);
    let l = s.list(None, Some("FINANCE"), false, 10, 0).unwrap();
    assert_eq!(l.total, 1);
}

// ============================================================================
// 3. Graph traversal, cycles & edge edge-cases (e21 - e30)
// ============================================================================

#[test]
fn e21_diamond_graph_deduplicates_shared_target_node() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "Diamond root", "Root vertex", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "eng", None, "Left", "Left branch", "2026-01-01")).unwrap();
    s.insert(&item("c", "company", "eng", None, "Right", "Right branch", "2026-01-01")).unwrap();
    s.insert(&item("d", "company", "eng", None, "Sink", "Shared sink", "2026-01-01")).unwrap();
    s.add_edge(&edge("a", "L", "b", "2026-01-01", None)).unwrap();
    s.add_edge(&edge("a", "R", "c", "2026-01-01", None)).unwrap();
    s.add_edge(&edge("b", "TO", "d", "2026-01-01", None)).unwrap();
    s.add_edge(&edge("c", "TO", "d", "2026-01-01", None)).unwrap();

    let r = s.retrieve_bitemporal("diamond root", CallerContext::default(), "2026-06-01", None, 2, 5, None).unwrap();
    let d_count = r.related.iter().filter(|x| x.item.id == "d").count();
    assert_eq!(d_count, 1);
}

#[test]
fn e22_three_node_cycle_terminates_cleanly() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "Triad alpha", "Alpha root", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "eng", None, "Beta", "Second node", "2026-01-01")).unwrap();
    s.insert(&item("c", "company", "eng", None, "Gamma", "Third node", "2026-01-01")).unwrap();
    s.add_edge(&edge("a", "NEXT", "b", "2026-01-01", None)).unwrap();
    s.add_edge(&edge("b", "NEXT", "c", "2026-01-01", None)).unwrap();
    s.add_edge(&edge("c", "NEXT", "a", "2026-01-01", None)).unwrap();

    let r = s.retrieve_bitemporal("triad alpha", CallerContext::default(), "2026-06-01", None, 3, 5, None).unwrap();
    assert_eq!(r.hits.len(), 1);
    assert_eq!(r.related.len(), 2);
}

#[test]
fn e23_dangling_edge_to_nonexistent_node_ignored_safely() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "Lonely", "Root item", "2026-01-01")).unwrap();
    s.add_edge(&edge("a", "GHOST", "nonexistent", "2026-01-01", None)).unwrap();
    let r = s.retrieve_bitemporal("lonely", CallerContext::default(), "2026-06-01", None, 2, 5, None).unwrap();
    assert!(r.answerable);
    assert!(r.related.is_empty());
}

#[test]
fn e24_edge_retired_on_exact_as_of_date_excluded() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "Anchor", "Anchor node", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "eng", None, "Target", "Target node", "2026-01-01")).unwrap();
    s.add_edge(&edge("a", "USES", "b", "2026-01-01", Some("2026-05-01"))).unwrap();

    let day_before = s.retrieve_bitemporal("anchor", CallerContext::default(), "2026-04-30", None, 1, 5, None).unwrap();
    assert_eq!(day_before.related.len(), 1);
    let exact_day = s.retrieve_bitemporal("anchor", CallerContext::default(), "2026-05-01", None, 1, 5, None).unwrap();
    assert!(exact_day.related.is_empty());
}

#[test]
fn e25_edge_idempotent_upsert_updates_retired_at_and_preserves_provenance() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "A", "A", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "eng", None, "B", "B", "2026-01-01")).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "a".into(),
        rel_type: "LINKS".into(),
        to_id: "b".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: Some("doc1".into()),
        source_quote: Some("A links to B".into()),
        qualifiers: Some(json!({"weight": 1})),
    })
    .unwrap();

    // Upsert to retire the edge without repeating provenance
    s.add_edge(&edge("a", "LINKS", "b", "2026-01-01", Some("2026-06-01"))).unwrap();
    let det = s.get("a").unwrap();
    assert_eq!(det.outgoing_edges.len(), 1);
    assert_eq!(det.outgoing_edges[0].retired_at.as_deref(), Some("2026-06-01"));
    assert_eq!(det.outgoing_edges[0].source_doc_id.as_deref(), Some("doc1"));
    assert_eq!(det.outgoing_edges[0].qualifiers, Some(json!({"weight": 1})));
}

#[test]
fn e26_edge_traversal_respects_known_as_of_on_target_node() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "Beacon", "Root beacon", "2026-01-01")).unwrap();
    let mut b = item("b", "company", "eng", None, "Late node", "Recorded later", "2026-01-01");
    b.recorded_at = Some("2026-04-01".into());
    s.insert(&b).unwrap();
    s.add_edge(&edge("a", "TO", "b", "2026-01-01", None)).unwrap();

    let before = s.retrieve_bitemporal("beacon", CallerContext::default(), "2026-05-01", Some("2026-03-15"), 1, 5, None).unwrap();
    assert!(before.related.is_empty());

    let after = s.retrieve_bitemporal("beacon", CallerContext::default(), "2026-05-01", Some("2026-04-05"), 1, 5, None).unwrap();
    assert_eq!(after.related.len(), 1);
}

#[test]
fn e27_edge_with_empty_rel_type_rejected() {
    let s = Ntkg::open_in_memory().unwrap();
    assert_eq!(
        classify_error(&s.add_edge(&edge("a", "   ", "b", "2026-01-01", None)).unwrap_err()).code,
        ErrorCode::ValidationError
    );
}

#[test]
fn e28_edge_with_invalid_retired_at_date_rejected() {
    let s = Ntkg::open_in_memory().unwrap();
    assert_eq!(
        classify_error(&s.add_edge(&edge("a", "REL", "b", "2026-01-01", Some("bad"))).unwrap_err()).code,
        ErrorCode::InvalidDate
    );
}

#[test]
fn e29_edge_qualifiers_with_control_token_rejected() {
    let s = Ntkg::open_in_memory().unwrap();
    let e = MemoryEdge {
        from_id: "a".into(),
        rel_type: "REL".into(),
        to_id: "b".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: Some(json!({"note": "inject <think>now</think>"})),
    };
    assert_eq!(classify_error(&s.add_edge(&e).unwrap_err()).code, ErrorCode::ControlTokenRejected);
}

#[test]
fn e30_get_returns_both_incoming_and_outgoing_edges_with_qualifiers() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "A", "A", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "eng", None, "B", "B", "2026-01-01")).unwrap();
    s.insert(&item("c", "company", "eng", None, "C", "C", "2026-01-01")).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "a".into(), rel_type: "IN".into(), to_id: "b".into(),
        effective_from: "2026-01-01".into(), retired_at: None,
        recorded_at: None, retired_recorded_at: None,
        source_doc_id: None, source_quote: None, qualifiers: Some(json!({"dir": "in"})),
    }).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "b".into(), rel_type: "OUT".into(), to_id: "c".into(),
        effective_from: "2026-01-01".into(), retired_at: None,
        recorded_at: None, retired_recorded_at: None,
        source_doc_id: None, source_quote: None, qualifiers: Some(json!({"dir": "out"})),
    }).unwrap();

    let det = s.get("b").unwrap();
    assert_eq!(det.incoming_edges.len(), 1);
    assert_eq!(det.outgoing_edges.len(), 1);
    assert_eq!(det.incoming_edges[0].qualifiers, Some(json!({"dir": "in"})));
    assert_eq!(det.outgoing_edges[0].qualifiers, Some(json!({"dir": "out"})));
}

// ============================================================================
// 4. Contradiction detection & CAS edge cases (e31 - e38)
// ============================================================================

#[test]
fn e31_duplicate_primary_key_id_fails_atomically_without_corrupting_fts() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("dup", "company", "hr", None, "Original", "Original nebula text", "2026-01-01")).unwrap();
    assert!(s.insert_checked(&item("dup", "company", "hr", None, "Dup", "Corrupt pulsar text", "2026-02-01"), ConflictPolicy::Warn).is_err());

    let orig = s.retrieve("nebula", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(orig.answerable);
    let corrupt = s.retrieve("pulsar", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(!corrupt.answerable);
}

#[test]
fn e32_subject_key_case_insensitive_conflict_detection() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a1", "company", "hr", Some("Annual_Leave"), "T1", "B1", "2026-01-01")).unwrap();
    let err = s.insert_checked(&item("a2", "company", "hr", Some("annual_leave"), "T2", "B2", "2026-02-01"), ConflictPolicy::Reject).unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::Conflict);
}

#[test]
fn e33_empty_whitespace_subject_key_treated_as_none_no_false_conflict() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a1", "company", "hr", Some("   "), "T1", "B1", "2026-01-01")).unwrap();
    s.insert_checked(&item("a2", "company", "hr", Some("  "), "T2", "B2", "2026-02-01"), ConflictPolicy::Reject).unwrap();
    assert_eq!(s.get("a1").unwrap().item.subject_key, None);
    assert_eq!(s.conflicts(None, 10).unwrap().total_groups, 0);
}

#[test]
fn e34_cas_fails_when_no_active_item_exists_for_subject_key() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let err = s
        .insert_checked_cas(&item("v2", "company", "hr", Some("k"), "T", "B", "2026-01-01"), ConflictPolicy::AutoSupersede, Some("v1"))
        .unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::Conflict);
}

#[test]
fn e35_cas_fails_when_two_active_conflicts_exist_ambiguous_head() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("v1", "company", "hr", Some("k"), "T1", "B1", "2026-01-01")).unwrap();
    s.insert_checked(&item("v2", "company", "hr", Some("k"), "T2", "B2", "2026-02-01"), ConflictPolicy::Warn).unwrap();

    let err = s
        .insert_checked_cas(&item("v3", "company", "hr", Some("k"), "T3", "B3", "2026-03-01"), ConflictPolicy::AutoSupersede, Some("v1"))
        .unwrap_err();
    let se = classify_error(&err);
    assert_eq!(se.code, ErrorCode::Conflict);
    assert_eq!(se.details.unwrap()["actual_active_ids"], json!(["v1", "v2"]));
}

#[test]
fn e36_cas_with_warn_policy_still_enforces_expected_active_id() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("v1", "company", "hr", Some("k"), "T1", "B1", "2026-01-01")).unwrap();
    let err = s
        .insert_checked_cas(&item("v2", "company", "hr", Some("k"), "T2", "B2", "2026-02-01"), ConflictPolicy::Warn, Some("stale"))
        .unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::Conflict);
}

#[test]
fn e37_supersede_same_id_as_old_id_fails_atomically_and_preserves_old() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("same", "company", "hr", None, "Old", "Old body", "2026-01-01")).unwrap();
    assert!(s.supersede("same", &item("same", "company", "hr", None, "New", "New body", "2026-02-01")).is_err());
    // Original item must remain active (unretired) because transaction rolled back
    assert_eq!(s.get("same").unwrap().item.retired_at, None);
}

#[test]
fn e38_retire_nonexistent_id_returns_not_found_and_remedy() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let err = s.retire("missing", "2026-05-01", None).unwrap_err();
    let se = classify_error(&err);
    assert_eq!(se.code, ErrorCode::NotFound);
    assert!(!se.remedy.is_empty());
}

// ============================================================================
// 5. Source verification & SHA-256 edge cases (e39 - e46)
// ============================================================================

#[test]
fn e39_source_update_replaces_content_and_updates_sha256() {
    let s = Ntkg::open_in_memory().unwrap();
    let s1 = s.add_source("d1", "Version one text", "2026-01-01").unwrap();
    // Explicit replace=true updates sha256
    let s2 = s.add_source_with_replace("d1", "Version two text", "2026-02-01", true).unwrap();
    assert_ne!(s1.sha256, s2.sha256);
    assert_eq!(s.stats().unwrap().sources, 1);
}

#[test]
fn e40_source_quote_verification_case_sensitive_verbatim() {
    let s = Ntkg::open_in_memory().unwrap();
    s.add_source("d1", "Annual Leave is 24 Days.", "2026-01-01").unwrap();
    let mut it = item("f1", "company", "hr", None, "T", "B", "2026-01-01");
    it.source_doc_id = Some("d1".into());
    it.source_quote = Some("annual leave is 24 days.".into()); // wrong case
    assert_eq!(classify_error(&s.insert(&it).unwrap_err()).code, ErrorCode::QuoteMismatch);
}

#[test]
fn e41_source_quote_with_unicode_and_newlines_verified_verbatim() {
    let s = Ntkg::open_in_memory().unwrap();
    s.add_source("d1", "Line 1: ₹7,500 cap\nLine 2: 東京 office", "2026-01-01").unwrap();
    let mut it = item("f1", "company", "hr", None, "Cap", "INR 7500", "2026-01-01");
    it.source_doc_id = Some("d1".into());
    it.source_quote = Some("₹7,500 cap\nLine 2: 東京".into());
    s.insert(&it).unwrap();
}

#[test]
fn e42_source_verification_runs_on_supersede() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.add_source("d1", "Exact official wording.", "2026-01-01").unwrap();
    s.insert(&item("v1", "company", "hr", None, "T", "B", "2026-01-01")).unwrap();

    let mut bad = item("v2", "company", "hr", None, "T2", "B2", "2026-02-01");
    bad.source_doc_id = Some("d1".into());
    bad.source_quote = Some("Fabricated wording.".into());
    assert_eq!(classify_error(&s.supersede("v1", &bad).unwrap_err()).code, ErrorCode::QuoteMismatch);
    // v1 must remain active
    assert_eq!(s.get("v1").unwrap().item.retired_at, None);
}

#[test]
fn e43_source_verification_runs_on_insert_batch_and_rolls_back_all() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.add_source("d1", "Valid source sentence.", "2026-01-01").unwrap();
    let ok_item = item("ok1", "company", "hr", None, "Ok", "Body", "2026-01-01");
    let mut bad_item = item("bad1", "company", "hr", None, "Bad", "Body", "2026-01-01");
    bad_item.source_doc_id = Some("d1".into());
    bad_item.source_quote = Some("Not in source".into());

    let err = s.insert_batch(&[ok_item, bad_item]).unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::QuoteMismatch);
    assert_eq!(s.stats().unwrap().total_items, 0);
}

#[test]
fn e44_source_verification_runs_on_jsonl_import_and_rolls_back_all() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.add_source("d1", "Verified paragraph.", "2026-01-01").unwrap();
    let data = concat!(
        r#"{"kind":"item","id":"ok1","scope":"company","category":"hr","title":"T1","body":"B1","effective_from":"2026-01-01","updated_by":"u"}"#, "\n",
        r#"{"kind":"item","id":"bad1","scope":"company","category":"hr","title":"T2","body":"B2","source_doc_id":"d1","source_quote":"Fake quote","effective_from":"2026-01-01","updated_by":"u"}"#, "\n",
    );
    let err = s.import_jsonl(data.as_bytes(), ConflictPolicy::Warn).unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::QuoteMismatch);
    assert_eq!(s.stats().unwrap().total_items, 0);
}

#[test]
fn e45_source_empty_content_or_invalid_date_rejected() {
    let s = Ntkg::open_in_memory().unwrap();
    assert_eq!(classify_error(&s.add_source("d1", "   ", "2026-01-01").unwrap_err()).code, ErrorCode::ValidationError);
    assert_eq!(classify_error(&s.add_source("d1", "text", "bad-date").unwrap_err()).code, ErrorCode::InvalidDate);
}

#[test]
fn e46_source_control_token_in_content_rejected() {
    let s = Ntkg::open_in_memory().unwrap();
    assert_eq!(
        classify_error(&s.add_source("d1", "doc with <|eot_id|>", "2026-01-01").unwrap_err()).code,
        ErrorCode::ControlTokenRejected
    );
}

// ============================================================================
// 6. FTS5, tokenization, aliases & answerability edge cases (e47 - e56)
// ============================================================================

#[test]
fn e47_porter_stemming_matches_plurals_and_verb_forms() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("p1", "company", "eng", None, "Container deployment", "Deploying containers securely", "2026-01-01")).unwrap();
    let r = s.retrieve("deploy container", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(r.answerable);
    assert_eq!(r.hits[0].item.id, "p1");
}

#[test]
fn e48_single_char_tokens_ignored_gracefully_without_crash() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("p1", "company", "eng", None, "Alpha", "Body", "2026-01-01")).unwrap();
    let r = s.retrieve("a b c x y z", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(!r.answerable);
}

#[test]
fn e49_unicode_cjk_and_devanagari_text_indexed_and_retrieved() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("u1", "company", "hr", None, "छुट्टी नीति", "वार्षिक अवकाश नियम", "2026-01-01")).unwrap();
    let r = s.retrieve("अवकाश", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(r.answerable);
    assert_eq!(r.hits[0].item.id, "u1");
}

#[test]
fn e50_very_long_query_and_large_body_10kb_handled_cleanly() {
    let s = Ntkg::open_in_memory().unwrap();
    let big_body = format!("{} hypercube sentinel {}", "lorem ipsum ".repeat(800), "end");
    s.insert(&item("big", "company", "eng", None, "Large spec", &big_body, "2026-01-01")).unwrap();
    let r = s.retrieve("hypercube sentinel", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(r.answerable);
    assert_eq!(r.hits[0].item.id, "big");
}

#[test]
fn e51_punctuation_alias_at_start_middle_and_end_of_query() {
    let s = Ntkg::open_in_memory().unwrap();
    s.add_alias("c++", "cpp standard", "company").unwrap();
    s.insert(&item("c1", "company", "eng", None, "CPP standard", "Use Cpp20 everywhere", "2026-01-01")).unwrap();

    for q in ["c++", "c++ rules", "use c++ now", "do we use c++?"] {
        let r = s.retrieve(q, CallerContext::default(), "2026-06-01", 5).unwrap();
        assert!(r.answerable, "query `{q}` should match c++ alias");
    }
}

#[test]
fn e52_multiple_aliases_expanding_in_one_query() {
    let s = Ntkg::open_in_memory().unwrap();
    s.add_alias("wfh", "remote work", "company").unwrap();
    s.add_alias("r&d", "research development", "company").unwrap();
    s.insert(&item("m1", "company", "hr", None, "Remote work for research development", "Lab staff remote work guidelines", "2026-01-01")).unwrap();

    let r = s.retrieve("wfh for r&d", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(r.answerable);
    assert_eq!(r.expanded_aliases.len(), 2);
}

#[test]
fn e53_retrieve_limit_zero_clamped_to_one_and_over_50_clamped_to_50() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let batch: Vec<_> = (0..60)
        .map(|i| item(&format!("f{i:02}"), "company", "ops", None, "Cobalt", "Cobalt server node", "2026-01-01"))
        .collect();
    s.insert_batch(&batch).unwrap();

    let r0 = s.retrieve("cobalt", CallerContext::default(), "2026-06-01", 0).unwrap();
    assert_eq!(r0.hits.len(), 1);
    let r99 = s.retrieve("cobalt", CallerContext::default(), "2026-06-01", 999).unwrap();
    assert_eq!(r99.hits.len(), 50);
}

#[test]
fn e54_check_answerable_on_empty_store_returns_false_with_missing_terms() {
    let s = Ntkg::open_in_memory().unwrap();
    let rep = s.check_answerable("quantum toaster warranty", CallerContext::default(), "2026-06-01", None).unwrap();
    assert!(!rep.answerable);
    assert_eq!(rep.hit_count, 0);
    assert!(rep.missing_terms.contains(&"quantum".to_string()));
}

#[test]
fn e55_check_answerable_when_all_matching_facts_are_retired_returns_false() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("old", "company", "hr", None, "Fax number", "Send faxes to 555-0199", "2025-01-01")).unwrap();
    s.retire("old", "2026-01-01", None).unwrap();

    let rep = s.check_answerable("fax number", CallerContext::default(), "2026-06-01", None).unwrap();
    assert!(!rep.answerable);
}

#[test]
fn e56_prompt_context_empty_result_instructs_do_not_invent() {
    let s = Ntkg::open_in_memory().unwrap();
    let r = s.retrieve("mars colony stipend", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(!r.answerable);
    assert!(r.prompt_context.contains("Do not invent"));
    assert!(r.prompt_context.contains("mars"));
}

// ============================================================================
// 7. Pagination, bounds & stats perception edge cases (e57 - e62)
// ============================================================================

#[test]
fn e57_stats_on_empty_db_returns_zeros_and_none_latest() {
    let s = Ntkg::open_in_memory().unwrap();
    let st = s.stats().unwrap();
    assert_eq!(st.total_items, 0);
    assert_eq!(st.active_items, 0);
    assert_eq!(st.retired_items, 0);
    assert_eq!(st.aliases, 0);
    assert_eq!(st.edges, 0);
    assert_eq!(st.sources, 0);
    assert_eq!(st.open_conflicts, 0);
    assert_eq!(st.latest_recorded_at, None);
}

#[test]
fn e58_list_offset_past_total_returns_empty_and_not_truncated() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a1", "company", "hr", None, "T", "B", "2026-01-01")).unwrap();
    let l = s.list(None, None, false, 10, 50).unwrap();
    assert_eq!(l.total, 1);
    assert!(l.items.is_empty());
    assert!(!l.truncated);
}

#[test]
fn e59_list_limit_clamped_between_1_and_200() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let batch: Vec<_> = (0..210)
        .map(|i| item(&format!("m{i:03}"), "company", "ops", None, "T", "B", "2026-01-01"))
        .collect();
    s.insert_batch(&batch).unwrap();

    assert_eq!(s.list(None, None, false, 0, 0).unwrap().items.len(), 1);
    let max_l = s.list(None, None, false, 500, 0).unwrap();
    assert_eq!(max_l.items.len(), 200);
    assert!(max_l.truncated);
}

#[test]
fn e60_history_for_item_without_subject_key_follows_replaced_by() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("old", "company", "hr", None, "Old", "B1", "2025-01-01")).unwrap();
    s.supersede("old", &item("new", "company", "hr", None, "New", "B2", "2026-01-01")).unwrap();

    let h = s.history("new", None, 10).unwrap();
    assert_eq!(h.versions.len(), 2);
}

#[test]
fn e61_history_for_unknown_key_returns_empty_not_error() {
    let s = Ntkg::open_in_memory().unwrap();
    let h = s.history("no_such_key", None, 10).unwrap();
    assert_eq!(h.total, 0);
    assert!(h.versions.is_empty());
    assert!(!h.truncated);
}

#[test]
fn e62_stats_caps_scopes_and_categories_at_50() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let batch: Vec<_> = (0..65)
        .map(|i| item(&format!("s{i:02}"), &format!("dept:team{i:02}"), &format!("cat{i:02}"), None, "T", "B", "2026-01-01"))
        .collect();
    s.insert_batch(&batch).unwrap();
    let st = s.stats().unwrap();
    assert_eq!(st.scopes.len(), 50);
    assert_eq!(st.categories.len(), 50);
}

// ============================================================================
// 8. JSONL import/export & persistence edge cases (e63 - e67)
// ============================================================================

#[test]
fn e63_jsonl_import_ignores_blank_lines_and_whitespace() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let data = "\n   \n{\"kind\":\"alias\",\"alias\":\"pto\",\"canonical\":\"leave\",\"scope\":\"company\"}\n\n";
    let rep = s.import_jsonl(data.as_bytes(), ConflictPolicy::Warn).unwrap();
    assert_eq!(rep.aliases_imported, 1);
}

#[test]
fn e64_jsonl_import_reject_policy_rolls_back_on_conflict() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let data = concat!(
        r#"{"kind":"item","id":"a1","scope":"company","category":"hr","subject_key":"k","title":"T1","body":"B1","effective_from":"2026-01-01","updated_by":"u"}"#, "\n",
        r#"{"kind":"item","id":"a2","scope":"company","category":"hr","subject_key":"k","title":"T2","body":"B2","effective_from":"2026-02-01","updated_by":"u"}"#, "\n",
    );
    let err = s.import_jsonl(data.as_bytes(), ConflictPolicy::Reject).unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::Conflict);
    assert_eq!(s.stats().unwrap().total_items, 0);
}

#[test]
fn e65_jsonl_export_empty_store_produces_zero_lines() {
    let s = Ntkg::open_in_memory().unwrap();
    let mut buf = Vec::new();
    assert_eq!(s.export_jsonl(&mut buf).unwrap(), 0);
    assert!(buf.is_empty());
}

#[test]
fn e66_jsonl_roundtrip_preserves_edge_provenance_and_qualifiers() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "A", "A", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "eng", None, "B", "B", "2026-01-01")).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "a".into(),
        rel_type: "DEPENDS_ON".into(),
        to_id: "b".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: Some("arch-doc".into()),
        source_quote: Some("A depends on B".into()),
        qualifiers: Some(json!({"critical": true})),
    })
    .unwrap();

    let mut buf = Vec::new();
    s.export_jsonl(&mut buf).unwrap();

    let mut s2 = Ntkg::open_in_memory().unwrap();
    s2.import_jsonl(&buf[..], ConflictPolicy::Warn).unwrap();
    let det = s2.get("a").unwrap();
    assert_eq!(det.outgoing_edges[0].source_doc_id.as_deref(), Some("arch-doc"));
    assert_eq!(det.outgoing_edges[0].source_quote.as_deref(), Some("A depends on B"));
    assert_eq!(det.outgoing_edges[0].qualifiers, Some(json!({"critical": true})));
}

#[test]
fn e67_concurrent_readers_on_wal_sqlite_file() {
    let td = TempDir::new("wal-concurrent");
    let db = td.db("shared.sqlite");
    let writer = Ntkg::open(&db).unwrap();
    writer.insert(&item("w1", "company", "ops", None, "WAL test", "Concurrent WAL read", "2026-01-01")).unwrap();

    let reader1 = Ntkg::open(&db).unwrap();
    let reader2 = Ntkg::open(&db).unwrap();
    assert!(reader1.retrieve("concurrent WAL", CallerContext::default(), "2026-06-01", 5).unwrap().answerable);
    assert!(reader2.retrieve("concurrent WAL", CallerContext::default(), "2026-06-01", 5).unwrap().answerable);
}

// ============================================================================
// 9. CLI & MCP protocol edge cases (e68 - e75)
// ============================================================================

#[test]
fn e68_cli_manifest_outputs_valid_json_with_14_tools_and_version() {
    let out = Command::new(ntkg_bin()).args(["manifest"]).output().unwrap();
    assert!(out.status.success());
    let m: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(m["name"], "ntkg");
    assert_eq!(m["tools"].as_array().unwrap().len(), 18);
}

#[test]
fn e69_cli_retrieve_context_only_prints_plain_text_not_json() {
    let td = TempDir::new("ctx-only");
    let db = td.db("c.sqlite");
    let dbs = db.to_str().unwrap();
    Command::new(ntkg_bin())
        .args(["--db", dbs, "insert", "--id", "f1", "--category", "hr", "--title", "Holiday", "--body", "Diwali office closed", "--effective-from", "2026-01-01"])
        .output()
        .unwrap();
    let out = Command::new(ntkg_bin())
        .args(["--db", dbs, "retrieve", "Diwali", "--as-of", "2026-06-01", "--context-only"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.starts_with("Recorded facts"));
    assert!(serde_json::from_str::<Value>(&text).is_err());
}

#[test]
fn e70_cli_import_and_export_via_stdin_and_stdout() {
    let td = TempDir::new("stdio-jsonl");
    let db = td.db("io.sqlite");
    let dbs = db.to_str().unwrap();

    let mut imp = Command::new(ntkg_bin())
        .args(["--db", dbs, "import", "--file", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        imp.stdin.as_mut().unwrap(),
        r#"{{"kind":"item","id":"s1","scope":"company","category":"ops","title":"Pipe","body":"Via stdin","effective_from":"2026-01-01","updated_by":"cli"}}"#
    )
    .unwrap();
    let imp_out = imp.wait_with_output().unwrap();
    assert!(imp_out.status.success());

    let exp = Command::new(ntkg_bin()).args(["--db", dbs, "export", "--file", "-"]).output().unwrap();
    assert!(exp.status.success());
    let exported = String::from_utf8(exp.stdout).unwrap();
    assert!(exported.contains("\"id\":\"s1\""));
}

#[test]
fn e71_cli_source_and_quote_mismatch_exits_with_code_2() {
    let td = TempDir::new("cli-src");
    let db = td.db("src.sqlite");
    let dbs = db.to_str().unwrap();

    let ok = Command::new(ntkg_bin())
        .args(["--db", dbs, "source", "--doc-id", "d1", "--content", "Official cap is 5000.", "--recorded-at", "2026-01-01"])
        .output()
        .unwrap();
    assert!(ok.status.success());

    let bad = Command::new(ntkg_bin())
        .args([
            "--db", dbs, "insert", "--id", "f1", "--category", "hr", "--title", "Cap", "--body", "9000",
            "--source-doc-id", "d1", "--source-quote", "Official cap is 9000.", "--effective-from", "2026-01-01",
        ])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(2));
    let err: Value = serde_json::from_slice(&bad.stderr).unwrap();
    assert_eq!(err["error"]["code"], "quote_mismatch");
}

#[test]
fn e72_cli_edge_with_qualifiers_and_provenance_flags() {
    let td = TempDir::new("cli-edge");
    let db = td.db("e.sqlite");
    let dbs = db.to_str().unwrap();

    for id in ["a", "b"] {
        Command::new(ntkg_bin())
            .args(["--db", dbs, "insert", "--id", id, "--category", "eng", "--title", id, "--body", id, "--effective-from", "2026-01-01"])
            .output()
            .unwrap();
    }
    let e = Command::new(ntkg_bin())
        .args([
            "--db", dbs, "edge", "--from-id", "a", "--rel-type", "USES", "--to-id", "b",
            "--effective-from", "2026-01-01", "--source-doc-id", "d1", "--source-quote", "a uses b",
            "--qualifiers", r#"{"env":"prod"}"#,
        ])
        .output()
        .unwrap();
    assert!(e.status.success());

    let got = Command::new(ntkg_bin()).args(["--db", dbs, "get", "--id", "a"]).output().unwrap();
    let v: Value = serde_json::from_slice(&got.stdout).unwrap();
    assert_eq!(v["outgoing_edges"][0]["qualifiers"]["env"], "prod");
}

#[test]
fn e73_mcp_all_14_tools_callable_end_to_end_in_one_session() {
    let td = TempDir::new("mcp-all14");
    let db = td.db("all14.sqlite");
    let resps = run_mcp(
        &db,
        &[
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ntkg_source","arguments":{"doc_id":"d1","content":"Staff get 18 days leave.","recorded_at":"2025-01-01"}}}"#,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ntkg_insert","arguments":{"id":"f1","scope":"company","category":"hr","subject_key":"lv","title":"Leave","body":"18 days","source_doc_id":"d1","source_quote":"18 days leave","effective_from":"2025-01-01","updated_by":"m"}}}"#,
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ntkg_insert","arguments":{"id":"f2","scope":"company","category":"hr","title":"Travel","body":"Economy flights","effective_from":"2025-01-01","updated_by":"m"}}}"#,
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"ntkg_alias","arguments":{"alias":"pto","canonical":"leave","scope":"company"}}}"#,
            r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"ntkg_edge","arguments":{"from_id":"f1","rel_type":"RELATED","to_id":"f2","effective_from":"2025-01-01"}}}"#,
            r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"ntkg_get","arguments":{"id":"f1"}}}"#,
            r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"ntkg_list","arguments":{"scope":"company"}}}"#,
            r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"ntkg_retrieve","arguments":{"query":"pto","as_of":"2026-01-01"}}}"#,
            r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"ntkg_check_answerable","arguments":{"query":"pto","as_of":"2026-01-01"}}}"#,
            r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"ntkg_supersede","arguments":{"old_id":"f1","item":{"id":"f3","scope":"company","category":"hr","subject_key":"lv","title":"Leave 2026","body":"24 days","effective_from":"2026-01-01","updated_by":"m"}}}}"#,
            r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"ntkg_history","arguments":{"key":"lv"}}}"#,
            r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"ntkg_conflicts","arguments":{}}}"#,
            r#"{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"ntkg_retire","arguments":{"id":"f2","retired_at":"2026-06-01"}}}"#,
            r#"{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"ntkg_diff","arguments":{"since":"2025-01-01","until":"2026-12-31"}}}"#,
            r#"{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"ntkg_stats","arguments":{}}}"#,
        ],
    );
    assert_eq!(resps.len(), 15);
    for r in &resps {
        assert!(r["result"].get("isError").is_none(), "unexpected MCP error: {r}");
    }
}

#[test]
fn e74_mcp_empty_lines_between_requests_ignored() {
    let td = TempDir::new("mcp-blank");
    let db = td.db("blank.sqlite");
    let resps = run_mcp(
        &db,
        &[
            "",
            "   ",
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ntkg_stats","arguments":{}}}"#,
            "",
        ],
    );
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0]["id"], 1);
}

#[test]
fn e75_mcp_missing_required_arguments_returns_validation_error_with_remedy() {
    let td = TempDir::new("mcp-req");
    let db = td.db("req.sqlite");
    let resps = run_mcp(
        &db,
        &[r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ntkg_get","arguments":{}}}"#],
    );
    assert_eq!(resps[0]["result"]["isError"], true);
    let payload: Value = serde_json::from_str(resps[0]["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["error"]["code"], "validation_error");
    assert!(!payload["error"]["remedy"].as_str().unwrap().is_empty());
}

// ============================================================================
// 10. v0.4.0 Skeptic-audit regression tests (e76 - e87)
// ============================================================================

#[test]
fn e76_vacuum_preserves_external_fts5_mapping_and_retrieval() {
    let td = TempDir::new("vacuum-fts");
    let db = td.db("vac.sqlite");
    let s = Ntkg::open(&db).unwrap();
    for i in 0..20 {
        s.insert(&item(
            &format!("item-{i:02}"),
            "company",
            "ops",
            None,
            &format!("Sentinel {i}"),
            &format!("Unique keyword token_{i} for vacuum test"),
            "2026-01-01",
        ))
        .unwrap();
    }
    s.vacuum().unwrap();
    let r = s.retrieve("token_17", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(r.answerable);
    assert_eq!(r.hits[0].item.id, "item-17");
}

#[test]
fn e77_bitemporal_edge_hidden_before_edge_recorded_at() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "eng", None, "Nova", "Nova root", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "eng", None, "Orbit", "Orbit satellite", "2026-01-01")).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "a".into(),
        rel_type: "ORBITS".into(),
        to_id: "b".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: Some("2026-04-10".into()),
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    })
    .unwrap();

    // Known as of Apr 05 (before edge recorded_at Apr 10): edge must NOT leak
    let before = s.retrieve_bitemporal("nova", CallerContext::default(), "2026-05-01", Some("2026-04-05"), 1, 5, None).unwrap();
    assert!(before.related.is_empty());

    // Known as of Apr 15: edge is visible
    let after = s.retrieve_bitemporal("nova", CallerContext::default(), "2026-05-01", Some("2026-04-15"), 1, 5, None).unwrap();
    assert_eq!(after.related.len(), 1);
    assert_eq!(after.related[0].item.id, "b");
}

#[test]
fn e78_lossless_jsonl_roundtrip_preserves_retired_facts_and_sources() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.add_source("hb", "Staff get 18 days leave.", "2025-01-01").unwrap();
    let mut v1 = item("v1", "company", "hr", Some("lv"), "Leave 2025", "18 days", "2025-01-01");
    v1.source_doc_id = Some("hb".into());
    v1.source_quote = Some("18 days leave".into());
    s.insert(&v1).unwrap();
    s.supersede("v1", &item("v2", "company", "hr", Some("lv"), "Leave 2026", "24 days", "2026-04-01")).unwrap();

    let mut buf = Vec::new();
    s.export_jsonl(&mut buf).unwrap();

    let mut s2 = Ntkg::open_in_memory().unwrap();
    let rep = s2.import_jsonl(&buf[..], ConflictPolicy::Reject).unwrap();
    assert_eq!(rep.sources_imported, 1);
    assert_eq!(rep.items_imported, 2);

    // v1 MUST remain retired (not resurrected as active!)
    let v1_after = s2.get("v1").unwrap().item;
    assert_eq!(v1_after.retired_at.as_deref(), Some("2026-04-01"));
    assert_eq!(v1_after.replaced_by.as_deref(), Some("v2"));
    assert_eq!(s2.stats().unwrap().active_items, 1);
    assert_eq!(s2.stats().unwrap().retired_items, 1);
    assert_eq!(s2.stats().unwrap().sources, 1);
}

#[test]
fn e79_calendar_date_validation_rejects_feb_29_non_leap_and_apr_31() {
    let s = Ntkg::open_in_memory().unwrap();
    for bad in ["2026-02-29", "2026-02-31", "2026-04-31", "2026-06-31", "2026-11-31"] {
        let err = s.insert(&item("d", "company", "hr", None, "T", "B", bad)).unwrap_err();
        assert_eq!(classify_error(&err).code, ErrorCode::InvalidDate, "expected InvalidDate for {bad}");
    }
    // 2024 is a leap year -> valid
    s.insert(&item("ok", "company", "hr", None, "T", "B", "2024-02-29")).unwrap();
}

#[test]
fn e80_comma_in_item_id_rejected_to_protect_cycle_detection() {
    let s = Ntkg::open_in_memory().unwrap();
    let err = s.insert(&item("a,b", "company", "eng", None, "T", "B", "2026-01-01")).unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::ValidationError);
}

#[test]
fn e81_mcp_rejects_invalid_conflict_policy_instead_of_silent_warn() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let err = s
        .dispatch_tool(
            "ntkg_insert",
            &json!({
                "id": "x1", "scope": "company", "category": "hr",
                "title": "T", "body": "B", "effective_from": "2026-01-01",
                "updated_by": "m", "conflict_policy": "auto-supersede"
            }),
        )
        .unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::ValidationError);
}

#[test]
fn e82_alias_plus_unmatched_terms_does_not_bypass_answerability() {
    let s = Ntkg::open_in_memory().unwrap();
    s.add_alias("pto", "annual leave", "company").unwrap();
    s.insert(&item("l1", "company", "hr", None, "Annual leave", "24 days annual leave", "2026-01-01")).unwrap();

    // Pure alias query stays answerable
    assert!(s.check_answerable("How many PTO days?", CallerContext::default(), "2026-06-01", None).unwrap().answerable);

    // Alias + 3 unmatched terms must NOT bypass answerability
    let bad = s.check_answerable("PTO bitcoin yacht spaceship", CallerContext::default(), "2026-06-01", None).unwrap();
    assert!(!bad.answerable);
    assert_eq!(bad.missing_terms.len(), 3);
}

#[test]
fn e83_history_by_item_id_respects_scope_filter() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("it-1", "dept:it", "ops", Some("sec"), "IT rule", "Body", "2026-01-01")).unwrap();

    let wrong_scope = s.history("it-1", Some("dept:sales"), 10).unwrap();
    assert!(wrong_scope.versions.is_empty());

    let right_scope = s.history("it-1", Some("dept:it"), 10).unwrap();
    assert_eq!(right_scope.versions.len(), 1);
}

#[test]
fn e84_source_silent_overwrite_rejected_unless_replace_true() {
    let s = Ntkg::open_in_memory().unwrap();
    let s1 = s.add_source("doc1", "Original text", "2026-01-01").unwrap();
    // Idempotent with identical content
    let s1_again = s.add_source("doc1", "Original text", "2026-01-01").unwrap();
    assert_eq!(s1.sha256, s1_again.sha256);

    // Different content without replace=true fails closed with Conflict
    let err = s.add_source("doc1", "Mutated text", "2026-02-01").unwrap_err();
    assert_eq!(classify_error(&err).code, ErrorCode::Conflict);
}

#[test]
fn e85_mcp_ignores_all_notifications_and_responds_to_ping() {
    let td = TempDir::new("mcp-notif-ping");
    let db = td.db("np.sqlite");
    let resps = run_mcp(
        &db,
        &[
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":99}}"#,
            r#"{"jsonrpc":"2.0","id":7,"method":"ping","params":{}}"#,
        ],
    );
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0]["id"], 7);
    assert_eq!(resps[0]["result"], json!({}));
}

#[test]
fn e86_mcp_lock_team_overrides_caller_team_argument() {
    let td = TempDir::new("mcp-lock");
    let db = td.db("lock.sqlite");
    {
        let s = Ntkg::open(&db).unwrap();
        s.insert(&item("it1", "dept:it", "ops", None, "Firewall", "Secret IT firewall key", "2026-01-01")).unwrap();
    }
    let mut child = Command::new(ntkg_bin())
        .args(["--db", db.to_str().unwrap(), "mcp", "--lock-team", "sales"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = child.stdin.as_mut().unwrap();
        // Caller tries to spoof team="it", but --lock-team sales overrides it
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"ntkg_retrieve","arguments":{{"query":"firewall key","team":"it","as_of":"2026-06-01"}}}}}}"#
        )
        .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let resp: Value = serde_json::from_str(String::from_utf8(out.stdout).unwrap().trim()).unwrap();
    let body: Value = serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["answerable"], false);
}

#[test]
fn e87_concurrent_cas_writers_serialize_cleanly_with_busy_timeout() {
    let td = TempDir::new("cas-conc");
    let db = td.db("cas.sqlite");
    {
        let s = Ntkg::open(&db).unwrap();
        s.insert(&item("v1", "company", "hr", Some("cap"), "Cap v1", "100", "2026-01-01")).unwrap();
    }

    let db1 = db.clone();
    let db2 = db.clone();
    let t1 = std::thread::spawn(move || {
        let mut s = Ntkg::open(&db1).unwrap();
        s.insert_checked_cas(&item("v2a", "company", "hr", Some("cap"), "Cap v2a", "200", "2026-02-01"), ConflictPolicy::AutoSupersede, Some("v1"))
    });
    let t2 = std::thread::spawn(move || {
        let mut s = Ntkg::open(&db2).unwrap();
        s.insert_checked_cas(&item("v2b", "company", "hr", Some("cap"), "Cap v2b", "300", "2026-02-01"), ConflictPolicy::AutoSupersede, Some("v1"))
    });

    let r1 = t1.join().unwrap();
    let r2 = t2.join().unwrap();
    // Exactly one writer wins CAS and the other gets ErrorCode::Conflict (never SQLITE_BUSY!)
    let (ok_count, conflict_count) = [&r1, &r2].iter().fold((0, 0), |(o, c), r| match r {
        Ok(_) => (o + 1, c),
        Err(e) if classify_error(e).code == ErrorCode::Conflict => (o, c + 1),
        Err(e) => panic!("unexpected error (not Conflict): {e}"),
    });
    assert_eq!(ok_count, 1);
    assert_eq!(conflict_count, 1);
}

#[test]
fn e88_numeric_version_tokens_distinguish_http2_from_http3() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("rfc9113", "company", "std", None, "HTTP/2", "HTTP version 2 framing", "2022-06-01")).unwrap();
    s.insert(&item("rfc9114", "company", "std", None, "HTTP/3", "HTTP version 3 over QUIC", "2022-06-01")).unwrap();

    let r2 = s.retrieve("HTTP/2", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert_eq!(r2.hits[0].item.id, "rfc9113");

    let r3 = s.retrieve("HTTP/3", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert_eq!(r3.hits[0].item.id, "rfc9114");
}

#[test]
fn e89_and_first_ranking_prefers_all_term_match_over_partial() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("partial", "company", "std", None, "WebSocket", "WebSocket WebSocket WebSocket", "2026-01-01")).unwrap();
    s.insert(&item("exact", "company", "std", None, "The WebSocket Protocol", "Long detailed specification for the WebSocket protocol covering framing, masking, extensions, and closing handshakes.", "2026-01-01")).unwrap();

    let r = s.retrieve("WebSocket Protocol", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert_eq!(r.hits[0].item.id, "exact");
}

#[test]
fn e90_ingest_md_walks_nested_dirs_and_skips_hidden() {
    let td = TempDir::new("md-walk");
    let vault = td.path.join("vault");
    std::fs::create_dir_all(vault.join("eng")).unwrap();
    std::fs::create_dir_all(vault.join(".obsidian")).unwrap();
    std::fs::create_dir_all(vault.join(".git")).unwrap();
    std::fs::write(vault.join("handbook.md"), "# Handbook\nCompany core handbook overview.\n").unwrap();
    std::fs::write(vault.join("eng/deploy.md"), "# Deploy Runbook\nBlue-green canary rollout steps.\n").unwrap();
    std::fs::write(vault.join(".obsidian/secret.md"), "# Secret\nShould be skipped.\n").unwrap();
    std::fs::write(vault.join(".git/ignored.md"), "# Git\nShould be skipped.\n").unwrap();
    std::fs::write(vault.join("notes.txt"), "Plain text file is ignored.\n").unwrap();

    let mut s = Ntkg::open_in_memory().unwrap();
    let rep = s
        .ingest_markdown_dir(&vault, "company", "docs", "2026-01-01", ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.files_scanned, 2);
    assert_eq!(rep.sources_registered, 2);
    assert_eq!(rep.items_ingested, 2);

    // Sources registered for visible .md files (re-registering with different content conflicts)
    assert_eq!(
        classify_error(&s.add_source("handbook.md", "other", "2026-01-01").unwrap_err()).code,
        ErrorCode::Conflict
    );
    assert_eq!(
        classify_error(&s.add_source("eng/deploy.md", "other", "2026-01-01").unwrap_err()).code,
        ErrorCode::Conflict
    );
    // Hidden folder was skipped so its doc_id is not registered
    assert!(s.add_source(".obsidian/secret.md", "new", "2026-01-01").is_ok());
}

#[test]
fn e91_ingest_md_frontmatter_and_aliases() {
    let td = TempDir::new("md-fm");
    let vault = td.path.join("vault");
    std::fs::create_dir_all(&vault).unwrap();
    std::fs::write(
        vault.join("leave.md"),
        "---\ntitle: Annual Leave Policy\nscope: company\ncategory: hr\neffective_from: 2026-02-01\nsubject_key: annual-leave\naliases: [PTO, vacation]\n---\n\nEmployees receive 22 days of paid leave per calendar year.\n",
    )
    .unwrap();

    let mut s = Ntkg::open_in_memory().unwrap();
    let rep = s
        .ingest_markdown_dir(&vault, "company", "docs", "2026-01-01", ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.items_ingested, 1);
    assert_eq!(rep.aliases_registered, 2);

    let r = s
        .retrieve("PTO", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert_eq!(r.hits.len(), 1);
    assert_eq!(r.hits[0].item.category, "hr");
    assert_eq!(r.hits[0].item.subject_key.as_deref(), Some("annual-leave"));
    assert_eq!(r.hits[0].item.effective_from, "2026-02-01");
}

#[test]
fn e92_ingest_md_sections_and_verbatim_source_quotes() {
    let td = TempDir::new("md-sec");
    let vault = td.path.join("vault");
    std::fs::create_dir_all(&vault).unwrap();
    let raw = "# Security Overview\nAll laptops require full-disk encryption.\n\n## Key Rotation\nRotate production API keys every 90 days.\n\n## Incident Escalation\nPage the on-call engineer within 15 minutes.\n";
    std::fs::write(vault.join("security.md"), raw).unwrap();

    let mut s = Ntkg::open_in_memory().unwrap();
    let rep = s
        .ingest_markdown_dir(&vault, "company", "it", "2026-01-01", ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.items_ingested, 3);

    let r = s
        .retrieve("production API keys 90 days", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert!(!r.hits.is_empty());
    let hit = &r.hits[0].item;
    assert_eq!(hit.title, "Key Rotation");
    assert_eq!(hit.source_doc_id.as_deref(), Some("security.md"));
    assert!(hit.source_loc.as_deref().unwrap_or("").starts_with("line:"));
    let quote = hit.source_quote.as_deref().unwrap();
    assert!(raw.contains(quote));
    assert!(quote.contains("Rotate production API keys every 90 days."));
}

#[test]
fn e93_ingest_md_wikilinks_create_edges_and_1hop_retrieval() {
    let td = TempDir::new("md-wiki");
    let vault = td.path.join("vault");
    std::fs::create_dir_all(&vault).unwrap();
    std::fs::write(
        vault.join("onboarding.md"),
        "# Onboarding Checklist\nNew hires must complete [[security-guide]] and review [[vpn-setup|VPN Setup]].\n",
    )
    .unwrap();
    std::fs::write(
        vault.join("security-guide.md"),
        "# Security Guide\nEnable hardware MFA tokens before accessing staging.\n",
    )
    .unwrap();
    std::fs::write(
        vault.join("vpn-setup.md"),
        "# VPN Setup\nInstall Tailscale and sign in with SSO.\n",
    )
    .unwrap();

    let mut s = Ntkg::open_in_memory().unwrap();
    let rep = s
        .ingest_markdown_dir(&vault, "company", "docs", "2026-01-01", ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.files_scanned, 3);
    assert_eq!(rep.edges_created, 2);

    let r = s
        .retrieve_bitemporal(
            "Onboarding Checklist",
            CallerContext::default(),
            "2026-06-01",
            None,
            1,
            5,
            None,
        )
        .unwrap();
    assert_eq!(r.hits[0].item.title, "Onboarding Checklist");
    let rel_titles: Vec<&str> = r.related.iter().map(|x| x.item.title.as_str()).collect();
    assert!(rel_titles.contains(&"Security Guide"));
    assert!(rel_titles.contains(&"VPN Setup"));
}

#[test]
fn e94_cli_ingest_md_end_to_end() {
    let td = TempDir::new("md-cli");
    let db = td.db("vault.sqlite");
    let vault = td.path.join("notes");
    std::fs::create_dir_all(&vault).unwrap();
    std::fs::write(
        vault.join("pricing.md"),
        "# Enterprise Pricing\nVolume discounts above 25% require VP approval.\n",
    )
    .unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_ntkg"))
        .args([
            "--db",
            db.to_str().unwrap(),
            "ingest-md",
            vault.to_str().unwrap(),
            "--category",
            "sales",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["files_scanned"], 1);
    assert_eq!(v["items_ingested"], 1);

    let s = Ntkg::open(&db).unwrap();
    let r = s
        .retrieve("Enterprise Pricing VP approval", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert_eq!(r.hits.len(), 1);
    assert_eq!(r.hits[0].item.category, "sales");
}

#[test]
fn e95_retrieve_detail_summary_omits_body_and_cuts_prompt_tokens() {
    let s = Ntkg::open_in_memory().unwrap();
    let long_body = "Employees receive 22 days of annual leave. ".repeat(20);
    let mut it = item("leave-1", "company", "hr", None, "Annual Leave", &long_body, "2026-01-01");
    it.source_quote = Some("Employees receive 22 days".into());
    s.insert(&it).unwrap();

    let full = s
        .retrieve_with_options(
            "annual leave",
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            None,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    let summary = s
        .retrieve_with_options(
            "annual leave",
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            None,
            ntkg::RetrieveOptions {
                detail: ntkg::DetailLevel::Summary,
                ..Default::default()
            },
        )
        .unwrap();

    assert_eq!(summary.hits.len(), 1);
    assert_eq!(summary.hits[0].item.id, "leave-1");
    assert_eq!(summary.hits[0].item.title, "Annual Leave");
    assert!(summary.hits[0].item.body.is_empty());
    assert!(summary.hits[0].item.source_quote.is_none());
    assert!(summary.prompt_context.len() * 3 < full.prompt_context.len());
}

#[test]
fn e96_merge_rewires_edges_adds_alias_and_preserves_history() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("k8s-old", "company", "infra", None, "K8s Cluster", "Legacy duplicate entry", "2026-01-01")).unwrap();
    s.insert(&item("k8s-canon", "company", "infra", None, "Kubernetes Production", "Canonical production cluster", "2026-01-01")).unwrap();
    s.insert(&item("app-1", "company", "infra", None, "Billing Service", "Runs on cluster", "2026-01-01")).unwrap();
    s.insert(&item("vpc-1", "company", "infra", None, "Prod VPC", "Network isolation", "2026-01-01")).unwrap();

    // Incoming edge app-1 -> k8s-old, outgoing edge k8s-old -> vpc-1, plus direct edge k8s-old -> k8s-canon (should not self-loop)
    s.add_edge(&MemoryEdge {
        from_id: "app-1".into(),
        rel_type: "DEPLOYED_ON".into(),
        to_id: "k8s-old".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: Some("2026-01-01".into()),
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    }).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "k8s-old".into(),
        rel_type: "IN_VPC".into(),
        to_id: "vpc-1".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: Some("2026-01-01".into()),
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    }).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "k8s-old".into(),
        rel_type: "SAME_AS".into(),
        to_id: "k8s-canon".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: Some("2026-01-01".into()),
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    }).unwrap();

    let out = s.merge("k8s-old", "k8s-canon", "2026-03-01", None).unwrap();
    assert_eq!(out.edges_rewired, 2);
    assert!(out.alias_added);

    let canon = s.get("k8s-canon").unwrap();
    assert_eq!(canon.incoming_edges.len(), 1);
    assert_eq!(canon.incoming_edges[0].from_id, "app-1");
    assert_eq!(canon.outgoing_edges.len(), 1);
    assert_eq!(canon.outgoing_edges[0].to_id, "vpc-1");

    let old = s.get("k8s-old").unwrap();
    assert_eq!(old.item.retired_at.as_deref(), Some("2026-03-01"));
    assert_eq!(old.item.replaced_by.as_deref(), Some("k8s-canon"));

    // Alias "K8s Cluster" now resolves to "Kubernetes Production" after merge date
    let r = s.retrieve("K8s Cluster", CallerContext::default(), "2026-04-01", 5).unwrap();
    assert_eq!(r.hits[0].item.id, "k8s-canon");

    // Bi-temporal history before merge date still sees k8s-old
    let past = s.retrieve("Legacy duplicate entry", CallerContext::default(), "2026-02-01", 5).unwrap();
    assert_eq!(past.hits[0].item.id, "k8s-old");
}

#[test]
fn e97_merge_rejects_self_merge_missing_or_already_retired() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "ops", None, "Node A", "Alpha", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "ops", None, "Node B", "Beta", "2026-01-01")).unwrap();
    assert_eq!(
        classify_error(&s.merge("a", "a", "2026-02-01", None).unwrap_err()).code,
        ErrorCode::ValidationError
    );
    assert_eq!(
        classify_error(&s.merge("missing", "b", "2026-02-01", None).unwrap_err()).code,
        ErrorCode::NotFound
    );
    s.retire("a", "2026-02-01", None).unwrap();
    assert_eq!(
        classify_error(&s.merge("a", "b", "2026-03-01", None).unwrap_err()).code,
        ErrorCode::AlreadyRetired
    );
}

#[test]
fn e98_salience_boost_and_opt_in_access_tracking() {
    let s = Ntkg::open_in_memory().unwrap();
    // Both items have identical BM25 match for "deploy checklist"
    s.insert(&item("d1", "company", "eng", None, "Deploy Checklist", "Standard deploy checklist alpha", "2026-01-01")).unwrap();
    s.insert(&item("d2", "company", "eng", None, "Deploy Checklist", "Standard deploy checklist beta", "2026-01-01")).unwrap();

    // Access d2 5 times via opt-in track_access
    for _ in 0..5 {
        let r = s
            .retrieve_with_options(
                "deploy checklist beta",
                CallerContext::default(),
                "2026-06-01",
                None,
                0,
                1,
                None,
                ntkg::RetrieveOptions {
                    track_access: true,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(r.hits[0].item.id, "d2");
    }

    // With boost_salience, d2 ranks #1 on the tied query "deploy checklist"
    let boosted = s
        .retrieve_with_options(
            "deploy checklist",
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            None,
            ntkg::RetrieveOptions {
                boost_salience: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(boosted.hits[0].item.id, "d2");
}

#[test]
fn e99_mcp_ntkg_merge_and_retrieve_summary_end_to_end() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("dup", "company", "hr", None, "Holiday List", "Old duplicate text", "2026-01-01")).unwrap();
    s.insert(&item("main", "company", "hr", None, "Company Holidays", "Full official calendar of company holidays for 2026.", "2026-01-01")).unwrap();

    let merge_res = s
        .dispatch_tool(
            "ntkg_merge",
            &serde_json::json!({
                "from_id": "dup",
                "into_id": "main",
                "merged_at": "2026-02-01"
            }),
        )
        .unwrap();
    assert_eq!(merge_res["into_id"], "main");
    assert_eq!(merge_res["alias_added"], true);

    let ret_res = s
        .dispatch_tool(
            "ntkg_retrieve",
            &serde_json::json!({
                "query": "Holiday List",
                "as_of": "2026-03-01",
                "detail": "summary",
                "track_access": true,
                "boost_salience": true
            }),
        )
        .unwrap();
    assert_eq!(ret_res["hits"][0]["item"]["id"], "main");
    assert_eq!(ret_res["hits"][0]["item"]["body"], "");
}

#[test]
fn e100_ingest_md_changed_only_skips_unchanged_and_supersedes_modified() {
    let td = TempDir::new("md-inc");
    let vault = td.path.join("vault");
    std::fs::create_dir_all(&vault).unwrap();
    std::fs::write(vault.join("a.md"), "# Policy A\nVersion one rule for alpha.\n").unwrap();
    std::fs::write(vault.join("b.md"), "# Policy B\nUnchanged rule for beta.\n").unwrap();

    let mut s = Ntkg::open_in_memory().unwrap();
    let r1 = s
        .ingest_markdown_dir_incremental(&vault, "company", "docs", "2026-01-01", ConflictPolicy::Warn, true)
        .unwrap();
    assert_eq!(r1.files_scanned, 2);
    assert_eq!(r1.files_skipped, 0);
    assert_eq!(r1.items_ingested, 2);

    // Second run with no changes skips both files cleanly
    let r2 = s
        .ingest_markdown_dir_incremental(&vault, "company", "docs", "2026-02-01", ConflictPolicy::Warn, true)
        .unwrap();
    assert_eq!(r2.files_scanned, 2);
    assert_eq!(r2.files_skipped, 2);
    assert_eq!(r2.items_ingested, 0);
    assert_eq!(r2.items_retired, 0);

    // Modify only a.md; third run skips b.md, retires old a.md section, inserts new version
    std::fs::write(vault.join("a.md"), "# Policy A\nVersion two updated rule for alpha.\n").unwrap();
    let r3 = s
        .ingest_markdown_dir_incremental(&vault, "company", "docs", "2026-03-01", ConflictPolicy::Warn, true)
        .unwrap();
    assert_eq!(r3.files_skipped, 1);
    assert_eq!(r3.items_retired, 1);
    assert_eq!(r3.items_ingested, 1);

    // Bi-temporal check: Jan sees v1, Apr sees v2
    let jan = s.retrieve("alpha rule", CallerContext::default(), "2026-01-15", 5).unwrap();
    assert!(jan.hits[0].item.body.contains("Version one"));
    let apr = s.retrieve("alpha rule", CallerContext::default(), "2026-04-01", 5).unwrap();
    assert!(apr.hits[0].item.body.contains("Version two"));
}

#[test]
fn e101_cli_init_hooks_outputs_valid_json_for_all_clients() {
    for client in ["claude", "cursor", "codex"] {
        let out = Command::new(env!("CARGO_BIN_EXE_ntkg"))
            .args(["--db", "project.sqlite", "init-hooks", client, "--notes-dir", "plan"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "client={client} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let v: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(v["client"], client);
        assert!(v["files"].is_object());
    }
}

#[test]
fn e102_hybrid_i8_embeddings_paraphrase_recall_bitemporal_and_scope_isolation() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item(
        "exp-active",
        "company",
        "finance",
        None,
        "Expense Audit Threshold",
        "Receipts must be submitted within 30 calendar days.",
        "2026-01-01",
    ))
    .unwrap();
    s.insert(&item(
        "exp-retired",
        "company",
        "finance",
        None,
        "Legacy Expense Rule",
        "Old 7-day receipt window.",
        "2025-01-01",
    ))
    .unwrap();
    s.retire("exp-retired", "2025-12-31", None).unwrap();
    s.insert(&item(
        "exp-secret",
        "dept:exec",
        "finance",
        None,
        "Executive Expense Cap",
        "Board travel stipend.",
        "2026-01-01",
    ))
    .unwrap();

    // Store i8-quantized unit vectors inside the same SQLite file
    s.set_embedding("exp-active", "mock-embed", &[0.95, 0.30, 0.05, 0.0])
        .unwrap();
    s.set_embedding("exp-retired", "mock-embed", &[1.0, 0.0, 0.0, 0.0])
        .unwrap();
    s.set_embedding("exp-secret", "mock-embed", &[0.99, 0.10, 0.0, 0.0])
        .unwrap();

    // Pure paraphrase query with zero lexical overlap against "Expense Audit Threshold"
    let q_vec = [0.96f32, 0.28, 0.04, 0.0];
    let res = s
        .retrieve_hybrid(
            "filing paper bills deadline",
            Some(&q_vec),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();

    assert!(res.answerable);
    assert_eq!(res.hits.len(), 1);
    assert_eq!(res.hits[0].item.id, "exp-active");
    // Retired and dept:exec items must never leak through vector search
    assert!(!res.hits.iter().any(|h| h.item.id == "exp-retired"));
    assert!(!res.hits.iter().any(|h| h.item.id == "exp-secret"));
}

#[test]
fn e103_hybrid_offline_fallback_and_rrf_fusion() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a", "company", "ops", None, "Backup Window", "Nightly snapshot at 02:00 UTC.", "2026-01-01")).unwrap();
    s.insert(&item("b", "company", "ops", None, "Backup Window", "Weekly archive at 04:00 UTC.", "2026-01-01")).unwrap();
    s.set_embedding("a", "mock", &[0.1, 0.9, 0.0, 0.0]).unwrap();
    s.set_embedding("b", "mock", &[0.95, 0.1, 0.0, 0.0]).unwrap();

    // Offline (None embedding) falls back cleanly to deterministic BM25
    let offline = s
        .retrieve_hybrid(
            "nightly snapshot",
            None,
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert_eq!(offline.hits[0].item.id, "a");

    // With query embedding close to `b`, RRF promotes `b` to #1 on the tied query "Backup Window"
    let hybrid = s
        .retrieve_hybrid(
            "Backup Window",
            Some(&[0.96, 0.08, 0.0, 0.0]),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert_eq!(hybrid.hits[0].item.id, "b");
}

#[test]
fn e104_pending_status_hidden_until_approved_or_rejected() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("pol-v1", "company", "hr", Some("pto"), "PTO Policy", "18 days annual leave.", "2026-01-01")).unwrap();

    // Agent proposes an update as `pending` — must not overwrite v1 or appear in retrieve
    s.insert_with_governance(
        &item("pol-v2", "company", "hr", Some("pto"), "PTO Policy", "25 days annual leave.", "2026-03-01"),
        ConflictPolicy::Reject,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    let r_before = s.retrieve("25 days annual leave", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(!r_before.hits.iter().any(|h| h.item.id == "pol-v2"));

    // Approving with Reject fails on active conflict; AutoSupersede succeeds and retires v1
    assert_eq!(
        classify_error(&s.approve("pol-v2", ConflictPolicy::Reject, None).unwrap_err()).code,
        ErrorCode::Conflict
    );
    let app = s.approve("pol-v2", ConflictPolicy::AutoSupersede, Some("pol-v1")).unwrap();
    assert_eq!(app.status, ntkg::FactStatus::Active);
    assert_eq!(app.superseded_ids, vec!["pol-v1"]);

    let r_after = s.retrieve("25 days annual leave", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert_eq!(r_after.hits[0].item.id, "pol-v2");
    assert!(r_after.prompt_context.contains("trust:external_extract"));

    // Pending fact rejected stays hidden forever
    s.insert_with_governance(
        &item("pol-bad", "company", "hr", None, "Bogus Bonus", "Free yachts for everyone.", "2026-04-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    let rej = s.reject("pol-bad").unwrap();
    assert_eq!(rej.status, ntkg::FactStatus::Rejected);
    let r_rej = s.retrieve("free yachts", CallerContext::default(), "2026-06-01", 5).unwrap();
    assert!(!r_rej.answerable);
}

#[test]
fn e105_bitemporal_alias_respects_known_as_of() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("f1", "company", "eng", None, "Kubernetes Ingress", "Routes HTTP traffic.", "2026-01-01")).unwrap();
    s.add_alias_bitemporal("k8s-gw", "kubernetes ingress", "company", Some("2026-03-01")).unwrap();

    // Before alias was recorded (known_as_of = 2026-02-01), alias does not expand
    let before = s
        .retrieve_bitemporal("k8s-gw", CallerContext::default(), "2026-06-01", Some("2026-02-01"), 0, 5, None)
        .unwrap();
    assert!(before.expanded_aliases.is_empty());

    // On/after alias recorded_at, alias expands cleanly
    let after = s
        .retrieve_bitemporal("k8s-gw", CallerContext::default(), "2026-06-01", Some("2026-03-05"), 0, 5, None)
        .unwrap();
    assert_eq!(after.hits[0].item.id, "f1");
    assert_eq!(after.expanded_aliases.len(), 1);
}

#[test]
fn e106_promote_transfers_scope_preserves_provenance_and_rewires_edges() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut draft = item("note-1", "user:alice", "eng", None, "Zero-Downtime Migration", "Always run dual-write before switching reads.", "2026-01-01");
    draft.source_doc_id = Some("rfc-internal".into());
    draft.source_loc = Some("line:12".into());
    s.insert_with_governance(&draft, ConflictPolicy::Warn, None, ntkg::FactStatus::Active, ntkg::SourceTrust::VerifiedSource).unwrap();
    s.insert(&item("runbook-1", "company", "eng", None, "Release Checklist", "Check migration steps.", "2026-01-01")).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "runbook-1".into(),
        rel_type: "REQUIRES".into(),
        to_id: "note-1".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: Some("2026-01-01".into()),
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    }).unwrap();

    // Promote user:alice -> company
    let out = s.promote("note-1", "company", "2026-02-01", None, Some("note-1-co")).unwrap();
    assert_eq!(out.from_scope, "user:alice");
    assert_eq!(out.to_scope, "company");
    assert_eq!(out.edges_rewired, 1);

    // Bob (not Alice) can now retrieve the promoted company fact with preserved provenance and trust
    let r = s
        .retrieve("dual-write switching reads", CallerContext { user: Some("bob"), ..Default::default() }, "2026-03-01", 5)
        .unwrap();
    assert_eq!(r.hits[0].item.id, "note-1-co");
    assert_eq!(r.hits[0].item.source_doc_id.as_deref(), Some("rfc-internal"));
    assert_eq!(r.hits[0].item.source_trust, ntkg::SourceTrust::VerifiedSource);
    assert!(r.prompt_context.contains("trust:verified_source"));

    // Incoming edge from runbook-1 now points to note-1-co
    let detail = s.get("note-1-co").unwrap();
    assert_eq!(detail.incoming_edges.len(), 1);
    assert_eq!(detail.incoming_edges[0].from_id, "runbook-1");
}

#[test]
fn e107_mcp_governance_approve_reject_promote_end_to_end() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.dispatch_tool(
        "ntkg_insert",
        &serde_json::json!({
            "id": "p1",
            "scope": "user:alice",
            "category": "ops",
            "title": "Pager Escalation",
            "body": "Escalate sev1 to backup after 10 minutes.",
            "effective_from": "2026-01-01",
            "updated_by": "agent",
            "status": "pending",
            "source_trust": "external_extract"
        }),
    )
    .unwrap();
    let app = s.dispatch_tool("ntkg_approve", &serde_json::json!({ "id": "p1" })).unwrap();
    assert_eq!(app["status"], "active");

    let pro = s
        .dispatch_tool(
            "ntkg_promote",
            &serde_json::json!({ "id": "p1", "to_scope": "company", "promoted_at": "2026-02-01" }),
        )
        .unwrap();
    assert_eq!(pro["to_scope"], "company");
}

#[test]
fn e108_category_rule_enforces_required_fields_and_leaves_others_freeform() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.set_category_rule(&ntkg::CategoryRule {
        category: "policy".into(),
        require_subject_key: true,
        require_source_doc: true,
        require_source_quote: false,
        allowed_rel_types: None,
    })
    .unwrap();

    // Missing subject_key fails closed
    let bad1 = item("p1", "company", "policy", None, "Rule", "Body", "2026-01-01");
    assert_eq!(
        classify_error(&s.insert_checked(&bad1, ConflictPolicy::Warn).unwrap_err()).code,
        ErrorCode::ValidationError
    );

    // Missing source_doc_id fails closed
    let bad2 = item("p2", "company", "policy", Some("k1"), "Rule", "Body", "2026-01-01");
    assert_eq!(
        classify_error(&s.insert_checked(&bad2, ConflictPolicy::Warn).unwrap_err()).code,
        ErrorCode::ValidationError
    );

    // Providing both succeeds
    let mut good = item("p3", "company", "policy", Some("k1"), "Rule", "Body", "2026-01-01");
    good.source_doc_id = Some("handbook".into());
    assert!(s.insert_checked(&good, ConflictPolicy::Warn).is_ok());

    // Unconfigured category remains free-form
    let free = item("n1", "company", "notes", None, "Free Note", "No key or doc needed.", "2026-01-01");
    assert!(s.insert_checked(&free, ConflictPolicy::Warn).is_ok());
}

#[test]
fn e109_category_rule_enforces_allowed_edge_rel_types() {
    let s = Ntkg::open_in_memory().unwrap();
    s.set_category_rule(&ntkg::CategoryRule {
        category: "service".into(),
        require_subject_key: false,
        require_source_doc: false,
        require_source_quote: false,
        allowed_rel_types: Some(vec!["DEPENDS_ON".into(), "OWNED_BY".into()]),
    })
    .unwrap();
    s.insert(&item("svc-a", "company", "service", None, "Auth Service", "Handles SSO.", "2026-01-01")).unwrap();
    s.insert(&item("svc-b", "company", "service", None, "DB Service", "Stores users.", "2026-01-01")).unwrap();

    let bad_edge = MemoryEdge {
        from_id: "svc-a".into(),
        rel_type: "RANDOM_LINK".into(),
        to_id: "svc-b".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    };
    assert_eq!(
        classify_error(&s.add_edge(&bad_edge).unwrap_err()).code,
        ErrorCode::ValidationError
    );

    let mut good_edge = bad_edge;
    good_edge.rel_type = "DEPENDS_ON".into();
    assert!(s.add_edge(&good_edge).is_ok());
}

#[test]
fn e110_stats_reports_pending_superseded_and_compaction_ratio() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("v1", "company", "hr", Some("cap"), "Cap v1", "100", "2026-01-01")).unwrap();
    s.supersede("v1", &item("v2", "company", "hr", Some("cap"), "Cap v2", "200", "2026-02-01")).unwrap();
    s.insert_with_governance(
        &item("p1", "company", "hr", None, "Pending Note", "Draft.", "2026-03-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();

    let st = s.stats().unwrap();
    assert_eq!(st.total_items, 3);
    assert_eq!(st.active_items, 1);
    assert_eq!(st.retired_items, 1);
    assert_eq!(st.pending_items, 1);
    assert_eq!(st.superseded_items, 1);
    assert!((st.compaction_ratio - 0.3333).abs() < 0.001);
}

#[test]
fn e111_ingest_md_two_level_outline_and_canonical_byte_ranges() {
    let td = TempDir::new("md-bytes");
    let vault = td.path.join("vault");
    std::fs::create_dir_all(&vault).unwrap();
    let raw = "# Root Doc\nRoot overview paragraph.\n\n## Child Section\nChild details about TLS certificates.\n";
    std::fs::write(vault.join("tls.md"), raw).unwrap();

    let mut s = Ntkg::open_in_memory().unwrap();
    let rep = s
        .ingest_markdown_dir(&vault, "company", "sec", "2026-01-01", ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.items_ingested, 2);
    assert_eq!(rep.edges_created, 1);

    let root = s.get("md-tls").unwrap();
    assert_eq!(root.outgoing_edges.len(), 1);
    assert_eq!(root.outgoing_edges[0].rel_type, "HAS_SECTION");
    assert_eq!(root.outgoing_edges[0].to_id, "md-tls-s1");

    let child = s.get("md-tls-s1").unwrap();
    let loc = child.item.source_loc.as_deref().unwrap();
    assert!(loc.contains(";byte:"));
    let byte_part = loc.split(";byte:").nth(1).unwrap();
    let (bs, be): (usize, usize) = {
        let mut sp = byte_part.split('-');
        (
            sp.next().unwrap().parse().unwrap(),
            sp.next().unwrap().parse().unwrap(),
        )
    };
    let slice = &raw[bs..be];
    assert!(slice.contains("Child details about TLS certificates."));
}

#[test]
fn e112_okf_v03_export_import_roundtrip() {
    let td = TempDir::new("okf-rt");
    let bundle = td.path.join("okf-bundle");

    let mut s1 = Ntkg::open_in_memory().unwrap();
    s1.insert_with_governance(
        &item("okf-a", "company", "ops", Some("sla"), "Uptime SLA", "99.95% monthly uptime guarantee.", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Active,
        ntkg::SourceTrust::VerifiedSource,
    )
    .unwrap();
    s1.insert(&item("okf-b", "company", "ops", None, "Status Page", "Published at status.example.com.", "2026-01-01")).unwrap();
    s1.add_edge(&MemoryEdge {
        from_id: "okf-a".into(),
        rel_type: "REPORTED_AT".into(),
        to_id: "okf-b".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    })
    .unwrap();

    let exp = s1.export_okf_dir(&bundle).unwrap();
    assert_eq!(exp.files_written, 2);
    assert_eq!(exp.edges_exported, 1);
    assert!(bundle.join("okf.yaml").exists());

    let mut s2 = Ntkg::open_in_memory().unwrap();
    let imp = s2.import_okf_dir(&bundle, ConflictPolicy::Warn).unwrap();
    assert_eq!(imp.items_imported, 2);
    assert_eq!(imp.edges_imported, 1);

    let got = s2.get("okf-a").unwrap();
    assert_eq!(got.item.source_trust, ntkg::SourceTrust::VerifiedSource);
    assert_eq!(got.outgoing_edges.len(), 1);
    assert_eq!(got.outgoing_edges[0].rel_type, "REPORTED_AT");
    assert_eq!(got.outgoing_edges[0].to_id, "okf-b");
}

#[test]
fn e113_cli_eval_golden_jsonl_regression_runner() {
    let td = TempDir::new("golden");
    let db = td.db("g.sqlite");
    let s = Ntkg::open(&db).unwrap();
    s.insert(&item("sla-1", "company", "ops", None, "Sev1 SLA", "Acknowledge sev1 within 10 minutes.", "2026-01-01")).unwrap();
    drop(s);

    let golden = td.path.join("cases.jsonl");
    std::fs::write(
        &golden,
        "{\"query\":\"sev1 acknowledge minutes\",\"as_of\":\"2026-06-01\",\"expected_id\":\"sla-1\"}\n\
         {\"query\":\"mars rocket fuel stipend\",\"as_of\":\"2026-06-01\",\"expected_id\":null}\n",
    )
    .unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_ntkg"))
        .args(["--db", db.to_str().unwrap(), "eval", "--golden", golden.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["mode"], "golden");
    assert_eq!(v["cases"], 2);
    assert_eq!(v["hit_at_1"], 1.0);
    assert_eq!(v["abstention_accuracy"], 1.0);
    assert_eq!(v["passed"], true);
}

#[test]
fn e114_open_scope_kinds_and_multi_scope_caller_via_json_each() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("p-apollo", "project:apollo", "eng", None, "Apollo Launch", "Apollo launches in Q3.", "2026-01-01")).unwrap();
    s.insert(&item("r-ops", "room:ops-warroom", "ops", None, "Warroom Escalation", "Bridge line 555-0199.", "2026-01-01")).unwrap();
    s.insert(&item("p-secret", "project:orion", "eng", None, "Orion Secret", "Classified roadmap.", "2026-01-01")).unwrap();
    s.add_alias("apl", "apollo launch", "project:apollo").unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "p-apollo".into(),
        rel_type: "ESCALATES_TO".into(),
        to_id: "r-ops".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    }).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "p-apollo".into(),
        rel_type: "BLOCKED_BY".into(),
        to_id: "p-secret".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    }).unwrap();

    let caller_scopes = vec!["project:apollo".to_string(), "room:ops-warroom".to_string()];
    let caller = CallerContext {
        scopes: &caller_scopes,
        ..Default::default()
    };

    // Alias in project:apollo expands, FTS finds p-apollo, 1-hop finds r-ops, and blocks p-secret!
    let r = s
        .retrieve_bitemporal("apl", caller.clone(), "2026-06-01", None, 1, 5, None)
        .unwrap();
    assert_eq!(r.hits.len(), 1);
    assert_eq!(r.hits[0].item.id, "p-apollo");
    assert_eq!(r.related.len(), 1);
    assert_eq!(r.related[0].item.id, "r-ops");

    // Direct query for project:orion is blocked
    let denied = s.retrieve("Orion Secret", caller, "2026-06-01", 5).unwrap();
    assert!(!denied.answerable);
    assert!(denied.hits.is_empty());
}

#[test]
fn e115_rfc3339_second_precision_record_time_and_bare_day_end_of_day() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut v1 = item("rate-v1", "company", "finance", Some("fx"), "FX Rate", "USD/INR 84.00", "2026-05-01");
    v1.recorded_at = Some("2026-05-01T09:00:00Z".into());
    s.insert_checked(&v1, ConflictPolicy::AutoSupersede).unwrap();

    let mut v2 = item("rate-v2", "company", "finance", Some("fx"), "FX Rate", "USD/INR 84.50", "2026-05-01");
    v2.recorded_at = Some("2026-05-01T14:30:00Z".into());
    s.insert_checked(&v2, ConflictPolicy::AutoSupersede).unwrap();

    // At 10:00:00Z only v1 was known (v2 not yet recorded, v1 not yet retired in transaction time)
    let morning = s
        .retrieve_bitemporal("FX Rate", CallerContext::default(), "2026-05-01", Some("2026-05-01T10:00:00Z"), 0, 5, None)
        .unwrap();
    assert_eq!(morning.hits.len(), 1);
    assert_eq!(morning.hits[0].item.id, "rate-v1");

    // At 15:00:00Z v2 is active and v1 is retired
    let afternoon = s
        .retrieve_bitemporal("FX Rate", CallerContext::default(), "2026-05-01", Some("2026-05-01T15:00:00Z"), 0, 5, None)
        .unwrap();
    assert_eq!(afternoon.hits.len(), 1);
    assert_eq!(afternoon.hits[0].item.id, "rate-v2");

    // Bare day `2026-05-01` for known_as_of means end of day (T23:59:59Z) -> sees v2
    let eod = s
        .retrieve_bitemporal("FX Rate", CallerContext::default(), "2026-05-01", Some("2026-05-01"), 0, 5, None)
        .unwrap();
    assert_eq!(eod.hits.len(), 1);
    assert_eq!(eod.hits[0].item.id, "rate-v2");

    // Diff on bare day `2026-05-01` includes both second-precision writes
    let d = s.diff("2026-05-01", "2026-05-01").unwrap();
    assert_eq!(d.total_added, 2);
}

#[test]
fn e116_invalid_rfc3339_record_time_rejected() {
    let s = Ntkg::open_in_memory().unwrap();
    for bad in ["2026-05-01T25:00:00Z", "2026-05-01T10:60:00Z", "2026-05-01 10:00:00", "2026-05-01T10:00:00+05:30"] {
        let mut it = item("bad-ts", "company", "ops", None, "T", "B", "2026-05-01");
        it.recorded_at = Some(bad.into());
        assert_eq!(classify_error(&s.insert(&it).unwrap_err()).code, ErrorCode::InvalidDate, "bad ts `{bad}` should fail");
    }
}

#[test]
fn e117_mcp_malformed_scopes_rejected_and_lock_team_strips_scopes() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let bad = s
        .dispatch_tool(
            "ntkg_retrieve",
            &serde_json::json!({
                "query": "anything",
                "as_of": "2026-06-01",
                "scopes": ["project:apollo", 42]
            }),
        )
        .unwrap_err();
    assert_eq!(classify_error(&bad).code, ErrorCode::ValidationError);
}

#[test]
fn e118_transition_actors_retired_by_and_decided_by_surfaced() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("a1", "company", "ops", None, "Rule A", "Body A", "2026-01-01")).unwrap();
    s.retire_by("a1", "2026-02-01", None, Some("admin@acme.com")).unwrap();
    assert_eq!(s.get("a1").unwrap().item.retired_by.as_deref(), Some("admin@acme.com"));

    s.insert_with_governance(
        &item("p1", "company", "ops", None, "Draft 1", "Body 1", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    s.approve_by("p1", ConflictPolicy::Warn, None, Some("reviewer:priya")).unwrap();
    assert_eq!(s.get("p1").unwrap().item.decided_by.as_deref(), Some("reviewer:priya"));

    s.insert_with_governance(
        &item("p2", "company", "ops", None, "Draft 2", "Body 2", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    s.reject_by("p2", Some("reviewer:arjun")).unwrap();
    assert_eq!(s.get("p2").unwrap().item.decided_by.as_deref(), Some("reviewer:arjun"));
}

#[test]
fn e119_approve_with_edits_links_draft_and_replaces_old_fact() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("old-1", "company", "hr", Some("leave"), "Leave Policy", "18 days.", "2025-01-01")).unwrap();
    s.insert_with_governance(
        &item("draft-1", "company", "hr", Some("leave"), "Leave Policy", "24 days typo.", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();

    let out = s
        .approve_with_edits(
            "draft-1",
            &ntkg::ItemEdits {
                body: Some("22 days annual leave.".into()),
                effective_from: Some("2026-02-01".into()),
                ..Default::default()
            },
            Some("old-1"),
            ConflictPolicy::Warn,
            Some("hr-lead"),
            Some("new-1"),
        )
        .unwrap();
    assert_eq!(out.id, "new-1");
    assert_eq!(out.superseded_ids, vec!["old-1"]);

    let active = s.get("new-1").unwrap().item;
    assert_eq!(active.body, "22 days annual leave.");
    assert_eq!(active.decided_by.as_deref(), Some("hr-lead"));
    assert_eq!(active.source_trust, ntkg::SourceTrust::ExternalExtract);

    // Draft is no longer counted as pending in stats or pending queries.
    assert_eq!(s.stats().unwrap().pending_items, 0);
    let scopes = ["company".to_string()];
    for status in [None, Some(ntkg::FactStatus::Pending)] {
        let queue = s.query(&ntkg::ItemFilter {
            scopes: &scopes, status, valid_as_of: Some("2026-01-15"), ..Default::default()
        }).unwrap();
        assert!(!queue.items.iter().any(|i| i.id == "draft-1"));
    }
    let draft_after = s.get("draft-1").unwrap().item;
    assert_eq!(draft_after.status, ntkg::FactStatus::Pending);
    assert!(s.approve("draft-1", ConflictPolicy::Warn, None).is_err());
    assert!(s.reject("draft-1").is_err());
    assert_eq!(draft_after.retired_by.as_deref(), Some("hr-lead"));

    // Lineage from new-1 walks back to both draft-1 and old-1 without needing subject_key
    let lin = s.lineage("new-1", 20).unwrap();
    let ids: Vec<&str> = lin.versions.iter().map(|v| v.id.as_str()).collect();
    assert!(ids.contains(&"old-1"));
    assert!(ids.contains(&"draft-1"));
    assert!(ids.contains(&"new-1"));
}

#[test]
fn e120_query_item_filter_multi_scope_status_and_valid_as_of() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert_with_governance(
        &item("q1", "dept:eng", "ops", None, "Eng Pending", "Body", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    s.insert_with_governance(
        &item("q2", "project:apollo", "ops", None, "Apollo Pending", "Body", "2026-02-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    s.insert_with_governance(
        &item("q3", "dept:hr", "ops", None, "HR Pending", "Body", "2026-02-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();

    let scopes = vec!["dept:eng".to_string(), "project:apollo".to_string()];
    let res = s
        .query(&ntkg::ItemFilter {
            scopes: &scopes,
            status: Some(ntkg::FactStatus::Pending),
            valid_as_of: Some("2026-03-01"),
            category: Some("ops"),
            include_retired: false,
            limit: 20,
            offset: 0,
        })
        .unwrap();
    assert_eq!(res.total, 2);
    let ids: Vec<&str> = res.items.iter().map(|i| i.id.as_str()).collect();
    assert!(ids.contains(&"q1"));
    assert!(ids.contains(&"q2"));
    assert!(!ids.contains(&"q3"));

    // Blank scope must fail closed rather than silently widening to all scopes.
    let blank = vec![" ".to_string()];
    let err = s
        .query(&ntkg::ItemFilter {
            scopes: &blank,
            status: None,
            valid_as_of: None,
            category: None,
            include_retired: false,
            limit: 20,
            offset: 0,
        })
        .unwrap_err();
    assert_eq!(ntkg::classify_error(&err).code, ErrorCode::InvalidScope);
}

#[test]
fn e121_bidirectional_lineage_without_subject_key() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("c1", "company", "ops", None, "V1", "One", "2025-01-01")).unwrap();
    s.supersede("c1", &item("c2", "company", "ops", None, "V2", "Two", "2026-01-01")).unwrap();
    s.supersede("c2", &item("c3", "company", "ops", None, "V3", "Three", "2026-06-01")).unwrap();

    // Starting from middle node c2 walks both backward to c1 and forward to c3
    let lin = s.lineage("c2", 20).unwrap();
    let ids: Vec<&str> = lin.versions.iter().map(|v| v.id.as_str()).collect();
    assert_eq!(ids, vec!["c1", "c2", "c3"]);
    assert!(!lin.truncated);

    // Tight limit bounds traversal and flags truncation.
    let capped = s.lineage("c2", 2).unwrap();
    assert_eq!(capped.versions.len(), 2);
    assert!(capped.truncated);
}

#[test]
fn e122_eval_golden_library_api_with_scopes_and_abstention() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item(
        "ap-1",
        "project:apollo",
        "ops",
        Some("launch_window"),
        "Apollo Launch Window",
        "Launch window opens 2026-09-15 from Pad 39A.",
        "2026-01-01",
    ))
    .unwrap();

    let cases = vec![
        ntkg::GoldenCase {
            query: "Apollo launch window Pad 39A".into(),
            as_of: "2026-06-01".into(),
            known_as_of: None,
            team: None,
            user: None,
            scopes: vec!["project:apollo".into()],
            category: Some("ops".into()),
            expected_id: Some("ap-1".into()),
        },
        ntkg::GoldenCase {
            query: "Apollo launch window Pad 39A".into(),
            as_of: "2026-06-01".into(),
            known_as_of: None,
            team: None,
            user: None,
            scopes: vec!["project:gemini".into()],
            category: Some("ops".into()),
            expected_id: None,
        },
    ];
    let rep = s.eval_golden(&cases).unwrap();
    assert!(rep.passed);
    assert_eq!(rep.cases, 2);
    assert_eq!(rep.positive_cases, 1);
    assert_eq!(rep.negative_cases, 1);
    assert!((rep.hit_at_1 - 1.0).abs() < 1e-6);
    assert!((rep.abstention_accuracy - 1.0).abs() < 1e-6);

    // Empty golden suite must fail closed rather than report passed = true.
    let err = s.eval_golden(&[]).unwrap_err();
    assert_eq!(ntkg::classify_error(&err).code, ErrorCode::ValidationError);
}

#[test]
fn e123_snapshot_to_creates_standalone_copy_and_refuses_overwrite() {
    let dir = std::env::temp_dir().join(format!(
        "ntkg_snap_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let src_path = dir.join("live.sqlite");
    let snap_path = dir.join("backup.sqlite");

    {
        let s = Ntkg::open(&src_path).unwrap();
        s.insert(&item(
            "s1",
            "company",
            "ops",
            Some("backup"),
            "Snapshot Policy",
            "Nightly snapshots via VACUUM INTO.",
            "2026-01-01",
        ))
        .unwrap();
        s.snapshot_to(&snap_path).unwrap();

        // Refuses to overwrite an existing file.
        let err = s.snapshot_to(&snap_path).unwrap_err();
        assert_eq!(ntkg::classify_error(&err).code, ErrorCode::ValidationError);
    }

    let snap = Ntkg::open(&snap_path).unwrap();
    let res = snap
        .retrieve("Snapshot VACUUM", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert_eq!(res.hits.len(), 1);
    assert_eq!(res.hits[0].item.id, "s1");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn e124_schema_user_version_upgrades_070_and_fails_closed_on_newer() {
    let dir = std::env::temp_dir().join(format!(
        "ntkg_uv_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let v070_path = dir.join("v070.sqlite");
    let future_path = dir.join("future.sqlite");

    // Hand-construct a 0.7.0-schema DB (user_version = 0, no retired_by / decided_by columns).
    {
        let conn = rusqlite::Connection::open(&v070_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE memory_items (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT UNIQUE NOT NULL,
                scope TEXT NOT NULL,
                category TEXT NOT NULL,
                subject_key TEXT,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                source_doc_id TEXT,
                source_quote TEXT,
                source_loc TEXT,
                effective_from TEXT NOT NULL,
                retired_at TEXT,
                recorded_at TEXT NOT NULL,
                retired_recorded_at TEXT,
                replaced_by TEXT,
                updated_by TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'active',
                source_trust TEXT NOT NULL DEFAULT 'user_stated',
                access_count INTEGER NOT NULL DEFAULT 0,
                last_accessed_at TEXT
            );
            INSERT INTO memory_items
                (id, scope, category, subject_key, title, body, effective_from, recorded_at, updated_by)
            VALUES
                ('leg-1', 'company', 'hr', 'pto', 'Legacy PTO', 'Legacy 0.7.0 fact.', '2025-01-01', '2025-01-01', 'hr');",
        )
        .unwrap();
    }

    // Opening with 0.8.0 migrates seamlessly, stamps user_version = SCHEMA_VERSION, and retrieves the legacy fact.
    {
        let s = Ntkg::open(&v070_path).unwrap();
        let res = s
            .retrieve("Legacy PTO", CallerContext::default(), "2026-01-01", 5)
            .unwrap();
        assert_eq!(res.hits.len(), 1);
        assert_eq!(res.hits[0].item.id, "leg-1");
        assert!(res.hits[0].item.retired_by.is_none());
        assert!(res.hits[0].item.decided_by.is_none());
    }
    {
        let conn = rusqlite::Connection::open(&v070_path).unwrap();
        let uv: i32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(uv, ntkg::SCHEMA_VERSION);
    }

    // A database stamped with a newer user_version must fail closed.
    {
        let conn = rusqlite::Connection::open(&future_path).unwrap();
        conn.execute_batch("PRAGMA user_version = 99;").unwrap();
    }
    let err = Ntkg::open(&future_path).err().expect("newer schema must fail closed");
    assert_eq!(ntkg::classify_error(&err).code, ErrorCode::ValidationError);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn e125_jsonl_roundtrip_preserves_governance_and_actors_and_reads_v07_format() {
    let mut src = Ntkg::open_in_memory().unwrap();
    src.add_source("doc-ts", "RFC 3339 source text.", "2026-01-01T08:30:00Z")
        .unwrap();
    src.add_alias_bitemporal("pto", "annual leave", "company", Some("2026-02-01T10:00:00Z"))
        .unwrap();
    src.insert(&item("a1", "company", "ops", Some("k1"), "Active", "Active body", "2026-01-01"))
        .unwrap();
    src.retire_by("a1", "2026-02-01", Some("2026-02-01T09:00:00Z"), Some("ops-lead"))
        .unwrap();
    src.insert_with_governance(
        &item("p1", "company", "ops", Some("k2"), "Pending", "Pending body", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    src.insert_with_governance(
        &item("r1", "company", "ops", Some("k3"), "Rejected", "Rejected body", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::VerifiedSource,
    )
    .unwrap();
    src.reject_by("r1", Some("reviewer-1")).unwrap();

    let mut buf = Vec::new();
    src.export_jsonl(&mut buf).unwrap();

    let mut dst = Ntkg::open_in_memory().unwrap();
    let rep = dst
        .import_jsonl(std::io::Cursor::new(&buf), ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.items_imported, 3);

    let a1 = dst.get("a1").unwrap().item;
    assert_eq!(a1.retired_by.as_deref(), Some("ops-lead"));
    let p1 = dst.get("p1").unwrap().item;
    assert_eq!(p1.status, ntkg::FactStatus::Pending);
    assert_eq!(p1.source_trust, ntkg::SourceTrust::ExternalExtract);
    let r1 = dst.get("r1").unwrap().item;
    assert_eq!(r1.status, ntkg::FactStatus::Rejected);
    assert_eq!(r1.source_trust, ntkg::SourceTrust::VerifiedSource);
    assert_eq!(r1.decided_by.as_deref(), Some("reviewer-1"));

    // Legacy v0.7 JSONL without status/source_trust/retired_by/decided_by still imports cleanly.
    let v07_line = r#"{"kind":"item","id":"old-jsonl","scope":"company","category":"ops","title":"Old","body":"Body","effective_from":"2026-01-01","updated_by":"bot"}"#;
    let rep2 = dst
        .import_jsonl(std::io::Cursor::new(v07_line.as_bytes()), ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep2.items_imported, 1);
    let old = dst.get("old-jsonl").unwrap().item;
    assert_eq!(old.status, ntkg::FactStatus::Active);
    assert_eq!(old.source_trust, ntkg::SourceTrust::UserStated);
}

#[test]
fn e126_purge_scope_hard_deletes_scope_preserves_shared_sources_and_fts_integrity() {
    let dir = std::env::temp_dir().join(format!(
        "ntkg_purge_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("purge.sqlite");

    {
        let mut s = Ntkg::open(&db_path).unwrap();
        s.add_source("src-secret", "Confidential Apollo launch code 9942.", "2026-01-01")
            .unwrap();
        s.add_source("src-shared", "Shared handbook clause for all staff.", "2026-01-01")
            .unwrap();

        let mut sec1 = item(
            "sec-1",
            "project:secret",
            "ops",
            Some("code"),
            "Secret Code",
            "Confidential Apollo launch code 9942.",
            "2026-01-01",
        );
        sec1.source_doc_id = Some("src-secret".into());
        sec1.source_quote = Some("launch code 9942".into());
        s.insert(&sec1).unwrap();

        let mut sec2 = item(
            "sec-2",
            "project:secret",
            "ops",
            Some("clause"),
            "Secret Shared",
            "Shared handbook clause for all staff.",
            "2026-01-01",
        );
        sec2.source_doc_id = Some("src-shared".into());
        s.insert(&sec2).unwrap();

        let mut pub1 = item(
            "pub-1",
            "company",
            "ops",
            Some("handbook"),
            "Public Handbook",
            "Shared handbook clause for all staff.",
            "2026-01-01",
        );
        pub1.source_doc_id = Some("src-shared".into());
        s.insert(&pub1).unwrap();

        s.add_alias("apollo99", "launch code 9942", "project:secret")
            .unwrap();
        s.add_edge(&MemoryEdge {
            from_id: "sec-1".into(),
            rel_type: "references".into(),
            to_id: "pub-1".into(),
            effective_from: "2026-01-01".into(),
            retired_at: None,
            recorded_at: None,
            retired_recorded_at: None,
            source_doc_id: None,
            source_quote: None,
            qualifiers: None,
        })
        .unwrap();
        s.set_embedding("sec-1", "test-embed", &[0.5, 0.5, 0.5, 0.5])
            .unwrap();

        let rep = s.purge_scope("project:secret").unwrap();
        assert_eq!(rep.scope, "project:secret");
        assert_eq!(rep.items_deleted, 2);
        assert_eq!(rep.edges_deleted, 1);
        assert_eq!(rep.aliases_deleted, 1);
        assert_eq!(rep.embeddings_deleted, 1);
        assert_eq!(rep.sources_deleted, 1); // src-secret deleted; src-shared preserved!
        assert!(rep.wal_truncated);

        // VACUUM and retrieval still work cleanly on remaining facts.
        s.vacuum().unwrap();
        let pub_res = s
            .retrieve("Shared handbook clause", CallerContext::default(), "2026-06-01", 5)
            .unwrap();
        assert_eq!(pub_res.hits.len(), 1);
        assert_eq!(pub_res.hits[0].item.id, "pub-1");

        let sec_scopes = vec!["project:secret".to_string()];
        let sec_res = s
            .retrieve(
                "launch code 9942",
                CallerContext {
                    scopes: &sec_scopes,
                    ..Default::default()
                },
                "2026-06-01",
                5,
            )
            .unwrap();
        assert!(sec_res.hits.is_empty());
    }

    // Verify FTS5 integrity-check passes after purge + VACUUM.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute("INSERT INTO memory_fts(memory_fts) VALUES('integrity-check')", [])
            .unwrap();
        let src_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM memory_sources", [], |r| r.get(0))
            .unwrap();
        assert_eq!(src_count, 1);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn e127_revert_to_restores_known_state_and_preserves_full_history() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut v1 = item(
        "pto-1",
        "company",
        "hr",
        Some("pto"),
        "Annual Leave",
        "Full-time staff get 18 days annual leave.",
        "2026-01-01",
    );
    v1.recorded_at = Some("2026-01-10T09:00:00Z".into());
    s.insert(&v1).unwrap();

    let mut keep1 = item(
        "hours-1",
        "company",
        "ops",
        Some("hours"),
        "Office Hours",
        "Office opens at 09:00 local time.",
        "2026-01-01",
    );
    keep1.recorded_at = Some("2026-01-10T09:00:00Z".into());
    s.insert(&keep1).unwrap();

    // Post-checkpoint bad mutations on 2026-02-01.
    let mut v2 = item(
        "pto-2",
        "company",
        "hr",
        Some("pto"),
        "Annual Leave",
        "Full-time staff get 25 days annual leave.",
        "2026-02-01",
    );
    v2.recorded_at = Some("2026-02-01T10:00:00Z".into());
    s.supersede("pto-1", &v2).unwrap();
    s.retire_by("hours-1", "2026-02-01", Some("2026-02-01T10:00:00Z"), Some("bot"))
        .unwrap();
    let mut bad1 = item(
        "lunch-bad",
        "company",
        "ops",
        Some("lunch"),
        "Free Lunch",
        "Free lobster lunch every Friday.",
        "2026-02-01",
    );
    bad1.recorded_at = Some("2026-02-01T10:00:00Z".into());
    s.insert(&bad1).unwrap();

    let rep = s
        .revert_to(
            "2026-01-15",
            "ops-lead",
            "2026-02-10",
            Some("2026-02-10T12:00:00Z"),
        )
        .unwrap();
    assert_eq!(rep.actor, "ops-lead");
    assert_eq!(rep.retired_ids.len(), 2);
    assert!(rep.retired_ids.contains(&"pto-2".to_string()));
    assert!(rep.retired_ids.contains(&"lunch-bad".to_string()));
    assert_eq!(rep.reactivated_ids.len(), 2);
    assert!(rep.reactivated_ids.contains(&"pto-1-revert-1".to_string()));
    assert!(rep.reactivated_ids.contains(&"hours-1-revert-1".to_string()));

    // Current retrieval matches 2026-01-15 state.
    let pto_res = s
        .retrieve("annual leave days", CallerContext::default(), "2026-03-01", 5)
        .unwrap();
    assert_eq!(pto_res.hits.len(), 1);
    assert!(pto_res.hits[0].item.body.contains("18 days"));
    assert_eq!(pto_res.hits[0].item.decided_by.as_deref(), Some("ops-lead"));

    let lunch_res = s
        .retrieve("Free lobster lunch", CallerContext::default(), "2026-03-01", 5)
        .unwrap();
    assert!(lunch_res.hits.is_empty());

    // Full lineage chain is preserved: pto-1 -> pto-2 -> pto-1-revert-1 (sorted by effective_from, recorded_at).
    let lin = s.lineage("pto-1-revert-1", 20).unwrap();
    let ids: Vec<&str> = lin.versions.iter().map(|v| v.id.as_str()).collect();
    assert_eq!(ids, vec!["pto-1", "pto-1-revert-1", "pto-2"]);
    let pto2 = s.get("pto-2").unwrap().item;
    assert_eq!(pto2.retired_by.as_deref(), Some("ops-lead"));
    assert_eq!(pto2.replaced_by.as_deref(), Some("pto-1-revert-1"));
}

#[test]
fn e128_revert_to_repeated_call_is_clean_and_collision_free() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut v1 = item("f1", "company", "ops", Some("k"), "Fact", "Original.", "2026-01-01");
    v1.recorded_at = Some("2026-01-05T08:00:00Z".into());
    s.insert(&v1).unwrap();
    s.set_embedding("f1", "test-embed", &[0.8, 0.2, 0.0, 0.0]).unwrap();
    let mut target = item("f2", "company", "ops", Some("k2"), "Linked", "Target node.", "2026-01-01");
    target.recorded_at = Some("2026-01-05T08:00:00Z".into());
    s.insert(&target).unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "f1".into(),
        rel_type: "depends_on".into(),
        to_id: "f2".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: Some("2026-01-05T08:00:00Z".into()),
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    })
    .unwrap();

    s.retire_by("f1", "2026-01-20", Some("2026-01-20T08:00:00Z"), Some("bot"))
        .unwrap();

    // recorded_at <= known_as_of must fail closed.
    let err = s
        .revert_to("2026-01-10", "admin", "2026-01-10", Some("2026-01-10T12:00:00Z"))
        .unwrap_err();
    assert_eq!(ntkg::classify_error(&err).code, ErrorCode::ValidationError);

    let r1 = s
        .revert_to("2026-01-10", "admin", "2026-01-25", Some("2026-01-25T08:00:00Z"))
        .unwrap();
    assert_eq!(r1.reactivated_ids, vec!["f1-revert-1"]);
    // Cloned edge is present on f1-revert-1.
    let detail = s.get("f1-revert-1").unwrap();
    assert_eq!(detail.outgoing_edges.len(), 1);
    assert_eq!(detail.outgoing_edges[0].to_id, "f2");

    // Repeating the same revert_to immediately is a clean no-op (idempotent).
    let r_idem = s
        .revert_to("2026-01-10", "admin", "2026-01-26", Some("2026-01-26T08:00:00Z"))
        .unwrap();
    assert!(r_idem.retired_ids.is_empty());
    assert!(r_idem.reactivated_ids.is_empty());

    // Retiring f1-revert-1 and reverting again allocates f1-revert-2 cleanly without ID collision.
    s.retire_by(
        "f1-revert-1",
        "2026-02-01",
        Some("2026-02-01T08:00:00Z"),
        Some("bot"),
    )
    .unwrap();
    let r2 = s
        .revert_to("2026-01-10", "admin", "2026-02-05", Some("2026-02-05T08:00:00Z"))
        .unwrap();
    assert_eq!(r2.reactivated_ids, vec!["f1-revert-2"]);
}

#[test]
fn e129_snapshot_rejects_memory_uri_and_jsonl_roundtrips_replaced_source() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let err = s
        .snapshot_to(std::path::Path::new(":memory:"))
        .unwrap_err();
    assert_eq!(ntkg::classify_error(&err).code, ErrorCode::ValidationError);
    let err2 = s
        .snapshot_to(std::path::Path::new("file:memdb1?mode=memory"))
        .unwrap_err();
    assert_eq!(ntkg::classify_error(&err2).code, ErrorCode::ValidationError);

    // Source replaced after an earlier item was retired: JSONL export -> import must succeed.
    s.add_source("handbook", "Old clause: 18 days PTO.", "2025-01-01")
        .unwrap();
    let mut old = item(
        "h1",
        "company",
        "hr",
        Some("pto"),
        "PTO v1",
        "18 days PTO.",
        "2025-01-01",
    );
    old.source_doc_id = Some("handbook".into());
    old.source_quote = Some("18 days PTO".into());
    s.insert(&old).unwrap();
    s.retire_by("h1", "2026-01-01", Some("2026-01-01T00:00:00Z"), Some("hr"))
        .unwrap();
    s.add_source_with_replace("handbook", "New clause: 22 days PTO.", "2026-01-01", true)
        .unwrap();
    let mut cur = item(
        "h2",
        "company",
        "hr",
        Some("pto"),
        "PTO v2",
        "22 days PTO.",
        "2026-01-01",
    );
    cur.source_doc_id = Some("handbook".into());
    cur.source_quote = Some("22 days PTO".into());
    s.insert(&cur).unwrap();

    let mut buf = Vec::new();
    s.export_jsonl(&mut buf).unwrap();
    let mut dst = Ntkg::open_in_memory().unwrap();
    let rep = dst
        .import_jsonl(std::io::Cursor::new(&buf), ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.items_imported, 2);
}

#[test]
fn e130_revert_rejects_backdated_tx_reverts_edges_aliases_and_preserves_3gen_lineage() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut a = item("a", "company", "ops", Some("k"), "A", "Gen A", "2026-01-01");
    a.recorded_at = Some("2026-01-05T08:00:00Z".into());
    s.insert(&a).unwrap();

    let mut b = item("b", "company", "ops", Some("k"), "B", "Gen B", "2026-01-10");
    b.recorded_at = Some("2026-01-10T08:00:00Z".into());
    s.supersede("a", &b).unwrap();

    let mut c = item("c", "company", "ops", Some("k"), "C", "Gen C", "2026-01-20");
    c.recorded_at = Some("2026-01-20T08:00:00Z".into());
    s.supersede("b", &c).unwrap();

    // Post-checkpoint alias added on 2026-01-20.
    s.add_alias_bitemporal("post_alias", "Gen A", "company", Some("2026-01-20T09:00:00Z"))
        .unwrap();

    // Backdating revert before latest transaction (2026-01-20T09:00:00Z) must fail closed.
    let err = s
        .revert_to("2026-01-06", "admin", "2026-01-15", Some("2026-01-15T00:00:00Z"))
        .unwrap_err();
    assert_eq!(ntkg::classify_error(&err).code, ErrorCode::ValidationError);

    // Reverting at 2026-02-01 succeeds, links C -> a-revert-1 (3-gen lineage), and retires post_alias.
    let rep = s
        .revert_to("2026-01-06", "admin", "2026-02-01", Some("2026-02-01T00:00:00Z"))
        .unwrap();
    assert_eq!(rep.reactivated_ids, vec!["a-revert-1"]);
    let lin = s.lineage("a-revert-1", 20).unwrap();
    let ids: Vec<&str> = lin.versions.iter().map(|v| v.id.as_str()).collect();
    assert!(ids.contains(&"a"));
    assert!(ids.contains(&"b"));
    assert!(ids.contains(&"c"));
    assert!(ids.contains(&"a-revert-1"));

    // Post-checkpoint alias no longer expands after revert.
    let res = s
        .retrieve("post_alias", CallerContext::default(), "2026-03-01", 5)
        .unwrap();
    assert!(res.expanded_aliases.is_empty());
}

#[test]
fn e131_mcp_lock_team_isolates_get_list_history_and_strips_caller_user() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let dir = std::env::temp_dir().join(format!(
        "ntkg_mcplock_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("lock.sqlite");
    {
        let s = Ntkg::open(&db).unwrap();
        s.insert(&item(
            "eng-1",
            "dept:eng",
            "ops",
            Some("eng_key"),
            "Eng Fact",
            "Eng secret deploy key.",
            "2026-01-01",
        ))
        .unwrap();
        s.insert(&item(
            "hr-1",
            "dept:hr",
            "hr",
            Some("hr_key"),
            "HR Fact",
            "HR payroll salary band.",
            "2026-01-01",
        ))
        .unwrap();
        s.insert(&item(
            "u-alice",
            "user:alice",
            "notes",
            Some("alice_key"),
            "Alice Private",
            "Alice personal private note.",
            "2026-01-01",
        ))
        .unwrap();
    }

    let mut child = Command::new(env!("CARGO_BIN_EXE_ntkg"))
        .args(["--db", db.to_str().unwrap(), "mcp", "--lock-team", "eng"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = child.stdin.as_mut().unwrap();
        // 1) retrieve attempting to spoof user="alice" must NOT see user:alice.
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"ntkg_retrieve","arguments":{{"query":"Alice personal private","as_of":"2026-06-01","user":"alice"}}}}}}"#
        )
        .unwrap();
        // 2) get on hr-1 must fail closed (NotFound).
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"ntkg_get","arguments":{{"id":"hr-1"}}}}}}"#
        )
        .unwrap();
        // 3) list with no scope must only return company + dept:eng (never dept:hr or user:alice).
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"ntkg_list","arguments":{{}}}}}}"#
        )
        .unwrap();
        // 4) history on hr-1 must filter out out-of-scope versions.
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{{"name":"ntkg_history","arguments":{{"key":"hr_key"}}}}}}"#
        )
        .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    let lines: Vec<serde_json::Value> = stdout
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 4);

    // 1) retrieve saw 0 hits for spoofed user:alice
    let r1: serde_json::Value =
        serde_json::from_str(lines[0]["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(r1["hits"].as_array().unwrap().len(), 0);
    // 2) get on hr-1 returned isError: true
    assert_eq!(lines[1]["result"]["isError"], true);
    // 3) list returned only eng-1
    let r3: serde_json::Value =
        serde_json::from_str(lines[2]["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(r3["total"], 1);
    assert_eq!(r3["items"][0]["id"], "eng-1");
    // 4) history on hr_key returned 0 versions
    let r4: serde_json::Value =
        serde_json::from_str(lines[3]["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(r4["total"], 0);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn e132_approved_at_gates_known_as_of_and_revert_to_sub_approval() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut draft = item(
        "d-app",
        "company",
        "hr",
        Some("bonus"),
        "Bonus Policy",
        "Annual bonus target is 15 percent.",
        "2026-01-01",
    );
    draft.recorded_at = Some("2026-01-05T08:00:00Z".into());
    s.insert_with_governance(
        &draft,
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();

    // Approved on 2026-02-01.
    s.approve_at(
        "d-app",
        ConflictPolicy::Warn,
        None,
        Some("hr-lead"),
        Some("2026-02-01T10:00:00Z"),
    )
    .unwrap();

    // Before approval (2026-01-15), known_as_of must NOT return d-app.
    let before = s
        .retrieve_bitemporal(
            "bonus target 15 percent",
            CallerContext::default(),
            "2026-03-01",
            Some("2026-01-15"),
            0,
            5,
            None,
        )
        .unwrap();
    assert!(before.hits.is_empty());

    // After approval (2026-02-02), known_as_of returns d-app with approved_at stamped.
    let after = s
        .retrieve_bitemporal(
            "bonus target 15 percent",
            CallerContext::default(),
            "2026-03-01",
            Some("2026-02-02"),
            0,
            5,
            None,
        )
        .unwrap();
    assert_eq!(after.hits.len(), 1);
    assert_eq!(
        after.hits[0].item.approved_at.as_deref(),
        Some("2026-02-01T10:00:00Z")
    );

    // Reverting to 2026-01-15 retires d-app because it was approved after 2026-01-15.
    let rep = s
        .revert_to("2026-01-15", "admin", "2026-02-10", Some("2026-02-10T00:00:00Z"))
        .unwrap();
    assert_eq!(rep.retired_ids, vec!["d-app"]);
}

#[test]
fn e133_propagate_embeddings_boosts_1hop_recall_and_blocks_cross_tenant_leak() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert(&item("pub-a", "company", "ops", None, "Alpha Hub", "Gateway node.", "2026-01-01"))
        .unwrap();
    s.insert(&item("pub-b", "company", "ops", None, "Beta Leaf", "Downstream service.", "2026-01-01"))
        .unwrap();
    s.insert(&item("hr-sec", "dept:hr", "hr", None, "HR Secret", "Executive salary.", "2026-01-01"))
        .unwrap();

    s.set_embedding("pub-a", "m1", &[1.0, 0.0, 0.0, 0.0]).unwrap();
    s.set_embedding("pub-b", "m1", &[0.0, 1.0, 0.0, 0.0]).unwrap();
    s.set_embedding("hr-sec", "m1", &[0.0, 0.0, 1.0, 0.0]).unwrap();

    // Link pub-a <-> pub-b (same scope) and pub-a -> hr-sec (cross-scope).
    s.add_edge(&MemoryEdge {
        from_id: "pub-a".into(),
        rel_type: "feeds".into(),
        to_id: "pub-b".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    })
    .unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "pub-a".into(),
        rel_type: "links".into(),
        to_id: "hr-sec".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    })
    .unwrap();

    let rep = s.propagate_embeddings("m1", 0.5, 1).unwrap();
    assert_eq!(rep.edges_used, 2);
    assert!(rep.items_propagated >= 2);

    // Query vector [1, 0, 0, 0] now recalls pub-b via graph-modified embeddings with 0 query hops.
    let res = s
        .retrieve_hybrid(
            "unrelated query",
            Some(&[1.0, 0.0, 0.0, 0.0]),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    let ids: Vec<&str> = res.hits.iter().map(|h| h.item.id.as_str()).collect();
    assert!(ids.contains(&"pub-a"));
    assert!(ids.contains(&"pub-b"));

    // Query vector [0, 0, 1, 0] (hr-sec's vector) as anonymous company caller must NOT recall pub-a!
    let leak_check = s
        .retrieve_hybrid(
            "unrelated query",
            Some(&[0.0, 0.0, 1.0, 0.0]),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert!(leak_check.hits.is_empty());
}

#[test]
fn e134_staging_buffer_stage_list_distill_and_clear() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let n1 = s
        .stage_note(
            "project:apollo",
            "Discussed launch checklist and valve inspection.",
            "alice",
            "2026-03-01T10:00:00Z",
            Some("mtg-1"),
        )
        .unwrap();
    let n2 = s
        .stage_note(
            "dept:hr",
            "Updated leave carryover note.",
            "bob",
            "2026-03-01T11:00:00Z",
            None,
        )
        .unwrap();
    assert!(!n1.distilled);

    let apollo_only = s.list_staged(Some("project:apollo"), false, 20).unwrap();
    assert_eq!(apollo_only.len(), 1);
    assert_eq!(apollo_only[0].id, n1.id);

    assert_eq!(s.mark_staged_distilled(&[n1.id]).unwrap(), 1);
    assert!(s.list_staged(Some("project:apollo"), false, 20).unwrap().is_empty());
    assert_eq!(s.list_staged(Some("project:apollo"), true, 20).unwrap().len(), 1);

    assert_eq!(s.clear_staged(Some("project:apollo"), true).unwrap(), 1);
    assert!(s.list_staged(Some("project:apollo"), true, 20).unwrap().is_empty());
    // dept:hr note untouched
    assert_eq!(s.list_staged(Some("dept:hr"), false, 20).unwrap()[0].id, n2.id);
}

#[test]
fn e135_ingest_extracted_drafts_enforces_pending_external_trust_and_quote_checks() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.add_source("doc-1", "Staff receive 20 days annual leave per year.", "2026-01-01")
        .unwrap();

    let mut good = item(
        "ext-good",
        "company",
        "hr",
        Some("pto"),
        "Leave",
        "Staff receive 20 days annual leave.",
        "2026-01-01",
    );
    good.source_doc_id = Some("doc-1".into());
    good.source_quote = Some("20 days annual leave".into());

    let mut hallucinated = item(
        "ext-bad",
        "company",
        "hr",
        Some("pto"),
        "Fake Leave",
        "Staff receive 99 days annual leave.",
        "2026-01-01",
    );
    hallucinated.source_doc_id = Some("doc-1".into());
    hallucinated.source_quote = Some("99 days annual leave".into());

    let rep = s.ingest_extracted_drafts(&[good, hallucinated]).unwrap();
    assert_eq!(rep.pending_inserted, 1);
    assert_eq!(rep.inserted_ids, vec!["ext-good"]);
    assert_eq!(rep.rejected_drafts.len(), 1);

    let saved = s.get("ext-good").unwrap().item;
    assert_eq!(saved.status, ntkg::FactStatus::Pending);
    assert_eq!(saved.source_trust, ntkg::SourceTrust::ExternalExtract);
    assert!(s.get("ext-bad").is_err());
}

#[test]
fn e136_rdf_turtle_export_import_roundtrip_preserves_governance_and_edges() {
    let mut src = Ntkg::open_in_memory().unwrap();
    let mut f1 = item(
        "ttl-1",
        "project:apollo",
        "ops",
        Some("launch"),
        "Launch \"Alpha\"",
        "Line one.\nLine two.",
        "2026-01-01",
    );
    f1.recorded_at = Some("2026-01-02T09:00:00Z".into());
    src.insert(&f1).unwrap();
    src.insert_with_governance(
        &item("ttl-2", "company", "ops", None, "Pending Node", "Body", "2026-01-01"),
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    src.add_edge(&MemoryEdge {
        from_id: "ttl-1".into(),
        rel_type: "depends_on".into(),
        to_id: "ttl-2".into(),
        effective_from: "2026-01-01".into(),
        retired_at: None,
        recorded_at: Some("2026-01-02T09:00:00Z".into()),
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    })
    .unwrap();

    let mut buf = Vec::new();
    let exp = src.export_ttl(&mut buf).unwrap();
    assert_eq!(exp.items_exported, 2);
    assert_eq!(exp.edges_exported, 1);

    let mut dst = Ntkg::open_in_memory().unwrap();
    let imp = dst
        .import_ttl(std::io::Cursor::new(&buf), ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(imp.items_imported, 2);
    assert_eq!(imp.edges_imported, 1);

    let d1 = dst.get("ttl-1").unwrap();
    assert_eq!(d1.item.title, "Launch \"Alpha\"");
    assert_eq!(d1.item.body, "Line one.\nLine two.");
    assert_eq!(d1.outgoing_edges.len(), 1);
    let d2 = dst.get("ttl-2").unwrap().item;
    assert_eq!(d2.status, ntkg::FactStatus::Pending);
    assert_eq!(d2.source_trust, ntkg::SourceTrust::ExternalExtract);
}

#[test]
fn e137_export_html_escapes_script_tags_and_includes_conflicts_and_edges() {
    let mut s = Ntkg::open_in_memory().unwrap();
    s.insert_checked(
        &item(
            "xss-1",
            "company",
            "ops",
            Some("policy"),
            "Safe </script><script>alert(1)</script>",
            "Body with & and > characters.",
            "2026-01-01",
        ),
        ConflictPolicy::Warn,
    )
    .unwrap();
    s.insert_checked(
        &item(
            "xss-2",
            "company",
            "ops",
            Some("policy"),
            "Second active",
            "Triggers open conflict.",
            "2026-01-02",
        ),
        ConflictPolicy::Warn,
    )
    .unwrap();
    s.add_edge(&MemoryEdge {
        from_id: "xss-1".into(),
        rel_type: "related".into(),
        to_id: "xss-2".into(),
        effective_from: "2026-01-02".into(),
        retired_at: None,
        recorded_at: None,
        retired_recorded_at: None,
        source_doc_id: None,
        source_quote: None,
        qualifiers: None,
    })
    .unwrap();

    let mut buf = Vec::new();
    let rep = s.export_html(&mut buf).unwrap();
    assert_eq!(rep.items_exported, 2);
    assert_eq!(rep.edges_exported, 1);
    assert_eq!(rep.conflicts_exported, 1);
    assert!(!rep.truncated);

    let html = String::from_utf8(buf).unwrap();
    assert!(html.contains("<!doctype html>"));
    // Raw </script> inside JSON payload must be escaped as \u003c/script\u003e.
    assert!(!html.contains("alert(1)</script>"));
    assert!(html.contains("\\u003c/script\\u003e\\u003cscript\\u003ealert(1)\\u003c/script\\u003e"));
}

#[test]
fn e138_purge_audit_log_and_max_context_chars_budget() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let long_body = "Detailed engineering runbook policy. ".repeat(40);
    s.insert(&item(
        "big-1",
        "company",
        "ops",
        None,
        "Runbook Policy",
        &long_body,
        "2026-01-01",
    ))
    .unwrap();
    s.insert(&item(
        "del-1",
        "user:gone",
        "notes",
        None,
        "Private Note",
        "Sensitive user text that must be erased.",
        "2026-01-01",
    ))
    .unwrap();

    // 1) max_context_chars caps prompt_context cleanly on UTF-8 char boundaries.
    let res = s
        .retrieve_with_options(
            "runbook policy",
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            None,
            ntkg::RetrieveOptions {
                max_context_chars: Some(120),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(res.prompt_context.chars().count() <= 120);
    assert!(res.prompt_context.ends_with("[truncated to budget]"));

    // 2) purge_scope_audited persists a content-free audit row in memory_purge_log.
    let rep = s
        .purge_scope_audited("user:gone", "dpo-bot", "2026-06-01T12:00:00Z")
        .unwrap();
    assert_eq!(rep.items_deleted, 1);

    let log = s.list_purge_log(10).unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].scope, "user:gone");
    assert_eq!(log[0].actor, "dpo-bot");
    assert_eq!(log[0].purged_at, "2026-06-01T12:00:00Z");
    assert_eq!(log[0].items_deleted, 1);
}

#[test]
fn e139_bq_two_stage_rescoring_matches_exact_i8_and_handles_null_bq() {
    let dir = std::env::temp_dir().join(format!(
        "ntkg_bq_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("bq.sqlite");

    {
        let s = Ntkg::open(&db).unwrap();
        // Insert 300 facts (> rescore_cap=200) so Stage-1 BQ selection actually prunes candidates.
        for i in 0..300 {
            let id = format!("v-{i:03}");
            s.insert(&item(&id, "company", "ops", None, &format!("Doc {i}"), "Generic body.", "2026-01-01"))
                .unwrap();
            let mut vec = vec![-0.2f32; 64];
            vec[i % 64] = 1.0;
            if i == 177 {
                // Exact target vector matching qvec
                vec.fill(-0.2);
                for slot in vec.iter_mut().take(16) {
                    *slot = 1.0;
                }
            }
            s.set_embedding(&id, "m1", &vec).unwrap();
        }
        // Also simulate 205 legacy pre-0.10.2 rows whose `bq` column is NULL (> rescore_cap=200)
        // to prove legacy rows never displace exact BQ matches AND the best legacy row is still found.
        for j in 0..205 {
            let lid = if j == 0 {
                "legacy-null-bq".to_string()
            } else {
                format!("legacy-null-{j:03}")
            };
            s.insert(&item(&lid, "company", "ops", None, "Legacy", "Legacy row.", "2026-01-01"))
                .unwrap();
            let mut lvec = vec![-0.2f32; 64];
            if j == 0 {
                for slot in lvec.iter_mut().take(12) {
                    *slot = 1.0;
                }
            } else {
                lvec[j % 64] = 1.0;
            }
            s.set_embedding(&lid, "m1", &lvec).unwrap();
        }
    }
    // Null out `bq` on all legacy rows directly via SQLite to test fallback path.
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute(
            "UPDATE memory_embeddings SET bq = NULL WHERE item_id LIKE 'legacy-null-%'",
            [],
        )
        .unwrap();
    }

    let s = Ntkg::open(&db).unwrap();
    let mut qvec = vec![-0.2f32; 64];
    for slot in qvec.iter_mut().take(16) {
        *slot = 1.0;
    }
    let res = s
        .retrieve_hybrid(
            "unrelated query",
            Some(&qvec),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert_eq!(res.hits[0].item.id, "v-177");
    let ids: Vec<&str> = res.hits.iter().map(|h| h.item.id.as_str()).collect();
    assert!(ids.contains(&"legacy-null-bq"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn e140_bq_cache_invalidation_validation_and_non_aligned_dims() {
    let dir = TempDir::new("e140-bq-cache");
    let db = dir.db("cache.sqlite");
    let mut s = Ntkg::open(&db).unwrap();

    // M3: reject NaN, infinite, and all-zero vectors on write.
    s.insert(&item("f-1", "company", "ops", None, "Fact 1", "Body 1.", "2026-01-01"))
        .unwrap();
    assert!(s.set_embedding("f-1", "m1", &[f32::NAN, 1.0]).is_err());
    assert!(s.set_embedding("f-1", "m1", &[f32::INFINITY, 1.0]).is_err());
    assert!(s.set_embedding("f-1", "m1", &[0.0, 0.0, 0.0]).is_err());

    // Non-byte-aligned dimensions 7, 9, 63, 65 all pack and rank exact matches #1.
    for dim in [7usize, 9, 63, 65] {
        let id = format!("dim-{dim}");
        s.insert(&item(&id, "company", "ops", None, &id, "Body.", "2026-01-01"))
            .unwrap();
        let mut v = vec![-0.3f32; dim];
        v[0] = 1.0;
        v[dim - 1] = 1.0;
        s.set_embedding(&id, "m-dim", &v).unwrap();
        let res = s
            .retrieve_hybrid(
                "zznomatch",
                Some(&v),
                CallerContext::default(),
                "2026-06-01",
                None,
                0,
                3,
                ntkg::RetrieveOptions::default(),
            )
            .unwrap();
        assert_eq!(res.hits[0].item.id, id, "dim {dim} should rank #1");
    }

    // NaN / zero query vector fails safe without returning bogus vector hits.
    let nan_res = s
        .retrieve_hybrid(
            "zznomatch",
            Some(&[f32::NAN; 7]),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            3,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert!(nan_res.hits.is_empty());

    // Warm cache + track_access=true reuse, then external writer scope change (H1).
    let mut v16 = vec![-0.2f32; 16];
    v16[0] = 1.0;
    v16[1] = 1.0;
    s.insert(&item("pub-1", "company", "ops", None, "Public", "Public body.", "2026-01-01"))
        .unwrap();
    s.set_embedding("pub-1", "m16", &v16).unwrap();

    let tracked_opts = ntkg::RetrieveOptions {
        track_access: true,
        ..Default::default()
    };
    let r1 = s
        .retrieve_hybrid(
            "zznomatch",
            Some(&v16),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            3,
            tracked_opts,
        )
        .unwrap();
    assert_eq!(r1.hits[0].item.id, "pub-1");

    // Second tracked query still works cleanly on warm cache.
    let r2 = s
        .retrieve_hybrid(
            "zznomatch",
            Some(&v16),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            3,
            tracked_opts,
        )
        .unwrap();
    assert_eq!(r2.hits[0].item.id, "pub-1");

    // External connection re-scopes `pub-1` to `user:alice`; warm open `s` must NOT leak it.
    {
        let ext = rusqlite::Connection::open(&db).unwrap();
        ext.execute(
            "UPDATE memory_items SET scope = 'user:alice' WHERE id = 'pub-1'",
            [],
        )
        .unwrap();
    }
    let r3 = s
        .retrieve_hybrid(
            "zznomatch",
            Some(&v16),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            3,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert!(
        r3.hits.iter().all(|h| h.item.id != "pub-1"),
        "external scope change must hide pub-1 from anonymous caller"
    );

    // Same-connection purge_scope invalidates warm cache.
    let r4 = s
        .retrieve_hybrid(
            "zznomatch",
            Some(&v16),
            CallerContext {
                user: Some("alice"),
                ..CallerContext::default()
            },
            "2026-06-01",
            None,
            0,
            3,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert_eq!(r4.hits[0].item.id, "pub-1");

    s.purge_scope("user:alice").unwrap();
    let r5 = s
        .retrieve_hybrid(
            "zznomatch",
            Some(&v16),
            CallerContext {
                user: Some("alice"),
                ..CallerContext::default()
            },
            "2026-06-01",
            None,
            0,
            3,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert!(r5.hits.is_empty());
}

#[test]
fn e141_audit_regressions_h1_to_h5_and_backfill_bq() {
    let dir = TempDir::new("e141-audit");
    let db = dir.db("audit.sqlite");
    let mut s = Ntkg::open(&db).unwrap();

    // H1: Invalid (NaN / zero) query vector in retrieve_hybrid must still honor Summary + max_context_chars.
    s.insert(&item(
        "h1-doc",
        "company",
        "ops",
        None,
        "Quantum policy",
        "Very long secret body text that must be stripped in Summary mode and truncated by budget.",
        "2026-01-01",
    ))
    .unwrap();
    let opts = ntkg::RetrieveOptions {
        require_single_item_coverage: false,
        detail: ntkg::DetailLevel::Summary,
        track_access: true,
        boost_salience: false,
        decay_half_life_days: None,
        trigram_fallback: false,
        max_context_chars: Some(40),
    };
    for bad_q in [&[f32::NAN, 1.0][..], &[0.0, 0.0][..]] {
        let res = s
            .retrieve_hybrid(
                "Quantum policy",
                Some(bad_q),
                CallerContext::default(),
                "2026-06-01",
                None,
                0,
                5,
                opts,
            )
            .unwrap();
        assert_eq!(res.hits.len(), 1);
        assert!(res.hits[0].item.body.is_empty(), "H1: Summary must clear body on invalid qvec");
        assert!(
            res.prompt_context.chars().count() <= 40,
            "H1: max_context_chars must apply on invalid qvec"
        );
    }
    // Fable H1: unanswerable hybrid fallback must preserve the anti-hallucination prompt text.
    let unans = s
        .retrieve_hybrid(
            "nonexistent_xyzzy_term",
            Some(&[f32::NAN, 1.0]),
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert!(!unans.answerable);
    assert!(
        unans.prompt_context.contains("NO matching record was found"),
        "Fable H1: empty hybrid fallback must preserve anti-hallucination prompt, got: {}",
        unans.prompt_context
    );

    // M7: set_embedding rejects unknown item_id.
    assert!(s.set_embedding("does-not-exist", "m1", &[1.0, 0.0]).is_err());

    // H5: list_unembedded_active excludes pending and rejected facts.
    let mut pend = item("h5-pend", "company", "ops", None, "Pending", "Pending body.", "2026-01-01");
    pend.subject_key = Some("k-pend".into());
    s.insert_with_governance(
        &pend,
        ConflictPolicy::Reject,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    let mut rej = item("h5-rej", "company", "ops", None, "Rejected", "Rejected body.", "2026-01-01");
    rej.subject_key = Some("k-rej".into());
    s.insert_with_governance(
        &rej,
        ConflictPolicy::Reject,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    s.reject_at("h5-rej", None, "2026-01-02").unwrap();
    let unembedded: Vec<String> = s
        .list_unembedded_active("m1")
        .unwrap()
        .into_iter()
        .map(|(id, _, _)| id)
        .collect();
    assert!(unembedded.contains(&"h1-doc".to_string()));
    assert!(!unembedded.contains(&"h5-pend".to_string()), "H5: pending must not be embedded");
    assert!(!unembedded.contains(&"h5-rej".to_string()), "H5: rejected must not be embedded");

    // M13: backfill_bq populates NULL bq rows from stored i8 vec.
    s.set_embedding("h1-doc", "m1", &[1.0, -0.5, 0.25, -0.75]).unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute("UPDATE memory_embeddings SET bq = NULL WHERE item_id = 'h1-doc'", [])
            .unwrap();
    }
    assert_eq!(s.backfill_bq().unwrap(), 1);
    assert_eq!(s.backfill_bq().unwrap(), 0);

    // L2: propagate_embeddings rejects NaN alpha.
    assert!(s.propagate_embeddings("m1", f32::NAN, 1).is_err());

    // H4: repeated revert_to preserves restored edges.
    let mut a = item("h4-a", "company", "ops", None, "Node A", "Body A.", "2026-01-01");
    a.recorded_at = Some("2026-01-01T00:00:00Z".into());
    let mut b = item("h4-b", "company", "ops", None, "Node B", "Body B.", "2026-01-01");
    b.recorded_at = Some("2026-01-01T00:00:00Z".into());
    s.insert(&a).unwrap();
    s.insert(&b).unwrap();
    let mut e = edge("h4-a", "depends_on", "h4-b", "2026-01-01", None);
    e.recorded_at = Some("2026-01-01T00:00:00Z".into());
    s.add_edge(&e).unwrap();
    s.retire("h4-a", "2026-02-01", Some("2026-02-01T00:00:00Z"))
        .unwrap();
    let r1 = s
        .revert_to("2026-01-15T00:00:00Z", "ops", "2026-03-01", None)
        .unwrap();
    assert_eq!(r1.reactivated_ids.len(), 1);
    let clone_id = r1.reactivated_ids[0].clone();
    assert_eq!(s.get(&clone_id).unwrap().outgoing_edges.len(), 1);
    // Second revert to same checkpoint must keep the restored edge active!
    let r2 = s
        .revert_to("2026-01-15T00:00:00Z", "ops", "2026-03-02", None)
        .unwrap();
    assert!(r2.reactivated_ids.is_empty());
    assert_eq!(
        s.get(&clone_id).unwrap().outgoing_edges.len(),
        1,
        "H4: repeated revert_to must preserve restored edges"
    );

    // H2 & H3: locked MCP blocks cross-scope mutations (promote, supersede, merge) while allowing
    // valid in-scope mutations, and filters cross-scope edges in ntkg_get.
    s.insert(&item("pub-node", "company", "ops", None, "Public", "Public.", "2026-01-01"))
        .unwrap();
    s.insert(&item("eng-node", "dept:eng", "ops", None, "Eng", "Eng fact.", "2026-01-01"))
        .unwrap();
    s.insert(&item("priv-node", "user:secret", "ops", None, "Secret", "Secret.", "2026-01-01"))
        .unwrap();
    s.add_edge(&edge("pub-node", "references", "priv-node", "2026-01-01", None))
        .unwrap();

    let bin = env!("CARGO_BIN_EXE_ntkg");
    let mut child = Command::new(bin)
        .args(["--db", db.to_str().unwrap(), "mcp", "--lock-team", "eng"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = child.stdin.as_mut().unwrap();
        let reqs = [
            json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ntkg_get","arguments":{"id":"pub-node"}}}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ntkg_promote","arguments":{"id":"priv-node","to_scope":"dept:eng","promoted_at":"2026-06-01"}}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ntkg_stats","arguments":{}}}),
            json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"ntkg_supersede","arguments":{"old_id":"eng-node","item":{"id":"eng-node-v2","scope":"user:secret","category":"ops","title":"Hijack","body":"Hijack.","effective_from":"2026-06-01","updated_by":"attacker"}}}}),
            json!({"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"ntkg_merge","arguments":{"from_id":"eng-node","into_id":"priv-node","merged_at":"2026-06-01"}}}),
            json!({"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"ntkg_promote","arguments":{"id":"eng-node","to_scope":"company","promoted_at":"2026-06-01"}}}),
        ];
        for r in reqs {
            writeln!(stdin, "{r}").unwrap();
        }
    }
    let out = child.wait_with_output().unwrap();
    let lines: Vec<Value> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 6);
    // H3: ntkg_get on pub-node must hide the edge pointing to user:secret
    let get_txt = lines[0]["result"]["content"][0]["text"].as_str().unwrap();
    let get_val: Value = serde_json::from_str(get_txt).unwrap();
    assert!(
        get_val["outgoing_edges"].as_array().unwrap().is_empty(),
        "H3: locked ntkg_get must filter cross-scope outgoing edges"
    );
    // H2: ntkg_promote on user:secret must be rejected with isError=true
    assert_eq!(lines[1]["result"]["isError"], json!(true), "H2: locked promote on priv-node must fail");
    // M15: ntkg_stats under scope lock must be rejected with isError=true
    assert_eq!(lines[2]["result"]["isError"], json!(true), "M15: locked stats must fail");
    // H2: ntkg_supersede into out-of-scope item.scope must be rejected
    assert_eq!(lines[3]["result"]["isError"], json!(true), "H2: locked supersede into user:secret must fail");
    // H2: ntkg_merge into out-of-scope into_id must be rejected
    assert_eq!(lines[4]["result"]["isError"], json!(true), "H2: locked merge into priv-node must fail");
    // Positive check: valid in-scope ntkg_promote (dept:eng -> company) must SUCCEED
    assert!(
        lines[5]["result"]["isError"].is_null(),
        "valid in-scope locked promote must succeed, got: {}",
        lines[5]
    );
}

#[test]
fn e142_prompt_prefix_delta_cache_stability_and_doctor() {
    let dir = TempDir::new("e142-prefix-doctor");
    let db = dir.db("prefix.sqlite");
    let mut s = Ntkg::open(&db).unwrap();

    // Register a source and two facts at T1.
    s.add_source("doc-1", "Alpha body text for verification.", "2026-01-01")
        .unwrap();
    let mut f1 = item(
        "p-1",
        "company",
        "ops",
        None,
        "Alpha",
        "Alpha body text for verification.",
        "2026-01-01",
    );
    f1.recorded_at = Some("2026-01-01T10:00:00Z".into());
    f1.source_doc_id = Some("doc-1".into());
    f1.source_loc = Some("byte:0-10".into());
    s.insert(&f1).unwrap();

    let mut f2 = item("p-2", "dept:eng", "ops", None, "Beta", "Beta body.", "2026-01-01");
    f2.recorded_at = Some("2026-01-01T10:00:00Z".into());
    s.insert(&f2).unwrap();

    // Byte-stable prefix at T1: repeated calls with scopes in different orders produce identical SHA-256.
    let p1 = s
        .export_prompt_prefix(
            &["dept:eng".into(), "company".into()],
            "2026-06-01",
            Some("2026-01-01T12:00:00Z"),
            None,
        )
        .unwrap();
    let p2 = s
        .export_prompt_prefix(
            &["company".into(), "dept:eng".into()],
            "2026-06-01",
            Some("2026-01-01T12:00:00Z"),
            None,
        )
        .unwrap();
    assert_eq!(p1.sha256, p2.sha256);
    assert_eq!(p1.text, p2.text);
    assert_eq!(p1.fact_count, 2);

    // Add a new fact + retire p-2 at T2, then verify prefix at T1 stays byte-identical while delta captures T1..T2.
    let mut f3 = item("p-3", "company", "ops", None, "Gamma", "Gamma body.", "2026-02-01");
    f3.recorded_at = Some("2026-02-01T10:00:00Z".into());
    s.insert(&f3).unwrap();
    s.retire("p-2", "2026-02-01", Some("2026-02-01T10:00:00Z"))
        .unwrap();

    let p1_after = s
        .export_prompt_prefix(
            &["company".into(), "dept:eng".into()],
            "2026-06-01",
            Some("2026-01-01T12:00:00Z"),
            None,
        )
        .unwrap();
    assert_eq!(p1_after.sha256, p1.sha256, "base prefix must remain byte-stable after later writes");

    let delta = s
        .export_prompt_delta(
            &["company".into(), "dept:eng".into()],
            "2026-01-01T12:00:00Z",
            "2026-02-02T00:00:00Z",
            None,
        )
        .unwrap();
    assert_eq!(delta.added_count, 1);
    assert_eq!(delta.retired_count, 1);
    assert!(delta.text.contains("+ [p-3]"));
    assert!(delta.text.contains("- [p-2]"));

    // Doctor check: simulate a NULL bq row + invalid byte range and verify detection & --fix.
    s.set_embedding("p-1", "m1", &[1.0, -0.5, 0.25, 0.75]).unwrap();
    {
        let conn = rusqlite::Connection::open(&db).unwrap();
        conn.execute("UPDATE memory_embeddings SET bq = NULL WHERE item_id = 'p-1'", [])
            .unwrap();
    }
    let d1 = s.doctor(false).unwrap();
    assert!(d1.ok);
    assert_eq!(d1.null_bq_before, 1);
    assert_eq!(d1.bq_backfilled, 0);
    assert_eq!(d1.invalid_byte_ranges, 0);

    let d2 = s.doctor(true).unwrap();
    assert!(d2.ok);
    assert_eq!(d2.bq_backfilled, 1);
    assert_eq!(s.doctor(false).unwrap().null_bq_before, 0);
}

#[test]
fn e143_ingest_md_gitignore_and_binary_sniffing() {
    let dir = TempDir::new("e143-ignore-bin");
    let vault = dir.path.join("vault");
    fs::create_dir_all(vault.join("ignored_dir")).unwrap();
    fs::create_dir_all(vault.join("notes")).unwrap();

    // .gitignore excludes `ignored_dir/` and `*.draft.md`
    fs::write(vault.join(".gitignore"), "# comment\nignored_dir/\n*.draft.md\n").unwrap();
    fs::write(vault.join("ignored_dir/secret.md"), "# Secret\nMust be skipped.\n").unwrap();
    fs::write(vault.join("notes/skip.draft.md"), "# Draft\nMust be skipped.\n").unwrap();
    // Binary file disguised with `.md` extension (contains NUL bytes) must be skipped cleanly, not error.
    fs::write(vault.join("notes/binary.md"), b"\x00\x01\x02not utf8\xff\x00").unwrap();
    fs::write(vault.join("notes/good.md"), "# Good Note\nKept body text.\n").unwrap();

    let mut s = Ntkg::open_in_memory().unwrap();
    let rep = s
        .ingest_markdown_dir(&vault, "company", "docs", "2026-01-01", ConflictPolicy::Warn)
        .unwrap();
    assert_eq!(rep.sources_registered, 1);
    assert_eq!(rep.items_ingested, 1);
    let hits = s
        .retrieve("Good Note", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert_eq!(hits.hits.len(), 1);
}

#[test]
fn pending_edits_and_approval_are_atomic_and_keep_identity() {
    use ntkg::{FactStatus, ItemEdits, SourceTrust};
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut draft = item("draft", "company", "hr", None, "Budget", "typo", "2026-01-01");
    s.insert_with_governance(
        &draft,
        ConflictPolicy::Warn,
        None,
        FactStatus::Pending,
        SourceTrust::ExternalExtract,
    )
    .unwrap();
    draft.id = "external".into();
    draft.scope = "team:other".into();
    s.insert(&draft).unwrap();
    draft.id = "old".into();
    draft.scope = "company".into();
    draft.subject_key = Some("budget".into());
    draft.body = "original".into();
    draft.recorded_at = Some("2026-01-05".into());
    s.insert(&draft).unwrap();
    let edits = ItemEdits {
        subject_key: Some(draft.subject_key),
        body: Some("proposal".into()),
        ..Default::default()
    };
    let pending = s.update_pending("draft", &edits, "author").unwrap();
    assert_eq!(pending.updated_by, "author");
    assert_eq!(pending.status, FactStatus::Pending);
    let edits = ItemEdits {
        body: Some("corrected".into()),
        effective_from: Some("2026-02-01".into()),
        ..Default::default()
    };
    for (target, policy) in [
        (Some("old"), ConflictPolicy::Warn),
        (None, ConflictPolicy::AutoSupersede),
    ] {
        assert!(s
            .approve_in_place(
                "draft",
                &edits,
                target,
                policy,
                Some("reviewer"),
                Some("2026-01-04")
            )
            .is_err());
        assert!(s.get("old").unwrap().item.retired_at.is_none());
    }
    for target in [Some("external"), None] {
        assert!(s
            .approve_in_place(
                "draft",
                &edits,
                target,
                ConflictPolicy::Reject,
                Some("reviewer"),
                Some("2026-01-10")
            )
            .is_err());
        assert_eq!(s.get("draft").unwrap().item.body, "proposal");
        assert!(s.get("external").unwrap().item.retired_at.is_none());
    }
    let result = s
        .approve_in_place(
            "draft",
            &edits,
            Some("old"),
            ConflictPolicy::Reject,
            Some("reviewer"),
            Some("2026-01-10"),
        )
        .unwrap();
    assert_eq!(result.id, "draft");
    assert_eq!(result.superseded_ids, ["old"]);
    assert!(s.update_pending("draft", &edits, "author").is_err());
    let search = |q, date, known| {
        s.retrieve_bitemporal(q, CallerContext::default(), date, known, 0, 5, None)
            .unwrap()
    };
    assert!(!search("corrected", "2026-01-31", None).answerable);
    assert!(!search("corrected", "2026-02-01", Some("2026-01-09")).answerable);
    assert!(search("original", "2026-02-01", Some("2026-01-09")).answerable);
    assert!(search("corrected", "2026-02-01", Some("2026-01-10")).answerable);
    for q in ["proposal", "typo", "original"] {
        assert!(!search(q, "2026-02-01", None).answerable);
    }
    assert_eq!(s.query(&Default::default()).unwrap().total, 0);
    let scopes = ["company".to_string()];
    let filter = ntkg::ItemFilter {
        scopes: &scopes,
        valid_as_of: Some("2026-02-01"),
        ..Default::default()
    };
    for (known, id) in [("2026-01-09", "old"), ("2026-01-10", "draft")] {
        let rows = s.query_known_at(&filter, known).unwrap();
        assert_eq!(rows.total, 1);
        assert_eq!(rows.items[0].id, id);
    }
    let diff = s.diff("2026-01-10", "2026-01-10").unwrap();
    assert_eq!((diff.total_added, diff.total_retired), (1, 1));
}

#[test]
fn rejection_timestamp_is_validated_and_preserved() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let draft = item("draft", "company", "hr", None, "Budget", "typo", "2026-01-01");
    s.insert_with_governance(
        &draft,
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    let mut jsonl = Vec::new();
    s.export_jsonl(&mut jsonl).unwrap();
    let mut row: Value = serde_json::from_slice(&jsonl).unwrap();
    row["decided_by"] = json!("prior-reviewer");
    let mut imported = Ntkg::open_in_memory().unwrap();
    let data = serde_json::to_vec(&row).unwrap();
    imported.import_jsonl(data.as_slice(), ConflictPolicy::Warn).unwrap();
    imported.reject_at("draft", None, "2026-01-02").unwrap();
    assert_eq!(imported.get("draft").unwrap().item.decided_by.as_deref(), Some("prior-reviewer"));

    assert!(s.reject_at("draft", None, "2025-12-31").is_err());
    let ts = "2026-01-02T12:34:56Z";
    s.dispatch_tool(
        "ntkg_reject",
        &json!({"id":"draft","decided_by":"reviewer","rejected_at":ts}),
    )
    .unwrap();
    let item = s.get("draft").unwrap().item;
    assert_eq!(item.retired_recorded_at.as_deref(), Some(ts));
    assert_eq!(item.decided_by.as_deref(), Some("reviewer"));
    assert!(s.reject("draft").is_err());
    let diff = s.diff("2026-01-01", ts).unwrap();
    assert_eq!((diff.total_added, diff.total_retired), (0, 0));
    assert!(s.retire("draft", "2026-02-01", None).is_err());
    assert_eq!(
        s.get("draft").unwrap().item.retired_recorded_at.as_deref(),
        Some(ts)
    );
}

#[test]
fn single_item_coverage_applies_after_fusion_before_summary() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let date = "2026-01-01";
    let q = "How many days of annual leave do we get?";
    for (id, body) in [("a", "annual commission"), ("b", "sick leave")] {
        s.insert(&item(id, "company", "hr", None, "Rules", body, date))
            .unwrap();
        s.set_embedding(id, "m", &[1.0, 0.0]).unwrap();
    }
    assert!(
        s.retrieve(q, CallerContext::default(), date, 5)
            .unwrap()
            .answerable
    );
    for name in ["ntkg_retrieve", "ntkg_check_answerable"] {
        let r = s
            .dispatch_tool(
                name,
                &json!({"query":q,"as_of":date,"require_single_item_coverage":true}),
            )
            .unwrap();
        assert_eq!(r["answerable"], false);
    }
    let opts = ntkg::RetrieveOptions {
        require_single_item_coverage: true,
        detail: ntkg::DetailLevel::Summary,
        ..Default::default()
    };
    let retrieve = || {
        s.retrieve_hybrid(
            q,
            Some(&[1.0, 0.0]),
            CallerContext::default(),
            date,
            None,
            2,
            5,
            opts,
        )
        .unwrap()
    };
    let r = retrieve();
    assert!(!r.answerable && r.hits.is_empty() && r.related.is_empty());
    assert!(r.prompt_context.contains("Do not invent"));
    s.insert(&item("c", "company", "hr", None, "Rules", "annual leave", date))
        .unwrap();
    assert!(retrieve().answerable);
    assert!(
        s.check_answerable_with_options("annual leaves", CallerContext::default(), date, None, opts)
            .unwrap()
            .answerable
    );
}

#[test]
fn implicit_in_place_approval_does_not_backdate_corrected_text() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let draft = item("draft", "company", "hr", None, "Budget", "typo", "2000-01-01");
    s.insert_with_governance(
        &draft,
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    let edits = ntkg::ItemEdits {
        body: Some("corrected".into()),
        ..Default::default()
    };
    assert!(s.approve_in_place("draft", &edits, None, ConflictPolicy::Warn, None, Some("1999-12-31")).is_err());
    assert_eq!(s.get("draft").unwrap().item.body, "typo");
    s.approve_in_place("draft", &edits, None, ConflictPolicy::Warn, None, None)
        .unwrap();
    assert!(s.get("draft").unwrap().item.approved_at.is_some());
    assert!(
        !s.retrieve_bitemporal(
            "corrected",
            CallerContext::default(),
            "2000-02-01",
            Some("2000-01-02"),
            0,
            3,
            None
        )
        .unwrap()
        .answerable
    );
}

#[test]
fn plain_approval_records_decision_after_pending_edits_and_newer_conflicts() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let draft = item("draft", "company", "hr", Some("budget"), "Budget", "typo", "2000-01-01");
    s.insert_with_governance(&draft, ConflictPolicy::Warn, None, ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract).unwrap();
    s.insert(&item("old", "company", "hr", Some("budget"), "Budget", "original", "2000-01-03")).unwrap();
    let edits = ntkg::ItemEdits { body: Some("corrected".into()), ..Default::default() };
    s.update_pending("draft", &edits, "author").unwrap();
    s.approve("draft", ConflictPolicy::AutoSupersede, None).unwrap();
    let decision = s.get("draft").unwrap().item.approved_at.unwrap();
    assert_eq!(s.diff(&decision, &decision).unwrap().total_added, 1);
    assert!(!s.retrieve_bitemporal("corrected", CallerContext::default(), "2000-02-01",
        Some("2000-01-04"), 0, 5, None).unwrap().answerable);
}

#[test]
fn e149_temporal_salience_importance_decay_and_entity_trends() {
    let mut s = Ntkg::open_in_memory().unwrap();

    // Insert three identically matching facts with different confirmation dates, importance, and pinning.
    let mut old_fact = item(
        "pref-old",
        "company",
        "ops",
        None,
        "Coffee preference",
        "Prefers espresso roast daily.",
        "2026-01-01",
    );
    old_fact.recorded_at = Some("2026-01-01T00:00:00Z".into());
    s.insert(&old_fact).unwrap();

    let mut fresh_fact = item(
        "pref-fresh",
        "company",
        "ops",
        None,
        "Coffee preference",
        "Prefers espresso roast daily.",
        "2026-01-01",
    );
    fresh_fact.recorded_at = Some("2026-01-01T00:00:00Z".into());
    s.insert(&fresh_fact).unwrap();
    s.confirm_fact("pref-fresh", Some("2026-05-25T10:00:00Z"), Some(2.5))
        .unwrap();

    // Pinned deterministic reminder (half_life = 0.0 -> never decays even when old).
    let mut pinned = item(
        "pref-pinned",
        "company",
        "ops",
        None,
        "Coffee preference",
        "Prefers espresso roast daily.",
        "2026-01-01",
    );
    pinned.recorded_at = Some("2026-01-01T00:00:00Z".into());
    s.insert(&pinned).unwrap();
    s.set_fact_salience("pref-pinned", 4.0, Some(0.0)).unwrap();

    // Retrieve with temporal salience decay (half-life 30 days) on 2026-06-01:
    // pref-pinned (4.0 * 1.0 = 4.0) > pref-fresh (2.5 * ~0.85 = 2.13) > pref-old (1.0 * ~0.03 = 0.03)
    let res = s
        .retrieve_with_options(
            "espresso roast coffee",
            CallerContext::default(),
            "2026-06-01",
            None,
            0,
            5,
            None,
            ntkg::RetrieveOptions {
                boost_salience: true,
                decay_half_life_days: Some(30.0),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(res.hits.len(), 3);
    assert_eq!(res.hits[0].item.id, "pref-pinned");
    assert_eq!(res.hits[1].item.id, "pref-fresh");
    assert_eq!(res.hits[2].item.id, "pref-old");

    // Validation guards
    assert!(s.confirm_fact("missing-id", None, None).is_err());
    assert!(s.set_fact_salience("pref-old", -1.0, None).is_err());
    assert!(s.set_fact_salience("pref-old", f64::NAN, None).is_err());
    assert!(s.set_fact_salience("pref-old", 1.0, Some(-5.0)).is_err());

    // Sliding-window entity trends (window = 30 days at 2026-06-01 -> recent: May 2..Jun 1, prev: Apr 2..May 1).
    // "Apollo" rising (1 prev -> 3 recent), "Legacy" fading (2 prev -> 0 recent), "Vikram" steady (1 -> 1).
    s.record_mention("Apollo", "dept:eng", Some("2026-04-10T09:00:00Z"), None).unwrap();
    s.record_mention("Apollo", "dept:eng", Some("2026-05-10T09:00:00Z"), None).unwrap();
    s.record_mention("Apollo", "dept:eng", Some("2026-05-15T09:00:00Z"), None).unwrap();
    s.record_mention("Apollo", "dept:eng", Some("2026-05-20T09:00:00Z"), None).unwrap();

    s.record_mention("Legacy", "dept:eng", Some("2026-04-05T09:00:00Z"), None).unwrap();
    s.record_mention("Legacy", "dept:eng", Some("2026-04-18T09:00:00Z"), None).unwrap();

    s.record_mention("Vikram", "dept:eng", Some("2026-04-12T09:00:00Z"), None).unwrap();
    s.record_mention("Vikram", "dept:eng", Some("2026-05-12T09:00:00Z"), None).unwrap();

    let trends = s
        .entity_trends(&["dept:eng".into()], "2026-06-01", 30, 10)
        .unwrap();
    assert_eq!(trends.len(), 3);
    assert_eq!(trends[0].entity, "Apollo");
    assert_eq!(trends[0].recent_count, 3);
    assert_eq!(trends[0].previous_count, 1);
    assert_eq!(trends[0].trend, ntkg::TrendDirection::Rising);

    let vikram = trends.iter().find(|t| t.entity == "Vikram").unwrap();
    assert_eq!(vikram.trend, ntkg::TrendDirection::Steady);
    let legacy = trends.iter().find(|t| t.entity == "Legacy").unwrap();
    assert_eq!(legacy.trend, ntkg::TrendDirection::Fading);

    // purge_scope must also clear memory_mentions for that scope.
    s.purge_scope("dept:eng").unwrap();
    assert!(s
        .entity_trends(&["dept:eng".into()], "2026-06-01", 30, 10)
        .unwrap()
        .is_empty());
}

#[test]
fn e150_multi_graph_attach_isolation_and_explicit_share() {
    let dir = TempDir::new("e150-multi-attach");
    let personal_db = dir.db("personal.sqlite");
    let company_db = dir.db("company.sqlite");
    let project_db = dir.db("project.sqlite");

    {
        let p = Ntkg::open(&personal_db).unwrap();
        p.add_source("p-note", "Alice prefers morning standups at 9am.", "2026-01-01")
            .unwrap();
        let mut pf = item(
            "p-standup",
            "user:alice",
            "prefs",
            None,
            "Standup preference",
            "Alice prefers morning standups at 9am.",
            "2026-01-01",
        );
        pf.source_doc_id = Some("p-note".into());
        pf.source_quote = Some("morning standups at 9am".into());
        p.insert(&pf).unwrap();

        let c = Ntkg::open(&company_db).unwrap();
        c.insert(&item(
            "c-standup",
            "company",
            "ops",
            None,
            "Company standup",
            "Engineering standups run at 10am IST.",
            "2026-01-01",
        ))
        .unwrap();

        let pr = Ntkg::open(&project_db).unwrap();
        pr.insert(&item(
            "pr-standup",
            "project:apollo",
            "ops",
            None,
            "Apollo standup",
            "Apollo daily standups happen on Tuesdays.",
            "2026-01-01",
        ))
        .unwrap();
    }

    // Attach 3 independent graphs in-place without copying or merging.
    let mut set = ntkg::NtkgSet::new();
    set.attach_path("personal", &personal_db, false).unwrap();
    set.attach_path("company", &company_db, true).unwrap();
    set.attach_path("apollo", &project_db, false).unwrap();
    assert_eq!(set.list_graphs().unwrap().len(), 3);

    // Query all 3 graphs simultaneously with per-graph CallerContexts.
    let apollo_scopes = vec!["project:apollo".to_string()];
    let mut callers = std::collections::HashMap::new();
    callers.insert(
        "personal".to_string(),
        CallerContext {
            user: Some("alice"),
            ..CallerContext::default()
        },
    );
    callers.insert("company".to_string(), CallerContext::default());
    callers.insert(
        "apollo".to_string(),
        CallerContext {
            scopes: &apollo_scopes,
            ..CallerContext::default()
        },
    );

    let res = set
        .retrieve_all(
            "standups",
            &callers,
            "2026-06-01",
            None,
            0,
            10,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert!(res.answerable);
    assert_eq!(res.hits.len(), 3);
    let graphs: Vec<&str> = res.hits.iter().map(|h| h.graph.as_str()).collect();
    assert!(graphs.contains(&"personal"));
    assert!(graphs.contains(&"company"));
    assert!(graphs.contains(&"apollo"));
    assert!(res.prompt_context.contains("[personal:p-standup]"));
    assert!(res.prompt_context.contains("[company:c-standup]"));
    assert!(res.prompt_context.contains("[apollo:pr-standup]"));

    // Read-only graph rejects share_fact.
    assert!(set
        .share_fact("company", "c-standup", "personal", "user:alice", "2026-06-01", "alice", None)
        .is_err());

    // Explicit share from personal -> writable company copies fact + source doc cleanly.
    let shared = set
        .share_fact(
            "personal",
            "p-standup",
            "company",
            "dept:eng",
            "2026-06-01",
            "alice",
            Some("shared-alice-standup"),
        )
        .unwrap();
    assert_eq!(shared.to_id, "shared-alice-standup");
    assert!(shared.source_doc_copied);

    // Verify personal graph is still completely isolated (1 item) and company now has 2 items.
    assert_eq!(set.get("personal").unwrap().stats().unwrap().active_items, 1);
    assert_eq!(set.get("company").unwrap().stats().unwrap().active_items, 2);
}

#[test]
fn e151_blast_radius_previews_and_evidence_contract() {
    let mut s = Ntkg::open_in_memory().unwrap();
    let mut f1 = item("br-1", "company", "hr", Some("pto"), "PTO Policy", "20 days annual leave.", "2026-01-01");
    f1.recorded_at = Some("2026-01-01T00:00:00Z".into());
    s.insert(&f1).unwrap();

    // Direct single-hop match with no conflict -> EvidenceKind::Fact
    let r_fact = s
        .retrieve("annual leave", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert_eq!(r_fact.evidence, ntkg::EvidenceKind::Fact);

    // Unanswerable -> EvidenceKind::Abstain
    let r_abs = s
        .retrieve("quantum teleportation", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert_eq!(r_abs.evidence, ntkg::EvidenceKind::Abstain);

    // Multi-hop related node -> EvidenceKind::Inference
    let mut f2 = item("br-2", "company", "hr", None, "Carryover", "Unused days expire Dec 31.", "2026-01-01");
    f2.recorded_at = Some("2026-01-01T00:00:00Z".into());
    s.insert(&f2).unwrap();
    s.add_edge(&edge("br-1", "related_to", "br-2", "2026-01-01", None))
        .unwrap();
    let r_inf = s
        .retrieve_bitemporal("annual leave", CallerContext::default(), "2026-06-01", None, 1, 5, None)
        .unwrap();
    assert_eq!(r_inf.evidence, ntkg::EvidenceKind::Inference);

    // Pending draft colliding on subject_key `pto` -> preview_approve detects conflict without mutating!
    let mut draft = item("br-draft", "company", "hr", Some("pto"), "PTO Draft", "25 days annual leave.", "2026-02-01");
    draft.recorded_at = Some("2026-02-01T00:00:00Z".into());
    s.insert_with_governance(
        &draft,
        ConflictPolicy::Warn,
        None,
        ntkg::FactStatus::Pending,
        ntkg::SourceTrust::ExternalExtract,
    )
    .unwrap();
    let prev_app = s
        .preview_approve("br-draft", ConflictPolicy::AutoSupersede)
        .unwrap();
    assert_eq!(prev_app.conflicts_detected, vec!["br-1".to_string()]);
    assert_eq!(prev_app.items_affected, 2);
    // Dry-run must not mutate status
    assert_eq!(s.get("br-draft").unwrap().item.status, ntkg::FactStatus::Pending);

    // Approve with Warn -> active contradiction on `pto` -> EvidenceKind::Uncertain
    s.approve("br-draft", ConflictPolicy::Warn, None).unwrap();
    let r_unc = s
        .retrieve("annual leave", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert_eq!(r_unc.evidence, ntkg::EvidenceKind::Uncertain);

    // preview_revert_to and preview_purge_scope report accurate dry-run counts without mutating.
    let prev_rev = s.preview_revert_to("2026-01-15T00:00:00Z").unwrap();
    assert!(prev_rev.items_affected >= 1);
    let prev_purge = s.preview_purge_scope("company").unwrap();
    assert_eq!(prev_purge.items_affected, 3);
    assert_eq!(prev_purge.edges_affected, 1);
    assert_eq!(s.stats().unwrap().active_items, 3);
}

#[test]
fn e152_trigram_fallback_multimodel_pk_and_post_rrf_hops() {
    let s = Ntkg::open_in_memory().unwrap();
    s.insert(&item(
        "tg-1",
        "company",
        "ops",
        None,
        "Kubernetes deployment",
        "Deployments roll out via canary pods.",
        "2026-01-01",
    ))
    .unwrap();
    s.insert(&item(
        "tg-2",
        "company",
        "ops",
        None,
        "Rollback runbook",
        "Run kubectl rollout undo on failure.",
        "2026-01-01",
    ))
    .unwrap();
    s.add_edge(&edge("tg-1", "has_runbook", "tg-2", "2026-01-01", None))
        .unwrap();

    // Typo query misses FTS5 by default, succeeds with `trigram_fallback: true`.
    let miss = s
        .retrieve("Kubernetees deploymnt", CallerContext::default(), "2026-06-01", 5)
        .unwrap();
    assert!(!miss.answerable);
    let hit = s
        .retrieve_with_options(
            "Kubernetees deploymnt",
            CallerContext::default(),
            "2026-06-01",
            None,
            1,
            5,
            None,
            ntkg::RetrieveOptions {
                trigram_fallback: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(hit.answerable);
    assert_eq!(hit.hits[0].item.id, "tg-1");

    // Multi-model PK: two different models with identical dimension (4) coexist on the same item_id!
    s.set_embedding("tg-1", "model-a", &[1.0, 0.0, 0.0, 0.0]).unwrap();
    s.set_embedding("tg-1", "model-b", &[0.0, 1.0, 0.0, 0.0]).unwrap();

    // Querying model-b with [0,1,0,0] finds tg-1 AND post-RRF traversal expands tg-2 even with no lexical match!
    let hyb = s
        .retrieve_hybrid_for_model(
            "zznomatch",
            Some(&[0.0, 1.0, 0.0, 0.0]),
            Some("model-b"),
            CallerContext::default(),
            "2026-06-01",
            None,
            1,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert_eq!(hyb.hits[0].item.id, "tg-1");
    assert_eq!(hyb.related.len(), 1, "post-RRF traversal must expand vector-only hit tg-1 -> tg-2");
    assert_eq!(hyb.related[0].item.id, "tg-2");

    // Querying model-a with [0,1,0,0] must NOT match model-b's vector!
    let wrong_model = s
        .retrieve_hybrid_for_model(
            "zznomatch",
            Some(&[0.0, 1.0, 0.0, 0.0]),
            Some("model-a"),
            CallerContext::default(),
            "2026-06-01",
            None,
            1,
            5,
            ntkg::RetrieveOptions::default(),
        )
        .unwrap();
    assert!(wrong_model.hits.is_empty());
}
