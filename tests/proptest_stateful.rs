use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use ntkg::{CallerContext, ConflictPolicy, MemoryEdge, NewMemoryItem, Ntkg};
use proptest::prelude::*;

static TMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

struct TempDb {
    dir: PathBuf,
    path: PathBuf,
}

impl TempDb {
    fn new(tag: &str) -> Self {
        let n = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "ntkg-proptest-{tag}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite");
        Self { dir, path }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Clone, Debug)]
struct OracleItem {
    scope: String,
    effective_from: String,
    recorded_at: String,
    retired_at: Option<String>,
    retired_recorded_at: Option<String>,
}

impl OracleItem {
    fn visible_at(&self, as_of: &str, known_as_of: Option<&str>) -> bool {
        if self.effective_from.as_str() > as_of {
            return false;
        }
        if let Some(k) = known_as_of {
            if self.recorded_at.as_str() > k {
                return false;
            }
            let retired_known = self
                .retired_recorded_at
                .as_deref()
                .map(|rr| rr <= k)
                .unwrap_or(false);
            if retired_known {
                if let Some(ra) = self.retired_at.as_deref() {
                    if ra <= as_of {
                        return false;
                    }
                }
            }
        } else if let Some(ra) = self.retired_at.as_deref() {
            if ra <= as_of {
                return false;
            }
        }
        true
    }

    fn allowed_for(&self, team: Option<&str>, user: Option<&str>) -> bool {
        if self.scope == "company" {
            return true;
        }
        if let Some(t) = team {
            if self.scope == format!("dept:{t}") {
                return true;
            }
        }
        if let Some(u) = user {
            if self.scope == format!("user:{u}") {
                return true;
            }
        }
        false
    }
}

#[derive(Clone, Debug)]
enum Op {
    Insert {
        scope_idx: usize,
        key_idx: usize,
        eff_day: u8,
        rec_day: u8,
        auto_supersede: bool,
    },
    Retire {
        target_idx: usize,
        ret_day: u8,
        ret_rec_day: u8,
    },
    Supersede {
        target_idx: usize,
        eff_day: u8,
        rec_day: u8,
    },
    AddEdge {
        from_idx: usize,
        to_idx: usize,
        eff_day: u8,
    },
    Vacuum,
}

fn day_str(d: u8) -> String {
    // Valid dates in 2026-01-01 .. 2026-06-28
    let month = (d / 28) % 6 + 1;
    let day = (d % 28) + 1;
    format!("2026-{month:02}-{day:02}")
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0usize..3, 0usize..4, 0u8..168, 0u8..168, any::<bool>()).prop_map(
            |(scope_idx, key_idx, eff_day, rec_day, auto_supersede)| Op::Insert {
                scope_idx,
                key_idx,
                eff_day,
                rec_day,
                auto_supersede,
            }
        ),
        (0usize..12, 0u8..168, 0u8..168).prop_map(|(target_idx, ret_day, ret_rec_day)| Op::Retire {
            target_idx,
            ret_day,
            ret_rec_day,
        }),
        (0usize..12, 0u8..168, 0u8..168).prop_map(|(target_idx, eff_day, rec_day)| Op::Supersede {
            target_idx,
            eff_day,
            rec_day,
        }),
        (0usize..12, 0usize..12, 0u8..168).prop_map(|(from_idx, to_idx, eff_day)| Op::AddEdge {
            from_idx,
            to_idx,
            eff_day,
        }),
        Just(Op::Vacuum),
    ]
}

const SCOPES: [&str; 3] = ["company", "dept:eng", "user:alice"];
const KEYS: [&str; 4] = ["k0", "k1", "k2", "k3"];

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn prop_stateful_bitemporal_scope_and_vacuum_invariants(ops in prop::collection::vec(op_strategy(), 1..25)) {
        let tmp = TempDb::new("stateful");
        let mut store = Ntkg::open(&tmp.path).unwrap();
        let mut oracle: BTreeMap<String, OracleItem> = BTreeMap::new();
        let mut ids: Vec<String> = Vec::new();
        let mut seq = 0usize;

        for op in ops {
            match op {
                Op::Insert { scope_idx, key_idx, eff_day, rec_day, auto_supersede } => {
                    seq += 1;
                    let id = format!("f{seq}");
                    let scope = SCOPES[scope_idx].to_string();
                    let key = KEYS[key_idx].to_string();
                    let eff = day_str(eff_day);
                    let rec = day_str(rec_day);
                    let policy = if auto_supersede {
                        ConflictPolicy::AutoSupersede
                    } else {
                        ConflictPolicy::Warn
                    };
                    let item = NewMemoryItem {
                        id: id.clone(),
                        scope: scope.clone(),
                        category: "ops".into(),
                        subject_key: Some(key),
                        title: format!("QuantumPolicy {id}"),
                        body: format!("Unique marker quantumtoken for item {id}."),
                        source_doc_id: None,
                        source_quote: None,
                        source_loc: None,
                        effective_from: eff.clone(),
                        recorded_at: Some(rec.clone()),
                        retired_at: None,
                        retired_recorded_at: None,
                        replaced_by: None,
                        updated_by: "proptest".into(),
                    };
                    let out = store.insert_checked(&item, policy).unwrap();
                    for sup_id in &out.superseded_ids {
                        if let Some(o) = oracle.get_mut(sup_id) {
                            o.retired_at = Some(eff.clone());
                            o.retired_recorded_at = Some(rec.clone());
                        }
                    }
                    oracle.insert(
                        id.clone(),
                        OracleItem {
                            scope,
                            effective_from: eff,
                            recorded_at: rec,
                            retired_at: None,
                            retired_recorded_at: None,
                        },
                    );
                    ids.push(id);
                }
                Op::Retire { target_idx, ret_day, ret_rec_day } => {
                    if ids.is_empty() {
                        continue;
                    }
                    let target = &ids[target_idx % ids.len()];
                    let ret = day_str(ret_day);
                    let ret_rec = day_str(ret_rec_day);
                    let was_active = oracle[target].retired_at.is_none();
                    let res = store.retire(target, &ret, Some(&ret_rec));
                    if was_active {
                        res.unwrap();
                        let o = oracle.get_mut(target).unwrap();
                        o.retired_at = Some(ret);
                        o.retired_recorded_at = Some(ret_rec);
                    } else {
                        prop_assert!(res.is_err());
                    }
                }
                Op::Supersede { target_idx, eff_day, rec_day } => {
                    if ids.is_empty() {
                        continue;
                    }
                    let old_id = ids[target_idx % ids.len()].clone();
                    let was_active = oracle[&old_id].retired_at.is_none();
                    seq += 1;
                    let new_id = format!("f{seq}");
                    let scope = oracle[&old_id].scope.clone();
                    let eff = day_str(eff_day);
                    let rec = day_str(rec_day);
                    let new_item = NewMemoryItem {
                        id: new_id.clone(),
                        scope: scope.clone(),
                        category: "ops".into(),
                        subject_key: None,
                        title: format!("QuantumPolicy {new_id}"),
                        body: format!("Unique marker quantumtoken superseding {old_id}."),
                        source_doc_id: None,
                        source_quote: None,
                        source_loc: None,
                        effective_from: eff.clone(),
                        recorded_at: Some(rec.clone()),
                        retired_at: None,
                        retired_recorded_at: None,
                        replaced_by: None,
                        updated_by: "proptest".into(),
                    };
                    let res = store.supersede(&old_id, &new_item);
                    if was_active {
                        res.unwrap();
                        let o = oracle.get_mut(&old_id).unwrap();
                        o.retired_at = Some(eff.clone());
                        o.retired_recorded_at = Some(rec.clone());
                        oracle.insert(
                            new_id.clone(),
                            OracleItem {
                                scope,
                                effective_from: eff,
                                recorded_at: rec,
                                retired_at: None,
                                retired_recorded_at: None,
                            },
                        );
                        ids.push(new_id);
                    } else {
                        prop_assert!(res.is_err());
                    }
                }
                Op::AddEdge { from_idx, to_idx, eff_day } => {
                    if ids.len() < 2 {
                        continue;
                    }
                    let from_id = ids[from_idx % ids.len()].clone();
                    let to_id = ids[to_idx % ids.len()].clone();
                    if from_id == to_id {
                        continue;
                    }
                    let eff = day_str(eff_day);
                    store.add_edge(&MemoryEdge {
                        from_id,
                        rel_type: "RELATES_TO".into(),
                        to_id,
                        effective_from: eff.clone(),
                        retired_at: None,
                        recorded_at: Some(eff),
                        retired_recorded_at: None,
                        source_doc_id: None,
                        source_quote: None,
                        qualifiers: None,
                    }).unwrap();
                }
                Op::Vacuum => {
                    drop(store);
                    let raw = rusqlite::Connection::open(&tmp.path).unwrap();
                    raw.execute_batch("VACUUM;").unwrap();
                    drop(raw);
                    store = Ntkg::open(&tmp.path).unwrap();
                }
            }
        }

        // 1. Exact stats parity with oracle
        let st = store.stats().unwrap();
        let expected_active = oracle.values().filter(|o| o.retired_at.is_none()).count() as i64;
        let expected_retired = oracle.values().filter(|o| o.retired_at.is_some()).count() as i64;
        prop_assert_eq!(st.active_items, expected_active);
        prop_assert_eq!(st.retired_items, expected_retired);

        // 2. Bi-temporal + scope visibility parity across callers and dates
        let checkpoints = [
            ("2026-02-15", Some("2026-02-15")),
            ("2026-04-15", Some("2026-03-15")),
            ("2026-06-28", None),
        ];
        for (as_of, known) in checkpoints {
            for (team, user) in [(None, None), (Some("eng"), None), (None, Some("alice"))] {
                let caller = CallerContext { team, user, category: None, scopes: &[] };
                let res = store
                    .retrieve_bitemporal("quantumtoken", caller, as_of, known, 2, 50, None)
                    .unwrap();
                let got_ids: BTreeSet<String> = res.hits.iter().map(|h| h.item.id.clone()).collect();
                let expected_ids: BTreeSet<String> = oracle
                    .iter()
                    .filter(|(_, o)| o.visible_at(as_of, known) && o.allowed_for(team, user))
                    .map(|(id, _)| id.clone())
                    .collect();
                prop_assert_eq!(got_ids, expected_ids);
                // Related hops must also strictly obey scope + bi-temporal visibility
                for rel in &res.related {
                    let o = &oracle[&rel.item.id];
                    prop_assert!(o.visible_at(as_of, known));
                    prop_assert!(o.allowed_for(team, user));
                }
            }
        }

        // 3. Final VACUUM preserves exact FTS5 retrieval results
        let before: BTreeSet<String> = store
            .retrieve_bitemporal(
                "quantumtoken",
                CallerContext { team: Some("eng"), user: Some("alice"), category: None, scopes: &[] },
                "2026-06-28",
                None,
                2,
                50,
                None,
            )
            .unwrap()
            .hits
            .into_iter()
            .map(|h| h.item.id)
            .collect();
        drop(store);
        let raw = rusqlite::Connection::open(&tmp.path).unwrap();
        raw.execute_batch("VACUUM;").unwrap();
        drop(raw);
        let reopened = Ntkg::open(&tmp.path).unwrap();
        let after: BTreeSet<String> = reopened
            .retrieve_bitemporal(
                "quantumtoken",
                CallerContext { team: Some("eng"), user: Some("alice"), category: None, scopes: &[] },
                "2026-06-28",
                None,
                2,
                50,
                None,
            )
            .unwrap()
            .hits
            .into_iter()
            .map(|h| h.item.id)
            .collect();
        prop_assert_eq!(before, after);
    }

    #[test]
    fn prop_jsonl_export_import_lossless_roundtrip(
        items in prop::collection::vec((0usize..3, 0u8..168, any::<bool>()), 1..15)
    ) {
        let s1 = Ntkg::open_in_memory().unwrap();
        s1.add_source("doc-1", "Verbatim policy sentence for roundtrip.", "2026-01-01").unwrap();
        s1.add_alias("qt", "quantumtoken", "company").unwrap();

        for (i, (scope_idx, eff_day, retired)) in items.iter().enumerate() {
            let id = format!("rt-{i}");
            let eff = day_str(*eff_day);
            let ret = if *retired { Some("2026-06-20".to_string()) } else { None };
            s1.insert(&NewMemoryItem {
                id: id.clone(),
                scope: SCOPES[*scope_idx].into(),
                category: "hr".into(),
                subject_key: None,
                title: format!("Title {i}"),
                body: format!("Body quantumtoken {i}"),
                source_doc_id: Some("doc-1".into()),
                source_quote: Some("Verbatim policy sentence".into()),
                source_loc: Some(format!("line:{}", i + 1)),
                effective_from: eff.clone(),
                recorded_at: Some(eff),
                retired_at: ret.clone(),
                retired_recorded_at: ret,
                replaced_by: None,
                updated_by: "proptest".into(),
            }).unwrap();
        }
        if items.len() >= 2 {
            s1.add_edge(&MemoryEdge {
                from_id: "rt-0".into(),
                rel_type: "LINKS_TO".into(),
                to_id: "rt-1".into(),
                effective_from: "2026-01-01".into(),
                retired_at: None,
                recorded_at: Some("2026-01-02".into()),
                retired_recorded_at: None,
                source_doc_id: Some("doc-1".into()),
                source_quote: Some("Verbatim policy".into()),
                qualifiers: Some(serde_json::json!({"weight": 1})),
            }).unwrap();
        }

        let mut buf1 = Vec::new();
        s1.export_jsonl(&mut buf1).unwrap();

        let mut s2 = Ntkg::open_in_memory().unwrap();
        s2.import_jsonl(&buf1[..], ConflictPolicy::Warn).unwrap();

        let mut buf2 = Vec::new();
        s2.export_jsonl(&mut buf2).unwrap();

        prop_assert_eq!(
            serde_json::to_value(s1.stats().unwrap()).unwrap(),
            serde_json::to_value(s2.stats().unwrap()).unwrap()
        );
        prop_assert_eq!(String::from_utf8(buf1).unwrap(), String::from_utf8(buf2).unwrap());
    }

    #[test]
    fn prop_arbitrary_unicode_inputs_never_panic(
        id in "\\PC{0,24}",
        scope in "\\PC{0,24}",
        date in "\\PC{0,16}",
        title in "\\PC{0,40}",
        body in "\\PC{0,80}",
    ) {
        let s = Ntkg::open_in_memory().unwrap();
        let res = s.insert(&NewMemoryItem {
            id,
            scope,
            category: "fuzz".into(),
            subject_key: None,
            title,
            body,
            source_doc_id: None,
            source_quote: None,
            source_loc: None,
            effective_from: date,
            recorded_at: None,
            retired_at: None,
            retired_recorded_at: None,
            replaced_by: None,
            updated_by: "fuzz".into(),
        });
        // Must either succeed cleanly or return a structured error — never panic
        if let Err(e) = res {
            let _ = ntkg::classify_error(&e);
        }
    }
}
