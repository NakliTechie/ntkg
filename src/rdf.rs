//! Zero-dependency RDF-Turtle (`text/turtle`) interchange for `ntkg`.
//!
//! Exports and imports bi-temporal facts and edges using a clean `ntkg:` vocabulary
//! compatible with standard RDF/Turtle tools and Unity Ontology / OKF pipelines.

use std::collections::HashMap;
use std::io::{BufRead, Write};

use anyhow::Result;
use rusqlite::{params, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::error::{ErrorCode, NtkgError};
use crate::types::{ConflictPolicy, FactStatus, MemoryEdge, NewMemoryItem, SourceTrust};
use crate::{
    clean_new_item, insert_checked_tx_with_trust, sanitize, sanitize_id, sanitize_opt,
    validate_category_rule_tx, validate_date, validate_record_time, verify_quote_against_source,
    Ntkg, ITEM_COLS,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TtlExportReport {
    pub items_exported: usize,
    pub edges_exported: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TtlImportReport {
    pub items_imported: usize,
    pub edges_imported: usize,
    pub conflicts: Vec<String>,
    pub superseded_ids: Vec<String>,
}

fn ttl_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn ttl_unescape(s: &str) -> Result<String> {
    let inner = s
        .strip_prefix('"')
        .and_then(|r| r.strip_suffix('"'))
        .ok_or_else(|| {
            NtkgError::new(
                ErrorCode::ValidationError,
                format!("invalid Turtle string literal: {s}"),
                "Expected a double-quoted Turtle string literal.",
            )
        })?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('u') => {
                    let hex: String = chars.by_ref().take(4).collect();
                    if hex.len() != 4 {
                        return Err(NtkgError::new(
                            ErrorCode::ValidationError,
                            format!("incomplete \\u escape in Turtle string: {s}"),
                            "Use 4 hex digits after \\u in Turtle strings.",
                        )
                        .into());
                    }
                    let cp = u32::from_str_radix(&hex, 16).map_err(|_| {
                        NtkgError::new(
                            ErrorCode::ValidationError,
                            format!("invalid hex in \\u{hex} escape"),
                            "Use valid hexadecimal digits after \\u.",
                        )
                    })?;
                    let ch = char::from_u32(cp).ok_or_else(|| {
                        NtkgError::new(
                            ErrorCode::ValidationError,
                            format!("invalid Unicode scalar value \\u{hex}"),
                            "Use a valid Unicode scalar value.",
                        )
                    })?;
                    out.push(ch);
                }
                Some(other) => {
                    return Err(NtkgError::new(
                        ErrorCode::ValidationError,
                        format!("unsupported escape sequence \\{other} in Turtle string"),
                        "Use standard Turtle escapes (\\\\, \\\", \\n, \\r, \\t, \\uXXXX).",
                    )
                    .into());
                }
                None => {
                    return Err(NtkgError::new(
                        ErrorCode::ValidationError,
                        "trailing backslash in Turtle string",
                        "Escape backslashes as \\\\.",
                    )
                    .into());
                }
            }
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

fn iri_encode(id: &str) -> String {
    let mut out = String::with_capacity(id.len());
    for b in id.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl Ntkg {
    /// Export all facts and edges as deterministic RDF-Turtle (`text/turtle`).
    pub fn export_ttl<W: Write>(&self, mut writer: W) -> Result<TtlExportReport> {
        writeln!(writer, "@prefix ntkg: <https://ntkg.dev/vocab#> .")?;
        writeln!(writer, "@prefix item: <https://ntkg.dev/item/> .")?;
        writeln!(writer, "@prefix edge: <https://ntkg.dev/edge/> .")?;
        writeln!(writer, "@prefix rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .")?;
        writeln!(writer)?;

        let sql = format!("SELECT {ITEM_COLS} FROM memory_items ORDER BY recorded_at ASC, id ASC");
        let mut stmt = self.conn.prepare(&sql)?;
        let mut items_exported = 0usize;
        for row in stmt.query_map([], crate::row_to_item)? {
            let it = row?;
            let subj = format!("<https://ntkg.dev/item/{}>", iri_encode(&it.id));
            writeln!(writer, "{subj} a ntkg:Fact ;")?;
            writeln!(writer, "    ntkg:id {} ;", ttl_escape(&it.id))?;
            writeln!(writer, "    ntkg:scope {} ;", ttl_escape(&it.scope))?;
            writeln!(writer, "    ntkg:category {} ;", ttl_escape(&it.category))?;
            if let Some(ref sk) = it.subject_key {
                writeln!(writer, "    ntkg:subjectKey {} ;", ttl_escape(sk))?;
            }
            writeln!(writer, "    ntkg:title {} ;", ttl_escape(&it.title))?;
            writeln!(writer, "    ntkg:body {} ;", ttl_escape(&it.body))?;
            if let Some(ref d) = it.source_doc_id {
                writeln!(writer, "    ntkg:sourceDocId {} ;", ttl_escape(d))?;
            }
            if let Some(ref q) = it.source_quote {
                writeln!(writer, "    ntkg:sourceQuote {} ;", ttl_escape(q))?;
            }
            if let Some(ref loc) = it.source_loc {
                writeln!(writer, "    ntkg:sourceLoc {} ;", ttl_escape(loc))?;
            }
            writeln!(writer, "    ntkg:effectiveFrom {} ;", ttl_escape(&it.effective_from))?;
            if let Some(ref r) = it.retired_at {
                writeln!(writer, "    ntkg:retiredAt {} ;", ttl_escape(r))?;
            }
            writeln!(writer, "    ntkg:recordedAt {} ;", ttl_escape(&it.recorded_at))?;
            if let Some(ref rr) = it.retired_recorded_at {
                writeln!(writer, "    ntkg:retiredRecordedAt {} ;", ttl_escape(rr))?;
            }
            if let Some(ref rb) = it.replaced_by {
                writeln!(writer, "    ntkg:replacedBy {} ;", ttl_escape(rb))?;
            }
            if let Some(ref rby) = it.retired_by {
                writeln!(writer, "    ntkg:retiredBy {} ;", ttl_escape(rby))?;
            }
            if let Some(ref dby) = it.decided_by {
                writeln!(writer, "    ntkg:decidedBy {} ;", ttl_escape(dby))?;
            }
            if let Some(ref app) = it.approved_at {
                writeln!(writer, "    ntkg:approvedAt {} ;", ttl_escape(app))?;
            }
            writeln!(writer, "    ntkg:status {} ;", ttl_escape(it.status.as_str()))?;
            writeln!(
                writer,
                "    ntkg:sourceTrust {} ;",
                ttl_escape(it.source_trust.as_str())
            )?;
            writeln!(writer, "    ntkg:updatedBy {} .", ttl_escape(&it.updated_by))?;
            writeln!(writer)?;
            items_exported += 1;
        }

        let mut estmt = self.conn.prepare(
            "SELECT from_id, rel_type, to_id, effective_from, retired_at,
                    recorded_at, retired_recorded_at, source_doc_id, source_quote, qualifiers
               FROM memory_edges ORDER BY id ASC",
        )?;
        let mut edges_exported = 0usize;
        for row in estmt.query_map([], crate::row_to_edge)? {
            let e: MemoryEdge = row?;
            edges_exported += 1;
            writeln!(writer, "edge:e{edges_exported} a ntkg:Edge ;")?;
            writeln!(writer, "    ntkg:from {} ;", ttl_escape(&e.from_id))?;
            writeln!(writer, "    ntkg:relType {} ;", ttl_escape(&e.rel_type))?;
            writeln!(writer, "    ntkg:to {} ;", ttl_escape(&e.to_id))?;
            writeln!(writer, "    ntkg:effectiveFrom {} ;", ttl_escape(&e.effective_from))?;
            if let Some(ref r) = e.retired_at {
                writeln!(writer, "    ntkg:retiredAt {} ;", ttl_escape(r))?;
            }
            if let Some(ref rec) = e.recorded_at {
                writeln!(writer, "    ntkg:recordedAt {} ;", ttl_escape(rec))?;
            }
            if let Some(ref rrec) = e.retired_recorded_at {
                writeln!(writer, "    ntkg:retiredRecordedAt {} ;", ttl_escape(rrec))?;
            }
            if let Some(ref d) = e.source_doc_id {
                writeln!(writer, "    ntkg:sourceDocId {} ;", ttl_escape(d))?;
            }
            if let Some(ref q) = e.source_quote {
                writeln!(writer, "    ntkg:sourceQuote {} ;", ttl_escape(q))?;
            }
            if let Some(ref quals) = e.qualifiers {
                let qjson = serde_json::to_string(quals)?;
                writeln!(writer, "    ntkg:qualifiers {} ;", ttl_escape(&qjson))?;
            }
            writeln!(writer, "    ntkg:edgeRecord \"true\" .")?;
            writeln!(writer)?;
        }

        Ok(TtlExportReport {
            items_exported,
            edges_exported,
        })
    }

    /// Import `ntkg:` RDF-Turtle facts and edges atomically inside one `BEGIN IMMEDIATE` transaction.
    pub fn import_ttl<R: BufRead>(
        &mut self,
        reader: R,
        policy: ConflictPolicy,
    ) -> Result<TtlImportReport> {
        enum BlockKind {
            Fact,
            Edge,
        }
        let mut blocks: Vec<(BlockKind, HashMap<String, String>)> = Vec::new();
        let mut cur_kind: Option<BlockKind> = None;
        let mut cur_props: HashMap<String, String> = HashMap::new();

        for (line_idx, raw_line) in reader.lines().enumerate() {
            let line = raw_line?;
            let t = line.trim();
            if t.is_empty() || t.starts_with('#') || t.starts_with("@prefix") {
                continue;
            }
            if cur_kind.is_none() {
                if t.contains(" a ntkg:Fact") {
                    cur_kind = Some(BlockKind::Fact);
                    cur_props.clear();
                    continue;
                } else if t.contains(" a ntkg:Edge") {
                    cur_kind = Some(BlockKind::Edge);
                    cur_props.clear();
                    continue;
                } else {
                    return Err(NtkgError::new(
                        ErrorCode::ValidationError,
                        format!("line {}: unexpected Turtle subject header: {t}", line_idx + 1),
                        "Expected `a ntkg:Fact ;` or `a ntkg:Edge ;` block.",
                    )
                    .into());
                }
            }
            let ends_block = t.ends_with(" .") || t == ".";
            let stripped = t
                .trim_end_matches('.')
                .trim_end_matches(';')
                .trim();
            if let Some((pred, obj)) = stripped.split_once(char::is_whitespace) {
                let val = ttl_unescape(obj.trim())?;
                cur_props.insert(pred.trim().to_string(), val);
            }
            if ends_block {
                if let Some(kind) = cur_kind.take() {
                    blocks.push((kind, std::mem::take(&mut cur_props)));
                }
            }
        }
        if cur_kind.is_some() {
            return Err(NtkgError::new(
                ErrorCode::ValidationError,
                "unterminated Turtle block at end of input (missing trailing `.`)",
                "Terminate every ntkg:Fact / ntkg:Edge block with ` .`.",
            )
            .into());
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut report = TtlImportReport {
            items_imported: 0,
            edges_imported: 0,
            conflicts: Vec::new(),
            superseded_ids: Vec::new(),
        };

        for (kind, props) in blocks {
            match kind {
                BlockKind::Fact => {
                    let req = |k: &str| -> Result<String> {
                        props.get(k).cloned().ok_or_else(|| {
                            NtkgError::new(
                                ErrorCode::ValidationError,
                                format!("Turtle ntkg:Fact block missing required predicate `{k}`"),
                                "Include all required ntkg:Fact predicates.",
                            )
                            .into()
                        })
                    };
                    let item = NewMemoryItem {
                        id: req("ntkg:id")?,
                        scope: req("ntkg:scope")?,
                        category: req("ntkg:category")?,
                        subject_key: props.get("ntkg:subjectKey").cloned(),
                        title: req("ntkg:title")?,
                        body: req("ntkg:body")?,
                        source_doc_id: props.get("ntkg:sourceDocId").cloned(),
                        source_quote: props.get("ntkg:sourceQuote").cloned(),
                        source_loc: props.get("ntkg:sourceLoc").cloned(),
                        effective_from: req("ntkg:effectiveFrom")?,
                        recorded_at: props.get("ntkg:recordedAt").cloned(),
                        retired_at: props.get("ntkg:retiredAt").cloned(),
                        retired_recorded_at: props.get("ntkg:retiredRecordedAt").cloned(),
                        replaced_by: props.get("ntkg:replacedBy").cloned(),
                        updated_by: req("ntkg:updatedBy")?,
                    };
                    let c = clean_new_item(&item)?;
                    let status = match props.get("ntkg:status").map(String::as_str) {
                        None | Some("active") => FactStatus::Active,
                        Some("pending") => FactStatus::Pending,
                        Some("rejected") => FactStatus::Rejected,
                        Some(other) => {
                            return Err(NtkgError::new(
                                ErrorCode::ValidationError,
                                format!("invalid ntkg:status \"{other}\" in Turtle import"),
                                "Use `active`, `pending`, or `rejected`.",
                            )
                            .into());
                        }
                    };
                    let trust = match props.get("ntkg:sourceTrust").map(String::as_str) {
                        None | Some("user_stated") => SourceTrust::UserStated,
                        Some("verified_source") => SourceTrust::VerifiedSource,
                        Some("external_extract") => SourceTrust::ExternalExtract,
                        Some(other) => {
                            return Err(NtkgError::new(
                                ErrorCode::ValidationError,
                                format!("invalid ntkg:sourceTrust \"{other}\" in Turtle import"),
                                "Use `user_stated`, `verified_source`, or `external_extract`.",
                            )
                            .into());
                        }
                    };
                    let ret_by = sanitize_opt(&props.get("ntkg:retiredBy").cloned(), "retired_by")?;
                    let dec_by = sanitize_opt(&props.get("ntkg:decidedBy").cloned(), "decided_by")?;
                    let app_at = match props.get("ntkg:approvedAt").map(String::as_str) {
                        Some(r) if !r.trim().is_empty() => {
                            let ts = validate_record_time(r, "approved_at")?;
                            if ts < c.recorded_at {
                                return Err(NtkgError::new(
                                    ErrorCode::ValidationError,
                                    format!(
                                        "approved_at \"{ts}\" cannot precede recorded_at \"{}\"",
                                        c.recorded_at
                                    ),
                                    "Ensure ntkg:approvedAt >= ntkg:recordedAt.",
                                )
                                .into());
                            }
                            Some(ts)
                        }
                        _ => None,
                    };
                    if status == FactStatus::Active && c.retired_at.is_none() {
                        let out = insert_checked_tx_with_trust(&tx, &c, policy, None, trust)?;
                        report.conflicts.extend(out.conflicts);
                        report.superseded_ids.extend(out.superseded_ids);
                    } else {
                        validate_category_rule_tx(&tx, &c)?;
                        if c.retired_at.is_none() {
                            verify_quote_against_source(
                                &tx,
                                c.source_doc_id.as_deref(),
                                c.source_quote.as_deref(),
                            )?;
                        }
                        tx.execute(
                            "INSERT INTO memory_items
                                (id, scope, category, subject_key, title, body, source_doc_id, source_quote, source_loc,
                                 effective_from, retired_at, recorded_at, retired_recorded_at, replaced_by, updated_by,
                                 status, source_trust)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
                            params![
                                c.id, c.scope, c.category, c.subject_key, c.title, c.body,
                                c.source_doc_id, c.source_quote, c.source_loc,
                                c.effective_from, c.retired_at, c.recorded_at, c.retired_recorded_at, c.replaced_by,
                                c.updated_by, status.as_str(), trust.as_str()
                            ],
                        )?;
                        let rowid = tx.last_insert_rowid();
                        tx.execute(
                            "INSERT INTO memory_fts (rowid, title, body, category) VALUES (?1, ?2, ?3, ?4)",
                            params![rowid, c.title, c.body, c.category],
                        )?;
                    }
                    if ret_by.is_some() || dec_by.is_some() || app_at.is_some() {
                        tx.execute(
                            "UPDATE memory_items
                                SET retired_by = COALESCE(?2, retired_by),
                                    decided_by = COALESCE(?3, decided_by),
                                    approved_at = COALESCE(?4, approved_at)
                              WHERE id = ?1",
                            params![c.id, ret_by, dec_by, app_at],
                        )?;
                    }
                    report.items_imported += 1;
                }
                BlockKind::Edge => {
                    let req = |k: &str| -> Result<String> {
                        props.get(k).cloned().ok_or_else(|| {
                            NtkgError::new(
                                ErrorCode::ValidationError,
                                format!("Turtle ntkg:Edge block missing required predicate `{k}`"),
                                "Include all required ntkg:Edge predicates.",
                            )
                            .into()
                        })
                    };
                    let from_id = sanitize_id(&req("ntkg:from")?, "from_id")?;
                    let rel = sanitize(&req("ntkg:relType")?, "rel_type")?;
                    let to_id = sanitize_id(&req("ntkg:to")?, "to_id")?;
                    crate::validate_edge_category_rule(&tx, &from_id, &rel)?;
                    let eff = validate_date(&req("ntkg:effectiveFrom")?, "effective_from")?;
                    let ret = match props.get("ntkg:retiredAt").map(String::as_str) {
                        Some(r) if !r.trim().is_empty() => Some(validate_date(r, "retired_at")?),
                        _ => None,
                    };
                    let rec = match props.get("ntkg:recordedAt").map(String::as_str) {
                        Some(r) if !r.trim().is_empty() => validate_record_time(r, "recorded_at")?,
                        _ => eff.clone(),
                    };
                    let rrec = match props.get("ntkg:retiredRecordedAt").map(String::as_str) {
                        Some(r) if !r.trim().is_empty() => {
                            Some(validate_record_time(r, "retired_recorded_at")?)
                        }
                        _ => ret.clone(),
                    };
                    let sdoc = sanitize_opt(&props.get("ntkg:sourceDocId").cloned(), "source_doc_id")?;
                    let squote = sanitize_opt(&props.get("ntkg:sourceQuote").cloned(), "source_quote")?;
                    let quals = match props.get("ntkg:qualifiers").map(String::as_str) {
                        Some(raw) if !raw.trim().is_empty() => {
                            let parsed: serde_json::Value = serde_json::from_str(raw)?;
                            let s = serde_json::to_string(&parsed)?;
                            let _ = sanitize(&s, "qualifiers")?;
                            Some(s)
                        }
                        _ => None,
                    };
                    if ret.is_none() {
                        verify_quote_against_source(&tx, sdoc.as_deref(), squote.as_deref())?;
                    }
                    tx.execute(
                        "INSERT INTO memory_edges
                            (from_id, rel_type, to_id, effective_from, retired_at, recorded_at, retired_recorded_at,
                             source_doc_id, source_quote, qualifiers)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                         ON CONFLICT(from_id, rel_type, to_id, effective_from)
                         DO UPDATE SET
                            retired_at = excluded.retired_at,
                            retired_recorded_at = COALESCE(excluded.retired_recorded_at, memory_edges.retired_recorded_at),
                            source_doc_id = COALESCE(excluded.source_doc_id, memory_edges.source_doc_id),
                            source_quote = COALESCE(excluded.source_quote, memory_edges.source_quote),
                            qualifiers = COALESCE(excluded.qualifiers, memory_edges.qualifiers)",
                        params![from_id, rel, to_id, eff, ret, rec, rrec, sdoc, squote, quals],
                    )?;
                    report.edges_imported += 1;
                }
            }
        }

        tx.commit()?;
        Ok(report)
    }
}
