//! Deterministic, zero-LLM Markdown / Obsidian folder ingestion (`ntkg ingest-md`).
//!
//! Walks `.md` files under a directory, registers each file verbatim as a SHA-256 `memory_sources`
//! document, parses optional YAML frontmatter (`title`, `scope`, `category`, `effective_from`,
//! `recorded_at`, `subject_key`, `aliases`), splits sections by `#`/`##` headings with verbatim
//! `source_quote` + `source_loc` (`line:<N>`), and turns `[[wikilinks]]` into `LINKS_TO` edges.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::{ConflictPolicy, MemoryEdge, NewMemoryItem, Ntkg};

const SKIP_DIRS: &[&str] = &[".git", ".obsidian", ".trash", "node_modules", "target"];
const MAX_SECTIONS_PER_DOC: usize = 80;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OkfExportReport {
    pub files_written: usize,
    pub edges_exported: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OkfImportReport {
    pub files_scanned: usize,
    pub items_imported: usize,
    pub aliases_imported: usize,
    pub edges_imported: usize,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestMdReport {
    pub files_scanned: usize,
    pub files_skipped: usize,
    pub sources_registered: usize,
    pub items_ingested: usize,
    pub items_retired: usize,
    pub aliases_registered: usize,
    pub edges_created: usize,
    pub conflicts: Vec<String>,
    pub superseded_ids: Vec<String>,
}

#[derive(Default)]
struct Frontmatter {
    title: Option<String>,
    scope: Option<String>,
    category: Option<String>,
    effective_from: Option<String>,
    recorded_at: Option<String>,
    subject_key: Option<String>,
    aliases: Vec<String>,
}

struct ParsedFile {
    rel_path: String,
    stem_lower: String,
    root_item_id: String,
    content: String,
    fm: Frontmatter,
    sections: Vec<Section>,
    wikilinks: Vec<String>,
}

struct Section {
    id: String,
    title: String,
    body: String,
    quote: String,
    line_no: usize,
    byte_start: usize,
    byte_end: usize,
    is_root: bool,
}

#[derive(Default)]
struct IgnoreRules {
    patterns: Vec<String>,
}

impl IgnoreRules {
    fn load(root: &Path) -> Self {
        let mut patterns = Vec::new();
        for fname in [".gitignore", ".ntkgignore"] {
            if let Ok(raw) = fs::read_to_string(root.join(fname)) {
                for line in raw.lines() {
                    let t = line.trim();
                    if t.is_empty() || t.starts_with('#') || t.starts_with('!') {
                        continue;
                    }
                    patterns.push(t.to_string());
                }
            }
        }
        Self { patterns }
    }

    fn is_ignored(&self, rel: &str, name: &str, is_dir: bool) -> bool {
        for raw in &self.patterns {
            let dir_only = raw.ends_with('/');
            if dir_only && !is_dir {
                continue;
            }
            let pat = raw.trim_end_matches('/').trim_start_matches('/');
            if pat.is_empty() {
                continue;
            }
            let target = if pat.contains('/') { rel } else { name };
            if glob_match(pat, target) {
                return true;
            }
        }
        false
    }
}

fn glob_match(pat: &str, text: &str) -> bool {
    if pat == text {
        return true;
    }
    if let Some(suffix) = pat.strip_prefix('*') {
        if !suffix.contains('*') {
            return text.ends_with(suffix);
        }
    }
    if let Some(prefix) = pat.strip_suffix('*') {
        if !prefix.contains('*') {
            return text.starts_with(prefix);
        }
    }
    if let Some((pre, suf)) = pat.split_once('*') {
        if !suf.contains('*') {
            return text.len() >= pre.len() + suf.len()
                && text.starts_with(pre)
                && text.ends_with(suf);
        }
    }
    false
}

fn collect_md_files(root: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let rules = IgnoreRules::load(root);
    collect_md_files_inner(root, root, &rules, out)
}

fn collect_md_files_inner(
    root: &Path,
    cur: &Path,
    rules: &IgnoreRules,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(cur)
        .with_context(|| format!("read_dir {}", cur.display()))?
        .collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let p = entry.path();
        let name = entry.file_name();
        let name_s = name.to_string_lossy();
        let rel = p
            .strip_prefix(root)
            .unwrap_or(&p)
            .to_string_lossy()
            .replace('\\', "/");
        if p.is_dir() {
            if !name_s.starts_with('.')
                && !SKIP_DIRS.contains(&name_s.as_ref())
                && !rules.is_ignored(&rel, &name_s, true)
            {
                collect_md_files_inner(root, &p, rules, out)?;
            }
        } else if p.extension().and_then(|e| e.to_str()) == Some("md")
            && !rules.is_ignored(&rel, &name_s, false)
        {
            out.push(p);
        }
    }
    Ok(())
}

fn slugify(s: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in s.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

fn parse_frontmatter(lines: &[&str]) -> (Frontmatter, usize) {
    let mut fm = Frontmatter::default();
    if lines.first().map(|l| l.trim()) != Some("---") {
        return (fm, 0);
    }
    let Some(end_idx) = lines.iter().skip(1).position(|l| l.trim() == "---") else {
        return (fm, 0);
    };
    let end_line = end_idx + 1;
    for line in &lines[1..end_line] {
        let trimmed = line.trim();
        let Some((k, v)) = trimmed.split_once(':') else {
            continue;
        };
        let key = k.trim().to_lowercase();
        let val = v.trim().trim_matches('"').trim_matches('\'').trim();
        if val.is_empty() {
            continue;
        }
        match key.as_str() {
            "title" => fm.title = Some(val.to_string()),
            "scope" => fm.scope = Some(val.to_string()),
            "category" => fm.category = Some(val.to_string()),
            "effective_from" | "date" => fm.effective_from = Some(val.to_string()),
            "recorded_at" => fm.recorded_at = Some(val.to_string()),
            "subject_key" => fm.subject_key = Some(val.to_string()),
            "aliases" => {
                let inner = val.trim_start_matches('[').trim_end_matches(']');
                for part in inner.split(',') {
                    let a = part.trim().trim_matches('"').trim_matches('\'').trim();
                    if !a.is_empty() {
                        fm.aliases.push(a.to_string());
                    }
                }
            }
            _ => {}
        }
    }
    (fm, end_line + 1)
}

fn extract_wikilinks(text: &str) -> Vec<String> {
    let mut links = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("[[") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("]]") else {
            break;
        };
        let inner = &after[..end];
        let target = inner
            .split('|')
            .next()
            .unwrap_or("")
            .split('#')
            .next()
            .unwrap_or("")
            .trim();
        if !target.is_empty() {
            links.push(target.to_lowercase());
        }
        rest = &after[end + 2..];
    }
    links
}

fn parse_markdown_file(root: &Path, path: &Path) -> Result<Option<ParsedFile>> {
    let raw_bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    // Ripgrep-style binary sniffing: skip files with NUL bytes in the first 8 KiB or invalid UTF-8.
    let sniff_len = raw_bytes.len().min(8192);
    if raw_bytes[..sniff_len].contains(&0u8) {
        return Ok(None);
    }
    let Ok(content) = String::from_utf8(raw_bytes) else {
        return Ok(None);
    };
    if content.trim().is_empty() {
        return Ok(None);
    }
    let rel = path
        .strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/");
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("note")
        .to_string();
    let stem_lower = stem.to_lowercase();
    let base_id = format!("md-{}", slugify(rel.trim_end_matches(".md")));

    // Precompute exact UTF-8 byte ranges for every line in `content`.
    let mut lines: Vec<&str> = Vec::new();
    let mut line_spans: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0usize;
    for raw_line in content.split('\n') {
        let end = pos + raw_line.len();
        let clean = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        lines.push(clean);
        line_spans.push((pos, pos + clean.len()));
        pos = end + 1;
    }

    let (fm, body_start) = parse_frontmatter(&lines);
    let doc_title = fm.title.clone().unwrap_or_else(|| stem.clone());
    let wikilinks = extract_wikilinks(&content);

    let mut sections: Vec<Section> = Vec::new();
    let mut cur_title = doc_title.clone();
    let mut cur_line_no = body_start + 1;
    let mut cur_byte_start = line_spans.get(body_start).map(|s| s.0).unwrap_or(0);
    let mut cur_byte_end = cur_byte_start;
    let mut cur_lines: Vec<&str> = Vec::new();
    let mut sec_idx = 0usize;

    let flush = |sections: &mut Vec<Section>,
                 base_id: &str,
                 sec_idx: &mut usize,
                 title: &str,
                 line_no: usize,
                 byte_start: usize,
                 byte_end: usize,
                 buf: &mut Vec<&str>| {
        if sections.len() >= MAX_SECTIONS_PER_DOC {
            buf.clear();
            return;
        }
        let body_joined = buf.join("\n").trim().to_string();
        if body_joined.is_empty() {
            buf.clear();
            return;
        }
        let quote = buf
            .iter()
            .map(|l| l.trim())
            .find(|l| !l.is_empty())
            .unwrap_or("")
            .to_string();
        let is_root = *sec_idx == 0;
        let id = if is_root {
            base_id.to_string()
        } else {
            format!("{base_id}-s{}", *sec_idx)
        };
        *sec_idx += 1;
        sections.push(Section {
            id,
            title: title.to_string(),
            body: body_joined,
            quote,
            line_no,
            byte_start,
            byte_end: byte_end.max(byte_start),
            is_root,
        });
        buf.clear();
    };

    for (offset, &line) in lines[body_start..].iter().enumerate() {
        let abs_idx = body_start + offset;
        let abs_line = abs_idx + 1;
        let (ls, le) = line_spans[abs_idx];
        let trimmed = line.trim();
        if let Some(h) = trimmed
            .strip_prefix("## ")
            .or_else(|| trimmed.strip_prefix("# "))
        {
            flush(
                &mut sections,
                &base_id,
                &mut sec_idx,
                &cur_title,
                cur_line_no,
                cur_byte_start,
                cur_byte_end,
                &mut cur_lines,
            );
            cur_title = h.trim().to_string();
            cur_line_no = abs_line;
            cur_byte_start = ls;
            cur_byte_end = le;
        } else {
            if cur_lines.is_empty() && !trimmed.is_empty() {
                cur_line_no = abs_line;
                cur_byte_start = ls;
            }
            if !trimmed.is_empty() {
                cur_byte_end = le;
            }
            cur_lines.push(line);
        }
    }
    flush(
        &mut sections,
        &base_id,
        &mut sec_idx,
        &cur_title,
        cur_line_no,
        cur_byte_start,
        cur_byte_end,
        &mut cur_lines,
    );

    if sections.is_empty() {
        return Ok(None);
    }

    let root_item_id = sections[0].id.clone();
    Ok(Some(ParsedFile {
        rel_path: rel,
        stem_lower,
        root_item_id,
        content,
        fm,
        sections,
        wikilinks,
    }))
}

impl Ntkg {
    /// Deterministically ingest a directory of Markdown / Obsidian files with zero LLM calls:
    /// registers each file as a SHA-256 source, extracts frontmatter + `#`/`##` sections with
    /// verbatim quotes verified against the source, registers aliases, and links `[[wikilinks]]`.
    pub fn ingest_markdown_dir(
        &mut self,
        dir: &Path,
        default_scope: &str,
        default_category: &str,
        default_effective_from: &str,
        policy: ConflictPolicy,
    ) -> Result<IngestMdReport> {
        self.ingest_markdown_dir_incremental(
            dir,
            default_scope,
            default_category,
            default_effective_from,
            policy,
            false,
        )
    }

    /// Deterministically ingest a directory of Markdown / Obsidian files with optional
    /// incremental SHA-256 skip (`changed_only = true`): unchanged files are skipped with zero
    /// writes, and modified files retire their previous active sections before inserting new ones.
    pub fn ingest_markdown_dir_incremental(
        &mut self,
        dir: &Path,
        default_scope: &str,
        default_category: &str,
        default_effective_from: &str,
        policy: ConflictPolicy,
        changed_only: bool,
    ) -> Result<IngestMdReport> {
        let mut files = Vec::new();
        collect_md_files(dir, &mut files)?;

        let mut parsed = Vec::new();
        let mut stem_to_id: HashMap<String, String> = HashMap::new();
        for f in &files {
            if let Some(pf) = parse_markdown_file(dir, f)? {
                stem_to_id.insert(pf.stem_lower.clone(), pf.root_item_id.clone());
                let rel_no_ext = pf.rel_path.trim_end_matches(".md").to_lowercase();
                stem_to_id.insert(rel_no_ext, pf.root_item_id.clone());
                parsed.push(pf);
            }
        }

        let mut rep = IngestMdReport {
            files_scanned: files.len(),
            ..Default::default()
        };

        let mut changed_indices = Vec::new();
        for (idx, pf) in parsed.iter_mut().enumerate() {
            let eff = pf
                .fm
                .effective_from
                .as_deref()
                .unwrap_or(default_effective_from)
                .to_string();
            let rec = pf
                .fm
                .recorded_at
                .as_deref()
                .unwrap_or(&eff)
                .to_string();
            let scope = pf
                .fm
                .scope
                .as_deref()
                .unwrap_or(default_scope)
                .to_string();
            let cat = pf
                .fm
                .category
                .as_deref()
                .unwrap_or(default_category)
                .to_string();

            let digest = crate::sha256::sha256_hex(pf.content.trim().as_bytes());
            if changed_only {
                if let Some(prev_sha) = self.source_sha256(&pf.rel_path)? {
                    if prev_sha == digest {
                        rep.files_skipped += 1;
                        continue;
                    }
                    let retired = self.retire_active_by_source(&pf.rel_path, &eff, &rec)?;
                    rep.items_retired += retired;
                }
            }

            self.add_source_with_replace(&pf.rel_path, &pf.content, &rec, true)?;
            rep.sources_registered += 1;

            for alias in &pf.fm.aliases {
                self.add_alias(alias, &pf.sections[0].title, &scope)?;
                rep.aliases_registered += 1;
            }

            let short_sha = &digest[..8];
            for sec in &mut pf.sections {
                if self.item_id_exists(&sec.id)? {
                    sec.id = format!("{}-v{short_sha}", sec.id);
                }
                let item = NewMemoryItem {
                    id: sec.id.clone(),
                    scope: scope.clone(),
                    category: cat.clone(),
                    subject_key: if sec.is_root {
                        pf.fm.subject_key.clone()
                    } else {
                        None
                    },
                    title: sec.title.clone(),
                    body: sec.body.clone(),
                    source_doc_id: Some(pf.rel_path.clone()),
                    source_quote: Some(sec.quote.clone()),
                    source_loc: Some(format!(
                        "line:{};byte:{}-{}",
                        sec.line_no, sec.byte_start, sec.byte_end
                    )),
                    effective_from: eff.clone(),
                    recorded_at: Some(rec.clone()),
                    retired_at: None,
                    retired_recorded_at: None,
                    replaced_by: None,
                    updated_by: "ingest-md".to_string(),
                };
                let out = self.insert_checked(&item, policy)?;
                rep.items_ingested += 1;
                rep.conflicts.extend(out.conflicts);
                rep.superseded_ids.extend(out.superseded_ids);
            }
            pf.root_item_id = pf.sections[0].id.clone();
            // Link child Source Sections to the root Source Document card (2-level outline).
            for sec in pf.sections.iter().skip(1) {
                self.add_edge(&MemoryEdge {
                    from_id: pf.root_item_id.clone(),
                    rel_type: "HAS_SECTION".into(),
                    to_id: sec.id.clone(),
                    effective_from: eff.clone(),
                    retired_at: None,
                    recorded_at: Some(rec.clone()),
                    retired_recorded_at: None,
                    source_doc_id: Some(pf.rel_path.clone()),
                    source_quote: None,
                    qualifiers: None,
                })?;
                rep.edges_created += 1;
            }
            stem_to_id.insert(pf.stem_lower.clone(), pf.root_item_id.clone());
            let rel_no_ext = pf.rel_path.trim_end_matches(".md").to_lowercase();
            stem_to_id.insert(rel_no_ext, pf.root_item_id.clone());
            changed_indices.push(idx);
        }

        // Second pass: resolve [[wikilinks]] to LINKS_TO bi-temporal edges for changed files
        for idx in changed_indices {
            let pf = &parsed[idx];
            let eff = pf
                .fm
                .effective_from
                .as_deref()
                .unwrap_or(default_effective_from);
            let rec = pf.fm.recorded_at.as_deref().unwrap_or(eff);
            for link in &pf.wikilinks {
                if let Some(target_id) = stem_to_id.get(link) {
                    if target_id != &pf.root_item_id {
                        self.add_edge(&MemoryEdge {
                            from_id: pf.root_item_id.clone(),
                            rel_type: "LINKS_TO".into(),
                            to_id: target_id.clone(),
                            effective_from: eff.to_string(),
                            retired_at: None,
                            recorded_at: Some(rec.to_string()),
                            retired_recorded_at: None,
                            source_doc_id: Some(pf.rel_path.clone()),
                            source_quote: None,
                            qualifiers: None,
                        })?;
                        rep.edges_created += 1;
                    }
                }
            }
        }

        Ok(rep)
    }

    /// Export active facts and their outgoing edges as an Open Knowledge Format (`OKF v0.3`)
    /// Markdown + YAML frontmatter bundle directory.
    pub fn export_okf_dir(&self, dir: &Path) -> Result<OkfExportReport> {
        fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let mut rep = OkfExportReport::default();
        let mut offset = 0usize;
        let mut all_items = Vec::new();
        loop {
            let page = self.list(None, None, false, 200, offset)?;
            let n = page.items.len();
            all_items.extend(page.items);
            if !page.truncated || n == 0 {
                break;
            }
            offset += n;
        }

        for item in &all_items {
            let detail = self.get(&item.id)?;
            let cat_dir = dir.join(slugify(&item.category));
            fs::create_dir_all(&cat_dir)?;
            let file_path = cat_dir.join(format!("{}.md", slugify(&item.id)));

            let mut out = String::new();
            out.push_str("---\n");
            out.push_str("okf_version: \"0.3\"\n");
            out.push_str(&format!("id: {}\n", item.id));
            out.push_str(&format!("title: \"{}\"\n", item.title.replace('"', "\\\"")));
            out.push_str(&format!("scope: {}\n", item.scope));
            out.push_str(&format!("category: {}\n", item.category));
            if let Some(ref sk) = item.subject_key {
                out.push_str(&format!("subject_key: {sk}\n"));
            }
            out.push_str(&format!("effective_from: {}\n", item.effective_from));
            out.push_str(&format!("recorded_at: {}\n", item.recorded_at));
            if let Some(ref sd) = item.source_doc_id {
                out.push_str(&format!("source_doc_id: {sd}\n"));
            }
            if let Some(ref sl) = item.source_loc {
                out.push_str(&format!("source_loc: {sl}\n"));
            }
            out.push_str(&format!("source_trust: {}\n", item.source_trust.as_str()));
            if !detail.outgoing_edges.is_empty() {
                let links: Vec<String> = detail
                    .outgoing_edges
                    .iter()
                    .map(|e| format!("{}:{}", e.rel_type, e.to_id))
                    .collect();
                rep.edges_exported += links.len();
                out.push_str(&format!("links: [{}]\n", links.join(", ")));
            }
            out.push_str("---\n\n");
            out.push_str(&item.body);
            out.push('\n');
            fs::write(&file_path, out)?;
            rep.files_written += 1;
        }

        let manifest = format!(
            "okf_version: \"0.3\"\ngenerator: \"ntkg\"\nexported_items: {}\nexported_edges: {}\n",
            rep.files_written, rep.edges_exported
        );
        fs::write(dir.join("okf.yaml"), manifest)?;
        Ok(rep)
    }

    /// Deterministically import an Open Knowledge Format (`OKF v0.3`) Markdown + YAML directory
    /// with zero LLM calls.
    pub fn import_okf_dir(&mut self, dir: &Path, policy: ConflictPolicy) -> Result<OkfImportReport> {
        self.import_okf_dir_with_default_date(dir, policy, "2026-01-01")
    }

    /// Deterministically import an `OKF v0.3` directory with a caller-supplied fallback
    /// `effective_from` date (used when a note omits `effective_from`, `date`, `updated`, and `created`).
    pub fn import_okf_dir_with_default_date(
        &mut self,
        dir: &Path,
        policy: ConflictPolicy,
        default_effective_from: &str,
    ) -> Result<OkfImportReport> {
        let mut files = Vec::new();
        collect_md_files(dir, &mut files)?;
        let mut rep = OkfImportReport {
            files_scanned: files.len(),
            ..Default::default()
        };
        let mut pending_edges: Vec<(String, String, String, String)> = Vec::new();
        let mut pending_md_links: Vec<(String, PathBuf, String, String)> = Vec::new();
        let mut pending_kc_links: Vec<(String, String, String, String)> = Vec::new();
        let mut path_to_id: std::collections::HashMap<PathBuf, String> =
            std::collections::HashMap::new();
        let mut seen_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut stem_counts: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for p in &files {
            let st = p.file_stem().and_then(|s| s.to_str()).unwrap_or("okf-item");
            *stem_counts.entry(slugify(st)).or_insert(0) += 1;
        }

        for path in &files {
            let raw = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
            let lines: Vec<&str> = raw.lines().collect();
            let mut id = None;
            let mut title = None;
            let mut scope = "company".to_string();
            let mut category = "docs".to_string();
            let mut category_explicit = false;
            let mut subject_key = None;
            let mut effective_from = default_effective_from.to_string();
            let mut date_explicit = false;
            let mut recorded_at = None;
            let mut source_doc_id = None;
            let mut source_loc = None;
            let mut source_trust = crate::SourceTrust::UserStated;
            let mut aliases: Vec<String> = Vec::new();
            let mut links: Vec<String> = Vec::new();
            let mut body_start = 0usize;

            if lines.first().map(|l| l.trim()) == Some("---") {
                if let Some(end_idx) = lines.iter().skip(1).position(|l| l.trim() == "---") {
                    let end_line = end_idx + 1;
                    body_start = end_line + 1;
                    let mut active_kc_rel: Option<String> = None;
                    for l in &lines[1..end_line] {
                        if let Some(ref rel) = active_kc_rel {
                            let trimmed = l.trim();
                            if (l.starts_with(' ') || l.starts_with('\t')) && trimmed.starts_with('-') {
                                let item_val = trimmed
                                    .trim_start_matches('-')
                                    .trim()
                                    .trim_matches('"')
                                    .trim_matches('\'');
                                if !item_val.is_empty() {
                                    pending_kc_links.push((
                                        String::new(), // patched to item_id after loop
                                        rel.clone(),
                                        item_val.to_string(),
                                        String::new(),
                                    ));
                                }
                                continue;
                            }
                            if !l.starts_with(' ') && !l.starts_with('\t') {
                                active_kc_rel = None;
                            } else {
                                continue;
                            }
                        }
                        // Only parse top-level YAML keys so nested lists (e.g. `sources: - id: ... title: ...`)
                        // never overwrite top-level note metadata.
                        if l.starts_with(' ') || l.starts_with('\t') || l.starts_with('-') {
                            continue;
                        }
                        let Some((k, v)) = l.trim().split_once(':') else {
                            continue;
                        };
                        let key = k.trim().to_lowercase();
                        let val = v
                            .trim()
                            .trim_matches('"')
                            .trim_matches('\'')
                            .replace("\\\"", "\"");
                        if matches!(
                            key.as_str(),
                            "x-kc-corroborates"
                                | "x-kc-complements"
                                | "x-kc-extends"
                                | "x-kc-contradicts"
                                | "x-kc-supersedes"
                        ) {
                            let rel = key.trim_start_matches("x-kc-").to_string();
                            if val.is_empty() {
                                active_kc_rel = Some(rel);
                            } else {
                                let inner = val.trim_start_matches('[').trim_end_matches(']');
                                for part in inner.split(',') {
                                    let p = part.trim().trim_matches('"').trim_matches('\'');
                                    if !p.is_empty() {
                                        pending_kc_links.push((
                                            String::new(),
                                            rel.clone(),
                                            p.to_string(),
                                            String::new(),
                                        ));
                                    }
                                }
                            }
                            continue;
                        }
                        if val.is_empty() {
                            continue;
                        }
                        match key.as_str() {
                            "id" => id = Some(val),
                            "title" => title = Some(val),
                            "scope" => scope = val,
                            "category" => {
                                category = val;
                                category_explicit = true;
                            }
                            "type" if !category_explicit => {
                                category = val;
                            }
                            "subject_key" => subject_key = Some(val),
                            "effective_from" | "date" => {
                                effective_from = val.chars().take(10).collect();
                                date_explicit = true;
                            }
                            "updated" | "created" if !date_explicit => {
                                effective_from = val.chars().take(10).collect();
                            }
                            "recorded_at" => recorded_at = Some(val),
                            "source_doc_id" => source_doc_id = Some(val),
                            "source_loc" => source_loc = Some(val),
                            "source_trust" => source_trust = crate::SourceTrust::from_db(&val),
                            "aliases" => {
                                let inner = val.trim_start_matches('[').trim_end_matches(']');
                                for part in inner.split(',') {
                                    let p = part.trim().trim_matches('"').trim_matches('\'');
                                    if !p.is_empty() {
                                        aliases.push(p.to_string());
                                    }
                                }
                            }
                            "links" => {
                                let inner = val.trim_start_matches('[').trim_end_matches(']');
                                for part in inner.split(',') {
                                    let p = part.trim().trim_matches('"').trim_matches('\'');
                                    if !p.is_empty() {
                                        links.push(p.to_string());
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }

            let body = lines[body_start..].join("\n").trim().to_string();
            if body.is_empty() {
                continue;
            }
            let stem = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("okf-item");
            let base_id = if let Some(explicit) = id {
                explicit
            } else if stem_counts.get(&slugify(stem)).copied().unwrap_or(0) > 1 {
                let rel_no_ext = path
                    .strip_prefix(dir)
                    .unwrap_or(path)
                    .with_extension("")
                    .to_string_lossy()
                    .replace(['/', '\\'], "-");
                format!("okf-{}", slugify(&rel_no_ext))
            } else {
                format!("okf-{}", slugify(stem))
            };
            let mut item_id = base_id.clone();
            let mut suffix = 2usize;
            while !seen_ids.insert(item_id.clone()) {
                item_id = format!("{base_id}-{suffix}");
                suffix += 1;
            }
            let item_title = title.unwrap_or_else(|| stem.to_string());

            if let Ok(canon) = fs::canonicalize(path) {
                path_to_id.insert(canon, item_id.clone());
            }

            // Stamp item_id + effective_from onto any x-kc-* frontmatter links collected for this file.
            for entry in pending_kc_links.iter_mut().rev() {
                if entry.0.is_empty() {
                    entry.0 = item_id.clone();
                    entry.3 = effective_from.clone();
                } else {
                    break;
                }
            }

            // Collect relative `.md` links from the Markdown body so cross-note OKF links become `references` edges.
            for target in extract_relative_md_links(&body) {
                if let Some(parent) = path.parent() {
                    pending_md_links.push((
                        item_id.clone(),
                        parent.join(target),
                        "references".to_string(),
                        effective_from.clone(),
                    ));
                }
            }

            let item = NewMemoryItem {
                id: item_id.clone(),
                scope: scope.clone(),
                category,
                subject_key,
                title: item_title.clone(),
                body,
                source_doc_id,
                source_quote: None,
                source_loc,
                effective_from: effective_from.clone(),
                recorded_at: recorded_at.clone(),
                retired_at: None,
                retired_recorded_at: None,
                replaced_by: None,
                updated_by: "import-okf".into(),
            };
            self.insert_with_governance(&item, policy, None, crate::FactStatus::Active, source_trust)?;
            rep.items_imported += 1;

            for a in aliases {
                self.add_alias(&a, &item_title, &scope)?;
                rep.aliases_imported += 1;
            }
            for link in links {
                if let Some((rel, to_id)) = link.split_once(':') {
                    pending_edges.push((
                        item_id.clone(),
                        rel.trim().to_string(),
                        to_id.trim().to_string(),
                        effective_from.clone(),
                    ));
                }
            }
        }

        let mut seen_edges: std::collections::HashSet<(String, String, String)> =
            std::collections::HashSet::new();
        let bundle_root = dir.parent().unwrap_or(dir);
        for (from_id, rel_type, raw_target, effective_from) in pending_kc_links {
            if from_id.is_empty() {
                continue;
            }
            let decoded = raw_target.trim().replace("%20", " ");
            let trimmed = decoded.trim_start_matches('/');
            let candidates = [
                dir.join(trimmed),
                bundle_root.join(trimmed),
                dir.join(trimmed.trim_start_matches("wiki/")),
            ];
            let mut resolved_to = None;
            for cand in &candidates {
                if let Ok(canon) = fs::canonicalize(cand) {
                    if let Some(to_id) = path_to_id.get(&canon) {
                        resolved_to = Some(to_id.clone());
                        break;
                    }
                }
            }
            if let Some(to_id) = resolved_to {
                if to_id != from_id {
                    if rel_type == "supersedes" && matches!(policy, ConflictPolicy::AutoSupersede) {
                        let _ = self.retire(&to_id, &effective_from, Some(&effective_from));
                    }
                    pending_edges.push((from_id, rel_type, to_id, effective_from));
                }
            }
        }
        for (from_id, raw_target, rel_type, effective_from) in pending_md_links {
            if let Ok(canon) = fs::canonicalize(&raw_target) {
                if let Some(to_id) = path_to_id.get(&canon) {
                    if to_id != &from_id {
                        pending_edges.push((from_id, rel_type, to_id.clone(), effective_from));
                    }
                }
            }
        }

        for (from_id, rel_type, to_id, effective_from) in pending_edges {
            if !seen_edges.insert((from_id.clone(), rel_type.clone(), to_id.clone())) {
                continue;
            }
            self.add_edge(&MemoryEdge {
                from_id,
                rel_type,
                to_id,
                effective_from: effective_from.clone(),
                retired_at: None,
                recorded_at: Some(effective_from),
                retired_recorded_at: None,
                source_doc_id: None,
                source_quote: None,
                qualifiers: None,
            })?;
            rep.edges_imported += 1;
        }
        Ok(rep)
    }
}

fn extract_relative_md_links(body: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = body.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b']' && i + 1 < bytes.len() && bytes[i + 1] == b'(' {
            let start = i + 2;
            if let Some(rel_end) = body[start..].find(')') {
                let raw = body[start..start + rel_end].trim();
                let target = raw.split('#').next().unwrap_or("").trim();
                if !target.is_empty()
                    && !target.starts_with("http://")
                    && !target.starts_with("https://")
                    && !target.starts_with("mailto:")
                    && target.ends_with(".md")
                {
                    out.push(target.replace("%20", " "));
                }
                i = start + rel_end + 1;
                continue;
            }
        }
        i += 1;
    }
    out
}
