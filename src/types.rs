use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FactStatus {
    #[default]
    Active,
    Pending,
    Rejected,
}

impl FactStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            FactStatus::Active => "active",
            FactStatus::Pending => "pending",
            FactStatus::Rejected => "rejected",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "pending" => FactStatus::Pending,
            "rejected" => FactStatus::Rejected,
            _ => FactStatus::Active,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SourceTrust {
    #[default]
    UserStated,
    VerifiedSource,
    ExternalExtract,
}

impl SourceTrust {
    pub fn as_str(&self) -> &'static str {
        match self {
            SourceTrust::UserStated => "user_stated",
            SourceTrust::VerifiedSource => "verified_source",
            SourceTrust::ExternalExtract => "external_extract",
        }
    }

    pub fn from_db(s: &str) -> Self {
        match s {
            "verified_source" => SourceTrust::VerifiedSource,
            "external_extract" => SourceTrust::ExternalExtract,
            _ => SourceTrust::UserStated,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryItem {
    pub id: String,
    /// `"company"`, `"dept:<team>"`, or `"user:<id>"` (lowercased).
    pub scope: String,
    pub category: String,
    pub subject_key: Option<String>,
    pub title: String,
    pub body: String,
    pub source_doc_id: Option<String>,
    /// Optional verbatim source quote backing this fact (value-level provenance).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_quote: Option<String>,
    /// Optional source location (e.g. `page:4`, `row:12`, `section:3.2`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_loc: Option<String>,
    pub effective_from: String,
    pub retired_at: Option<String>,
    pub recorded_at: String,
    pub retired_recorded_at: Option<String>,
    pub replaced_by: Option<String>,
    pub updated_by: String,
    #[serde(default)]
    pub status: FactStatus,
    #[serde(default)]
    pub source_trust: SourceTrust,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NewMemoryItem {
    pub id: String,
    pub scope: String,
    pub category: String,
    #[serde(default)]
    pub subject_key: Option<String>,
    pub title: String,
    pub body: String,
    #[serde(default)]
    pub source_doc_id: Option<String>,
    #[serde(default)]
    pub source_quote: Option<String>,
    #[serde(default)]
    pub source_loc: Option<String>,
    pub effective_from: String,
    #[serde(default)]
    pub recorded_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_recorded_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_by: Option<String>,
    pub updated_by: String,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPolicy {
    Reject,
    Warn,
    AutoSupersede,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct InsertOutcome {
    pub item_id: String,
    pub conflicts: Vec<String>,
    pub superseded_ids: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryEdge {
    pub from_id: String,
    pub rel_type: String,
    pub to_id: String,
    pub effective_from: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recorded_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_recorded_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_doc_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_quote: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qualifiers: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceDoc {
    pub doc_id: String,
    pub sha256: String,
    pub byte_len: usize,
    pub recorded_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceRecord {
    pub doc_id: String,
    pub content: String,
    pub recorded_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemoryAlias {
    pub alias: String,
    pub canonical: String,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recorded_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_recorded_at: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetrievalHit {
    pub item: MemoryItem,
    pub bm25: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RelatedHit {
    pub depth: usize,
    pub rel_path: String,
    pub item: MemoryItem,
}

/// Zero-LLM typed evidence contract classifying how well the retrieved facts support the query.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceKind {
    /// Direct active match covering all query terms with no active contradiction on the top hit.
    Fact,
    /// Answerable via multi-hop graph traversal (`related` items present) or synthesized context.
    Inference,
    /// Answerable with partial term coverage (`missing_terms` non-empty) or an active contradiction.
    Uncertain,
    /// No matching evidence found — caller must abstain and not invent an answer.
    #[default]
    Abstain,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetrievalResult {
    pub answerable: bool,
    #[serde(default)]
    pub evidence: EvidenceKind,
    pub query_terms: Vec<String>,
    pub missing_terms: Vec<String>,
    pub expanded_aliases: Vec<(String, String)>,
    pub hits: Vec<RetrievalHit>,
    pub related: Vec<RelatedHit>,
    pub prompt_context: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AnswerableReport {
    pub answerable: bool,
    pub query_terms: Vec<String>,
    pub missing_terms: Vec<String>,
    pub expanded_aliases: Vec<(String, String)>,
    pub hit_count: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiffReport {
    pub since: String,
    pub until: String,
    pub added: Vec<MemoryItem>,
    pub retired: Vec<MemoryItem>,
    pub total_added: usize,
    pub total_retired: usize,
    pub truncated: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoreStats {
    pub total_items: i64,
    pub active_items: i64,
    pub retired_items: i64,
    pub pending_items: i64,
    pub superseded_items: i64,
    pub compaction_ratio: f64,
    pub aliases: i64,
    pub edges: i64,
    pub sources: i64,
    pub open_conflicts: i64,
    pub scopes: Vec<String>,
    pub categories: Vec<String>,
    pub latest_recorded_at: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CategoryRule {
    pub category: String,
    #[serde(default)]
    pub require_subject_key: bool,
    #[serde(default)]
    pub require_source_doc: bool,
    #[serde(default)]
    pub require_source_quote: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_rel_types: Option<Vec<String>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ItemDetail {
    pub item: MemoryItem,
    pub outgoing_edges: Vec<MemoryEdge>,
    pub incoming_edges: Vec<MemoryEdge>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConflictGroup {
    pub scope: String,
    pub category: String,
    pub subject_key: String,
    pub items: Vec<MemoryItem>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConflictQueueReport {
    pub total_groups: usize,
    pub truncated: bool,
    pub groups: Vec<ConflictGroup>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ListResult {
    pub total: usize,
    pub truncated: bool,
    pub items: Vec<MemoryItem>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryReport {
    pub query: String,
    pub total: usize,
    pub truncated: bool,
    pub versions: Vec<MemoryItem>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetireOutcome {
    pub id: String,
    pub retired_at: String,
    pub retired_recorded_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MergeOutcome {
    pub from_id: String,
    pub into_id: String,
    pub merged_at: String,
    pub recorded_at: String,
    pub edges_rewired: usize,
    pub alias_added: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApproveOutcome {
    pub id: String,
    pub status: FactStatus,
    pub conflicts: Vec<String>,
    pub superseded_ids: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RejectOutcome {
    pub id: String,
    pub status: FactStatus,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromoteOutcome {
    pub old_id: String,
    pub new_id: String,
    pub from_scope: String,
    pub to_scope: String,
    pub promoted_at: String,
    pub edges_rewired: usize,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DetailLevel {
    Summary,
    #[default]
    Full,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RetrieveOptions {
    /// Require one returned fact to match a strict majority of distinct, non-stop query words.
    pub require_single_item_coverage: bool,
    pub detail: DetailLevel,
    pub track_access: bool,
    pub boost_salience: bool,
    /// Optional default decay half-life in days when `boost_salience` is enabled (per-fact
    /// `decay_half_life_days` overrides this; `0.0` pins a fact with zero decay).
    pub decay_half_life_days: Option<f64>,
    /// Opt-in offline character-trigram fallback when FTS5 finds zero hits (handles typos and
    /// spelling variants without any vector DB or external model).
    pub trigram_fallback: bool,
    /// Optional character budget for `prompt_context` (truncates cleanly on UTF-8 boundaries).
    pub max_context_chars: Option<usize>,
}

/// Lossless JSONL item wrapper carrying governance and actor audit fields alongside `NewMemoryItem`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JsonlItem {
    #[serde(flatten)]
    pub item: NewMemoryItem,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<FactStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_trust: Option<SourceTrust>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_at: Option<String>,
}

/// Typed JSONL record for lossless bulk import and export.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JsonlRecord {
    Source(SourceRecord),
    Item(JsonlItem),
    Alias(MemoryAlias),
    Edge(MemoryEdge),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImportReport {
    pub sources_imported: usize,
    pub items_imported: usize,
    pub aliases_imported: usize,
    pub edges_imported: usize,
    pub conflicts: Vec<String>,
    pub superseded_ids: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ItemEdits {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub subject_key: Option<Option<String>>,
    #[serde(default)]
    pub effective_from: Option<String>,
    /// Optional explicit transaction timestamp (`YYYY-MM-DD` or RFC 3339 UTC) for the approved edit.
    #[serde(default)]
    pub recorded_at: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ItemFilter<'a> {
    pub scopes: &'a [String],
    pub status: Option<FactStatus>,
    pub valid_as_of: Option<&'a str>,
    pub category: Option<&'a str>,
    pub include_retired: bool,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Clone, Debug, Default)]
pub struct CallerContext<'a> {
    pub team: Option<&'a str>,
    pub user: Option<&'a str>,
    pub category: Option<&'a str>,
    /// Additional explicit scopes (e.g. `dept:eng`, `project:apollo`, `room:ops`) checked via `json_each`.
    pub scopes: &'a [String],
}

fn default_golden_as_of() -> String {
    "2099-12-31".to_string()
}

/// One golden retrieval evaluation case for `Ntkg::eval_golden`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GoldenCase {
    pub query: String,
    #[serde(default = "default_golden_as_of")]
    pub as_of: String,
    #[serde(default)]
    pub known_as_of: Option<String>,
    #[serde(default)]
    pub team: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub expected_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GoldenFailure {
    pub index: usize,
    pub query: String,
    pub expected: Option<String>,
    pub got_top: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct GoldenReport {
    pub mode: String,
    pub cases: usize,
    pub positive_cases: usize,
    pub negative_cases: usize,
    pub hit_at_1: f64,
    pub hit_at_3: f64,
    pub mrr: f64,
    pub abstention_accuracy: f64,
    pub passed: bool,
    pub failures: Vec<GoldenFailure>,
}

/// Counts-only report returned by `Ntkg::purge_scope` (no deleted content echoed).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PurgeReport {
    pub scope: String,
    pub items_deleted: usize,
    pub edges_deleted: usize,
    pub aliases_deleted: usize,
    pub embeddings_deleted: usize,
    pub sources_deleted: usize,
    /// `true` if `PRAGMA wal_checkpoint(TRUNCATE)` succeeded immediately; `false` if a concurrent
    /// reader blocked WAL truncation (the deletion itself is already committed).
    #[serde(default)]
    pub wal_truncated: bool,
}

/// Content-free durable audit log row written to `memory_purge_log` on every `purge_scope`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PurgeAuditEntry {
    pub id: i64,
    pub scope: String,
    pub purged_at: String,
    pub actor: String,
    pub items_deleted: usize,
    pub edges_deleted: usize,
    pub aliases_deleted: usize,
    pub embeddings_deleted: usize,
    pub sources_deleted: usize,
}

/// Audit report returned by `Ntkg::revert_to`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RevertReport {
    pub known_as_of: String,
    pub reverted_at: String,
    pub recorded_at: String,
    pub actor: String,
    pub retired_ids: Vec<String>,
    pub reactivated_ids: Vec<String>,
}

/// Report returned by `Ntkg::propagate_embeddings` (two-stage graph-modified embeddings).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct GraphEmbedReport {
    pub model: String,
    pub items_propagated: usize,
    pub edges_used: usize,
    pub hops: usize,
    pub alpha: f32,
}

/// One raw session note buffered in `memory_staging` before distillation into `pending` facts.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct StagedNote {
    pub id: i64,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_doc_id: Option<String>,
    pub author: String,
    pub recorded_at: String,
    pub content: String,
    pub distilled: bool,
}

/// Report returned by `Ntkg::ingest_extracted_drafts`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExtractIngestReport {
    pub pending_inserted: usize,
    pub inserted_ids: Vec<String>,
    pub rejected_drafts: Vec<String>,
}

/// Deterministic, byte-stable base snapshot formatted for LLM prompt caching (`ntkg prompt-prefix`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromptPrefix {
    pub sha256: String,
    pub as_of: String,
    pub known_as_of: String,
    pub fact_count: usize,
    pub text: String,
}

/// Append-only delta block (`<ntkg_delta>`) formatted to sit after a cached `PromptPrefix`
/// without invalidating the base prefix (`ntkg prompt-delta`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromptDelta {
    pub since: String,
    pub until: String,
    pub added_count: usize,
    pub retired_count: usize,
    pub text: String,
}

/// Local database health and citation-integrity report returned by `Ntkg::doctor`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DoctorReport {
    pub ok: bool,
    pub integrity: String,
    pub schema_version: i64,
    pub items_count: usize,
    pub fts_count: usize,
    pub fts_in_sync: bool,
    pub null_bq_before: usize,
    pub bq_backfilled: usize,
    pub orphan_embeddings: usize,
    pub invalid_byte_ranges: usize,
    pub warnings: Vec<String>,
}

/// Direction of an entity's mention velocity across two adjacent sliding windows.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TrendDirection {
    Rising,
    Steady,
    Fading,
}

/// Sliding-window mention velocity for an entity (person, project, topic).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntityTrend {
    pub entity: String,
    pub scope: String,
    pub recent_count: usize,
    pub previous_count: usize,
    pub delta: i64,
    pub trend: TrendDirection,
    pub last_mentioned_at: String,
}

/// Stored temporal-salience metadata for a fact.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FactSalience {
    pub item_id: String,
    pub importance: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_confirmed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decay_half_life_days: Option<f64>,
}

/// Summary metadata for one graph attached to an `NtkgSet`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttachedGraphInfo {
    pub alias: String,
    pub writable: bool,
    pub active_items: usize,
}

/// One retrieval hit tagged with the alias of the attached graph that owns it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MultiRetrievalHit {
    pub graph: String,
    pub item: MemoryItem,
    pub bm25: f64,
}

/// Combined read-only retrieval view across multiple attached `Ntkg` graphs (zero merging).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MultiRetrievalResult {
    pub answerable: bool,
    pub graphs_queried: Vec<String>,
    pub hits: Vec<MultiRetrievalHit>,
    pub prompt_context: String,
}

/// Outcome of explicitly sharing a fact from one attached graph to another.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShareOutcome {
    pub from_graph: String,
    pub from_id: String,
    pub to_graph: String,
    pub to_id: String,
    pub to_scope: String,
    pub source_doc_copied: bool,
}

/// Dry-run blast-radius preview before committing a mutation (`approve`, `revert_to`, `purge_scope`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlastRadiusReport {
    pub operation: String,
    pub target: String,
    pub items_affected: usize,
    pub edges_affected: usize,
    pub aliases_affected: usize,
    pub embeddings_affected: usize,
    pub conflicts_detected: Vec<String>,
    pub affected_ids: Vec<String>,
    pub summary: String,
}

/// Optional Tier-3 (`max`) semantic fallback/reranker hook.
/// Implement this trait to plug in a local embedder (e.g. EmbeddingGemma) or remote endpoint
/// without adding ML dependencies to `ntkg`'s deterministic core.
pub trait SemanticReranker {
    fn rerank(&self, query: &str, candidates: &mut Vec<RetrievalHit>);
}
