use serde_json::{json, Value};

/// Every tool exposed by both the CLI and stdio MCP server ("two doors, one core").
/// Tests assert 1:1 parity between this list, `manifest()["tools"]`, `dispatch_tool`, and CLI subcommands.
pub const TOOL_NAMES: &[&str] = &[
    "ntkg_insert",
    "ntkg_supersede",
    "ntkg_retire",
    "ntkg_merge",
    "ntkg_approve",
    "ntkg_reject",
    "ntkg_promote",
    "ntkg_get",
    "ntkg_history",
    "ntkg_list",
    "ntkg_conflicts",
    "ntkg_source",
    "ntkg_alias",
    "ntkg_edge",
    "ntkg_retrieve",
    "ntkg_check_answerable",
    "ntkg_diff",
    "ntkg_stats",
];

/// Canonical tool manifest shared by the CLI and stdio MCP server.
pub fn manifest() -> Value {
    json!({
        "name": "ntkg",
        "version": env!("CARGO_PKG_VERSION"),
        "tools": [
            {
                "name": "ntkg_insert",
                "cli": "insert",
                "description": "Insert a fact into the bi-temporal SQLite knowledge graph with optional contradiction policy (reject, warn, auto_supersede) and value-level provenance.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id", "scope", "category", "title", "body", "effective_from", "updated_by"],
                    "properties": {
                        "id": { "type": "string" },
                        "scope": { "type": "string", "description": "company or any lowercase <kind>:<id> (e.g. dept:eng, user:alice, project:apollo)" },
                        "category": { "type": "string" },
                        "subject_key": { "type": "string" },
                        "title": { "type": "string" },
                        "body": { "type": "string" },
                        "source_doc_id": { "type": "string" },
                        "source_quote": { "type": "string", "description": "Verbatim source quote backing this fact" },
                        "source_loc": { "type": "string", "description": "Source location (e.g. page:4, row:12)" },
                        "effective_from": { "type": "string", "description": "YYYY-MM-DD" },
                        "recorded_at": { "type": "string", "description": "YYYY-MM-DD or RFC 3339 UTC YYYY-MM-DDTHH:MM:SSZ" },
                        "updated_by": { "type": "string" },
                        "conflict_policy": { "type": "string", "enum": ["reject", "warn", "auto_supersede"] },
                        "expected_active_id": { "type": "string", "description": "Optimistic concurrency guard: require this exact active ID for (scope, category, subject_key) before writing" },
                        "status": { "type": "string", "enum": ["active", "pending"], "description": "Governance status: pending facts are held out of retrieval until approved (default: active)" },
                        "source_trust": { "type": "string", "enum": ["user_stated", "verified_source", "external_extract"], "description": "Provenance trust level separating user-stated facts from untrusted external-text extracts (default: user_stated)" }
                    }
                }
            },
            {
                "name": "ntkg_supersede",
                "cli": "supersede",
                "description": "Atomically retire an existing fact and insert its replacement, preserving full bi-temporal history and provenance.",
                "inputSchema": {
                    "type": "object",
                    "required": ["old_id", "item"],
                    "properties": {
                        "old_id": { "type": "string" },
                        "item": { "type": "object" }
                    }
                }
            },
            {
                "name": "ntkg_retire",
                "cli": "retire",
                "description": "Retire an active fact without inserting a replacement, preserving bi-temporal history.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id", "retired_at"],
                    "properties": {
                        "id": { "type": "string" },
                        "retired_at": { "type": "string", "description": "Valid time YYYY-MM-DD" },
                        "recorded_at": { "type": "string", "description": "Transaction time YYYY-MM-DD or RFC 3339 UTC" },
                        "retired_by": { "type": "string", "description": "Optional actor who retired this fact" }
                    }
                }
            },
            {
                "name": "ntkg_merge",
                "cli": "merge",
                "description": "Atomically merge duplicate fact from_id into into_id: rewires incoming/outgoing edges, adds an alias, and retires from_id with replaced_by = into_id.",
                "inputSchema": {
                    "type": "object",
                    "required": ["from_id", "into_id", "merged_at"],
                    "properties": {
                        "from_id": { "type": "string", "description": "Active duplicate fact ID to retire" },
                        "into_id": { "type": "string", "description": "Active canonical fact ID to keep" },
                        "merged_at": { "type": "string", "description": "Valid time YYYY-MM-DD" },
                        "recorded_at": { "type": "string", "description": "Transaction time YYYY-MM-DD" }
                    }
                }
            },
            {
                "name": "ntkg_approve",
                "cli": "approve",
                "description": "Approve a pending fact, transitioning it to active while running contradiction policy and optional CAS guard.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string" },
                        "conflict_policy": { "type": "string", "enum": ["reject", "warn", "auto_supersede"] },
                        "expected_active_id": { "type": "string" },
                        "decided_by": { "type": "string", "description": "Optional reviewer who approved this fact" },
                        "approved_at": { "type": "string", "description": "Optional transaction timestamp YYYY-MM-DD or RFC 3339 UTC for sub-approval known_as_of/revert_to" }
                    }
                }
            },
            {
                "name": "ntkg_reject",
                "cli": "reject",
                "description": "Reject a pending fact so it never enters active retrieval while keeping an audit trail.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id"],
                    "properties": {
                        "rejected_at": { "type": "string", "description": "Rejection date or UTC timestamp, defaults to now" },
                        "id": { "type": "string" },
                        "decided_by": { "type": "string", "description": "Optional reviewer who rejected this fact" }
                    }
                }
            },
            {
                "name": "ntkg_promote",
                "cli": "promote",
                "description": "Atomically promote or transfer an active fact to a new scope (e.g. user:alice -> dept:eng -> company), preserving provenance and rewiring edges.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id", "to_scope", "promoted_at"],
                    "properties": {
                        "id": { "type": "string" },
                        "to_scope": { "type": "string", "description": "Target scope: company or any lowercase <kind>:<id>" },
                        "promoted_at": { "type": "string", "description": "Valid time YYYY-MM-DD" },
                        "recorded_at": { "type": "string", "description": "Transaction time YYYY-MM-DD" },
                        "new_id": { "type": "string", "description": "Optional explicit ID for promoted fact" }
                    }
                }
            },
            {
                "name": "ntkg_get",
                "cli": "get",
                "description": "Fetch a single fact by ID along with its incoming and outgoing edges.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string" }
                    }
                }
            },
            {
                "name": "ntkg_history",
                "cli": "history",
                "description": "Return bounded bi-temporal version history for a subject_key or item ID.",
                "inputSchema": {
                    "type": "object",
                    "required": ["key"],
                    "properties": {
                        "key": { "type": "string", "description": "subject_key or item id" },
                        "scope": { "type": "string" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 200 }
                    }
                }
            },
            {
                "name": "ntkg_list",
                "cli": "list",
                "description": "List facts with optional scope/category filters and bounded pagination.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "scope": { "type": "string" },
                        "category": { "type": "string" },
                        "include_retired": { "type": "boolean" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 200 },
                        "offset": { "type": "integer", "minimum": 0 }
                    }
                }
            },
            {
                "name": "ntkg_conflicts",
                "cli": "conflicts",
                "description": "Return the bounded contradiction review queue: active facts sharing (scope, category, subject_key).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "scope": { "type": "string" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 200 }
                    }
                }
            },
            {
                "name": "ntkg_source",
                "cli": "source",
                "description": "Register a verbatim source document with SHA-256 digest so future fact/edge source_quote writes are mechanically verified against it.",
                "inputSchema": {
                    "type": "object",
                    "required": ["doc_id", "content", "recorded_at"],
                    "properties": {
                        "doc_id": { "type": "string" },
                        "content": { "type": "string" },
                        "recorded_at": { "type": "string", "description": "YYYY-MM-DD or RFC 3339 UTC YYYY-MM-DDTHH:MM:SSZ" },
                        "replace": { "type": "boolean", "description": "Allow replacing an existing registered source with different content" }
                    }
                }
            },
            {
                "name": "ntkg_alias",
                "cli": "alias",
                "description": "Register a scoped synonym/alias (e.g. pto -> annual leave) for deterministic query expansion with optional bi-temporal recorded_at.",
                "inputSchema": {
                    "type": "object",
                    "required": ["alias", "canonical", "scope"],
                    "properties": {
                        "alias": { "type": "string" },
                        "canonical": { "type": "string" },
                        "scope": { "type": "string" },
                        "recorded_at": { "type": "string", "description": "Optional transaction time YYYY-MM-DD" }
                    }
                }
            },
            {
                "name": "ntkg_edge",
                "cli": "edge",
                "description": "Add a typed directed edge between two facts with optional provenance and qualifiers for cycle-safe multi-hop traversal.",
                "inputSchema": {
                    "type": "object",
                    "required": ["from_id", "rel_type", "to_id", "effective_from"],
                    "properties": {
                        "from_id": { "type": "string" },
                        "rel_type": { "type": "string" },
                        "to_id": { "type": "string" },
                        "effective_from": { "type": "string", "description": "YYYY-MM-DD" },
                        "retired_at": { "type": "string", "description": "YYYY-MM-DD" },
                        "recorded_at": { "type": "string", "description": "YYYY-MM-DD or RFC 3339 UTC YYYY-MM-DDTHH:MM:SSZ" },
                        "retired_recorded_at": { "type": "string", "description": "YYYY-MM-DD" },
                        "source_doc_id": { "type": "string" },
                        "source_quote": { "type": "string" },
                        "qualifiers": { "type": "object" }
                    }
                }
            },
            {
                "name": "ntkg_retrieve",
                "cli": "retrieve",
                "description": "Bi-temporal scoped retrieval with alias expansion, BM25 ranking, multi-hop edge walk, category filter, and LLM-free answerability check.",
                "inputSchema": {
                    "type": "object",
                    "required": ["query", "as_of"],
                    "properties": {
                        "require_single_item_coverage": { "type": "boolean", "description": "Require one hit to cover more than half the query terms (default false)" },
                        "query": { "type": "string" },
                        "team": { "type": "string" },
                        "user": { "type": "string" },
                        "scopes": { "type": "array", "items": { "type": "string" }, "description": "Additional caller scopes (any <kind>:<id>, e.g. project:apollo, room:ops)" },
                        "category": { "type": "string" },
                        "as_of": { "type": "string", "description": "Valid time YYYY-MM-DD" },
                        "known_as_of": { "type": "string", "description": "Transaction time YYYY-MM-DD or RFC 3339 UTC YYYY-MM-DDTHH:MM:SSZ" },
                        "max_hops": { "type": "integer", "minimum": 0, "maximum": 3 },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 50 },
                        "detail": { "type": "string", "enum": ["summary", "full"], "description": "Tiered context level: summary omits body and source_quote to save prompt tokens (default: full)" },
                        "track_access": { "type": "boolean", "description": "Opt-in: increment access_count on returned hits (default: false)" },
                        "boost_salience": { "type": "boolean", "description": "Opt-in: boost BM25 rank by log(1 + access_count) (default: false)" },
                        "max_context_chars": { "type": "integer", "minimum": 1, "description": "Optional character budget for prompt_context (UTF-8 safe truncation)" }
                    }
                }
            },
            {
                "name": "ntkg_check_answerable",
                "cli": "check-answerable",
                "description": "LLM-free answerability check returning missing terms and hit count for a scoped query.",
                "inputSchema": {
                    "type": "object",
                    "required": ["query", "as_of"],
                    "properties": {
                        "require_single_item_coverage": { "type": "boolean", "description": "Require one hit to cover more than half the query terms (default false)" },
                        "query": { "type": "string" },
                        "team": { "type": "string" },
                        "user": { "type": "string" },
                        "scopes": { "type": "array", "items": { "type": "string" } },
                        "category": { "type": "string" },
                        "as_of": { "type": "string", "description": "YYYY-MM-DD" },
                        "known_as_of": { "type": "string", "description": "YYYY-MM-DD or RFC 3339 UTC" }
                    }
                }
            },
            {
                "name": "ntkg_diff",
                "cli": "diff",
                "description": "List facts recorded or retired between two transaction-time dates (inclusive), bounded by limit.",
                "inputSchema": {
                    "type": "object",
                    "required": ["since", "until"],
                    "properties": {
                        "since": { "type": "string", "description": "YYYY-MM-DD" },
                        "until": { "type": "string", "description": "YYYY-MM-DD" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 200 }
                    }
                }
            },
            {
                "name": "ntkg_stats",
                "cli": "stats",
                "description": "One perception act: counts of active/retired facts, aliases, edges, open conflicts, scopes, categories, and latest recorded_at.",
                "inputSchema": { "type": "object", "properties": {} }
            }
        ]
    })
}
