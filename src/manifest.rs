use serde_json::{json, Value};

/// Every tool exposed by both the CLI and stdio MCP server ("two doors, one core").
/// Tests assert 1:1 parity between this list, `manifest()["tools"]`, `dispatch_tool`, and CLI subcommands.
pub const TOOL_NAMES: &[&str] = &[
    "stela_insert",
    "stela_supersede",
    "stela_retire",
    "stela_get",
    "stela_history",
    "stela_list",
    "stela_conflicts",
    "stela_source",
    "stela_alias",
    "stela_edge",
    "stela_retrieve",
    "stela_check_answerable",
    "stela_diff",
    "stela_stats",
];

/// Canonical tool manifest shared by the CLI and stdio MCP server.
pub fn manifest() -> Value {
    json!({
        "name": "stela",
        "version": env!("CARGO_PKG_VERSION"),
        "tools": [
            {
                "name": "stela_insert",
                "cli": "insert",
                "description": "Insert a fact into the bi-temporal SQLite knowledge graph with optional contradiction policy (reject, warn, auto_supersede) and value-level provenance.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id", "scope", "category", "title", "body", "effective_from", "updated_by"],
                    "properties": {
                        "id": { "type": "string" },
                        "scope": { "type": "string", "description": "company | dept:<team> | user:<id>" },
                        "category": { "type": "string" },
                        "subject_key": { "type": "string" },
                        "title": { "type": "string" },
                        "body": { "type": "string" },
                        "source_doc_id": { "type": "string" },
                        "source_quote": { "type": "string", "description": "Verbatim source quote backing this fact" },
                        "source_loc": { "type": "string", "description": "Source location (e.g. page:4, row:12)" },
                        "effective_from": { "type": "string", "description": "YYYY-MM-DD" },
                        "recorded_at": { "type": "string", "description": "YYYY-MM-DD" },
                        "updated_by": { "type": "string" },
                        "conflict_policy": { "type": "string", "enum": ["reject", "warn", "auto_supersede"] },
                        "expected_active_id": { "type": "string", "description": "Optimistic concurrency guard: require this exact active ID for (scope, category, subject_key) before writing" }
                    }
                }
            },
            {
                "name": "stela_supersede",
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
                "name": "stela_retire",
                "cli": "retire",
                "description": "Retire an active fact without inserting a replacement, preserving bi-temporal history.",
                "inputSchema": {
                    "type": "object",
                    "required": ["id", "retired_at"],
                    "properties": {
                        "id": { "type": "string" },
                        "retired_at": { "type": "string", "description": "Valid time YYYY-MM-DD" },
                        "recorded_at": { "type": "string", "description": "Transaction time YYYY-MM-DD" }
                    }
                }
            },
            {
                "name": "stela_get",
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
                "name": "stela_history",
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
                "name": "stela_list",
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
                "name": "stela_conflicts",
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
                "name": "stela_source",
                "cli": "source",
                "description": "Register a verbatim source document with SHA-256 digest so future fact/edge source_quote writes are mechanically verified against it.",
                "inputSchema": {
                    "type": "object",
                    "required": ["doc_id", "content", "recorded_at"],
                    "properties": {
                        "doc_id": { "type": "string" },
                        "content": { "type": "string" },
                        "recorded_at": { "type": "string", "description": "YYYY-MM-DD" }
                    }
                }
            },
            {
                "name": "stela_alias",
                "cli": "alias",
                "description": "Register a scoped synonym/alias (e.g. pto -> annual leave) for deterministic query expansion.",
                "inputSchema": {
                    "type": "object",
                    "required": ["alias", "canonical", "scope"],
                    "properties": {
                        "alias": { "type": "string" },
                        "canonical": { "type": "string" },
                        "scope": { "type": "string" }
                    }
                }
            },
            {
                "name": "stela_edge",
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
                        "source_doc_id": { "type": "string" },
                        "source_quote": { "type": "string" },
                        "qualifiers": { "type": "object" }
                    }
                }
            },
            {
                "name": "stela_retrieve",
                "cli": "retrieve",
                "description": "Bi-temporal scoped retrieval with alias expansion, BM25 ranking, multi-hop edge walk, category filter, and LLM-free answerability check.",
                "inputSchema": {
                    "type": "object",
                    "required": ["query", "as_of"],
                    "properties": {
                        "query": { "type": "string" },
                        "team": { "type": "string" },
                        "user": { "type": "string" },
                        "category": { "type": "string" },
                        "as_of": { "type": "string", "description": "Valid time YYYY-MM-DD" },
                        "known_as_of": { "type": "string", "description": "Transaction time YYYY-MM-DD" },
                        "max_hops": { "type": "integer", "minimum": 0, "maximum": 3 },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 50 }
                    }
                }
            },
            {
                "name": "stela_check_answerable",
                "cli": "check-answerable",
                "description": "LLM-free answerability check returning missing terms and hit count for a scoped query.",
                "inputSchema": {
                    "type": "object",
                    "required": ["query", "as_of"],
                    "properties": {
                        "query": { "type": "string" },
                        "team": { "type": "string" },
                        "user": { "type": "string" },
                        "category": { "type": "string" },
                        "as_of": { "type": "string", "description": "YYYY-MM-DD" },
                        "known_as_of": { "type": "string", "description": "YYYY-MM-DD" }
                    }
                }
            },
            {
                "name": "stela_diff",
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
                "name": "stela_stats",
                "cli": "stats",
                "description": "One perception act: counts of active/retired facts, aliases, edges, open conflicts, scopes, categories, and latest recorded_at.",
                "inputSchema": { "type": "object", "properties": {} }
            }
        ]
    })
}
