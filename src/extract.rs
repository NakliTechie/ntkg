//! Optional `--features llm-extract` adapter for distilling raw prose or staged session notes
//! into structured `NewMemoryItem` drafts via any OpenAI-compatible HTTP chat-completions endpoint.
//!
//! All extracted drafts are intended to be ingested via `Ntkg::ingest_extracted_drafts`, which
//! enforces `FactStatus::Pending`, `SourceTrust::ExternalExtract`, control-token sanitization,
//! and verbatim SHA-256 `source_quote` verification before any draft enters the store.

use std::time::Duration;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::{ErrorCode, NtkgError};
use crate::sha256::sha256_hex;
use crate::types::NewMemoryItem;

#[derive(Debug, Deserialize)]
struct ExtractedEnvelope {
    #[serde(default)]
    facts: Vec<RawExtractedFact>,
}

#[derive(Debug, Deserialize)]
struct RawExtractedFact {
    #[serde(default)]
    title: String,
    #[serde(default)]
    body: String,
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    subject_key: Option<String>,
    #[serde(default)]
    source_quote: Option<String>,
    #[serde(default)]
    source_loc: Option<String>,
    #[serde(default)]
    effective_from: Option<String>,
}

/// OpenAI-compatible structured fact extractor (works with Ollama, LM Studio, vLLM, or OpenAI).
pub struct OpenAiFactExtractor {
    pub endpoint: String,
    pub model: String,
    pub api_key: Option<String>,
    pub timeout_ms: u64,
}

impl OpenAiFactExtractor {
    pub fn new(endpoint: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            model: model.into(),
            api_key: None,
            timeout_ms: 15_000,
        }
    }

    pub fn with_api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    pub fn with_timeout_ms(mut self, ms: u64) -> Self {
        self.timeout_ms = ms.max(500);
        self
    }

    /// Call `{endpoint}/v1/chat/completions` to extract structured `NewMemoryItem` drafts from `text`.
    pub fn extract_from_text(
        &self,
        text: &str,
        scope: &str,
        default_category: &str,
        effective_from: &str,
        recorded_at: Option<&str>,
        source_doc_id: Option<&str>,
    ) -> Result<Vec<NewMemoryItem>> {
        let url = format!("{}/v1/chat/completions", self.endpoint);
        let system = "Extract atomic, factual statements from the user text as strict JSON: \
                      {\"facts\":[{\"title\":\"...\",\"body\":\"...\",\"category\":\"...\",\
                      \"subject_key\":\"...\",\"source_quote\":\"exact verbatim substring\"}]}. \
                      Every source_quote MUST be an exact verbatim substring of the input text. \
                      Output JSON only.";
        let payload = json!({
            "model": self.model,
            "temperature": 0.0,
            "response_format": { "type": "json_object" },
            "messages": [
                { "role": "system", "content": system },
                { "role": "user", "content": text }
            ]
        });
        let agent = ureq::AgentBuilder::new()
            .timeout(Duration::from_millis(self.timeout_ms))
            .build();
        let mut req = agent.post(&url).set("Content-Type", "application/json");
        if let Some(ref k) = self.api_key {
            req = req.set("Authorization", &format!("Bearer {k}"));
        }
        let resp: Value = req
            .send_json(payload)
            .map_err(|e| {
                NtkgError::new(
                    ErrorCode::StorageError,
                    format!("llm-extract HTTP request to {url} failed: {e}"),
                    "Verify the OpenAI-compatible endpoint is running and reachable.",
                )
            })?
            .into_json()?;
        let content = resp
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                NtkgError::new(
                    ErrorCode::ValidationError,
                    "llm-extract response missing choices[0].message.content",
                    "Ensure the endpoint returns standard OpenAI chat-completions JSON.",
                )
            })?;
        parse_extracted_facts(
            content,
            scope,
            default_category,
            effective_from,
            recorded_at,
            source_doc_id,
            &self.model,
        )
    }
}

/// Pure JSON parser turning an LLM response string (optionally fenced in ```json ... ```) into
/// deterministic `NewMemoryItem` drafts.
pub fn parse_extracted_facts(
    raw_content: &str,
    scope: &str,
    default_category: &str,
    effective_from: &str,
    recorded_at: Option<&str>,
    source_doc_id: Option<&str>,
    model_name: &str,
) -> Result<Vec<NewMemoryItem>> {
    let trimmed = raw_content.trim();
    let json_slice = if let Some(rest) = trimmed.strip_prefix("```") {
        let rest = rest
            .strip_prefix("json")
            .or_else(|| rest.strip_prefix("JSON"))
            .unwrap_or(rest);
        rest.trim().trim_end_matches("```").trim()
    } else {
        trimmed
    };
    let env: ExtractedEnvelope = serde_json::from_str(json_slice).map_err(|e| {
        NtkgError::new(
            ErrorCode::ValidationError,
            format!("invalid llm-extract JSON payload: {e}"),
            "Expected JSON object with a `facts` array.",
        )
    })?;
    let mut out = Vec::with_capacity(env.facts.len());
    for (idx, f) in env.facts.into_iter().enumerate() {
        let title = f.title.trim().to_string();
        let body = f.body.trim().to_string();
        if title.is_empty() || body.is_empty() {
            continue;
        }
        let cat = f
            .category
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_category)
            .to_string();
        let eff = f
            .effective_from
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(effective_from)
            .to_string();
        let hash = sha256_hex(format!("{scope}|{cat}|{title}|{body}|{idx}").as_bytes());
        out.push(NewMemoryItem {
            id: format!("ext-{}", &hash[..12]),
            scope: scope.to_string(),
            category: cat,
            subject_key: f.subject_key.filter(|s| !s.trim().is_empty()),
            title,
            body,
            source_doc_id: source_doc_id.map(ToString::to_string),
            source_quote: f.source_quote.filter(|s| !s.trim().is_empty()),
            source_loc: f.source_loc.filter(|s| !s.trim().is_empty()),
            effective_from: eff,
            recorded_at: recorded_at.map(ToString::to_string),
            retired_at: None,
            retired_recorded_at: None,
            replaced_by: None,
            updated_by: format!("llm:{model_name}"),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    #[test]
    fn extractor_parses_mock_http_and_fenced_json() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));
                const MAX_REQ_BYTES: usize = 64 * 1024;
                let mut req_buf = Vec::new();
                let mut chunk = [0u8; 1024];
                let mut expected_total: Option<usize> = None;
                while let Ok(n) = stream.read(&mut chunk) {
                    if n == 0 {
                        break;
                    }
                    req_buf.extend_from_slice(&chunk[..n]);
                    assert!(
                        req_buf.len() <= MAX_REQ_BYTES,
                        "mock server request exceeded 64 KiB cap"
                    );
                    if expected_total.is_none() {
                        if let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            let hdr = String::from_utf8_lossy(&req_buf[..pos]);
                            let cl = hdr
                                .lines()
                                .find_map(|l| {
                                    let (k, v) = l.split_once(':')?;
                                    if k.eq_ignore_ascii_case("content-length") {
                                        v.trim().parse::<usize>().ok()
                                    } else {
                                        None
                                    }
                                })
                                .expect("mock server expects Content-Length header");
                            expected_total = Some(pos + 4 + cl);
                        }
                    }
                    if let Some(tot) = expected_total {
                        if req_buf.len() >= tot {
                            break;
                        }
                    }
                }
                let tot = expected_total.expect("mock server did not receive complete HTTP headers");
                assert!(
                    req_buf.len() >= tot,
                    "mock server received truncated request ({} < {tot} bytes)",
                    req_buf.len()
                );
                let body = r#"{"choices":[{"message":{"content":"```json\n{\"facts\":[{\"title\":\"Leave Policy\",\"body\":\"Staff receive 20 days annual leave.\",\"category\":\"hr\",\"subject_key\":\"pto\",\"source_quote\":\"20 days annual leave\"}]}\n```"}}]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });

        let ex = OpenAiFactExtractor::new(format!("http://{addr}"), "test-llm");
        let drafts = ex
            .extract_from_text(
                "Handbook says: Staff receive 20 days annual leave.",
                "company",
                "ops",
                "2026-01-01",
                Some("2026-01-02T10:00:00Z"),
                Some("hb-1"),
            )
            .unwrap();
        server.join().unwrap();

        assert_eq!(drafts.len(), 1);
        assert_eq!(drafts[0].category, "hr");
        assert_eq!(drafts[0].source_quote.as_deref(), Some("20 days annual leave"));
        assert_eq!(drafts[0].updated_by, "llm:test-llm");
    }
}
