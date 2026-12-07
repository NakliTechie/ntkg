//! Optional Tier-3 (`--features http-adapters`) semantic reranker for any OpenAI-compatible
//! `/v1/embeddings` endpoint (remote APIs or local servers like EmbeddingGemma / llama.cpp / Ollama).
//!
//! Removable AI guarantee: if the endpoint is unreachable or returns an error, `rerank` leaves
//! `ntkg`'s deterministic BM25 ordering intact.

use std::time::Duration;

use serde_json::{json, Value};

use crate::{RetrievalHit, SemanticReranker};

#[derive(Clone, Debug)]
pub struct OpenAiEmbeddingReranker {
    /// Full embeddings endpoint URL, e.g. `http://127.0.0.1:11434/v1/embeddings`
    /// or `https://api.openai.com/v1/embeddings`.
    pub endpoint: String,
    /// Model identifier, e.g. `embeddinggemma` or `text-embedding-3-small`.
    pub model: String,
    /// Optional Bearer token for authenticated endpoints.
    pub api_key: Option<String>,
    /// Weight in `[0.0, 1.0]` assigned to normalized BM25 score; `1.0 - bm25_weight` goes to cosine similarity.
    pub bm25_weight: f64,
    /// HTTP request timeout.
    pub timeout: Duration,
}

impl OpenAiEmbeddingReranker {
    pub fn new(endpoint: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            model: model.into(),
            api_key: None,
            bm25_weight: 0.4,
            timeout: Duration::from_secs(10),
        }
    }

    pub fn with_api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    pub fn with_bm25_weight(mut self, weight: f64) -> Self {
        self.bm25_weight = weight.clamp(0.0, 1.0);
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Fetch `f32` embedding vectors for `inputs` from any OpenAI-compatible `/v1/embeddings`
    /// endpoint (including local `llama-server --embedding` or Ollama). Returns `None` on network
    /// or protocol error so callers can fail safe to deterministic BM25.
    pub fn embed_f32(&self, inputs: &[String]) -> Option<Vec<Vec<f32>>> {
        let vecs = self.fetch_embeddings(inputs)?;
        Some(
            vecs.into_iter()
                .map(|v| v.into_iter().map(|x| x as f32).collect())
                .collect(),
        )
    }

    fn fetch_embeddings(&self, inputs: &[String]) -> Option<Vec<Vec<f64>>> {
        let agent = ureq::AgentBuilder::new().timeout(self.timeout).build();
        let mut req = agent
            .post(&self.endpoint)
            .set("Content-Type", "application/json");
        if let Some(ref key) = self.api_key {
            req = req.set("Authorization", &format!("Bearer {key}"));
        }
        let body = json!({
            "model": self.model,
            "input": inputs,
        });
        let resp = req.send_json(body).ok()?;
        let val: Value = resp.into_json().ok()?;
        let data = val.get("data")?.as_array()?;
        if data.len() != inputs.len() {
            return None;
        }
        let mut indexed: Vec<(usize, Vec<f64>)> = Vec::with_capacity(data.len());
        for (fallback_idx, entry) in data.iter().enumerate() {
            let idx = entry
                .get("index")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(fallback_idx);
            let vec: Option<Vec<f64>> = entry
                .get("embedding")?
                .as_array()?
                .iter()
                .map(Value::as_f64)
                .collect();
            indexed.push((idx, vec?));
        }
        indexed.sort_by_key(|(idx, _)| *idx);
        Some(indexed.into_iter().map(|(_, v)| v).collect())
    }
}

fn cosine_similarity(a: &[f64], b: &[f64]) -> f64 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0;
    let mut na = 0.0;
    let mut nb = 0.0;
    for (x, y) in a.iter().zip(b.iter()) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom == 0.0 {
        0.0
    } else {
        (dot / denom).clamp(-1.0, 1.0)
    }
}

impl SemanticReranker for OpenAiEmbeddingReranker {
    fn rerank(&self, query: &str, candidates: &mut Vec<RetrievalHit>) {
        if candidates.len() <= 1 {
            return;
        }
        let mut inputs = Vec::with_capacity(candidates.len() + 1);
        inputs.push(query.to_string());
        for c in candidates.iter() {
            inputs.push(format!("{}: {}", c.item.title, c.item.body));
        }

        let embeddings = match self.fetch_embeddings(&inputs) {
            Some(v) if v.len() == inputs.len() => v,
            _ => return, // Fail-safe: preserve deterministic BM25 order.
        };

        // SQLite FTS5 bm25 scores are negative (more negative = stronger match).
        let min_bm25 = candidates
            .iter()
            .map(|c| c.bm25)
            .fold(f64::INFINITY, f64::min);
        let max_bm25 = candidates
            .iter()
            .map(|c| c.bm25)
            .fold(f64::NEG_INFINITY, f64::max);
        let span = (max_bm25 - min_bm25).abs();

        let q_emb = &embeddings[0];
        let w = self.bm25_weight;

        let mut scored: Vec<(f64, RetrievalHit)> = candidates
            .drain(..)
            .enumerate()
            .map(|(i, hit)| {
                let bm25_norm = if span > 1e-9 {
                    (max_bm25 - hit.bm25) / span
                } else {
                    1.0
                };
                let cos = (cosine_similarity(q_emb, &embeddings[i + 1]) + 1.0) * 0.5;
                let blended = w * bm25_norm + (1.0 - w) * cos;
                (blended, hit)
            })
            .collect();

        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        *candidates = scored.into_iter().map(|(_, h)| h).collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CallerContext, NewMemoryItem, Ntkg};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn openai_embedding_reranker_reorders_and_fails_safe() {
        let s = Ntkg::open_in_memory().unwrap();
        s.insert(&NewMemoryItem {
            id: "a".into(),
            scope: "company".into(),
            category: "hr".into(),
            subject_key: None,
            title: "Leave policy".into(),
            body: "Annual leave entitlement and leave carry forward.".into(),
            source_doc_id: None,
            source_quote: None,
            source_loc: None,
            effective_from: "2026-01-01".into(),
            recorded_at: None,
            retired_at: None,
            retired_recorded_at: None,
            replaced_by: None,
            updated_by: "test".into(),
        })
        .unwrap();
        s.insert(&NewMemoryItem {
            id: "b".into(),
            scope: "company".into(),
            category: "hr".into(),
            subject_key: None,
            title: "Sabbatical leave".into(),
            body: "Unpaid sabbatical options after five years.".into(),
            source_doc_id: None,
            source_quote: None,
            source_loc: None,
            effective_from: "2026-01-01".into(),
            recorded_at: None,
            retired_at: None,
            retired_recorded_at: None,
            replaced_by: None,
            updated_by: "test".into(),
        })
        .unwrap();

        // Mock /v1/embeddings server that makes candidate index 2 ("b") match query [1.0, 0.0]
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                let mut req_buf = Vec::new();
                let mut tmp = [0u8; 1024];
                loop {
                    match stream.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(n) => {
                            req_buf.extend_from_slice(&tmp[..n]);
                            if let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                let hdr = String::from_utf8_lossy(&req_buf[..pos]);
                                let cl: usize = hdr
                                    .lines()
                                    .find_map(|l| {
                                        let (k, v) = l.split_once(':')?;
                                        k.eq_ignore_ascii_case("content-length")
                                            .then(|| v.trim().parse().ok())
                                            .flatten()
                                    })
                                    .unwrap_or(0);
                                if req_buf.len() >= pos + 4 + cl {
                                    break;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                let body = json!({
                    "data": [
                        { "index": 0, "embedding": [1.0, 0.0] },
                        { "index": 1, "embedding": [0.0, 1.0] },
                        { "index": 2, "embedding": [1.0, 0.0] }
                    ]
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });

        let reranker = OpenAiEmbeddingReranker::new(
            format!("http://{addr}/v1/embeddings"),
            "embeddinggemma",
        )
        .with_bm25_weight(0.0);

        let res = s
            .retrieve_bitemporal(
                "leave",
                CallerContext::default(),
                "2026-06-01",
                None,
                0,
                5,
                Some(&reranker),
            )
            .unwrap();
        handle.join().unwrap();
        assert_eq!(res.hits.len(), 2);
        assert_eq!(res.hits[0].item.id, "b");

        // Unreachable endpoint must fail safe and keep deterministic BM25 hits intact.
        let dead = OpenAiEmbeddingReranker::new("http://127.0.0.1:1/v1/embeddings", "dead")
            .with_timeout(Duration::from_millis(200));
        let res2 = s
            .retrieve_bitemporal(
                "leave",
                CallerContext::default(),
                "2026-06-01",
                None,
                0,
                5,
                Some(&dead),
            )
            .unwrap();
        assert_eq!(res2.hits.len(), 2);
    }
}
