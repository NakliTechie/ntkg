use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// Closed vocabulary of machine-decidable error codes (DRIVER.md).
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    ValidationError,
    InvalidDate,
    InvalidScope,
    ControlTokenRejected,
    QuoteMismatch,
    Conflict,
    NotFound,
    AlreadyRetired,
    UnknownTool,
    StorageError,
}

impl ErrorCode {
    /// Distinct CLI exit code per next action.
    pub fn exit_code(self) -> i32 {
        match self {
            ErrorCode::ValidationError
            | ErrorCode::InvalidDate
            | ErrorCode::InvalidScope
            | ErrorCode::ControlTokenRejected
            | ErrorCode::QuoteMismatch
            | ErrorCode::UnknownTool => 2,
            ErrorCode::Conflict => 3,
            ErrorCode::NotFound | ErrorCode::AlreadyRetired => 4,
            ErrorCode::StorageError => 1,
        }
    }
}

/// Structured error carrying a closed code and an actionable remedy.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StelaError {
    pub code: ErrorCode,
    pub message: String,
    pub remedy: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl StelaError {
    pub fn new(code: ErrorCode, message: impl Into<String>, remedy: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            remedy: remedy.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn to_json(&self) -> Value {
        json!({
            "error": {
                "code": self.code,
                "message": self.message,
                "remedy": self.remedy,
                "details": self.details,
            }
        })
    }
}

impl fmt::Display for StelaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{:?}] {} Remedy: {}", self.code, self.message, self.remedy)
    }
}

impl std::error::Error for StelaError {}

/// Extract a `StelaError` from an `anyhow::Error` if present, otherwise wrap as `StorageError`.
pub fn classify_error(err: &anyhow::Error) -> StelaError {
    if let Some(se) = err.downcast_ref::<StelaError>() {
        return se.clone();
    }
    StelaError::new(
        ErrorCode::StorageError,
        err.to_string(),
        "Verify the SQLite file path, permissions, and input arguments, then retry.",
    )
}
