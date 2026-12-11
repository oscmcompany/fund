//! Why a request to a provider produced no body, held in the pure core so a record of a failed read keeps its cause
//! typed.

/// Why a request produced no body.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FetchError {
    /// A status retrying will not change, with the body the vendor sent.
    #[error("refused with {status}: {body}")]
    Refused { status: u16, body: String },
    /// Still transient after every attempt, with the last cause.
    #[error("still failing after {attempts} attempts: {last}")]
    Exhausted { attempts: u32, last: String },
    /// A body that did not parse as the documented payload.
    #[error("malformed payload: {reason}")]
    Malformed { reason: String },
}
