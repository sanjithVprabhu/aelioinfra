//! Aelioscope 0.2 decode, JCS, and validation.

mod canonical;
mod decode;
mod validate;

pub use canonical::{canonicalize, parse_json, CanonicalError, Json};
pub use decode::{decode_logs, decode_traces, DecodedBatch, DecodedRecord, OtlpError};
pub use validate::{
    validate_content, validate_span, AdmitWindow, AttrVal, RawContent, RawResource, RawScope,
    RawSpan, RejectCode, ValidatedContent, ValidatedSpan, ValidationError,
};

pub fn content_short_and_full(canonical_bytes: &[u8]) -> ([u8; 16], [u8; 32], String) {
    use sha2::{Digest, Sha256};
    let full: [u8; 32] = Sha256::digest(canonical_bytes).into();
    let mut short = [0u8; 16];
    short.copy_from_slice(&full[..16]);
    let presented = format!("c_{}", hex::encode(short));
    (short, full, presented)
}
