use postcard::{from_bytes, to_allocvec};
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;

use crate::CODEC_V1;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("unknown codec version {0}")]
    UnknownVersion(u8),
    #[error("value exceeds {0} bytes")]
    TooLarge(usize),
    #[error("codec: {0}")]
    Postcard(String),
}

pub fn encode_versioned<T: Serialize>(value: &T, max_len: usize) -> Result<Vec<u8>, CodecError> {
    let body = to_allocvec(value).map_err(|e| CodecError::Postcard(e.to_string()))?;
    if body.len() + 1 > max_len {
        return Err(CodecError::TooLarge(max_len));
    }
    let mut out = Vec::with_capacity(body.len() + 1);
    out.push(CODEC_V1);
    out.extend_from_slice(&body);
    Ok(out)
}

pub fn decode_versioned<T: DeserializeOwned>(
    bytes: &[u8],
    max_len: usize,
) -> Result<T, CodecError> {
    if bytes.len() > max_len {
        return Err(CodecError::TooLarge(max_len));
    }
    let (version, body) = bytes.split_first().ok_or(CodecError::UnknownVersion(0))?;
    if *version != CODEC_V1 {
        return Err(CodecError::UnknownVersion(*version));
    }
    from_bytes(body).map_err(|e| CodecError::Postcard(e.to_string()))
}
