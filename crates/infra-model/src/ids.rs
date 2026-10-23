use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Id16(pub [u8; 16]);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Id8(pub [u8; 8]);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyKind {
    Ingest,
    Read,
    ContentRead,
    Admin,
}

impl KeyKind {
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Ingest => "aik_",
            Self::Read => "ark_",
            Self::ContentRead => "ack_",
            Self::Admin => "adk_",
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParseIdError {
    #[error("invalid identifier")]
    Invalid,
}

impl Id16 {
    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn parse_hex(s: &str) -> Result<Self, ParseIdError> {
        let bytes = hex::decode(s).map_err(|_| ParseIdError::Invalid)?;
        let arr: [u8; 16] = bytes.try_into().map_err(|_| ParseIdError::Invalid)?;
        if arr == [0; 16] {
            return Err(ParseIdError::Invalid);
        }
        Ok(Self(arr))
    }

    pub fn parse_prefixed(prefix: &str, s: &str) -> Result<Self, ParseIdError> {
        let rest = s.strip_prefix(prefix).ok_or(ParseIdError::Invalid)?;
        Self::parse_hex(rest)
    }
}

impl Id8 {
    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn parse_hex(s: &str) -> Result<Self, ParseIdError> {
        let bytes = hex::decode(s).map_err(|_| ParseIdError::Invalid)?;
        let arr: [u8; 8] = bytes.try_into().map_err(|_| ParseIdError::Invalid)?;
        if arr == [0; 8] {
            return Err(ParseIdError::Invalid);
        }
        Ok(Self(arr))
    }
}

pub fn span_record_id(namespace: &[u8; 16], trace: &[u8; 16], span: &[u8; 8]) -> [u8; 16] {
    let mut hasher = Sha256::new();
    hasher.update(b"aelio.span.v1\0");
    hasher.update(namespace);
    hasher.update(trace);
    hasher.update(span);
    let full = hasher.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&full[..16]);
    out
}

pub fn content_id(
    namespace: &[u8; 16],
    schema: &str,
    policy: &str,
    short_hash: &[u8; 16],
) -> [u8; 16] {
    let mut hasher = Sha256::new();
    hasher.update(b"aelio.content.v1\0");
    hasher.update(namespace);
    let schema_len = u16::try_from(schema.len()).unwrap_or(u16::MAX);
    hasher.update(schema_len.to_be_bytes());
    hasher.update(schema.as_bytes());
    let policy_len = u16::try_from(policy.len()).unwrap_or(u16::MAX);
    hasher.update(policy_len.to_be_bytes());
    hasher.update(policy.as_bytes());
    hasher.update(short_hash);
    let full = hasher.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&full[..16]);
    out
}

pub fn observation_id(content: &[u8; 16], provenance_digest: &[u8; 32]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"aelio.provenance.v1\0");
    hasher.update(content);
    hasher.update(provenance_digest);
    hasher.finalize().into()
}

#[allow(dead_code)]
pub fn short_hash_hex(short: &[u8; 16]) -> String {
    format!("c_{}", hex::encode(short))
}

#[allow(dead_code)]
pub fn parse_content_hash(s: &str) -> Result<[u8; 16], ParseIdError> {
    let rest = s.strip_prefix("c_").ok_or(ParseIdError::Invalid)?;
    let bytes = hex::decode(rest).map_err(|_| ParseIdError::Invalid)?;
    bytes.try_into().map_err(|_| ParseIdError::Invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_stable() {
        let ns = [7u8; 16];
        let trace = [9u8; 16];
        let span = [3u8; 8];
        assert_eq!(
            span_record_id(&ns, &trace, &span),
            span_record_id(&ns, &trace, &span)
        );
        let hash = [1u8; 16];
        let a = content_id(&ns, "0.2", "default-v1", &hash);
        let b = content_id(&ns, "0.2", "default-v1", &hash);
        assert_eq!(a, b);
        assert_ne!(a, content_id(&ns, "0.2", "other", &hash));
    }
}
