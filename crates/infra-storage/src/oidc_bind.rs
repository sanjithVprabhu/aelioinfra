//! Operator-provisioned map from an OIDC subject to a tenant. Unknown subjects
//! are not enrolled by a successful login.

use std::fs;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Catalog, StoreError};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct OidcBinding {
    pub subject: String,
    pub tenant: [u8; 16],
    pub project: [u8; 16],
    pub roles: Vec<String>,
}

pub fn bind_oidc(catalog: &Catalog, binding: &OidcBinding) -> Result<(), StoreError> {
    if binding.subject.is_empty() || binding.subject.len() > 256 {
        return Err(StoreError::Other(
            "oidc subject is empty or too long".into(),
        ));
    }
    let path = path_for(catalog, &binding.subject);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = serde_json::to_vec(binding).map_err(|err| StoreError::Other(err.to_string()))?;
    let temporary = path.with_extension("json.tmp");
    fs::write(&temporary, bytes)?;
    fs::File::open(&temporary)?.sync_all()?;
    fs::rename(temporary, path)?;
    Ok(())
}

pub fn find_oidc(catalog: &Catalog, subject: &str) -> Result<Option<OidcBinding>, StoreError> {
    let path = path_for(catalog, subject);
    if !path.exists() {
        return Ok(None);
    }
    let binding: OidcBinding = serde_json::from_slice(&fs::read(path)?)
        .map_err(|err| StoreError::Other(err.to_string()))?;
    if binding.subject != subject {
        return Err(StoreError::Integrity(
            "oidc binding subject mismatch".into(),
        ));
    }
    Ok(Some(binding))
}

fn path_for(catalog: &Catalog, subject: &str) -> std::path::PathBuf {
    let digest = Sha256::digest(subject.as_bytes());
    catalog
        .root()
        .join("oidc")
        .join(format!("{}.json", hex_encode(&digest)))
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}
