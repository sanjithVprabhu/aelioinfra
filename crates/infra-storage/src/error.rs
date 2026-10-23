use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("catalog unavailable: {0}")]
    Unavailable(String),
    #[error("catalog corrupt or unsupported: {0}")]
    Corrupt(String),
    #[error("conflict")]
    Conflict,
    #[error("quota")]
    Quota,
    #[error("key revoked")]
    Revoked,
    #[error("integrity: {0}")]
    Integrity(String),
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Other(String),
}

impl From<redb::Error> for StoreError {
    fn from(value: redb::Error) -> Self {
        Self::Unavailable(value.to_string())
    }
}

impl From<redb::DatabaseError> for StoreError {
    fn from(value: redb::DatabaseError) -> Self {
        let text = value.to_string();
        if text.to_lowercase().contains("corrupt") {
            Self::Corrupt(text)
        } else {
            Self::Unavailable(text)
        }
    }
}

impl From<redb::TransactionError> for StoreError {
    fn from(value: redb::TransactionError) -> Self {
        Self::Unavailable(value.to_string())
    }
}

impl From<redb::TableError> for StoreError {
    fn from(value: redb::TableError) -> Self {
        Self::Unavailable(value.to_string())
    }
}

impl From<redb::StorageError> for StoreError {
    fn from(value: redb::StorageError) -> Self {
        Self::Unavailable(value.to_string())
    }
}

impl From<redb::CommitError> for StoreError {
    fn from(value: redb::CommitError) -> Self {
        Self::Unavailable(value.to_string())
    }
}
