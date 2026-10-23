use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::QueryError;

pub const SPILL_GLOBAL: u64 = 20 * 1024 * 1024 * 1024;
pub const SPILL_PER_QUERY: u64 = 2 * 1024 * 1024 * 1024;
pub const RESULT_BYTES: u64 = 16 * 1024 * 1024;

static SPILL_IDS: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
pub struct ExecBudget {
    pub memory_bytes: u64,
    pub timeout: Duration,
    pub max_rows: usize,
    pub spill_dir: Option<PathBuf>,
    pub spill_bytes: u64,
}

impl ExecBudget {
    pub fn standard() -> Self {
        Self {
            memory_bytes: 1024 * 1024 * 1024,
            timeout: Duration::from_secs(15),
            max_rows: 10_000,
            spill_dir: None,
            spill_bytes: SPILL_PER_QUERY,
        }
    }
}

pub struct QueryMemory {
    global: u64,
    used: Arc<AtomicU64>,
}

pub struct MemoryLease {
    used: Arc<AtomicU64>,
    bytes: u64,
}

impl QueryMemory {
    pub fn new(global: u64) -> Arc<Self> {
        Arc::new(Self {
            global: global.max(1),
            used: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn try_reserve(self: &Arc<Self>, per_query: u64) -> Result<MemoryLease, QueryError> {
        let bytes = per_query.min(self.global).max(1);
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let Some(next) = used.checked_add(bytes) else {
                return Err(QueryError::BudgetExceeded);
            };
            if next > self.global {
                return Err(QueryError::BudgetExceeded);
            }
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => {
                    return Ok(MemoryLease {
                        used: Arc::clone(&self.used),
                        bytes,
                    });
                }
                Err(seen) => used = seen,
            }
        }
    }
}

impl MemoryLease {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for MemoryLease {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

pub fn limited_context(budget: &ExecBudget) -> Result<SessionContext, QueryError> {
    let bytes = usize::try_from(budget.memory_bytes)
        .unwrap_or(usize::MAX)
        .max(1);
    let mut builder = RuntimeEnvBuilder::new().with_memory_limit(bytes, 1.0);
    if let Some(dir) = &budget.spill_dir {
        std::fs::create_dir_all(dir).map_err(|_| QueryError::Invalid)?;
        builder = builder
            .with_temp_file_path(dir)
            .with_max_temp_directory_size(budget.spill_bytes.max(1));
    }
    let runtime = builder.build_arc().map_err(|_| QueryError::Invalid)?;
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::new())
        .with_runtime_env(runtime)
        .with_default_features()
        .build();
    Ok(SessionContext::from(state))
}

pub struct SpillPool {
    global: u64,
    used: Arc<AtomicU64>,
}

pub struct SpillLease {
    used: Arc<AtomicU64>,
    bytes: u64,
    dir: PathBuf,
}

impl SpillPool {
    pub fn new(global: u64) -> Arc<Self> {
        Arc::new(Self {
            global: global.max(1),
            used: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn try_reserve(
        self: &Arc<Self>,
        root: &Path,
        per_query: u64,
    ) -> Result<SpillLease, QueryError> {
        let bytes = per_query.min(self.global).max(1);
        let mut used = self.used.load(Ordering::Relaxed);
        loop {
            let Some(next) = used.checked_add(bytes) else {
                return Err(QueryError::BudgetExceeded);
            };
            if next > self.global {
                return Err(QueryError::BudgetExceeded);
            }
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(seen) => used = seen,
            }
        }
        let id = SPILL_IDS.fetch_add(1, Ordering::Relaxed);
        let dir = root.join(format!("{id:016x}"));
        if std::fs::create_dir_all(&dir).is_err() {
            self.used.fetch_sub(bytes, Ordering::AcqRel);
            return Err(QueryError::Invalid);
        }
        Ok(SpillLease {
            used: Arc::clone(&self.used),
            bytes,
            dir,
        })
    }
}

impl SpillLease {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl Drop for SpillLease {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
        self.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

pub fn budget_error(err: datafusion::error::DataFusionError) -> QueryError {
    match err {
        datafusion::error::DataFusionError::ResourcesExhausted(_) => QueryError::BudgetExceeded,
        other => {
            if other.to_string().contains("Resources exhausted") {
                QueryError::BudgetExceeded
            } else {
                QueryError::Invalid
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservations_stop_at_the_global_pool_and_return_when_released() {
        let memory = QueryMemory::new(8);
        let first = memory.try_reserve(5).unwrap();
        assert!(memory.try_reserve(4).is_err());
        assert_eq!(first.bytes(), 5);
        drop(first);
        let second = memory.try_reserve(8).unwrap();
        assert_eq!(second.bytes(), 8);
        assert!(memory.try_reserve(1).is_err());
    }

    #[test]
    fn spill_stops_at_the_global_cap_and_the_directory_is_removed() {
        let root = std::env::temp_dir().join(format!("aelio-spill-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let pool = SpillPool::new(8);
        let first = pool.try_reserve(&root, 5).unwrap();
        assert!(first.dir().starts_with(&root));
        assert!(first.dir().is_dir());
        assert!(pool.try_reserve(&root, 4).is_err());
        let path = first.dir().to_path_buf();
        drop(first);
        assert!(!path.exists());
        let second = pool.try_reserve(&root, 8).unwrap();
        assert_eq!(second.bytes(), 8);
        drop(second);
        let _ = std::fs::remove_dir_all(&root);
    }
}
