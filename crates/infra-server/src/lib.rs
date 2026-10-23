use std::sync::Arc;

use axum::Router;
use infra_model::{Config, StorageMode};
use infra_storage::Catalog;
use tower_http::cors::CorsLayer;

mod admission;
mod api;
mod export;
mod oidc;
mod otlp;
mod pgwire;
mod sealer;
mod state;
mod writer;

pub use state::AppState;

pub fn router(state: AppState) -> Router {
    let mut router = Router::new().merge(otlp::routes()).merge(api::routes());
    if !state.config.cors_allowed_origins.is_empty() {
        let origins: Vec<_> = state
            .config
            .cors_allowed_origins
            .iter()
            .filter_map(|o| o.parse().ok())
            .collect();
        router = router.layer(CorsLayer::new().allow_origin(origins));
    }
    router.with_state(state)
}

pub fn state(config: Config, catalog: Arc<Catalog>) -> AppState {
    let writer = writer::Writer::start(
        Arc::clone(&catalog),
        config.writer_group_max,
        config.writer_group_max_bytes,
    );
    let queries = Arc::new(admission::QuerySlots::new(
        config.max_concurrent,
        config.max_concurrent_per_tenant,
    ));
    let query_memory = infra_query::QueryMemory::new(config.memory_global);
    let spill_root = catalog.root().join("spill");
    let _ = std::fs::remove_dir_all(&spill_root);
    let _ = std::fs::create_dir_all(&spill_root);
    let query_spill = infra_query::SpillPool::new(infra_query::SPILL_GLOBAL);
    AppState {
        config,
        catalog,
        writer,
        ops: Arc::new(state::OpsCounters::default()),
        started: std::time::Instant::now(),
        ready_seconds: Arc::new(std::sync::OnceLock::new()),
        draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        admission: Arc::new(admission::Admission::new()),
        queries,
        query_memory,
        query_spill,
    }
}

pub async fn serve(config: Config, catalog: Arc<Catalog>) -> Result<(), String> {
    if config.tls_cert.is_none() && !config.dev_insecure_http {
        return Err(
            "refusing to serve without TLS; set dev_insecure_http for local development".into(),
        );
    }
    let sql_task = if let Some(listen) = config.sql_listen.clone() {
        Some(
            pgwire::serve_sql(
                &listen,
                Arc::clone(&catalog),
                config.max_result_rows as usize,
            )
            .await?,
        )
    } else {
        None
    };
    let listen = config.listen.clone();
    let publisher = match config.mode {
        StorageMode::Local => sealer::Publisher::Local,
        StorageMode::ObjectStore => {
            let url = config
                .object_store_url
                .as_deref()
                .ok_or("object_store.url is required")?;
            let store = infra_storage::open_s3(url, config.object_store_region.as_deref())
                .map_err(|err| err.to_string())?;
            catalog.set_segment_cache(
                config.cache_max_bytes,
                Some((std::sync::Arc::clone(&store), config.shard_id.clone())),
            );
            sealer::Publisher::Remote(store, config.shard_id.clone())
        }
    };
    let app_state = state(config.clone(), Arc::clone(&catalog));
    let _sealer = sealer::Sealer::start(
        catalog,
        Arc::clone(&app_state.ops),
        sealer::MaintainPolicy {
            seal: sealer::SealPolicy {
                max_age: config.seal_max_age,
                max_bytes: config.seal_max_bytes,
                max_rows: config.seal_max_rows,
            },
            l1_min_files: config.l1_min_files,
            l1_max_age: config.l1_max_age,
            l2_past: config.admission_past,
            backup_every: config.catalog_backup_interval,
            backup_keep: config.backup_keep,
        },
        publisher,
        std::time::Duration::from_secs(1),
    );
    let draining = Arc::clone(&app_state.draining);
    let drain_for = std::time::Duration::from_secs(config.shutdown_drain_s);
    let app = router(app_state);
    let listener = match listenfd::ListenFd::from_env().take_tcp_listener(0) {
        Ok(Some(std_listener)) => {
            tokio::net::TcpListener::from_std(std_listener).map_err(|err| err.to_string())?
        }
        _ => tokio::net::TcpListener::bind(&listen)
            .await
            .map_err(|err| format!("bind {listen}: {err}"))?,
    };
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            wait_for_stop().await;
            draining.store(true, std::sync::atomic::Ordering::Relaxed);
            tokio::time::sleep(drain_for).await;
        })
        .await
        .map_err(|err| err.to_string());
    drop(_sealer);
    if let Some((_, task)) = sql_task {
        task.abort();
    }
    result
}

async fn wait_for_stop() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut terminate =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(_) => {
                    let _ = interrupt.await;
                    return;
                }
            };
        tokio::select! {
            _ = interrupt => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = interrupt.await;
    }
}
