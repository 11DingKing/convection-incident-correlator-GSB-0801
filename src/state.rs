use std::sync::Arc;

use sqlx::SqlitePool;
use tokio::sync::Mutex;

use crate::error::AppResult;
use crate::services::correlation::CorrelationService;
use crate::services::incident::IncidentService;
use crate::services::report::ReportService;

/// Shared application state. The `write_lock` serializes all mutating
/// transactions so that concurrent commands (manual split racing with
/// auto-correlation, duplicate submissions, etc.) cannot produce SQLITE_BUSY
/// or torn state. Reads remain lock-free.
#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub write_lock: Arc<Mutex<()>>,
    pub reports: ReportService,
    pub incidents: IncidentService,
    pub correlation: CorrelationService,
}

impl AppState {
    pub fn new(pool: SqlitePool) -> Self {
        let write_lock = Arc::new(Mutex::new(()));
        Self {
            reports: ReportService::new(pool.clone(), write_lock.clone()),
            incidents: IncidentService::new(pool.clone(), write_lock.clone()),
            correlation: CorrelationService::new(pool.clone(), write_lock.clone()),
            pool,
            write_lock,
        }
    }

    /// Run all pending auto-correlation. Called on startup and via the API.
    pub async fn run_autocorrelation(&self) -> AppResult<correlation::AutoCorrelationReport> {
        self.correlation.run_auto().await
    }
}

pub use crate::services::correlation;
