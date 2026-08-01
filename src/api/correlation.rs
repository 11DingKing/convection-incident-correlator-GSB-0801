use axum::extract::{Path, State};
use axum::Json;
use uuid::Uuid;

use crate::error::AppResult;
use crate::services::correlation::{AutoCorrelationReport, CandidatesReport};
use crate::state::AppState;

/// Trigger auto-correlation over all unlinked reports. Idempotent: running it
/// repeatedly only processes reports that still have no active ownership.
#[utoipa::path(
    post,
    path = "/api/correlation/run",
    responses(
        (status = 200, description = "Auto-correlation complete", body = AutoCorrelationReport),
    )
)]
pub async fn run_correlation(
    State(state): State<AppState>,
) -> AppResult<Json<AutoCorrelationReport>> {
    Ok(Json(state.correlation.run_auto().await?))
}

/// Preview candidate incidents for a report without linking it.
#[utoipa::path(
    get,
    path = "/api/reports/{id}/candidates",
    params(("id" = Uuid, Path, description = "Report ID")),
    responses(
        (status = 200, description = "Candidate incidents", body = CandidatesReport),
        (status = 404, description = "Report not found"),
    )
)]
pub async fn candidates(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> AppResult<Json<CandidatesReport>> {
    Ok(Json(state.correlation.preview_candidates(id).await?))
}
