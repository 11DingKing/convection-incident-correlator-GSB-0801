use utoipa::OpenApi;

#[allow(unused_imports)]
use crate::{
    api::reports::IngestReportRequest,
    domain::ReportResponse,
    services::correlation::{
        AutoCorrelationReport, CandidatePreview, CandidatesReport, LinkResult,
        MergeIncidentsResult, SplitIncidentResult, SplitResult,
    },
    services::incident::{ExplanationStep, IncidentDetail, IncidentExplanation, IncidentSummary},
};

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Convection Incident Correlator",
        version = "0.1.0",
        description = "Backend for correlating severe-convection reports (fire, power, hotline) into incidents. Coordinates are WGS84 with longitude first. Distances are in metres. Times are RFC 3339. Auto-correlation uses a 30 minute inclusive time window and a configurable inclusive distance threshold; manual splits block future auto re-merging."
    ),
    paths(
        crate::api::reports::ingest_report,
        crate::api::reports::list_reports,
        crate::api::reports::get_report,
        crate::api::reports::get_report_decisions,
        crate::api::correlation::run_correlation,
        crate::api::correlation::candidates,
        crate::api::incidents::list_incidents,
        crate::api::incidents::get_incident,
        crate::api::incidents::explain_incident,
        crate::api::incidents::link_report,
        crate::api::incidents::split_report,
        crate::api::incidents::split_incident,
        crate::api::incidents::merge_incidents,
    ),
    components(schemas(
        IngestReportRequest,
        ReportResponse,
        AutoCorrelationReport,
        CandidatePreview,
        CandidatesReport,
        LinkResult,
        SplitResult,
        SplitIncidentResult,
        MergeIncidentsResult,
        IncidentSummary,
        IncidentDetail,
        IncidentExplanation,
        ExplanationStep,
        crate::api::incidents::LinkRequest,
        crate::api::incidents::SplitRequest,
        crate::api::incidents::SplitIncidentRequest,
        crate::api::incidents::MergeIncidentsRequest,
    ))
)]
pub struct ApiDoc;
