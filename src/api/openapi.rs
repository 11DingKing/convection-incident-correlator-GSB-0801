use utoipa::OpenApi;

use super::dto::*;
use super::handlers;
use crate::error::ErrorBody;

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Convection Incident Correlator",
        version = "0.1.0",
        description = "强对流上报事件关联后端。坐标 WGS84（lon 在前，lat 在后），距离单位米，时间 RFC 3339。\n\n\
                       关联规则 convective-correlation/v1.0.0：自动关联仅发生在 30 分钟时间窗内（含边界），\
                       距离阈值 5000 米（恰好等于阈值视为可关联）；跨事件候选按 \
                       （距离, 时间差, 事件创建时间, 事件 ID）确定性择优；人工拆分后的报告不再被自动任务合并；\
                       一条报告全库最多一个活动归属；所有写命令按 Idempotency-Key 幂等。"
    ),
    paths(
        handlers::create_report,
        handlers::get_report,
        handlers::get_candidates,
        handlers::auto_correlate,
        handlers::manual_assign,
        handlers::split_report,
        handlers::split_event,
        handlers::merge_events,
        handlers::get_event,
        handlers::list_events,
        handlers::get_explanation,
    ),
    components(schemas(
        CreateReportReq,
        ReportDto,
        LinkDto,
        ReportResp,
        ManualAssignReq,
        ManualAssignResp,
        SplitReq,
        SplitResp,
        CandidateDto,
        CandidatesResp,
        SeededEventDto,
        AssignedDto,
        AutoCorrelateResp,
        EventDto,
        MemberDto,
        EventDetailResp,
        EventSummaryDto,
        EventListResp,
        AuditDto,
        ExplanationResp,
        EventSplitReq,
        SplitPartReq,
        NewEventDto,
        EventSplitResp,
        EventMergeReq,
        EventMergeResp,
        ErrorBody,
        crate::error::ErrorDetail,
    )),
    tags(
        (name = "reports", description = "报告接入与查询"),
        (name = "correlation", description = "候选关联 / 自动任务 / 人工关联与拆分 / 解释"),
        (name = "events", description = "事件详情与列表"),
    )
)]
pub struct ApiDoc;
