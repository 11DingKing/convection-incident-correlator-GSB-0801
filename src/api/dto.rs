use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct CreateReportReq {
    /// 客户端指定 ID；缺省时服务端生成。
    pub id: Option<String>,
    pub source: String,
    pub kind: String,
    /// WGS84 经度（在前）
    pub lon: f64,
    /// WGS84 纬度（在后）
    pub lat: f64,
    /// RFC 3339 时间
    pub occurred_at: String,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct ReportDto {
    pub id: String,
    pub source: String,
    pub kind: String,
    pub lon: f64,
    pub lat: f64,
    pub occurred_at: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct LinkDto {
    pub event_id: String,
    pub report_id: String,
    pub decided_by: String,
    pub rule_version: String,
    pub distance_m: Option<f64>,
    pub time_diff_s: Option<i64>,
    pub decided_at: String,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct ReportResp {
    pub report: ReportDto,
    pub current_event_id: Option<String>,
    pub excluded_from_auto: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct ManualAssignReq {
    pub report_id: String,
    pub reason: Option<String>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct ManualAssignResp {
    pub link: LinkDto,
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct SplitReq {
    pub reason: Option<String>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct SplitResp {
    pub report_id: String,
    pub previous_event_id: String,
    pub excluded_from_auto: bool,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct CandidateDto {
    pub event_id: String,
    pub matched_report_id: String,
    pub distance_m: f64,
    pub time_diff_s: i64,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct CandidatesResp {
    pub report_id: String,
    pub rule_version: String,
    pub window_seconds: i64,
    pub threshold_m: f64,
    pub current_event_id: Option<String>,
    pub candidates: Vec<CandidateDto>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct SeededEventDto {
    pub event_id: String,
    pub report_id: String,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AssignedDto {
    pub report_id: String,
    pub event_id: String,
    pub distance_m: f64,
    pub time_diff_s: i64,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AutoCorrelateResp {
    pub rule_version: String,
    pub window_seconds: i64,
    pub threshold_m: f64,
    pub seeded_events: Vec<SeededEventDto>,
    pub assigned: Vec<AssignedDto>,
    pub skipped_excluded_report_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct EventDto {
    pub id: String,
    pub title: String,
    pub status: String,
    /// 拆分产生的新事件记录其来源事件，用于事件世系追溯。
    pub origin_event_id: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct MemberDto {
    pub report: ReportDto,
    pub link: LinkDto,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct EventDetailResp {
    pub event: EventDto,
    pub members: Vec<MemberDto>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct EventSummaryDto {
    pub event: EventDto,
    pub active_member_count: i64,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct EventListResp {
    pub events: Vec<EventSummaryDto>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AuditDto {
    pub seq: i64,
    pub action: String,
    pub event_id: Option<String>,
    /// 成员迁移的来源事件（拆分动作时有值）。
    pub from_event_id: Option<String>,
    pub decided_by: String,
    pub rule_version: String,
    pub distance_m: Option<f64>,
    pub time_diff_s: Option<i64>,
    pub reason: Option<String>,
    pub decided_at: String,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct ExplanationResp {
    pub report_id: String,
    pub rule_version: String,
    pub window_seconds: i64,
    pub threshold_m: f64,
    pub current_assignment: Option<LinkDto>,
    pub excluded_from_auto: bool,
    pub history: Vec<AuditDto>,
}

// ---------- 事件级拆分 ----------

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct EventSplitReq {
    pub reason: Option<String>,
    /// 拆分分区：必须为原事件全部活动成员的恰好划分（每部分非空、不重复、全覆盖）。
    pub parts: Vec<SplitPartReq>,
}

#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct SplitPartReq {
    pub report_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, utoipa::ToSchema)]
pub struct NewEventDto {
    pub event_id: String,
    pub report_ids: Vec<String>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct EventSplitResp {
    pub original_event_id: String,
    /// 拆分后原事件状态，固定为 superseded。
    pub original_status: String,
    pub reason: Option<String>,
    pub rule_version: String,
    pub new_events: Vec<NewEventDto>,
}
