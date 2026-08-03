use chrono::Utc;
use uuid::Uuid;

use super::error::DomainResult;
use super::geo::{haversine_m, Coordinates};
use super::types::{Candidate, CorrelationRule, DecisionAction, Report};

/// The outcome of evaluating a single (report, incident) pair.
#[derive(Debug, Clone)]
pub struct Evaluation {
    pub candidate: Option<Candidate>,
    pub action: DecisionAction,
    pub reason: String,
}

/// Evaluate whether `report` may auto-correlate with an incident that contains
/// `reference_reports`. Returns the best candidate along with a decision.
///
/// `blocked_pairs` contains (report_id, incident_id) pairs that were manually
/// split and must never be auto-merged again.
///
/// The candidate selection is fully deterministic: for each reference report
/// within both windows we build a candidate, then pick the candidate with the
/// smallest (distance, |time_diff|, incident_created_at, incident_id).
pub fn evaluate_candidates(
    report: &Report,
    existing_incidents: &[(Uuid, chrono::DateTime<Utc>, Vec<Report>)],
    blocked_pairs: &[(Uuid, Uuid)],
    rule: &CorrelationRule,
) -> Evaluation {
    let mut best: Option<Candidate> = None;
    let mut best_reason = String::new();
    let mut any_time_violation = false;
    let mut any_distance_violation = false;
    let mut blocked = false;

    for (incident_id, created_at, reference_reports) in existing_incidents {
        if blocked_pairs
            .iter()
            .any(|(r, i)| *r == report.id && i == incident_id)
        {
            blocked = true;
            continue;
        }

        for reference in reference_reports {
            let distance_m = haversine_m(report.coords, reference.coords);
            let time_diff_seconds = (report.incident_time - reference.incident_time).num_seconds();

            let time_ok = rule.is_time_within(time_diff_seconds);
            let distance_ok = rule.is_distance_within(distance_m);

            if !time_ok {
                any_time_violation = true;
            }
            if !distance_ok {
                any_distance_violation = true;
            }
            if !time_ok || !distance_ok {
                continue;
            }

            let candidate = Candidate {
                incident_id: *incident_id,
                reference_report_id: reference.id,
                distance_m,
                time_diff_seconds,
                incident_created_at: *created_at,
            };

            let reason = format!(
                "Report {} is {:.1}m and {}s from report {} in incident {} (rule {}).",
                report.id, distance_m, time_diff_seconds, reference.id, incident_id, rule.version
            );

            match &best {
                None => {
                    best = Some(candidate);
                    best_reason = reason;
                }
                Some(current) => {
                    if candidate.compare(current) == std::cmp::Ordering::Less {
                        best = Some(candidate);
                        best_reason = reason;
                    }
                }
            }
        }
    }

    match best {
        Some(candidate) => Evaluation {
            candidate: Some(candidate),
            action: DecisionAction::AutoLinked,
            reason: best_reason,
        },
        None if blocked => Evaluation {
            candidate: None,
            action: DecisionAction::BlockedSplit,
            reason: format!(
                "Report {} was manually split from the only candidate incident(s); auto-merge is blocked.",
                report.id
            ),
        },
        None if any_time_violation && any_distance_violation => Evaluation {
            candidate: None,
            action: DecisionAction::RejectedTime,
            reason: format!(
                "No candidate within both the {}s time window and {:.0}m distance threshold for report {}.",
                rule.time_window_seconds, rule.distance_threshold_m, report.id
            ),
        },
        None if any_time_violation => Evaluation {
            candidate: None,
            action: DecisionAction::RejectedTime,
            reason: format!(
                "No candidate within the {}s time window for report {}.",
                rule.time_window_seconds, report.id
            ),
        },
        None if any_distance_violation => Evaluation {
            candidate: None,
            action: DecisionAction::RejectedDistance,
            reason: format!(
                "No candidate within the {:.0}m distance threshold for report {}.",
                rule.distance_threshold_m, report.id
            ),
        },
        None => Evaluation {
            candidate: None,
            action: DecisionAction::NoCandidate,
            reason: format!(
                "No existing incidents to correlate with report {}; a new incident will be created.",
                report.id
            ),
        },
    }
}

/// Compute a single reference point's distance / time diff for an explanation.
pub fn explain_pair(
    report: &Report,
    reference: &Report,
    rule: &CorrelationRule,
) -> (f64, i64, bool, bool) {
    let distance_m = haversine_m(report.coords, reference.coords);
    let time_diff_seconds = (report.incident_time - reference.incident_time).num_seconds();
    let time_ok = rule.is_time_within(time_diff_seconds);
    let distance_ok = rule.is_distance_within(distance_m);
    (distance_m, time_diff_seconds, time_ok, distance_ok)
}

/// Produce a point exactly `distance_m` away from `origin` on the same
/// longitude (i.e. due north/south). Only used in tests to build threshold
/// scenarios at sub-metre precision.
pub fn point_north_of(origin: Coordinates, distance_m: f64) -> DomainResult<Coordinates> {
    let lat_delta_deg = distance_m / 111_195.0;
    Coordinates::new(origin.longitude, origin.latitude + lat_delta_deg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn make_report(id: u128, time_offset_seconds: i64, coords: Coordinates) -> Report {
        Report {
            id: Uuid::from_u128(id),
            code: None,
            source: "test".into(),
            incident_time: Utc::now() + Duration::seconds(time_offset_seconds),
            coords,
            report_type: "test".into(),
            description: String::new(),
            raw_payload: None,
            idempotency_key: None,
            created_at: Utc::now(),
        }
    }

    fn rule() -> CorrelationRule {
        CorrelationRule {
            version: "1.0.0".into(),
            time_window_seconds: 1800,
            distance_threshold_m: 50_000.0,
            description: String::new(),
            active: true,
        }
    }

    #[test]
    fn picks_closest_incident() {
        let origin = Coordinates::new(129.63, 44.58).unwrap();
        let near = point_north_of(origin, 100.0).unwrap();
        let far = point_north_of(origin, 5000.0).unwrap();

        let report = make_report(1, 0, origin);
        let inc_a = Uuid::from_u128(100);
        let inc_b = Uuid::from_u128(200);
        let incidents = vec![
            (inc_a, Utc::now(), vec![make_report(10, 0, near)]),
            (inc_b, Utc::now(), vec![make_report(20, 0, far)]),
        ];

        let eval = evaluate_candidates(&report, &incidents, &[], &rule());
        let candidate = eval.candidate.expect("should have a candidate");
        assert_eq!(candidate.incident_id, inc_a);
        assert!(candidate.distance_m < 200.0);
    }

    #[test]
    fn blocked_pair_is_not_chosen() {
        let origin = Coordinates::new(129.63, 44.58).unwrap();
        let near = point_north_of(origin, 100.0).unwrap();
        let report = make_report(1, 0, origin);
        let inc_a = Uuid::from_u128(100);
        let incidents = vec![(inc_a, Utc::now(), vec![make_report(10, 0, near)])];

        let eval = evaluate_candidates(&report, &incidents, &[(report.id, inc_a)], &rule());
        assert!(eval.candidate.is_none());
        assert_eq!(eval.action, DecisionAction::BlockedSplit);
    }
}
