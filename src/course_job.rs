use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CourseDeliveryJob {
    pub job_id: String,
    pub course_id: String,
    pub learner_id: String,
    pub deadline_epoch_seconds: u64,
    pub report_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryDecision {
    Deliver,
    LeaveForRetry { reason: String },
    LeaveForDeadLetter { reason: String },
}

#[derive(Debug)]
pub enum JobError {
    ClockBeforeEpoch,
    DeliveryRejected(String),
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClockBeforeEpoch => write!(f, "system clock is before the Unix epoch"),
            Self::DeliveryRejected(reason) => write!(f, "course delivery rejected: {reason}"),
        }
    }
}

impl std::error::Error for JobError {}

pub fn now_epoch_seconds() -> Result<u64, JobError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| JobError::ClockBeforeEpoch)
}

pub fn decide_before_delivery(job: &CourseDeliveryJob, now: u64) -> DeliveryDecision {
    if now > job.deadline_epoch_seconds {
        DeliveryDecision::LeaveForDeadLetter {
            reason: format!(
                "learner deadline {} has passed; educator review required",
                job.deadline_epoch_seconds
            ),
        }
    } else {
        DeliveryDecision::Deliver
    }
}

pub fn decide_after_delivery(result: Result<(), JobError>) -> DeliveryDecision {
    match result {
        Ok(()) => DeliveryDecision::Deliver,
        Err(error) => DeliveryDecision::LeaveForRetry {
            reason: error.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_course_job_is_left_for_dead_letter_review() {
        let job = CourseDeliveryJob {
            job_id: "delivery-1042".into(),
            course_id: "rust-async-101".into(),
            learner_id: "learner-7".into(),
            deadline_epoch_seconds: 1_700_000_000,
            report_url: "https://school.example/reports/delivery-1042".into(),
        };

        let decision = decide_before_delivery(&job, 1_700_000_001);

        assert_eq!(
            decision,
            DeliveryDecision::LeaveForDeadLetter {
                reason: "learner deadline 1700000000 has passed; educator review required".into()
            }
        );
    }
}
