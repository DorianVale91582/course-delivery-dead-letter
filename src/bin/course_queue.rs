use course_delivery_dlq::course_job::{
    decide_after_delivery, decide_before_delivery, now_epoch_seconds, CourseDeliveryJob,
    DeliveryDecision, JobError,
};
use course_delivery_dlq::infrai_queue::{InfraiQueue, QueueError};
use serde_json::{json, Value};
use std::fmt;

const COURSE_QUEUE: &str = "course-delivery";

#[derive(Debug)]
enum ServiceError {
    Usage,
    Queue(QueueError),
    InvalidJob(serde_json::Error),
    Job(JobError),
}

impl fmt::Display for ServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage => write!(f, "usage: course_queue publish|work|dlq|redrive"),
            Self::Queue(error) => write!(f, "queue error: {error}"),
            Self::InvalidJob(error) => write!(f, "invalid course job: {error}"),
            Self::Job(error) => write!(f, "job error: {error}"),
        }
    }
}

impl std::error::Error for ServiceError {}

impl From<QueueError> for ServiceError {
    fn from(value: QueueError) -> Self {
        Self::Queue(value)
    }
}

impl From<JobError> for ServiceError {
    fn from(value: JobError) -> Self {
        Self::Job(value)
    }
}

#[tokio::main]
async fn main() -> Result<(), ServiceError> {
    let command = std::env::args().nth(1).ok_or(ServiceError::Usage)?;
    let queue = InfraiQueue::from_env()?;
    match command.as_str() {
        "publish" => publish_sample(&queue).await,
        "work" => work_once(&queue).await,
        "dlq" => print_json(queue.list_dead_letters(COURSE_QUEUE).await?),
        "redrive" => print_json(
            queue
                .redrive(COURSE_QUEUE, "course-delivery-redrive")
                .await?,
        ),
        _ => Err(ServiceError::Usage),
    }
}

async fn publish_sample(queue: &InfraiQueue) -> Result<(), ServiceError> {
    let job = CourseDeliveryJob {
        job_id: "delivery-1042".into(),
        course_id: "rust-async-101".into(),
        learner_id: "learner-7".into(),
        deadline_epoch_seconds: now_epoch_seconds()? + 86_400,
        report_url: "https://school.example/reports/delivery-1042".into(),
    };
    let result = queue
        .publish(COURSE_QUEUE, json!(&job), &job.job_id)
        .await?;
    print_json(result)
}

async fn work_once(queue: &InfraiQueue) -> Result<(), ServiceError> {
    let batch = queue.consume(COURSE_QUEUE, 10, 30).await?;
    for message in batch.items {
        let job: CourseDeliveryJob =
            serde_json::from_value(message.body).map_err(ServiceError::InvalidJob)?;
        match decide_before_delivery(&job, now_epoch_seconds()?) {
            DeliveryDecision::Deliver => {
                let result = deliver_course(&job).await;
                match decide_after_delivery(result) {
                    DeliveryDecision::Deliver => {
                        queue.ack(COURSE_QUEUE, &message.message_id).await?;
                        println!(
                            "acked {} for educator report {}",
                            job.job_id, job.report_url
                        );
                    }
                    DeliveryDecision::LeaveForRetry { reason } => {
                        println!("retry {}: {reason}", job.job_id);
                    }
                    DeliveryDecision::LeaveForDeadLetter { .. } => unreachable!(),
                }
            }
            DeliveryDecision::LeaveForDeadLetter { reason } => {
                println!("dead-letter candidate {}: {reason}", job.job_id);
            }
            DeliveryDecision::LeaveForRetry { .. } => unreachable!(),
        }
    }
    Ok(())
}

async fn deliver_course(job: &CourseDeliveryJob) -> Result<(), JobError> {
    if job.course_id.is_empty() || job.learner_id.is_empty() {
        Err(JobError::DeliveryRejected(
            "course and learner are required".into(),
        ))
    } else {
        Ok(())
    }
}

fn print_json(value: Value) -> Result<(), ServiceError> {
    println!(
        "{}",
        serde_json::to_string_pretty(&value).map_err(ServiceError::InvalidJob)?
    );
    Ok(())
}
