use reqwest::{Client, Method, StatusCode};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use std::fmt;
use std::time::Duration;

const BASE_URL: &str = "https://api.infrai.cc";
const MAX_ATTEMPTS: u32 = 4;

#[derive(Debug)]
pub enum QueueError {
    MissingApiKey,
    Transport(reqwest::Error),
    Decode(reqwest::Error),
    Rejected {
        code: String,
        message: String,
        status: u16,
    },
    HttpStatus(u16),
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingApiKey => write!(f, "INFRAI_API_KEY is not set"),
            Self::Transport(error) => write!(f, "request transport error: {error}"),
            Self::Decode(error) => write!(f, "response envelope decode error: {error}"),
            Self::Rejected {
                code,
                message,
                status,
            } => {
                write!(f, "request rejected ({status}, {code}): {message}")
            }
            Self::HttpStatus(status) => write!(f, "server response status: {status}"),
        }
    }
}

impl std::error::Error for QueueError {}

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    ok: bool,
    data: Option<T>,
    error: Option<EnvelopeError>,
    #[allow(dead_code)]
    metadata: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct EnvelopeError {
    code: String,
    message: Option<String>,
    hint: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ConsumedMessage {
    pub message_id: String,
    pub body: Value,
}

#[derive(Debug, Deserialize)]
pub struct MessageBatch {
    #[serde(default)]
    pub items: Vec<ConsumedMessage>,
}

#[derive(Clone)]
pub struct InfraiQueue {
    http: Client,
    api_key: String,
}

impl InfraiQueue {
    pub fn from_env() -> Result<Self, QueueError> {
        let api_key = std::env::var("INFRAI_API_KEY").map_err(|_| QueueError::MissingApiKey)?;
        Ok(Self {
            http: Client::new(),
            api_key,
        })
    }

    pub async fn publish(
        &self,
        queue: &str,
        payload: Value,
        idempotency_key: &str,
    ) -> Result<Value, QueueError> {
        // Canonical call: infrai.queue.publish
        self.call(
            Method::POST,
            "/v1/queue/publish",
            Some(json!({ "queue": queue, "payload": payload })),
            Some(idempotency_key),
        )
        .await
    }

    pub async fn consume(
        &self,
        queue: &str,
        max_messages: u16,
        visibility_timeout: u32,
    ) -> Result<MessageBatch, QueueError> {
        self.call(
            Method::POST,
            "/v1/queue/consume",
            Some(json!({
                "queue": queue,
                "max_messages": max_messages,
                "visibility_timeout": visibility_timeout
            })),
            None,
        )
        .await
    }

    pub async fn ack(&self, queue: &str, message_id: &str) -> Result<Value, QueueError> {
        self.call(
            Method::POST,
            "/v1/queue/ack",
            Some(json!({ "queue": queue, "message_id": message_id })),
            None,
        )
        .await
    }

    pub async fn list_dead_letters(&self, queue: &str) -> Result<Value, QueueError> {
        let path = format!("/v1/queue/dlq/list/{queue}");
        self.call(Method::GET, &path, None, None).await
    }

    pub async fn redrive(&self, queue: &str, idempotency_key: &str) -> Result<Value, QueueError> {
        let path = format!("/v1/queue/dlq/redrive/{queue}");
        self.call(
            Method::POST,
            &path,
            Some(json!({ "queue": queue })),
            Some(idempotency_key),
        )
        .await
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        idempotency_key: Option<&str>,
    ) -> Result<T, QueueError> {
        for attempt in 0..MAX_ATTEMPTS {
            let mut request = self
                .http
                .request(method.clone(), format!("{BASE_URL}{path}"))
                .bearer_auth(&self.api_key);
            if let Some(value) = &body {
                request = request.json(value);
            }
            if let Some(key) = idempotency_key {
                request = request.header("Idempotency-Key", key);
            }

            let response = request.send().await.map_err(QueueError::Transport)?;
            let status = response.status();
            let retry_after = response
                .headers()
                .get("Retry-After")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            let envelope: Envelope<T> = response.json().await.map_err(QueueError::Decode)?;

            if status == StatusCode::TOO_MANY_REQUESTS && attempt + 1 < MAX_ATTEMPTS {
                let delay = retry_after.unwrap_or(1_u64 << attempt);
                tokio::time::sleep(Duration::from_secs(delay)).await;
                continue;
            }
            if !envelope.ok {
                let error = envelope.error.unwrap_or(EnvelopeError {
                    code: "UNKNOWN".into(),
                    message: Some("request was rejected".into()),
                    hint: None,
                });
                return Err(QueueError::Rejected {
                    code: error.code,
                    message: error.message.or(error.hint).unwrap_or_default(),
                    status: status.as_u16(),
                });
            }
            if status.is_server_error() {
                return Err(QueueError::HttpStatus(status.as_u16()));
            }
            return envelope.data.ok_or(QueueError::HttpStatus(status.as_u16()));
        }
        unreachable!("retry loop returns on its final attempt")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consume_response_decodes_message_body() {
        let batch: MessageBatch = serde_json::from_value(json!({
            "items": [{
                "message_id": "message-1",
                "body": { "job_id": "delivery-1042" },
                "receipt_handle": "receipt-1",
                "receive_count": 1
            }],
            "next_cursor": null
        }))
        .unwrap();
        assert_eq!(batch.items[0].message_id, "message-1");
        assert_eq!(batch.items[0].body["job_id"], "delivery-1042");
    }

    #[test]
    fn rejection_with_message_and_hint_preserves_message() {
        let envelope: Envelope<Value> = serde_json::from_value(json!({
            "ok": false,
            "error": {
                "code": "QUEUE_NOT_FOUND",
                "message": "Queue does not exist",
                "hint": "Create the queue first"
            }
        }))
        .unwrap();
        let error = envelope.error.unwrap();
        assert_eq!(error.code, "QUEUE_NOT_FOUND");
        assert_eq!(
            error.message.or(error.hint).unwrap_or_default(),
            "Queue does not exist"
        );
    }

    #[test]
    fn rejection_with_only_hint_retains_fallback() {
        let error: EnvelopeError = serde_json::from_value(json!({
            "code": "QUEUE_NOT_FOUND",
            "hint": "Create the queue first"
        }))
        .unwrap();
        assert_eq!(
            error.message.or(error.hint).unwrap_or_default(),
            "Create the queue first"
        );
    }
}
