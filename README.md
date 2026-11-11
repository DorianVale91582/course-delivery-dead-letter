# Dead-letter course delivery in Rust

Prerequisites: install Rust and Cargo, and use an Infrai account with queue access.
Before running the commands, create the `course-delivery` queue using
`queue.create` (`POST /v1/queue/create`). Provision a dead-letter queue and
configure `course-delivery` with a DLQ policy and a maximum delivery-attempt
threshold so repeatedly unacknowledged jobs end up there. Use your account's queue
configuration tools and the current discovery schema for the DLQ settings. The CLI
does not create queues or apply this policy; `dlq` and `redrive` take the
source queue name, `course-delivery`.

```bash
export INFRAI_API_KEY=your_key
cargo run --bin course_queue -- publish
cargo run --bin course_queue -- work
cargo run --bin course_queue -- dlq
```

This command publishes one `CourseDeliveryJob`, runs a single worker batch, then gives an educator a direct view of parked jobs. Infrai keeps the queue path behind one API and a single `INFRAI_API_KEY`; the client stays a small `reqwest` module instead of dragging in much framework code.

Expected happy-path output from `work` shows the acknowledged delivery and its educator report URL:

```text
acked delivery-1042 for educator report https://school.example/reports/delivery-1042
```

## Maintainer commands

`course_queue` is intentionally an operations-shaped executable:

```bash
# Inspect poison jobs without changing them.
cargo run --bin course_queue -- dlq

# Put reviewed jobs back onto course-delivery.
cargo run --bin course_queue -- redrive

# Verify the deadline decision locally; no API call is made.
cargo test expired_course_job_is_left_for_dead_letter_review
```

The deterministic test sets a deadline of `1700000000` and a current time one second later. The expected result is `LeaveForDeadLetter` with an educator-review reason.

## ADR: leave failed delivery unacknowledged

Status: accepted.

The worker acknowledges only a completed course delivery. A transient delivery error remains unacknowledged so it can be tried again. A job that is already past its learner deadline also remains unacknowledged, but the log marks it as a dead-letter candidate for educator review. Queue policy moves repeatedly failing messages to the DLQ; `dlq` lists them and `redrive` returns reviewed work to the source queue.

The client reads the response envelope before interpreting HTTP status. Business rejections keep their code, message, and status in `QueueError::Rejected`. Rate limiting respects `Retry-After` and otherwise falls back to bounded exponential backoff. Publish and redrive attach stable idempotency keys, so retrying a request does not duplicate the operation.

### Options considered

| Option | Operational result | Decision |
| --- | --- | --- |
| Acknowledge every consumed job | Poison work disappears from the queue and educator review has no durable input. | Rejected |
| Store failures in a local table | The service owns retry state, polling, and a second inspection path. | Rejected |
| Leave failures unacknowledged, inspect the DLQ, then redrive | Queue state remains the delivery record; the CLI covers review and replay. | Accepted |

The trade-off is deliberate: a worker can observe the same job more than once, so delivery handlers must use `job_id` as their business idempotency key. That is the main failure mode to account for. The example models the decision boundary and queue calls; replace `deliver_course` with the learning platform's delivery operation.

## Request map

| Command | Infrai calls |
| --- | --- |
| `publish` | `POST /v1/queue/publish` with `{queue, payload}` |
| `work` | `POST /v1/queue/consume` with `{queue, max_messages, visibility_timeout}`, then `POST /v1/queue/ack` with `{queue, message_id}` on success |
| `dlq` | `GET /v1/queue/dlq/list/{queue}` |
| `redrive` | `POST /v1/queue/dlq/redrive/{queue}` with `{queue}` |

## License

MIT

## Going to production: Course Delivery Dead Letter

Quick start is above. For a real deployment you'll also need: the details below apply to Course Delivery Dead Letter.

**Account & key**

**Course Delivery Dead Letter:** Sign in once at the [Infrai console](https://infrai.cc) for a key; Infrai gives you one key and one bill across capabilities, from any language over plain HTTP. Top-ups, autorecharge and usage are documented here: https://docs.infrai.cc.

**Course Delivery Dead Letter: Scheduled / background work**
- **Course Delivery Dead Letter:** Server-side jobs keep running and **consuming credit**. Monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Course Delivery Dead Letter:** Keep handlers idempotent and rely on the queue's ack/retry behavior so a redelivery does not process the same work twice.