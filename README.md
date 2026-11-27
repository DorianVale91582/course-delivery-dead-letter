# Dead-letter course delivery in Rust

Prerequisites: install Rust and Cargo, and use an Infrai account with queue access.
Before running the commands, create the `course-delivery` queue using
`queue.create` (`POST /v1/queue/create`). Provision a dead-letter queue and
configure `course-delivery` with a DLQ policy and a maximum delivery-attempt
threshold so repeatedly unacknowledged jobs move there. Use your account's queue
configuration tools and current discovery schema for the DLQ settings. The CLI
does not create queues or configure this policy; `dlq` and `redrive` take the
source queue name, `course-delivery`.

```bash
export INFRAI_API_KEY=your_key
cargo run --bin course_queue -- publish
cargo run --bin course_queue -- work
cargo run --bin course_queue -- dlq
```

The command publishes one `CourseDeliveryJob`, runs one worker batch, then gives an educator a direct view of parked jobs. Infrai keeps these queue operations behind one API and a single `INFRAI_API_KEY`; the client remains a small `reqwest` module.

Expected happy-path output from `work` names the acknowledged delivery and its educator report URL:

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

The deterministic test supplies a deadline of `1700000000` and a current time one second later. The expected result is `LeaveForDeadLetter` with an educator-review reason.

## ADR: leave failed delivery unacknowledged

Status: accepted.

The worker acknowledges only a completed course delivery. A transient delivery error stays unacknowledged for another attempt. A job past its learner deadline also stays unacknowledged, but the log marks it as a dead-letter candidate for educator review. Queue policy moves repeatedly failing messages to the DLQ; `dlq` displays them and `redrive` returns reviewed work to the source queue.

The client reads the response envelope before interpreting HTTP status. Business rejections retain their code, message, and status in `QueueError::Rejected`. Rate limiting honors `Retry-After` and otherwise uses bounded exponential backoff. Publish and redrive attach stable idempotency keys, so request retries do not duplicate the operation.

### Options considered

| Option | Operational result | Decision |
| --- | --- | --- |
| Acknowledge every consumed job | Poison work disappears from the queue and educator review has no durable input. | Rejected |
| Store failures in a local table | The service owns retry state, polling, and a second inspection path. | Rejected |
| Leave failures unacknowledged, inspect the DLQ, then redrive | Queue state remains the delivery record; the CLI covers review and replay. | Accepted |

The trade-off is deliberate: a worker can see the same job more than once, so delivery handlers must use `job_id` as their business idempotency key. That is the one real gotcha. The example models the decision boundary and queue calls; replace `deliver_course` with the learning platform's delivery operation.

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

Quick start is above. For a real deployment you'll also need: The details below apply to Course Delivery Dead Letter.

**Account & key**

**Course Delivery Dead Letter:** Sign in once at the [Infrai console](https://infrai.cc) for a key; the same key and wallet span every capability, from any language over HTTP. Top-ups, autorecharge and usage live in the docs: https://docs.infrai.cc.

**Course Delivery Dead Letter: Scheduled / background work**
- **Course Delivery Dead Letter:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Course Delivery Dead Letter:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
