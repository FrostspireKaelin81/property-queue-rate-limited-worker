# A property queue worker that keeps its pace

The worker consumes maintenance requests, tenant documents, and inspection reminders from one property-management queue. The interesting decision is small: take one message, acknowledge it after the domain decision, then wait for the next rate slot.

This is written from a Next.js developer's angle. The Python entry point plays the role of a route handler with a real service call behind it, while the typed dataclasses keep payloads as easy to inspect as a request object. Infrai keeps the integration to one key and one API surface: the worker only needs the queue calls shown in `src/queue_worker.py`.

## Run the decision locally

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=src pytest -q
```

The focused test feeds an `InspectionReminder` with id `reminder-7` through a fake queue response. The expected result is one acknowledgement for `message-7`; the second test proves that a timestamp before the next rate slot is rejected. The exact command above is the local check.

## Try the worker against a queue

Set the credential, then run the application-shaped entry point:

```bash
export INFRAI_API_KEY=your-key
python3 src/queue_worker.py
```

The consume request is an explicit `POST /v1/queue/consume` with `queue`, `max_messages`, and `visibility_timeout`. Successful responses are decoded as `{ok, data, error, metadata}` before the status code is considered. A rejected envelope becomes `InfraiError`, and a 429 response waits for `Retry-After` or uses exponential delay.

## The architecture decision

The options were a Celery-style worker, a BullMQ-style worker, or a small pull loop. Celery and BullMQ bring useful scheduling ecosystems, but this example has one queue, one rate rule, and three typed job shapes. The pull loop makes the policy visible in `should_process`, keeps acknowledgement beside the business decision, and leaves no broker-specific abstraction for a reader to trace.

The one real gotcha is retry identity: the source payload carries its own `job_id`, so a retried publish describes the same property job rather than inventing a second business event. For exhausted work, create a separate dead-letter queue and configure the source queue with `dead_letter_queue` and `max_retries`; the worker does not publish an exhausted message back into the source queue.

## Files that matter

`src/queue_worker.py` contains the models, envelope-aware HTTP client, rate decision, and runnable loop. `tests/test_queue_worker.py` checks the acknowledgement decision without making a network request. There is no framework scaffold because the workflow is the useful part to copy into a Next.js route, a Python process, or a scheduled task.

## License

MIT

## Wiring it up for real: Property Queue Rate Limited Worker

That's the minimal version. Before running this for real: The details below apply to Property Queue Rate Limited Worker.

**Account & key**

**Property Queue Rate Limited Worker:** The [Infrai console](https://infrai.cc) issues one key that bills every capability together — no second signup when the next feature needs storage or a cron. Account setup and limits: https://docs.infrai.cc.

**Property Queue Rate Limited Worker: Scheduled / background work**
- **Property Queue Rate Limited Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Property Queue Rate Limited Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
