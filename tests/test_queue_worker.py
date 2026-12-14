from queue_worker import InspectionReminder, process_once, should_process


class FakeClient:
    def __init__(self):
        self.acked = []

    def consume(self, queue, max_messages, visibility_timeout):
        return {"messages": [{
            "message_id": "message-7",
            "payload": {"kind": "InspectionReminder", "data": {
                "reminder_id": "reminder-7", "property_id": "building-2", "due_on": "2026-11-01"
            }},
        }]}

    def ack(self, queue, message_id):
        self.acked.append((queue, message_id))
        return {}


def test_worker_acks_a_due_reminder_once():
    client = FakeClient()
    result = process_once("property-jobs", interval_seconds=1, now=lambda: 10, client=client)
    assert result == ["message-7"]
    assert client.acked == [("property-jobs", "message-7")]


def test_rate_gate_rejects_a_message_before_the_next_slot():
    job = InspectionReminder("r-1", "building-2", "2026-11-01")
    assert should_process(job, now_epoch=10, next_allowed_epoch=10.25) is False
