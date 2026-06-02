"""ActivityWatchSink idempotency: re-importing a window must not duplicate
events already in the bucket (insert_events has no dedup of its own)."""
from datetime import datetime, timedelta, timezone

from aw_core.models import Event

from aw_import_screentime.__main__ import ActivityWatchSink


class FakeClient:
    def __init__(self, existing=None):
        self.existing = list(existing or [])
        self.inserted = []
        self.client_hostname = None

    def get_events(self, bucket, start=None, end=None, limit=-1):
        return list(self.existing)

    def insert_events(self, bucket, events):
        self.inserted.extend(events)


def _ev(ts, app, secs=60):
    return Event(timestamp=ts, duration=timedelta(seconds=secs), data={"app": app})


def test_emit_skips_events_already_in_bucket():
    t0 = datetime(2026, 6, 1, 23, 30, tzinfo=timezone.utc)
    sink = ActivityWatchSink(FakeClient(existing=[_ev(t0, "com.google.ios.youtube")]))

    dup = _ev(t0, "com.google.ios.youtube")                            # same ts+app -> skip
    fresh = _ev(t0 + timedelta(minutes=5), "com.microsoft.solitaire")  # new -> insert
    inserted = sink.emit("bucket", [dup, fresh])

    assert inserted == 1
    assert [e.data["app"] for e in sink.client.inserted] == ["com.microsoft.solitaire"]


def test_emit_inserts_all_when_bucket_empty():
    t0 = datetime(2026, 6, 1, 23, 30, tzinfo=timezone.utc)
    sink = ActivityWatchSink(FakeClient(existing=[]))
    n = sink.emit("bucket", [_ev(t0, "a"), _ev(t0 + timedelta(minutes=1), "b")])
    assert n == 2
    assert len(sink.client.inserted) == 2
