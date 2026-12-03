"""Batched targets: offsets are held back per partition and committed only after flush()."""

from types import SimpleNamespace

import pytest

from qaechi.sink import runner
from qaechi.sink.targets import is_batched


class Msg:
    def __init__(self, partition: int, offset: int, topic: str = "qaechi.parse.results"):
        self._t, self._p, self._o = topic, partition, offset

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o


class FakeConsumer:
    def __init__(self, log):
        self.log = log

    def commit(self, message=None, offsets=None, asynchronous=True):
        assert asynchronous is False
        if message is not None:
            self.log.append(("commit", message.partition(), message.offset() + 1))
        for tp in offsets or []:
            self.log.append(("commit", tp.partition, tp.offset))


class BatchedTarget:
    name = "batched"
    batched = True

    def __init__(self, log, fail_times=0):
        self.log, self.fail_times, self.buffer = log, fail_times, []

    def write(self, record):
        self.buffer.append(record)

    def flush(self):
        if self.fail_times:
            self.fail_times -= 1
            raise OSError("bucket unreachable")
        self.log.append(("flush", len(self.buffer)))
        self.buffer.clear()


class PlainTarget:
    name = "plain"

    def write(self, record):
        pass


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


@pytest.fixture
def log():
    return []


def committer(log, target, **kw):
    kw.setdefault("batch_size", 3)
    kw.setdefault("batch_seconds", 60)
    kw.setdefault("max_retries", 2)
    return runner.Committer(FakeConsumer(log), target, sleep=lambda _s: None, **kw)


def test_plain_targets_commit_every_event(log):
    c = committer(log, PlainTarget())
    assert not c.batched
    c.done(Msg(0, 7))
    c.done(Msg(1, 3))
    c.flush()
    assert log == [("commit", 0, 8), ("commit", 1, 4)]


def test_target_needs_both_batched_and_flush():
    assert is_batched(BatchedTarget([]))
    assert not is_batched(SimpleNamespace(batched=True))  # no flush(): treated as plain
    assert not is_batched(PlainTarget())


def test_size_flush_commits_the_last_offset_of_each_partition(log):
    c = committer(log, BatchedTarget(log))
    c.done(Msg(0, 10))
    c.done(Msg(1, 4))
    assert log == []  # nothing committed before the flush
    c.done(Msg(0, 11))
    assert log == [("flush", 0), ("commit", 0, 12), ("commit", 1, 5)]
    assert c.pending == {} and c.count == 0


def test_time_flush_on_a_quiet_topic(log):
    clock = Clock()
    c = committer(log, BatchedTarget(log), clock=clock, batch_seconds=60)
    c.tick()  # nothing held: no flush
    c.done(Msg(2, 0))
    clock.now = 59.9
    c.tick()
    assert log == []
    clock.now = 60.0
    c.tick()
    assert log == [("flush", 0), ("commit", 2, 1)]


def test_revoke_flushes_only_when_it_holds_a_revoked_partition(log):
    c = committer(log, BatchedTarget(log))
    c.done(Msg(0, 5))
    c.revoked([SimpleNamespace(topic="qaechi.parse.results", partition=1)])
    assert log == []
    c.revoked([SimpleNamespace(topic="qaechi.parse.results", partition=0)])
    assert log == [("flush", 0), ("commit", 0, 6)]


def test_lost_partitions_are_written_but_not_committed(log):
    c = committer(log, BatchedTarget(log))
    c.done(Msg(0, 5))
    c.done(Msg(1, 9))
    c.lost([SimpleNamespace(topic="qaechi.parse.results", partition=0)])
    assert log == [("flush", 0), ("commit", 1, 10)]


def test_flush_is_retried(log):
    c = committer(log, BatchedTarget(log, fail_times=2), max_retries=2)
    c.done(Msg(0, 1))
    c.flush()
    assert log == [("flush", 0), ("commit", 0, 2)]


def test_flush_that_keeps_failing_stops_without_committing(log):
    c = committer(log, BatchedTarget(log, fail_times=5), max_retries=2)
    c.done(Msg(0, 1))
    with pytest.raises(RuntimeError, match="flush failed 3 times, offsets not committed"):
        c.flush()
    assert log == []


def test_events_reach_the_target_through_handle(event, extraction, log):
    target = BatchedTarget(log)
    outcome = runner.handle(event.model_dump_json(by_alias=True).encode(), [], target=target,
                            fetch=lambda _id: extraction, dlq=lambda *_: None)
    assert outcome == "written" and len(target.buffer) == 1


def test_batch_settings(monkeypatch):
    from qaechi.sink import config

    assert (config.batch_size(), config.batch_seconds()) == (5000, 60)
    monkeypatch.setenv("QAECHI_SINK_BATCH_SIZE", "200")
    monkeypatch.setenv("QAECHI_SINK_BATCH_SECONDS", "0")  # below the minimum: default
    assert (config.batch_size(), config.batch_seconds()) == (200, 60)
