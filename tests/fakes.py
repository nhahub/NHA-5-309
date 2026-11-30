"""In-memory stand-ins for confluent_kafka Producer/Consumer (same method names/semantics we use)."""
from __future__ import annotations

from collections import defaultdict
from typing import Dict, List, Optional


class FakeError:
    def __init__(self, code=1, fatal=False, text="boom"):
        self._code, self._fatal, self._text = code, fatal, text
    def code(self): return self._code
    def fatal(self): return self._fatal
    def __str__(self): return self._text


class FakeMessage:
    def __init__(self, topic, partition, offset, key, value, error=None):
        self._t, self._p, self._o, self._k, self._v, self._e = topic, partition, offset, key, value, error
    def topic(self): return self._t
    def partition(self): return self._p
    def offset(self): return self._o
    def key(self): return self._k
    def value(self): return self._v
    def error(self): return self._e


class FakeBroker:
    """Topic -> ordered list of (key, value); consumer groups keep committed offsets."""
    def __init__(self):
        self.topics: Dict[str, List[tuple]] = defaultdict(list)
        self.committed: Dict[tuple, int] = {}


class FakeProducer:
    def __init__(self, broker: FakeBroker, fail_topics=(), buffer_errors_every=0):
        self.broker, self.fail_topics = broker, set(fail_topics)
        self._cbs, self._n, self.buffer_errors_every = [], 0, buffer_errors_every
        self.flush_calls = 0

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self._n += 1
        if self.buffer_errors_every and self._n % self.buffer_errors_every == 0:
            self.buffer_errors_every = 0  # raise once
            raise BufferError("queue full")
        msg = FakeMessage(topic, 0, len(self.broker.topics[topic]), key, value)
        if topic in self.fail_topics:
            self._cbs.append((on_delivery, FakeError(text="broker down"), msg))
        else:
            self.broker.topics[topic].append((key, value))
            self._cbs.append((on_delivery, None, msg))

    def poll(self, timeout=0):
        cbs, self._cbs = self._cbs, []
        for cb, err, msg in cbs:
            if cb:
                cb(err, msg)
        return len(cbs)

    def flush(self, timeout=0):
        self.poll(0)
        self.flush_calls += 1
        return 0

    def list_topics(self, timeout=5):
        class MD: brokers = {1: "fake"}
        return MD()


class FakeConsumer:
    def __init__(self, broker: FakeBroker, group="g", inject=None):
        self.broker, self.group, self.topics = broker, group, []
        self.pos: Dict[tuple, int] = {}
        self.inject = list(inject or [])  # error messages to deliver first
        self.closed = False
        self.commits = 0

    def subscribe(self, topics):
        self.topics = list(topics)
        for t in topics:
            self.pos[t] = self.broker.committed.get((self.group, t), 0)

    def poll(self, timeout=1.0):
        if self.inject:
            return self.inject.pop(0)
        for t in self.topics:
            if self.pos[t] < len(self.broker.topics[t]):
                k, v = self.broker.topics[t][self.pos[t]]
                m = FakeMessage(t, 0, self.pos[t], k, v)
                self.pos[t] += 1
                return m
        return None

    def commit(self, asynchronous=False):
        self.commits += 1
        for t in self.topics:
            self.broker.committed[(self.group, t)] = self.pos[t]

    def close(self):
        self.closed = True
