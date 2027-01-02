"""Canonical, bounded codecs for ahadb's public event and read operations."""

import math
import re
import struct
from dataclasses import dataclass


_DECIMAL = re.compile(r"[1-9][0-9]{0,38}")
_CHANGE = b"ahadb/change/1\0"
_END = (1 << 32) - 1


def _require(condition):
    if not condition:
        raise ValueError("invalid ahadb input or response")


def _number(value, low, high):
    _require(type(value) is int and low <= value <= high)


def _identity(value, *bits):
    _require(type(value) is str and len(value) <= 160)
    fields = value.split("/")
    _require(len(fields) == len(bits))
    for field, width in zip(fields, bits):
        _require(_DECIMAL.fullmatch(field) and int(field) < 1 << width)


def _id(value):
    _identity(value, 128)
    return int(value).to_bytes(16, "big")


def _field(data, limit):
    _require(type(data) is bytes and 1 <= len(data) <= limit)
    return len(data).to_bytes(2, "big") + data


def _vector(data):
    _require(type(data) is bytes and len(data) in (2048, 6144))
    nonzero = False
    for (value,) in struct.iter_unpack("<f", data):
        _require(math.isfinite(value))
        nonzero |= value != 0
    _require(nonzero)
    return data


class _Reader:
    def __init__(self, data):
        self.rest = data

    def take(self, width):
        _require(len(self.rest) >= width)
        result, self.rest = self.rest[:width], self.rest[width:]
        return result

    def number(self, width):
        return int.from_bytes(self.take(width), "big")

    def identifier(self):
        value = self.number(16)
        _require(value)
        return str(value)

    def field(self, limit):
        size = self.number(2)
        _require(1 <= size <= limit)
        return self.take(size)


@dataclass(frozen=True, slots=True)
class Change:
    project: str
    model: str | None
    tag: str | None
    content: bytes | None
    embedding: bytes | None
    payload: bytes


def put(project, model, tag, content, embedding, payload):
    """Encode one private attachment without normalizing the opaque fields."""
    return (_CHANGE + b"\x01" + _id(project) + _id(model) + _id(tag)
            + _field(content, 768) + _field(_vector(embedding), 6144) + _field(payload, 768))


def put_content(project, content, payload):
    """Replace a private attachment without assigning it any vector metadata."""
    return _CHANGE + b"\x03" + _id(project) + _field(content, 768) + _field(payload, 768)


def remove(project, payload):
    """Encode a tombstone. The project binding survives the deletion."""
    return _CHANGE + b"\x02" + _id(project) + _field(payload, 768)


def decode_change(change):
    _require(type(change) is bytes and len(change) <= 8192 and change.startswith(_CHANGE))
    reader = _Reader(change[len(_CHANGE):])
    kind, project = reader.number(1), reader.identifier()
    if kind == 1:
        value = Change(project, reader.identifier(), reader.identifier(), reader.field(768),
                       _vector(reader.field(6144)), reader.field(768))
    elif kind == 3:
        value = Change(project, None, None, reader.field(768), None, reader.field(768))
    else:
        _require(kind == 2)
        value = Change(project, None, None, None, None, reader.field(768))
    _require(not reader.rest)
    return value


def row(project, task):
    _number(task, 1, 256)
    return b"\x01" + _id(project) + task.to_bytes(2, "big")


def search(project, model, embedding, k, tag=None):
    _number(k, 1, 256)
    return (b"\x02" + _id(project) + _id(model) + (bytes(16) if tag is None else _id(tag))
            + k.to_bytes(2, "big") + _vector(embedding))


def watch(project, cursor=None):
    """Continue from a returned opaque cursor, or start at the first page."""
    _require(cursor is None or (type(cursor) is bytes and len(cursor) == 88))
    return b"\x03" + _id(project) + (cursor or b"")


@dataclass(frozen=True, slots=True)
class _Query:
    op: int
    project: str
    task: int | None = None
    k: int | None = None
    cursor: bytes | None = None


def _validate_query(query):
    """Check even a caller-supplied bytes object before a connection is opened."""
    _require(type(query) is bytes and len(query) <= 6195)
    r = _Reader(query)
    op, project = r.number(1), r.identifier()
    if op == 1:
        task = r.number(2)
        _require(row(project, task) == query)
        return _Query(op, project, task=task)
    if op == 2:
        model, tag, k = r.identifier(), r.number(16), r.number(2)
        _require(search(project, model, r.rest, k, str(tag) if tag else None) == query)
        return _Query(op, project, k=k)
    _require(op == 3)
    cursor = r.rest or None
    _require(watch(project, cursor) == query)
    return _Query(op, project, cursor=cursor)


@dataclass(frozen=True, slots=True)
class Position:
    cut: str
    member: int
    event: int


@dataclass(frozen=True, slots=True)
class Record:
    position: Position
    task: int
    revision: int
    stamp: str
    operation: str
    change: bytes


@dataclass(frozen=True, slots=True)
class Hit:
    task: int
    revision: int
    stamp: str
    score: float


@dataclass(frozen=True, slots=True)
class Page:
    snapshot_cut: str
    covered: Position
    cursor: bytes
    event: Record | None
    end: bool


def _position(reader, upper):
    cut, member, event = reader.number(8), reader.number(4), reader.number(4)
    _require((1 <= cut <= upper and member < 16 and event == 0)
             or (cut == upper and member == event == _END))
    return Position(str(cut), member, event)


def _record(data, upper, query):
    reader = _Reader(data)
    position = _position(reader, upper)
    task, revision = reader.number(2), reader.number(4)
    stamp = int.from_bytes(reader.take(8), "big", signed=True)
    operation = reader.identifier()
    _require(position.event == 0 and 1 <= task <= 256 and revision > 0)
    change = decode_change(reader.rest)
    _require(change.project == query.project)
    if query.op == 1:
        _require(task == query.task and change.content is not None)
    return Record(position, task, revision, str(stamp), operation, reader.rest)


def _hits(data, cut, k):
    _require(not data or (cut > 0 and len(data) % 22 == 0 and len(data) <= k * 22))
    result = []
    seen = set()
    previous = None
    for task, revision, stamp, score in struct.iter_unpack(">HIqd", data):
        _require(1 <= task <= 256 and revision > 0 and math.isfinite(score) and task not in seen)
        # Rust total_cmp orders +0 above -0. Ties use ascending task IDs.
        order = (score, math.copysign(1.0, score), -task)
        _require(previous is None or previous > order)
        previous = order
        seen.add(task)
        result.append(Hit(task, revision, str(stamp), score))
    return tuple(result)


def _page(data, cut, query):
    r = _Reader(data)
    upper = r.number(8)
    covered = _position(r, upper)
    cursor = r.take(88)
    _require(upper <= cut and cursor[:24] == data[:24])
    event = _record(r.rest, upper, query) if r.rest else None
    end = covered.member == _END
    _require(end or (event is not None and event.position == covered))
    # Only the service verifies the signature. The client can still check
    # exact order, the frozen upper bound and progress from its prior page.
    if query.cursor is None:
        _require(upper == cut)
    else:
        old = _Reader(query.cursor)
        snapshot = old.number(8)
        prior = _position(old, snapshot)
        if prior.member == _END:
            _require(snapshot <= upper == cut)
        else:
            _require(snapshot == upper and event is not None)
        if event is not None:
            _require(r.rest[:16] > query.cursor[8:24])
    return Page(str(upper), covered, cursor, event, end)


def _read_value(query, cut, binary):
    _require(binary and binary[0] == query.op)
    data = binary[1:]
    if query.op == 1:
        return _record(data, cut, query) if data else None
    if query.op == 2:
        return _hits(data, cut, query.k)
    return _page(data, cut, query)
