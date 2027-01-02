"""Synthetic single-style candidate inputs. No audio, account data or Mesh checkout."""

from dataclasses import dataclass
import json
import math
import struct


PROJECT, MODEL = "200", "201"
TAGS = {"ambient": "31", "pop": "32", "jazz": "33", "classical": "34"}


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def vector(x, y, last):
    return struct.pack("<ff", x, y) + bytes(1533 * 4) + struct.pack("<f", last)


QUERY = vector(1, 0, 0)
TAIL = vector(1, 0, 1)


@dataclass(frozen=True)
class Frame:
    n: int
    task: int
    version: int
    content: bytes | None
    embedding: bytes | None

    @property
    def operation(self):
        return str(10**26 + self.n)

    @property
    def payload(self):
        return encoded({"n": self.n, "trackId": f"track-{self.task}",
                        "action": "retire" if self.content is None else "index"})

    @property
    def genre(self):
        return json.loads(self.content)["annotation"]["genre"]


def active(n, task, version, style, xyz):
    metadata = {
        "trackId": f"track-{task}", "title": f"sample {task}", "name": f"样本 {task}",
        "durationMs": 10000 + task, "objectKey": f"fixture/{task}",
        "embeddingText": f"synthetic {n} {style}",
        "annotation": {
            "genre": style, "instruments": ["strings"], "moods": ["slow", "calm"],
            "energy": "low", "tempoBpm": 84, "tempoFeel": "moderate", "vocals": "none",
            "arrangement": "sparse", "narrationFriendly": True, "useCases": ["fixture"],
            "summary": f"合成记录 {n}",
        },
    }
    return Frame(n, task, version, encoded(metadata), vector(*xyz))


# n is a synthetic committed prefix, independent of the ahadb cut or request number.
FRAMES = (
    active(1, 1, 1, "ambient", (4, 3, 0)),
    active(2, 2, 1, "ambient", (1, 0, 1)),
    active(3, 3, 1, "pop", (1, 0, 0)),
    active(4, 4, 1, "ambient", (-3, 4, 0)),
    active(5, 5, 1, "jazz", (3, 0, -4)),
    active(6, 4, 2, "pop", (3, 0, 0.1)),
    Frame(7, 2, 2, None, None),
    active(8, 3, 2, "ambient", (7, 0, 1)),
    Frame(9, 1, 2, None, None),
    active(10, 5, 2, "ambient", (2, 1, -0.1)),
)

# Explicit order by candidate ID, including an empty style and the entire active set.
ORDERS = {
    5: ((1, 2, 4), (3,), (5,), (), (3, 1, 2, 5, 4)),
    6: ((1, 2), (3, 4), (5,), (), (3, 4, 1, 2, 5)),
    7: ((1,), (3, 4), (5,), (), (3, 4, 1, 5)),
    8: ((3, 1), (4,), (5,), (), (4, 3, 1, 5)),
    9: ((3,), (4,), (5,), (), (4, 3, 5)),
    10: ((3, 5), (4,), (), (), (4, 3, 5)),
}
STYLES = (*TAGS, None)
SEARCHES = (*((style, QUERY) for style in STYLES), ("ambient", TAIL))
TAIL_ORDER = {5: (2, 1, 4), 6: (2, 1), 7: (1,), 8: (3, 1), 9: (3,), 10: (3, 5)}


def visible(n):
    latest = {frame.task: frame for frame in FRAMES[:n]}
    return {task: frame for task, frame in latest.items() if frame.content is not None}


def verify_order(n, index, pairs):
    tail = SEARCHES[index][1] == TAIL
    expected = TAIL_ORDER[n] if tail else ORDERS[n][index]
    assert tuple(task for task, _ in pairs) == expected, (n, index, pairs)
    rows = visible(n)
    for task, score in pairs:
        # The second probe changes just component 1536. It reverses the first two results at n=5.
        values = struct.unpack("<1536f", rows[task].embedding)
        dot = (values[0] + values[-1]) / math.sqrt(2) if tail else values[0]
        assert math.isclose(score, dot / math.hypot(*values), rel_tol=0, abs_tol=1e-6)
