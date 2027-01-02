"""Finite test inputs and exact expected snapshots, independent of the SQLite transitions."""

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "clients/python/src"), str(ROOT / "clients/interop"),
                str(ROOT / "experiments/mesh-events")]
import ahadb_cloud as sdk  # noqa: E402


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


# id, thread, kind, position, time, owner restriction, user-start only, text
SEED = [
    ["plain", "main", "text", 9, 100, None, False, "ordinary"],
    ["side", "child", "direct", 15, 200, None, False, "child only"],
    # Ties are legacy source inputs. Every new post below advances position and time.
    ["hold", "main", "context", 17, 201, None, True, "wait for user"],
    ["bound", "main", "notice", 17, 201, "old", False, "late result"],
    ["ahead", "main", "notice", 17, 202, "old", False, "late input"],
]
B = ["b", "main", "direct", 18, 203, None, False, "协作请求"]
A = ["a", "main", "notice", 19, 204, None, False, "任务已完成"]
C = ["c", "main", "direct", 21, 206, None, False, "新进展"]
Z = ["z", "main", "direct", 22, 207, None, False, "回切后消息"]
STATE = ["state", "main", "state", 20, 205, None, False, "shown once"]
POSTS = {1: SEED, 2: [B], 3: [A], 7: [C], 9: [Z]}
EARLIER = ("bound", "hold", "ahead")
PENDING = {
    1: EARLIER, 2: (*EARLIER, "b"), 3: (*EARLIER, "b", "a"), 4: EARLIER,
    5: (*EARLIER, "b"), 6: (*EARLIER, "b", "a"), 7: (*EARLIER, "b", "a", "c"),
    8: (), 9: ("z",),
}
PROJECT, TASK = "200", 1
TURNS = ("red", "blue")


def command(n, winner=None):
    """One test operation. The same operation is an input to both database paths."""
    if n in POSTS:
        return encode([n, "post", POSTS[n]])
    assert winner in TURNS
    return encode({
        4: [4, "step", winner, STATE], 5: [5, "return", winner, "b"],
        6: [6, "return", winner, "a"], 8: [8, "user-start", "next"],
    }[n])


def expected(n, winner=None):
    """The expected version, consumption and release fields at each tested boundary."""
    assert 1 <= n <= 9 and (n < 4 or winner in TURNS)
    fresh = (1, None, None)
    taken = (2, winner, None)
    retry = (3, None, winner)
    final = (4, "next", winner)
    delayed = (2, "next", None) if n >= 8 else fresh
    rows = [SEED[0] + list(fresh), SEED[1] + list(fresh),
            SEED[2] + list(delayed), SEED[3] + list(delayed), SEED[4] + list(delayed)]
    if n >= 2:
        rows.append(B + list({2: fresh, 3: fresh, 4: taken, 5: retry, 6: retry, 7: retry,
                               8: final, 9: final}[n]))
    if n >= 3:
        rows.append(A + list({3: fresh, 4: taken, 5: taken, 6: retry, 7: retry,
                               8: final, 9: final}[n]))
    if n >= 4:
        rows.append(STATE + [1, winner, None])
    if n >= 7:
        rows.append(C + list(delayed))
    if n == 9:
        rows.append(Z + list(fresh))
    return encode(sorted(rows))


def attachment(content, event):
    """One native content attachment and its exact outbox payload."""
    return sdk.put_content(PROJECT, content, event)


def serial(n, winner):
    return 40 + TURNS.index(winner) if n == 4 else n * 10


def attempt(n, winner=None, *, event=None):
    number = serial(n, winner)
    return sdk.prepare_event(
        "1/2/3", "4/5/6/7", f"1/{1000 + number}", task=TASK, expected=n - 1,
        operation=str(10**27 + number),
        change=attachment(expected(n, winner), command(n, winner) if event is None else event))


def verify_change(change, n, winner):
    observed = sdk.decode_change(change)
    assert change[:16] == b"ahadb/change/1\0\x03" and observed.project == PROJECT
    assert observed.model is observed.tag is observed.embedding is None
    assert len(change) == 36 + len(observed.content) + len(observed.payload)
    assert observed.content == expected(n, winner)
    assert observed.payload == command(n, winner)
    assert change == attachment(observed.content, observed.payload)
    return observed
