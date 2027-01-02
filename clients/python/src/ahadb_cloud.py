"""Single-attempt client. Persist the journal before any transaction POST."""

import asyncio
import hashlib
import re
import ssl
from dataclasses import dataclass

from _ahadb_events import (
    Change, Hit, Page, Position, Record, decode_change, put, put_content, remove, row, search, watch,
    _id, _identity, _number, _read_value, _require, _validate_query,
)


__all__ = [
    "Client", "Result", "Change", "Hit", "Page", "Position", "Record",
    "prepare", "prepare_event", "put", "put_content", "remove", "decode_change", "row", "search", "watch",
]


_LIMIT = 16 * 1024
_QUERY_LIMIT = 17 * 1024
_EVENT_RECORD_LIMIT = 17 * 1024
_RECORD = re.compile(
    rb'\{"journal":1,"data":'
    rb'\{"principal":"([0-9/]+)","target":"([0-9/]+)","request":"([0-9/]+)",'
    rb'"body":(\{"claim":\{"task":([0-9]{1,3}),"expected":([0-9]{1,10}),'
    rb'"operation":"([0-9]{1,39})"\}\}),"fingerprint":"([0-9a-f]{64})"\}'
    rb',"checksum":"[0-9a-f]{64}"\}'
)
_EVENT_RECORD = re.compile(
    rb'\{"journal":2,"data":'
    rb'\{"principal":"[0-9/]{1,160}","target":"[0-9/]{1,160}","request":"([0-9/]{1,60})",'
    rb'"body":(\{"event_claim":"([0-9a-f]{46,16428})"\}),"fingerprint":"([0-9a-f]{64})"\}'
    rb',"checksum":"[0-9a-f]{64}"\}'
)
_READ_SUCCESS = re.compile(
    rb'\{"cut":"(0|[1-9][0-9]{0,19})","event_result":"([0-9a-f]{2,16702})"\}'
)
_SUCCESS = re.compile(
    rb'\{"cut":"([1-9][0-9]{0,19})","ordinal":([0-9]|1[0-5]),'
    rb'"result":"([0-9a-f]{18}|[0-9a-f]{30})"\}'
)
_COMMON_ERRORS = {
    400: ("NOT_ADMITTED",), 404: ("NOT_ADMITTED",), 405: ("NOT_ADMITTED",),
    408: ("NOT_ADMITTED",), 413: ("NOT_ADMITTED",), 429: ("NOT_ADMITTED",),
    431: ("NOT_ADMITTED",), 403: ("DENIED",), 504: ("UNKNOWN",),
}
_ERRORS = {**_COMMON_ERRORS, 409: ("CANCELLED", "IDENTITY_MISMATCH"), 410: ("RETIRED",)}
_QUERY_ERRORS = {
    **_COMMON_ERRORS, 409: ("CURSOR_INVALID", "IDENTITY_MISMATCH"), 422: ("QUERY_INVALID",),
}


def _journal(version, principal, target, request, body, fingerprint):
    _identity(principal, 128, 128, 128)
    _identity(target, 128, 128, 128, 128)
    _identity(request, 64, 128)
    data = ('{"principal":"%s","target":"%s","request":"%s","body":%s,"fingerprint":"%s"}'
            % (principal, target, request, body, fingerprint)).encode("ascii")
    domain = f"ahadb/journal/{version}\0".encode("ascii")
    checksum = hashlib.sha256(domain + data).hexdigest().encode("ascii")
    return b'{"journal":%d,"data":' % version + data + b',"checksum":"' + checksum + b'"}'


def prepare(principal, target, request, *, task, expected, operation):
    """Return exact journal bytes, containing neither endpoint nor bearer."""
    _identity(operation, 128)
    _number(task, 1, 256)
    _number(expected, 0, 0xffffffff)
    body = ('{"claim":{"task":%d,"expected":%d,"operation":"%s"}}'
            % (task, expected, operation))
    digest = hashlib.sha256(b"ahadb/claim/1\0" + body.encode("ascii")).hexdigest()
    return _journal(1, principal, target, request, body, digest)


def prepare_event(principal, target, request, *, task, expected, operation, change):
    """Bind an exact Put or Delete to the conditional claim, including a Miss."""
    _number(task, 1, 256)
    _number(expected, 0, 0xffffffff)
    decode_change(change)
    binary = task.to_bytes(2, "big") + expected.to_bytes(4, "big") + _id(operation) + change
    digest = hashlib.sha256(b"ahadb/claim/2\0" + binary).hexdigest()
    body = '{"event_claim":"%s"}' % binary.hex()
    return _journal(2, principal, target, request, body, digest)


def _restore_event(record, principal, target):
    _require(len(record) <= _EVENT_RECORD_LIMIT)
    match = _EVENT_RECORD.fullmatch(record)
    _require(match)
    request = match[1].decode("ascii")
    binary = bytes.fromhex(match[3].decode("ascii"))
    task = int.from_bytes(binary[:2], "big")
    expected = int.from_bytes(binary[2:6], "big")
    operation = str(int.from_bytes(binary[6:22], "big"))
    _require(record == prepare_event(principal, target, request, task=task, expected=expected,
                                     operation=operation, change=binary[22:]))
    return request, match[2], match[4].decode("ascii"), task, expected


def _restore(record, principal, target):
    _require(type(record) is bytes)
    if record.startswith(b'{"journal":2,'):
        return _restore_event(record, principal, target)
    _require(len(record) <= 1024)
    match = _RECORD.fullmatch(record)
    _require(match)
    request = match[3].decode("ascii")
    task, expected = int(match[5]), int(match[6])
    _require(record == prepare(principal, target, request, task=task, expected=expected,
                               operation=match[7].decode("ascii")))
    return request, match[4], match[8].decode("ascii"), task, expected


@dataclass(frozen=True, slots=True)
class Result:
    code: str
    raw: bytes
    cut: str | None = None
    ordinal: int | None = None
    result: bytes | None = None
    value: Record | tuple[Hit, ...] | Page | None = None


def _decode(status, raw, task, expected):
    if status == 200:
        match = _SUCCESS.fullmatch(raw)
        if match and int(match[1]) < 1 << 64:
            result = bytes.fromhex(match[3].decode("ascii"))
            # Reply::Miss carries an opaque signed nonce. Updated must match
            # the original task and its next version, not just its byte count.
            miss = len(result) == 9 and result[0] == 0
            updated = (len(result) == 15 and result[0] == 1
                       and int.from_bytes(result[1:3], "big") == task
                       and int.from_bytes(result[3:7], "big") == expected + 1)
            if miss or updated:
                return Result("COMMITTED", raw, match[1].decode("ascii"), int(match[2]), result)
    return _error(status, raw, _ERRORS)


def _decode_query(status, raw, query):
    if status == 200:
        match = _READ_SUCCESS.fullmatch(raw)
        _require(match and int(match[1]) < 1 << 64)
        result = bytes.fromhex(match[2].decode("ascii"))
        value = _read_value(query, int(match[1]), result)
        return Result("READ", raw, match[1].decode("ascii"), result=result, value=value)
    return _error(status, raw, _QUERY_ERRORS)


def _error(status, raw, errors):
    for code in errors.get(status, ()):
        if raw == ('{"code":"%s"}' % code).encode("ascii"):
            return Result(code, raw)
    return Result("UNKNOWN", raw)


def _headers(block, body_limit=_LIMIT):
    _require(len(block) <= _LIMIT)
    lines = block[:-4].split(b"\r\n")
    _require(len(lines) <= 65 and re.fullmatch(rb"HTTP/1\.1 [1-5][0-9]{2} [ -~]*", lines[0]))
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(b":")
        key = name.lower()
        _require(re.fullmatch(rb"[a-z0-9-]+", key) and key not in headers
                 and re.fullmatch(rb"[ -~]+", value))
        headers[key] = value.strip()
    _require(not headers.keys() & {b"content-encoding", b"transfer-encoding", b"trailer"})
    _require(headers.get(b"content-type") == b"application/json")
    _require(headers.get(b"cache-control") == b"no-store")
    length = headers.get(b"content-length", b"")
    _require(re.fullmatch(rb"[1-9][0-9]{0,4}", length) and int(length) <= body_limit)
    return int(lines[0][9:12]), int(length)


class Client:
    """One asyncio event loop, bounded independent TLS connections, no retries."""

    def __init__(self, host, port, principal, target, *, ca=None, capacity=8):
        _require(type(host) is str and len(host) <= 253)
        labels = host.split(".")
        for label in labels:
            _require(re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label))
        _require(re.match(r"[a-z]", labels[-1]))
        _number(port, 1, 65535)
        _identity(principal, 128, 128, 128)
        _identity(target, 128, 128, 128, 128)
        _number(capacity, 1, 32)
        self._tls = ssl.create_default_context(cadata=ca)
        self._tls.minimum_version = ssl.TLSVersion.TLSv1_3
        self._tls.maximum_version = ssl.TLSVersion.TLSv1_3
        self._tls.set_alpn_protocols(["http/1.1"])
        self._host, self._port = host, port
        self._principal, self._target = principal, target
        self._slots = capacity

    async def transaction(self, record, token, persist, *, timeout_ms=5000):
        """persist must acknowledge a fresh, durable insert with exactly True."""
        _require(callable(persist))
        return await self._call("transaction", record, token, timeout_ms, persist)

    async def lookup(self, record, token, *, timeout_ms=5000, evidence=False):
        return await self._call("lookup", record, token, timeout_ms, None, evidence=evidence)

    async def cancel(self, record, token, *, timeout_ms=5000, evidence=False):
        return await self._call("cancel", record, token, timeout_ms, None, evidence=evidence)

    async def query(self, request, query, token, *, timeout_ms=5000):
        """One fresh read. The query bytes are not a write or a recovery journal."""
        return await self._call("query", query, token, timeout_ms, None, request=request)

    async def _call(self, action, record, token, timeout_ms, persist, *, request=None, evidence=False):
        _number(timeout_ms, 1, 0x7fffffff)
        clock = asyncio.get_running_loop().time
        deadline = clock() + timeout_ms / 1000
        _require(type(token) is str and re.fullmatch(r"[!-+\--~]{1,4096}", token))
        _require(type(evidence) is bool)
        if action == "query":
            _identity(request, 64, 128)
            query = _validate_query(record)
            digest = hashlib.sha256(b"ahadb/query/1\0" + record).hexdigest()
            body = b'{"event_query":"' + record.hex().encode("ascii") + b'"}'
        else:
            request, original, digest, task, expected = _restore(record, self._principal, self._target)
            proof = evidence or record.startswith(b'{"journal":2,')
            body = original if persist is not None or proof else b""
        if not self._slots:
            raise RuntimeError("ahadb client capacity exhausted")
        self._slots -= 1
        raw = bytearray()
        try:
            async with asyncio.timeout_at(deadline):
                if persist is not None:
                    _require(await persist(record) is True)
                if clock() >= deadline:
                    return Result("UNKNOWN", bytes(raw))
                try:
                    status = await self._exchange(action, token, request, digest, body, deadline, raw)
                    if action == "query":
                        result = _decode_query(status, bytes(raw), query)
                    else:
                        result = _decode(status, bytes(raw), task, expected)
                    _require(clock() < deadline)
                    return result
                except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
                    return Result("UNKNOWN", bytes(raw))
        except TimeoutError:
            return Result("UNKNOWN", bytes(raw))
        finally:
            self._slots += 1

    async def _exchange(self, action, token, request, digest, body, deadline, raw):
        reader, writer = await asyncio.open_connection(
            self._host, self._port, ssl=self._tls, server_hostname=self._host,
            limit=_LIMIT, ssl_shutdown_timeout=1,
        )
        try:
            _require(writer.get_extra_info("ssl_object").selected_alpn_protocol() == "http/1.1")
            remaining = int((deadline - asyncio.get_running_loop().time()) * 1000)
            _require(remaining > 0)
            head = (
                f"POST /v1/{action} HTTP/1.1\r\nHost: {self._host}:{self._port}\r\n"
                f"Authorization: Bearer {token}\r\nahadb-target: {self._target}\r\n"
                f"ahadb-request: {request}\r\nahadb-fingerprint: {digest}\r\n"
                f"ahadb-timeout-ms: {remaining}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
            )
            writer.write(head.encode("ascii") + body)
            await writer.drain()
            limit = _QUERY_LIMIT if action == "query" else _LIMIT
            status, length = _headers(await reader.readuntil(b"\r\n\r\n"), limit)
            pieces = 0
            while len(raw) < length:
                _require(pieces < 1024)
                chunk = await reader.read(length - len(raw))
                _require(chunk)
                raw.extend(chunk)
                pieces += 1
            _require(not await reader.read(1))
            return status
        finally:
            # Each command owns its connection. Do not add a second TLS drain
            # deadline after timeout, protocol failure or caller cancellation.
            writer.transport.abort()
