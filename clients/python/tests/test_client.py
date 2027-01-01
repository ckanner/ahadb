"""Pure unit profile. No TCP, TLS peer, process or durable journal."""
import asyncio
import json
import ssl
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import ahadb_cloud as sdk

V = json.loads((Path(__file__).resolve().parents[2] / "vectors.json").read_text())
CLAIM = {k: v for k, v in V["attempts"][0].items() if k not in {"body", "fingerprint", "checksum"}}
RECORD = sdk.prepare(**CLAIM)
RAW = V["updated"].encode()
HEAD = (b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncache-control: no-store\r\n"
        b"content-length: %d\r\n\r\n" % len(RAW))
ARGS = ("localhost", 443, "1/2/3", "4/5/6/7")


class Wire(unittest.TestCase):
    def test_journal_roundtrip_canonical_ascii_and_unsigned_boundaries(self):
        for case in V["attempts"]:
            record = sdk.prepare(**{key: case[key] for key in CLAIM})
            self.assertEqual(json.loads(record)["checksum"], case["checksum"])
            request, body, digest, task, expected = sdk._restore(record, *ARGS[2:])
            self.assertEqual((request, body.decode(), digest, task, expected),
                             tuple(case[k] for k in ["request", "body", "fingerprint", "task", "expected"]))
        for key, bad in [
            ("principal", ["1/2", 123, "0/2/3"]), ("target", ["1/2/3/", "1/2/3/4/5"]),
            ("request", [f"{1 << 64}/1", f"1/{1 << 128}", "1/00"]),
            ("task", [True, 1.0, 0, 257]), ("expected", [False, 1 << 32, -1]),
            ("operation", ["", "1" * 161, "0", "01", "-1", "+1", "1\n", "１", str(1 << 128)]),
        ]:
            for value in bad:
                with self.assertRaises(ValueError):
                    sdk.prepare(**{**CLAIM, key: value})
        for bad in [None, bytearray(RECORD), b"x" * 1025, b"\xff" + RECORD, RECORD + b"\n",
                    RECORD.replace(b"1/2/3", b"2/2/3"), RECORD.replace(b"4/5/6/7", b"4/5/6/8"),
                    RECORD.replace(b'"request":"1/2"', b'"request":"1/3"'),
                    sdk.prepare(**{**CLAIM, "principal": "2/2/3"}),
                    sdk.prepare(**{**CLAIM, "target": "4/5/6/8"}),
                    RECORD.replace(b"123", b"124"), RECORD.replace(b'"task":', b'"task":0,"task":'),
                    RECORD.replace(b'"task":1', b'"task":01')]:
            with self.assertRaises(ValueError):
                sdk._restore(bad, *ARGS[2:])

    def test_original_bytes_and_strict_status_body_pairs(self):
        for name in ["miss", "updated"]:
            raw = V[name].encode()
            success = sdk._decode(200, raw, 1, 0)
            item = json.loads(raw)
            self.assertEqual(success, sdk.Result("COMMITTED", raw, item["cut"], item["ordinal"],
                                                 bytes.fromhex(item["result"])))
        for bad in V["badResults"]:
            self.assertEqual(sdk._decode(200, bad.encode(), 1, 0), sdk.Result("UNKNOWN", bad.encode()))
        for status, code in V["errors"]:
            raw = ('{"code":"%s"}' % code).encode()
            self.assertEqual(sdk._decode(status, raw, 1, 0), sdk.Result(code, raw))
            self.assertEqual(sdk._decode(302, raw, 1, 0).code, "UNKNOWN")
        for malformed in [b'{"code":"DENIED"}', b'{"code":"CANCELLED","code":"CANCELLED"}', b'\xff']:
            self.assertEqual(sdk._decode(409, malformed, 1, 0).code, "UNKNOWN")

    def test_reject_ambiguous_http(self):
        self.assertEqual(sdk._headers(HEAD), (200, len(RAW)))
        for malformed in [
            HEAD.replace(b"1.1", b"1.0"), HEAD.replace(b"200", b"0200"),
            HEAD.replace(b"no-store", b"public"), HEAD.replace(b"json", b"xml"),
            HEAD.replace(b"content-length", b"bogus"), HEAD.replace(b"cache-control", b" cache-control"),
            HEAD.replace(str(len(RAW)).encode(), b"16385"), HEAD.replace(b" OK", b"\xff"),
            HEAD + b"x"*16384,
            *[HEAD[:-2] + key + b": no\r\n\r\n" for key in
              (b"Content-Type", b"Content-Length", b"content-encoding", b"transfer-encoding", b"trailer")],
        ]:
            with self.assertRaises(ValueError):
                sdk._headers(malformed)

    def test_endpoint_scope_and_boundaries(self):
        for host in ("https://example.com", "local host", "a..b", "abc.9", "-a.com", "0" * 254):
            with self.assertRaises(ValueError):
                sdk.Client(host, *ARGS[1:])
        for limit in [0, 33, True]:
            with self.assertRaises(ValueError):
                sdk.Client(*ARGS, capacity=limit)


class Requests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.c = sdk.Client(*ARGS, capacity=1)
        self.assertTrue(self.c._tls.check_hostname)
        self.assertEqual(self.c._tls.verify_mode, ssl.CERT_REQUIRED)
        self.assertEqual(self.c._tls.minimum_version, ssl.TLSVersion.TLSv1_3)
        self.assertEqual(self.c._tls.maximum_version, ssl.TLSVersion.TLSv1_3)
        self.reader = AsyncMock()
        self.reader.readuntil.return_value = HEAD
        self.reader.read.side_effect = [RAW, b""] * 3
        self.writer = Mock()
        self.writer.drain = AsyncMock()
        self.alpn = self.writer.get_extra_info.return_value.selected_alpn_protocol
        self.alpn.return_value = "http/1.1"
        self.open = AsyncMock(return_value=(self.reader, self.writer))
        p = patch.object(asyncio, "open_connection", self.open)
        p.start()
        self.addCleanup(p.stop)

    async def test_original_only_after_persistence_then_controls_use_same_identity(self):
        async def save(value):
            self.open.assert_not_called()
            self.assertEqual(value, RECORD)
            return True

        for name, args in [("transaction", (save,)), ("lookup", ()), ("cancel", ())]:
            outcome = await getattr(self.c, name)(RECORD, "test", *args)
            self.assertEqual(outcome.raw, RAW)
            self.assertEqual(outcome.code, "COMMITTED")
            sent = self.writer.write.call_args.args[0]
            h, body = sent.split(b"\r\n\r\n")
            self.assertTrue(h.startswith(f"POST /v1/{name} HTTP/1.1\r\n".encode()))
            self.assertIn(b"ahadb-request: 1/2\r\n", h)
            self.assertIn(b"ahadb-target: 4/5/6/7\r\n", h)
            self.assertIn(b"ahadb-fingerprint: " + V["attempts"][0]["fingerprint"].encode(), h)
            self.assertIn(b"Authorization: Bearer test\r\n", h)
            self.assertRegex(h, rb"ahadb-timeout-ms: [1-9][0-9]{0,3}\r\n")
            self.assertEqual(body, V["attempts"][0]["body"].encode() if args else b"")
        self.assertEqual(self.writer.transport.abort.call_count, 3)
        self.assertEqual(self.open.await_count, 3)

    async def test_bad_journal_and_failed_persistence_send_nothing(self):
        for token in ("", "x y", "x,y", "x\n", "x\t", "x" * 4097):
            with self.assertRaises(ValueError):
                await self.c.lookup(RECORD, token)
        for persist in [None, AsyncMock(return_value=False), AsyncMock(return_value=1)]:
            with self.assertRaises(ValueError):
                await self.c.transaction(RECORD, "x", persist)
        with self.assertRaises(OSError):
            await self.c.transaction(RECORD, "x", AsyncMock(side_effect=OSError))
        with self.assertRaises(ValueError):
            await self.c.cancel(RECORD + b" ", "x")
        self.open.assert_not_called()
        self.assertEqual(self.c._slots, 1)

    async def test_expiry_before_connect_and_after_handshake(self):
        for remaining, opened in [(0, 0), (1, 1)]:
            t = asyncio.get_running_loop().time()
            proxy = SimpleNamespace(**vars(asyncio))
            proxy.get_running_loop = Mock(return_value=SimpleNamespace(
                time=Mock(side_effect=[t, t + 5 - remaining, t + 5])))
            with patch.object(sdk, "asyncio", proxy):
                out = await self.c.lookup(RECORD, "x")
            self.assertEqual(out.code, "UNKNOWN")
            self.assertEqual(self.open.await_count, opened)
        self.writer.write.assert_not_called()

    async def test_deadline_cancellation_and_backpressure(self):
        started = asyncio.Event()

        async def stalled():
            started.set()
            await asyncio.Future()

        self.writer.drain.side_effect = stalled
        call = asyncio.create_task(self.c.lookup(RECORD, "x"))
        await asyncio.wait_for(started.wait(), 2)
        with self.assertRaises(RuntimeError):
            await self.c.lookup(RECORD, "x")
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call
        self.assertEqual(self.writer.transport.abort.call_count, 1)
        self.assertEqual((await self.c.lookup(RECORD, "x", timeout_ms=5)).code, "UNKNOWN")
        self.assertEqual(self.c._slots, 1)

    async def test_failure_is_unknown_and_never_retries(self):
        self.alpn.return_value = None
        self.assertEqual((await self.c.lookup(RECORD, "x")).code, "UNKNOWN")
        self.writer.write.assert_not_called()
        self.alpn.return_value = "http/1.1"
        self.reader.read.side_effect = [RAW, b"!"]
        self.assertEqual(await self.c.cancel(RECORD, "x"), sdk.Result("UNKNOWN", RAW))
        for reason in [OSError(), asyncio.IncompleteReadError(b"x", 5),
                       asyncio.LimitOverrunError("too big", 65536)]:
            self.reader.read.side_effect = reason
            self.assertEqual((await self.c.lookup(RECORD, "x")).code, "UNKNOWN")
        self.assertEqual(self.writer.transport.abort.call_count, 5)
        self.assertEqual(self.open.await_count, 5)
        self.assertEqual(self.writer.write.call_count, 4)
        self.assertEqual(self.c._slots, 1)

    async def test_bounded_partial_body_remains_unknown(self):
        for parts in [[b"partial", b""], [b"partial", OSError()], [b"partial", TimeoutError()]]:
            self.reader.read.side_effect = parts
            self.assertEqual(await self.c.lookup(RECORD, "x"), sdk.Result("UNKNOWN", b"partial"))
        self.reader.read.side_effect = [RAW[:2], RAW[2:], b""]
        self.assertEqual((await self.c.lookup(RECORD, "x")).raw, RAW)
        self.reader.readuntil.return_value = HEAD.replace(str(len(RAW)).encode(), b"1025")
        self.reader.read.side_effect = [b"x"] * 1025
        self.assertEqual(await self.c.lookup(RECORD, "x"), sdk.Result("UNKNOWN", b"x" * 1024))
