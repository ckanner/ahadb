"""Public protocol vectors and rejection controls. No network or durable journal."""

import asyncio
import hashlib
import json
import math
import struct
import unittest
from unittest.mock import AsyncMock, Mock, patch

import ahadb_cloud as sdk


P, T, R = "1/2/9", "3/4/5/6", "1/11"
CLAIM = dict(task=1, expected=0, operation="100")
VECTOR = struct.pack("<f", 1.0) + bytes(6140)
PUT = sdk.put("200", "201", "202", b"c", VECTOR, b"p")
DELETE = sdk.remove("200", b"x")
JOURNAL = sdk.prepare_event(P, T, R, **CLAIM, change=DELETE)
ROW = sdk.row("200", 1)
WATCH = sdk.watch("200")
SEARCH = sdk.search("200", "201", VECTOR, 2)
END = 2 ** 32 - 1
MAX64 = 2 ** 64 - 1
MAX128 = 2 ** 128 - 1
ROW_DIGEST = "bb4cc6f1ebb812e716c191bf1a23a5fd10686c39c876859499714f9c0ed12a68"
EVENT_DIGEST = "e801be86b7ea2134f6e3ae9bef0ab05aa0112ddec08a4dcf67857884c79da75c"


def raw(cut, data):
    return b'{"cut":"%d","event_result":"%s"}' % (cut, data.hex().encode("ascii"))


def decoded(query, cut, data):
    return sdk._decode_query(200, raw(cut, data), sdk._validate_query(query))


def record(change=PUT, cut=3, member=0, event=0, task=1, revision=2, stamp=-5, operation=100):
    return (struct.pack(">QIIHIq", cut, member, event, task, revision, stamp)
            + operation.to_bytes(16, "big") + change)


def page(upper, item=b"", position=None):
    prefix = struct.pack(">Q", upper)
    prefix += struct.pack(">QII", upper, END, END) if position is None else position
    # The service authenticates this opaque suffix. Unit tests only validate
    # the public position, snapshot and continuation invariants.
    return b"\x03" + prefix * 2 + bytes(range(64)) + item


def hit(task, score, revision=2):
    return struct.pack(">HIqd", task, revision, -5, score)


class Codec(unittest.TestCase):
    def test_exact_change_and_journal_vectors(self):
        self.assertEqual((len(PUT), hashlib.sha256(PUT).hexdigest()),
                         (6216, "009e5132e4921d3636e184ce33d82d72e62749b225956191028727e383c022d4"))
        self.assertEqual(DELETE, b"ahadb/change/1\0\x02" + bytes(15) + b"\xc8\x00\x01x")
        self.assertEqual(sdk.decode_change(DELETE), sdk.Change("200", None, None, None, None, b"x"))
        self.assertEqual(sdk.decode_change(PUT), sdk.Change("200", "201", "202", b"c", VECTOR, b"p"))
        self.assertEqual((len(JOURNAL), hashlib.sha256(JOURNAL).hexdigest()),
                         (377, "e357963cd68cddde3caf33ea09b9f84fe2c9fac108f87f967605bab0e9115f88"))
        req, body, fingerprint, task, version = sdk._restore(JOURNAL, P, T)
        self.assertEqual((req, fingerprint, task, version), (R, EVENT_DIGEST, 1, 0))
        self.assertEqual(bytes.fromhex(json.loads(body)["event_claim"]),
                         struct.pack(">HI", 1, 0) + (100).to_bytes(16, "big") + DELETE)
        self.assertEqual(json.loads(JOURNAL)["checksum"],
                         "303e46e592b5a9dd9cc82ea64f70defc4daf3d8c9d5b608d506413fa03e5e331")
        maximum = str(MAX128)
        p, t, r = "/".join([maximum] * 3), "/".join([maximum] * 4), f"{MAX64}/{maximum}"
        change = sdk.put(maximum, maximum, maximum, bytes(768), VECTOR, bytes(768))
        journal = sdk.prepare_event(p, t, r, task=256, expected=END, operation=maximum, change=change)
        self.assertLessEqual(len(journal), 17 * 1024)
        self.assertEqual(sdk._restore(journal, p, t)[3:], (256, END))

    def test_opaque_content_without_vectors_is_a_live_row_and_an_exact_event(self):
        change = sdk.put_content("200", b"A\x00\xff", b"\x01p")
        self.assertEqual(change.hex(),
                         "61686164622f6368616e67652f310003000000000000000000000000000000c800034100ff00020170")
        self.assertEqual(sdk.decode_change(change),
                         sdk.Change("200", None, None, b"A\x00\xff", None, b"\x01p"))
        item = sdk.prepare_event(P, T, R, task=3, expected=2, operation="123", change=change)
        self.assertEqual(hashlib.sha256(item).hexdigest(),
                         "6b7ccafd030f691a1892992be8f698590ebd6b934a62352fbba796162a81f799")
        req, body, fingerprint, task, expected = sdk._restore(item, P, T)
        self.assertEqual((req, task, expected), (R, 3, 2))
        self.assertEqual(fingerprint, "08b03311e2744eade3cf0ea63c820a0837a6ffa6ee0a60d6ed137557ec637351")
        self.assertEqual(bytes.fromhex(json.loads(body)["event_claim"])[22:], change)
        self.assertEqual(decoded(ROW, 3, b"\x01" + record(change)).value.change, change)
        self.assertEqual(decoded(WATCH, 3, page(3, record(change))).value.event.change, change)
        foreign = record(sdk.put_content("201", b"a", b"b"))
        for query, binary in [(ROW, b"\x01" + foreign), (WATCH, page(3, foreign))]:
            with self.assertRaises(ValueError):
                decoded(query, 3, binary)

    def test_document_codec_refuses_untyped_fields_unknown_tags_and_trailing_bytes(self):
        for invalid in (b"", bytes(769), bytearray(b"x"), None):
            with self.assertRaises(ValueError):
                sdk.put_content("200", invalid, b"x")
            with self.assertRaises(ValueError):
                sdk.put_content("200", b"x", invalid)
        data = sdk.put_content("200", bytes(768), bytes(768))
        self.assertEqual(len(data), 1572)
        self.assertEqual(sdk.decode_change(data).content, bytes(768))
        for bad in [data[:15] + b"\x04" + data[16:], data[:-1], data + b"x", data[:32] + b"\x00\x00" + data[34:]]:
            with self.assertRaises(ValueError):
                sdk.decode_change(bad)

    def test_change_refuses_truncation_nonfinite_and_unbounded_input(self):
        for bad in [None, b"", bytearray(PUT), PUT + b"x", b"z" * 8193,
                    DELETE[:15] + b"\x03" + DELETE[16:], DELETE[:16] + bytes(16) + DELETE[32:],
                    DELETE[:-3] + b"\0\0", PUT[:64] + b"\0\0" + PUT[66:]]:
            with self.assertRaises(ValueError):
                sdk.decode_change(bad)
        for data in [DELETE, PUT]:
            for length in [*range(0, 72), len(data) - 3, len(data) - 2, len(data) - 1]:
                if length < len(data):
                    with self.assertRaises(ValueError):
                        sdk.decode_change(data[:length])
        for invalid in [b"", bytes(769), bytearray(b"x"), 3, None]:
            with self.assertRaises(ValueError):
                sdk.put("1", "2", "3", invalid, VECTOR, b"e")
            with self.assertRaises(ValueError):
                sdk.remove("1", invalid)
        for invalid in [b"", bytes(2048), VECTOR[1:], bytearray(VECTOR),
                        struct.pack("<f", -0.0) * 512, VECTOR[:-4] + struct.pack("<f", math.inf),
                        struct.pack("<f", math.nan) + VECTOR[4:]]:
            with self.assertRaises(ValueError):
                sdk.put("1", "2", "3", b"c", invalid, b"x")
            with self.assertRaises(ValueError):
                sdk.search("1", "2", invalid, 1)
        subnormal = b"\x01" + bytes(2047)
        self.assertEqual(sdk.decode_change(sdk.put("1", "2", "3", b"c", subnormal, b"x")).embedding,
                         subnormal)

    def test_recovery_reconstructs_the_full_prior_identity_and_command(self):
        for actor, target in [(P, "3/4/5/7"), ("1/2/10", T)]:
            with self.assertRaises(ValueError):
                sdk._restore(JOURNAL, actor, target)
        for bad in [JOURNAL + b" ", JOURNAL + bytes(17 * 1024), bytearray(JOURNAL),
                    JOURNAL.replace(b'"journal":2', b'"journal":1'),
                    JOURNAL.replace(b'"request":"1/11"', b'"request":"1/12"'),
                    JOURNAL.replace(b"00010000", b"00020000", 1),
                    JOURNAL.replace(b'"event_claim":"', b'"event_claim":"0'),
                    JOURNAL.replace(b'"event_claim":"', b'"event_claim":"aa","event_claim":"'),
                    JOURNAL.replace(b"61686164", b"61686165"),
                    JOURNAL.replace(b"c8000178", b"C8000178"),
                    JOURNAL.replace(b"c8000178", b"c8000179"),
                    JOURNAL.replace(EVENT_DIGEST.encode(), b"0" * 64),
                    JOURNAL[:-4] + b'00"}']:
            with self.assertRaises(ValueError):
                sdk._restore(bad, P, T)
        for field, bad in [("task", 0), ("expected", True), ("operation", "00"), ("change", b"")]:
            with self.assertRaises(ValueError):
                sdk.prepare_event(P, T, R, **{**CLAIM, "change": PUT, field: bad})

    def test_public_query_canonical_vectors_and_bounds(self):
        for q, size, digest in [
            (ROW, 19, ROW_DIGEST),
            (SEARCH, 6195, "d9083ae386a9f656c10398b2f06f89701f50678104b433baed98373d04ffc3d6"),
            (WATCH, 17, "4bb78a827950413d3ddf61f7596a80a006c98b413430d41621c8a4f036fcd7a8"),
        ]:
            self.assertEqual((len(q), hashlib.sha256(b"ahadb/query/1\0" + q).hexdigest()), (size, digest))
            self.assertEqual(sdk._validate_query(q).project, "200")
        tagged = sdk.search("200", "201", VECTOR[:2048], 256, "202")
        self.assertEqual(sdk._validate_query(tagged).k, 256)
        self.assertEqual(tagged[33:49], (202).to_bytes(16, "big"))
        for invalid in [b"", bytearray(ROW), ROW + b"x", ROW[:-2] + b"\x00\x00",
                        b"\x04" + WATCH[1:], b"\x05" + WATCH[1:], SEARCH[:-1], SEARCH + b"x",
                        SEARCH[:49] + b"\x00\x00" + SEARCH[51:], WATCH + bytes(87)]:
            with self.assertRaises(ValueError):
                sdk._validate_query(invalid)
        for bad in [b"", bytes(56), bytes(89), bytearray(88)]:
            with self.assertRaises(ValueError):
                sdk.watch("200", bad)
        for bad in [0, 257, False, 1.0, "1"]:
            with self.assertRaises(ValueError):
                sdk.search("200", "201", VECTOR, bad)
        for bad in ["0", "01", "1/2", str(1 << 128), 1]:
            with self.assertRaises(ValueError):
                sdk.search("200", "201", VECTOR, 2, bad)

    def test_private_rows_require_the_requested_project_task_and_visible_revision(self):
        self.assertEqual(decoded(ROW, 0, b"\x01"), sdk.Result("READ", raw(0, b"\x01"), "0", result=b"\x01"))
        data = b"\x01" + record(cut=MAX64, member=15, stamp=-(1 << 63), operation=MAX128)
        row = decoded(ROW, MAX64, data)
        self.assertEqual(row.result, data)
        self.assertEqual(row.value, sdk.Record(sdk.Position(str(MAX64), 15, 0), 1, 2, str(-(1 << 63)),
                                                str(MAX128), PUT))
        for wrong in [record(DELETE), record(sdk.put("201", "201", "202", b"c", VECTOR, b"p")),
                      record(task=2), record(task=0), record(task=257), record(revision=0),
                      record(cut=0), record(cut=4), record(member=16), record(event=1),
                      record(operation=0), record(member=END, event=END), record()[:-1]]:
            with self.assertRaises(ValueError):
                decoded(ROW, 3, b"\x01" + wrong)
        with self.assertRaises(ValueError):
            decoded(ROW, 1, b"\x02")

    def test_exact_hits_enforce_rank_tie_break_score_width_and_distinct_rows(self):
        self.assertEqual(decoded(SEARCH, 1, b"\x02").value, ())
        pair = b"\x02" + hit(1, 1.0) + hit(2, -0.375)
        self.assertEqual(decoded(SEARCH, 1, pair).value,
                         (sdk.Hit(1, 2, "-5", 1.0), sdk.Hit(2, 2, "-5", -0.375)))
        self.assertEqual(decoded(SEARCH, 1, b"\x02" + hit(2, 0.) + hit(1, -0.)).value[0].task, 2)
        for malformed in [pair[1:-1], pair[1:] + hit(3, -1.), hit(1, math.inf), hit(2, math.nan),
                          hit(1, 1.0, 0), hit(0, 1.0), hit(2, 1.) + hit(2, 0.3),
                          hit(1, -0.5) + hit(2, 0.3), hit(2, 0.) + hit(1, 0.)]:
            with self.assertRaises(ValueError):
                decoded(SEARCH, 3, b"\x02" + malformed)
        with self.assertRaises(ValueError):
            decoded(SEARCH, 0, pair)

    def test_complete_and_intermediate_pages_preserve_a_frozen_upper_bound(self):
        first = decoded(WATCH, 3, page(3, record(), record()[:16])).value
        self.assertEqual((first.snapshot_cut, first.covered, first.end),
                         ("3", sdk.Position("3", 0, 0), False))
        self.assertEqual(first.event.change, PUT)
        self.assertEqual(len(first.cursor), 88)
        end = decoded(sdk.watch("200", first.cursor), 5, page(3, record(DELETE, member=1))).value
        self.assertEqual(end.event.change, DELETE)
        self.assertEqual(end.covered, sdk.Position("3", END, END))
        self.assertTrue(end.end)
        after = sdk.watch("200", end.cursor)
        empty = decoded(after, 5, page(5)).value
        self.assertEqual((empty.snapshot_cut, empty.end, empty.event), ("5", True, None))
        self.assertEqual(decoded(after, 5, page(5, record(cut=4))).value.event.position.cut, "4")
        genesis = decoded(WATCH, 0, page(0)).value
        self.assertEqual(genesis, decoded(sdk.watch("200", genesis.cursor), 0, page(0)).value)

    def test_pages_reject_cross_snapshot_mixed_metadata_and_nonprogress(self):
        pos = record()[:16]
        p = page(3, record(), pos)
        cursor = sdk.watch("200", p[25:113])
        done = sdk.watch("200", page(3)[25:113])
        for query, upper, answer in [
            (WATCH, 3, p[:112]), (WATCH, 3, p[:25] + b"\x01" + p[26:]),
            (WATCH, 2, p), (WATCH, 4, p), (WATCH, 3, page(3, position=pos)),
            (WATCH, 3, page(3, record(member=1), pos)), (WATCH, 3, page(3, record(cut=4))),
            (WATCH, 3, page(3, position=struct.pack(">QII", 2, END, END))),
            (WATCH, 3, p + record()), (cursor, 4, page(4, record(cut=4))),
            (cursor, 4, page(3)), (cursor, 4, page(3, record())),
            (done, 4, page(3)), (done, 2, page(2)), (done, 4, page(4, record())),
        ]:
            with self.assertRaises(ValueError):
                decoded(query, upper, answer)


class Calls(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = sdk.Client("localhost", 443, P, T, capacity=1)
        self.reader = AsyncMock()
        self.writer = Mock()
        self.writer.drain = AsyncMock()
        self.writer.get_extra_info.return_value.selected_alpn_protocol.return_value = "http/1.1"
        self.open = AsyncMock(return_value=(self.reader, self.writer))
        mock = patch.object(asyncio, "open_connection", self.open)
        mock.start()
        self.addCleanup(mock.stop)

    def reply(self, status, response):
        self.reader.readuntil.return_value = (
            b"HTTP/1.1 %d response\r\ncontent-type: application/json\r\n"
            b"cache-control: no-store\r\ncontent-length: %d\r\n\r\n" % (status, len(response))
        )
        self.reader.read.side_effect = [response, b""]

    def sent(self):
        return self.writer.write.call_args.args[0].split(b"\r\n\r\n", 1)

    async def test_controls_resend_only_the_validated_original_envelope(self):
        async def save(data):
            self.open.assert_not_called()
            self.assertEqual(data, JOURNAL)
            return True

        response = b'{"cut":"3","ordinal":0,"result":"00123456789abcdef0"}'
        original = sdk._restore(JOURNAL, P, T)[1]
        for action, args in [("transaction", [save]), ("lookup", []), ("cancel", [])]:
            self.reply(200, response)
            result = await getattr(self.client, action)(JOURNAL, "fixture", *args)
            self.assertEqual((result.code, result.raw), ("COMMITTED", response))
            head, body = self.sent()
            self.assertIn(f"POST /v1/{action} HTTP/1.1".encode(), head)
            self.assertIn(b"ahadb-request: 1/11\r\n", head)
            self.assertIn(b"ahadb-fingerprint: " + EVENT_DIGEST.encode(), head)
            self.assertEqual(body, original)
        legacy = sdk.prepare(P, T, R, **CLAIM)
        for action in ["lookup", "cancel"]:
            self.reply(200, response)
            await getattr(self.client, action)(legacy, "fixture", evidence=True)
            self.assertEqual(self.sent()[1], sdk._restore(legacy, P, T)[1])
        self.assertEqual(self.open.await_count, 5)
        with self.assertRaises(ValueError):
            await self.client.lookup(legacy, "fixture", evidence=1)
        with self.assertRaises(ValueError):
            await self.client.transaction(JOURNAL, "fixture", AsyncMock(return_value=False))
        self.assertEqual(self.open.await_count, 5)

    async def test_query_sends_exact_binary_without_journaling_or_mutation(self):
        for query, cut, data in [(ROW, 0, b"\x01"), (SEARCH, 3, b"\x02" + hit(2, 1.)),
                                 (WATCH, 3, page(3, record()))]:
            response = raw(cut, data)
            self.reply(200, response)
            got = await self.client.query("1/12", query, "fixture")
            self.assertEqual(got, decoded(query, cut, data))
            head, body = self.sent()
            self.assertIn(b"POST /v1/query HTTP/1.1\r\n", head)
            self.assertIn(b"ahadb-request: 1/12\r\n", head)
            self.assertIn(b"ahadb-target: 3/4/5/6\r\n", head)
            digest = hashlib.sha256(b"ahadb/query/1\0" + query).hexdigest().encode()
            self.assertIn(b"ahadb-fingerprint: " + digest, head)
            self.assertIn(b"Content-Length: %d" % len(body), head)
            self.assertEqual(body, b'{"event_query":"' + query.hex().encode() + b'"}')
        self.assertEqual(self.writer.transport.abort.call_count, 3)
        self.assertEqual(self.open.await_count, 3)
        self.assertEqual(self.client._slots, 1)

    async def test_query_errors_never_become_a_commit_or_accept_invalid_metadata(self):
        for status, code, expected in [
            (403, "DENIED", "DENIED"), (409, "CURSOR_INVALID", "CURSOR_INVALID"),
            (409, "IDENTITY_MISMATCH", "IDENTITY_MISMATCH"), (422, "QUERY_INVALID", "QUERY_INVALID"),
            (429, "NOT_ADMITTED", "NOT_ADMITTED"), (504, "UNKNOWN", "UNKNOWN"),
            (409, "CANCELLED", "UNKNOWN"), (409, "QUERY_INVALID", "UNKNOWN"),
            (410, "RETIRED", "UNKNOWN"), (200, "DENIED", "UNKNOWN"),
        ]:
            response = b'{"code":"%s"}' % code.encode()
            self.reply(status, response)
            got = await self.client.query(R, WATCH, "fixture")
            self.assertEqual(got, sdk.Result(expected, response))
        for response in [
            raw(MAX64 + 1, b"\x01"), raw(0, b"\x01").replace(b'"0"', b'"00"'),
            raw(0, b"\x01") + b" ", raw(3, b"\x02"), raw(3, b"\x01" + record(task=2)),
            raw(0, b"\x01").replace(b'"01"', b'"010"'), raw(0, b"\x01").replace(b'"01"', b'"0F"'),
            b'{"cut":"1","ordinal":0,"result":"00123456789abcdef0"}', bytes(17 * 1024),
        ]:
            self.reply(200, response)
            self.assertEqual(await self.client.query(R, ROW, "fixture"), sdk.Result("UNKNOWN", response))
        self.reply(200, bytes(17 * 1024 + 1))
        self.assertEqual(await self.client.query(R, ROW, "fixture"), sdk.Result("UNKNOWN", b""))
        self.reply(200, bytes(16 * 1024 + 1))
        self.assertEqual(await self.client.lookup(JOURNAL, "fixture"), sdk.Result("UNKNOWN", b""))
        self.reply(409, b'{"code":"CURSOR_INVALID"}')
        self.assertEqual((await self.client.lookup(JOURNAL, "fixture")).code, "UNKNOWN")

    async def test_local_validation_precedes_transport_and_a_lost_read_is_not_retried(self):
        for request, value in [(R, b"\x04" + WATCH[1:]), ("01/2", ROW), (R, bytearray(ROW)),
                               (R, JOURNAL), (R, b"\x05" + WATCH[1:]), (None, ROW)]:
            with self.assertRaises(ValueError):
                await self.client.query(request, value, "fixture")
        self.open.assert_not_called()
        self.reply(200, raw(0, b"\x01"))
        self.reader.read.side_effect = [b'{"cut":', OSError()]
        self.assertEqual(await self.client.query(R, ROW, "fixture"), sdk.Result("UNKNOWN", b'{"cut":'))
        self.assertEqual(self.open.await_count, 1)
        self.assertEqual(self.writer.write.call_count, 1)
        self.assertEqual(self.writer.transport.abort.call_count, 1)
        self.assertEqual(self.client._slots, 1)
