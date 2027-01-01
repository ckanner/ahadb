"""Negative controls for the status-to-status observer, independent of live S3."""
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import auto


class ControlRelease(unittest.TestCase):
    def read(self, snapshots, times=(0, .1, .2)):
        service = SimpleNamespace(port=9, label="crash-restart",
                                  suite=SimpleNamespace(evidence=None),
                                  deployment=SimpleNamespace(observer="fixture-only"))
        channel = Mock()
        responses = []
        for status, active, released, acquired, valid in snapshots:
            lane = dict(lane="control", acquired=acquired, released=released, active=active)
            response = Mock(status=status)
            response.read.return_value = json.dumps(dict(version=1, valid=valid, lanes=[lane])).encode()
            responses.append(response)
        channel.getresponse.side_effect = responses
        with (patch.object(auto.http.client, "HTTPConnection", return_value=channel),
              patch.object(auto.NET, "record") as record,
              patch.object(auto.time, "monotonic", side_effect=times),
              patch.object(auto.time, "sleep")):
            auto.Service.released_control(service, 1)
        for call in channel.request.call_args_list:
            self.assertEqual(call.args, ("GET", "/diagnostics/lifecycle"))
        self.assertEqual(channel.close.call_count, len(snapshots))
        self.assertEqual(record.call_count, len(snapshots))

    def test_held_then_released_reads_metrics_only(self):
        self.read([(200, "1", "0", "1", True), (200, "0", "1", "1", True)])
        self.read([(200, "0", "1", "1", True)])

    def test_excess_missing_inconsistent_and_denied_are_failures(self):
        for sample in [
            (200, "0", "0", "0", True), (200, "0", "2", "2", True),
            (200, "1", "1", "1", True), (200, "0", "1", "1", False),
            (429, "0", "1", "1", True), (403, "0", "1", "1", True),
        ]:
            with self.subTest(sample=sample), self.assertRaises(AssertionError):
                self.read([sample])

    def test_never_returned_control_is_not_retried(self):
        with self.assertRaises(TimeoutError):
            self.read([(200, "1", "0", "1", True)], times=(0, .1, 3))


if __name__ == "__main__":
    unittest.main()
