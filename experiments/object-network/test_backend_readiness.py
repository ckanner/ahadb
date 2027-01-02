"""Controls for the private HTTP fixture. No cloud or native acceptance."""
import contextlib
import errno
from pathlib import Path
import socket
import tempfile
import unittest
from unittest.mock import Mock, patch

import run as support


class ListenerTests(unittest.TestCase):
    def test_range_is_read_from_the_current_namespace_and_rejects_bad_endpoints(self):
        with patch.object(support.sys, "platform", "linux"), patch.object(Path, "read_text") as read:
            for value in ["0 60000", "10 65536", "60000 10000", "80", "not numbers"]:
                read.return_value = value
                with self.assertRaises(ValueError):
                    support.automatic_range()
            read.return_value = "10000\t61000\n"
            self.assertEqual(support.automatic_range(), (10000, 61000))
        with patch.object(support.sys, "platform", "darwin"), patch.object(
            support.subprocess, "check_output", return_value="49152\n65535\n"
        ):
            self.assertEqual(support.automatic_range(), (49152, 65535))

    def test_distinct_listener_pairs_exclude_the_automatic_pool_and_are_released(self):
        low, high = support.automatic_range()
        ports = support.backend_ports()
        self.assertEqual(tuple(ports), ("master", "volume", "filer", "s3"))
        with contextlib.ExitStack() as stack:
            for pair in ports.values():
                self.assertEqual(len(pair), 2)
                for port in pair:
                    self.assertGreaterEqual(port, 1024)
                    self.assertFalse(low <= port <= high)
                    stack.enter_context(socket.socket()).bind(("127.0.0.1", port))

    def test_occupied_candidates_do_not_substitute_an_automatic_port(self):
        with patch.object(support, "automatic_range", return_value=(1024, 65528)):
            with self.assertRaisesRegex(RuntimeError, "no separate"):
                support.backend_ports()
        with patch.object(support, "automatic_range", return_value=(1024, 65527)), patch.object(
            support.socket, "socket"
        ) as sock:
            bind = sock.return_value.bind
            for code in (errno.EADDRINUSE, errno.EACCES):
                bind.side_effect = OSError(code, "occupied")
                with self.assertRaisesRegex(RuntimeError, "exhausted"):
                    support.backend_ports()
            self.assertEqual(bind.call_count, 16)
            self.assertEqual(sock.return_value.close.call_count, 16)
            bind.side_effect = OSError(errno.ENOMEM, "fatal")
            with self.assertRaisesRegex(OSError, "fatal"):
                support.backend_ports()


class StartupTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.log = Path(directory.name) / "s3.private.log"
        self.backend = b = support.Backend.__new__(support.Backend)
        b.binary = Path("fixture")
        b.directory = self.log.parent
        b.processes = []
        b.process_metadata = {}
        b.commands = [("s3", ["s3"])]

    def test_diagnostics_are_fixed_labels_and_confined_to_one_start(self):
        self.assertEqual(support.exit_kind(self.log, 0), "unavailable")
        data = b"ADDRESS ALREADY IN USE: do not publish this line\n"
        self.log.write_bytes(data)
        self.assertEqual(support.exit_kind(self.log, 0), "address_in_use")
        self.assertEqual(support.exit_kind(self.log, len(data)), "unclassified")
        self.log.write_bytes(data + b"x" * 65536 + b"no space left on device")
        self.assertEqual(support.exit_kind(self.log, 0), "no_space")

    def test_signed_ready_never_hides_a_child_exit_or_restarts_it(self):
        self.log.write_bytes(b"old boot: address already in use\n")
        with patch.object(support.subprocess, "Popen") as spawn:
            child = spawn.return_value
            child.pid = 1
            child.poll.side_effect = [None, 255]
            self.backend.signed = Mock(return_value=True)
            with self.assertRaisesRegex(AssertionError, "^backend exited before readiness role=s3 exit=255 cause=unclassified$"):
                self.backend.start()
            spawn.assert_called_once()
            self.assertEqual(self.backend.processes, [child])
            self.assertEqual(self.backend.signed.call_count, 2)

    def test_success_at_the_original_deadline_is_too_late(self):
        with patch.object(support.subprocess, "Popen") as spawn, patch.object(
            support.time, "monotonic", side_effect=[0.0, 39.9, 40.0]
        ):
            spawn.return_value.pid = 7
            spawn.return_value.poll.return_value = None
            self.backend.signed = Mock(return_value=True)
            with self.assertRaisesRegex(AssertionError, "readiness deadline"):
                self.backend.start()
            spawn.assert_called_once()
            self.assertEqual(self.backend.signed.call_count, 2)
