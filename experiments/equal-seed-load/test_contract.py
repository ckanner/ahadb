"""Synthetic parser/contract controls. These are never actual service evidence."""
import copy
import errno
import json
import os
from pathlib import Path
import sqlite3
import signal
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest import mock

import lifecycle
import observer
import oracle
import shared
import spec


class ProbeClock:
    def __init__(self):
        self.now = 1_000_000_000

    def read(self):
        self.now += 1000
        return self.now

    def sleep(self, seconds):
        self.now += round(seconds * 1_000_000_000)


def synthetic_snapshot(data=0, control=0, recovery=0):
    def distribution(count, complete=True):
        return {'completed': str(count if complete else 0), 'censored': '0',
                'not_reached': str(0 if complete else count), 'total_us': str(count * 5 if complete else 0),
                'buckets': [str(count if complete else 0)] + ['0'] * 18}
    lanes = []
    for name in spec.LANES:
        count = {'data': data, 'control': control, 'recovery': recovery}.get(name, 0)
        lanes.append({'lane': name, 'acquired': str(count), 'released': str(count), 'active': '0',
                      'intervals': [{'interval': interval, **distribution(count)} for interval in spec.INTERVALS]})
    return {'version': 1, 'valid': True, 'unit': 'microseconds',
            'histogram_upper_bounds_us': [str(value) for value in spec.BUCKETS_US], 'lanes': lanes,
            'groups': {**{name: '0' for name in ('attempts', 'active', 'selected', 'consumed',
                                               'declined', 'completed', 'incomplete')},
                       'duration': distribution(0), 'selected_sizes': ['0'] * 64, 'consumed_sizes': ['0'] * 64}}


class ContractTests(unittest.TestCase):
    def test_original_http_observation_and_loopback_disconnects(self):
        files = shared.fixture_files()
        for source in (shared.HERE / 'transport.mjs', shared.HERE / 'test_transport.mjs',
                       shared.ROOT / 'experiments/object-overload/arrival_clock.mjs',
                       shared.ROOT / 'experiments/object-service/client_transport.mjs'):
            self.assertIn(source, files)
        subprocess.run(['node', '--test', 'test_transport.mjs'], cwd=shared.HERE,
                       check=True, timeout=30)

    def test_transport_diagnostics_never_resolve_an_acquisition(self):
        for operation in ('execute', 'status'):
            planned = {'load-0': {'phase': 'load', 'operation': operation}}
            for stage in ('fetch', 'body', 'record', 'rebuild'):
                terminal = {'event': 'http_error', 'transport': {'stage': stage, 'sent': True,
                            'headers': True, 'body_complete': True, 'incomplete': False}}
                calls = {'load-0': {'reply': None, 'terminal': terminal, 'rejection': None}}
                with self.subTest(operation=operation, stage=stage):
                    with self.assertRaisesRegex(oracle.Rejected, 'cohort-acquire-unresolved'):
                        oracle.expected_cohort(planned, calls)

    def test_fixed_counts_and_original_profiles(self):
        plan = spec.matrix_plan()
        self.assertEqual((plan['measured_inserts'], plan['seed_inserts'], len(plan['cells'])), (5632, 2048, 8))
        self.assertEqual([row['group_commit'] for row in plan['cells']], [False, True, True, False] * 2)
        for rate, contract in spec.CONTRACTS.items():
            calls = spec.calls(contract)
            executes = [row for row in calls if row['operation'] == 'execute']
            self.assertEqual(len(executes), 257 + 32 * rate)
            self.assertEqual([int(row['request_id']) for row in executes], list(range(1, len(executes) + 1)))
            controls = [row for row in calls if row['operation'] == 'status' and row['phase'] == 'load']
            self.assertEqual([row['offset_ns'] for row in controls], [index * 4_000_000_000 for index in range(8)])
            self.assertEqual(contract.image_pages, 128)
        self.assertEqual(list(spec._original.CONTRACTS), ['short-v1', 'admission-curve-v1'])
        self.assertEqual(spec._original.ADMISSION['data_intake'], 80)
        self.assertEqual(4 * spec.CONTRACTS[32].retained_entries + 15, spec.BOUNDS['http_posts'])

    def test_no_unfrozen_rate_or_shared_diagnostic_credential_default(self):
        for value in (True, 4, 16, 32.0, '32'):
            with self.assertRaises(ValueError):
                spec.Contract(value)
        with self.assertRaises(ValueError):
            spec.configuration('x', 'y', 'z', 'a' * 64, False)

    def test_binary_result_geometry(self):
        import struct
        columns = (b'id', b'payload', b'witness')
        raw = b'SCAPRES1' + struct.pack('<II', 1, 3)
        raw += b''.join(struct.pack('<I', len(value)) + value for value in columns)
        raw += struct.pack('<I', 1)
        # Independent wire tags are taken from the protocol reader, not product
        # encoder logic; length arithmetic does not need to choose their values.
        row_size = (1 + 8) + (1 + 4 + 256) + (1 + 8)
        self.assertEqual(len(raw) + row_size + 16, 343)
        self.assertEqual(36 + 1280 * 343, 439076)
        self.assertEqual(64 + 1280 * row_size, 357184)


class LifecycleTests(unittest.TestCase):
    def reject(self, rule, value):
        with self.assertRaises(lifecycle.Invalid) as caught:
            lifecycle.parse(value)
        self.assertEqual(caught.exception.rule, rule)

    def test_positive_parse_and_delta(self):
        before = lifecycle.parse(synthetic_snapshot(256, 4))
        after = lifecycle.parse(synthetic_snapshot(640, 12))
        expected = dict.fromkeys(spec.LANES, 0)
        expected.update(data=384, control=8)
        delta = lifecycle.cohort(before, after, expected)
        self.assertEqual(delta['lanes']['data']['intervals']['body']['completed'], 384)
        self.assertEqual(delta['lanes']['control']['released'], 8)

    def test_strict_shapes_canonical_integers_and_bounds(self):
        for bad in ('00', '+1', '-1', '1.0', 1, True, str(1 << 64), '١'):
            with self.subTest(bad=bad):
                value = synthetic_snapshot()
                value['lanes'][0]['acquired'] = bad
                self.reject('lifecycle-integer', value)
        for key, value, rule in (
            ('valid', False, 'lifecycle-invalid'), ('version', True, 'lifecycle-version'),
            ('unit', 'nanoseconds', 'lifecycle-version'), ('lanes', [], 'lifecycle-lanes'),
            ('histogram_upper_bounds_us', ['1'], 'lifecycle-bounds')):
            changed = synthetic_snapshot()
            changed[key] = value
            self.reject(rule, changed)
        changed = synthetic_snapshot()
        changed['tenant'] = '7'
        self.reject('lifecycle-shape', changed)

    def test_conservation_and_duration(self):
        changed = synthetic_snapshot(1)
        changed['lanes'][0]['active'] = '1'
        self.reject('lifecycle-lane-conservation', changed)
        changed = synthetic_snapshot(1)
        changed['lanes'][0]['intervals'][0]['not_reached'] = '1'
        self.reject('lifecycle-interval-conservation', changed)
        changed = synthetic_snapshot(1)
        changed['lanes'][0]['intervals'][0]['buckets'][0] = '0'
        self.reject('lifecycle-histogram-denominator', changed)
        changed = synthetic_snapshot(1)
        changed['lanes'][0]['intervals'][0]['total_us'] = '101'
        self.reject('lifecycle-duration-range', changed)

    def test_group_completed_declined_and_incomplete(self):
        value = synthetic_snapshot()
        group = value['groups']
        group.update(attempts='3', selected='12', consumed='4', completed='1', declined='1', incomplete='1')
        group['selected_sizes'][3] = '3'
        group['consumed_sizes'][3] = '1'
        group['duration'].update(completed='2', censored='1', total_us='10')
        group['duration']['buckets'][0] = '2'
        self.assertEqual(lifecycle.parse(value)['groups']['consumed'], 4)
        changed = copy.deepcopy(value)
        changed['groups']['consumed_sizes'][3] = '2'
        self.reject('lifecycle-group-sizes', changed)
        changed = copy.deepcopy(value)
        changed['groups']['duration']['not_reached'] = '1'
        self.reject('lifecycle-group-duration', changed)

    def test_quiescence_and_regression(self):
        before = lifecycle.parse(synthetic_snapshot(1))
        after = lifecycle.parse(synthetic_snapshot(2))
        wrong = dict.fromkeys(spec.LANES, 0)
        with self.assertRaisesRegex(lifecycle.Invalid, 'lifecycle-cohort-denominator'):
            lifecycle.cohort(before, after, wrong)
        with self.assertRaisesRegex(lifecycle.Invalid, 'lifecycle-counter-regression'):
            lifecycle.cohort(after, before, wrong)
        active = synthetic_snapshot(2)
        active['lanes'][0].update(acquired='3', active='1')
        with self.assertRaisesRegex(lifecycle.Invalid, 'lifecycle-nonquiescent'):
            lifecycle.cohort(before, lifecycle.parse(active), wrong)

    def test_total_hold_and_missing_success_hook_cannot_hide_in_not_reached(self):
        before = lifecycle.parse(synthetic_snapshot())
        expected = dict.fromkeys(spec.LANES, 0)
        expected['data'] = 1
        for interval, rule in ((7, 'lifecycle-total-hold-complete'), (0, 'lifecycle-success-interval-complete')):
            changed = synthetic_snapshot(1)
            item = changed['lanes'][0]['intervals'][interval]
            item.update(completed='0', not_reached='1', total_us='0', buckets=['0'] * 19)
            after = lifecycle.parse(changed)
            with self.assertRaises((lifecycle.Invalid, oracle.Rejected)) as caught:
                delta = lifecycle.cohort(before, after, expected)
                oracle.complete_intervals(delta, {'load-0': {'phase': 'load', 'operation': 'execute'}},
                    {'load-0': {'finish': {'ok': True}, 'reply': {'ok': True}}})
            self.assertEqual(caught.exception.rule, rule)

    def test_absolute_seed_cohort_cannot_be_removed_from_both_snapshots(self):
        planned = {row['id']: row for row in spec.calls(spec.CONTRACTS[12])}
        calls = {key: {'finish': {'ok': True}, 'reply': {'ok': True}} for key in planned}
        valid = lifecycle.parse(synthetic_snapshot(258, 4, 1))
        self.assertEqual(oracle.seed_baseline(valid, planned, calls),
                         {'data': 258, 'control': 4, 'recovery': 1, 'catalogue': 0, 'restore': 0})
        before = lifecycle.parse(synthetic_snapshot(257, 4, 1))
        after = lifecycle.parse(synthetic_snapshot(257 + 384, 12, 1))
        expected = dict.fromkeys(spec.LANES, 0)
        expected.update(data=384, control=8)
        lifecycle.cohort(before, after, expected)
        with self.assertRaisesRegex(oracle.Rejected, 'lifecycle-seed-cohort-denominator'):
            oracle.seed_baseline(before, planned, calls)

    def test_every_diagnostic_poll_obeys_its_boundary_and_eight_get_budget(self):
        original = [{'boundary': 'baseline', 'request_ns': 10, 'response_ns': 11},
                    {'boundary': 'end', 'request_ns': 30, 'response_ns': 31}]
        oracle.diagnostic_windows(original, 9, 20, 29, 40)
        wrong = copy.deepcopy(original)
        wrong[0].update(request_ns=21, response_ns=22)
        with self.assertRaisesRegex(oracle.Rejected, 'diagnostic-poll-window'):
            oracle.diagnostic_windows(wrong, 9, 20, 29, 40)
        excessive = [dict(original[0])] * 9 + [original[1]]
        with self.assertRaisesRegex(oracle.Rejected, 'diagnostic-boundary-budget'):
            oracle.diagnostic_windows(excessive, 9, 20, 29, 40)


class GeometryAndEnvelopeTests(unittest.TestCase):
    def test_eight_cell_order_and_live_process_denominator(self):
        good = [(10 * index + 1, 10 * index + 2) for index in range(8)]
        oracle.validate_round_order(good)
        for bad in (good[:4], [good[3], *good[1:3], good[0], *good[4:]]):
            with self.assertRaisesRegex(oracle.Rejected, 'round-run-order'):
                oracle.validate_round_order(bad)
        starts = {7: {'monotonic_ns': 1}}
        ends = {7: {'monotonic_ns': 9}}
        sample = {'monotonic_ns': 2, 'locked_ns': 3, 'completed_ns': 7, 'processes': [
            {'role': 'observer', 'started_ns': 3, 'completed_ns': 4},
            {'role': 'backend', 'identity': {'pid': 7}, 'started_ns': 5, 'completed_ns': 6}]}
        oracle.process_presence(sample, starts, ends)
        for removed in (0, 1):
            changed = copy.deepcopy(sample)
            del changed['processes'][removed]
            with self.assertRaisesRegex(oracle.Rejected, 'resource-live-process-denominator'):
                oracle.process_presence(changed, starts, ends)
        rows = [{'event': event, 'identity': {'pid': pid}} for pid in range(9)
                for event in ('envelope_process_started', 'envelope_process_reaped')]
        oracle.owned_inventory(rows)
        with self.assertRaisesRegex(oracle.Rejected, 'resource-process-denominator'):
            oracle.owned_inventory([*rows, rows[0]])
        changed = copy.deepcopy(rows)
        changed[2]['identity']['pid'] = 0
        with self.assertRaisesRegex(oracle.Rejected, 'resource-process-denominator'):
            oracle.owned_inventory(changed)

    def test_backend_order_uses_spawn_to_reap_not_readiness(self):
        with tempfile.TemporaryDirectory(prefix='equal-seed-unit-') as directory:
            root = Path(directory)
            for index, cell in enumerate(spec.cells()):
                path = root / cell['name']
                path.mkdir()
                events = []
                for process in range(4):
                    events += [
                        {'event': 'envelope_process_started', 'role': 'backend',
                         'spawn_requested_ns': index * 100 + process + 1},
                        {'event': 'envelope_process_reaped', 'role': 'backend',
                         'monotonic_ns': index * 100 + 90 + process}]
                events += [{'event': 'backend_started', 'monotonic_ns': index * 100 + 10},
                           {'event': 'backend_stopped', 'monotonic_ns': index * 100 + 95}]
                (path / 'events.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in events))
            oracle.validate_round_order(oracle.round_boundaries(root))
            path = root / spec.cells()[1]['name'] / 'events.jsonl'
            rows = [json.loads(line) for line in path.read_text().splitlines()]
            rows[0]['spawn_requested_ns'] = 50
            path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
            with self.assertRaisesRegex(oracle.Rejected, 'round-run-order'):
                oracle.validate_round_order(oracle.round_boundaries(root))

    def test_exit_race_requires_same_owned_identity_and_zombie(self):
        descriptor = os.open('/proc/self', os.O_RDONLY | os.O_DIRECTORY)
        try:
            stat = observer.resources.read_at(descriptor, 'stat')
            identity = observer.resources.stat_identity(stat)
        finally:
            os.close(descriptor)
        tail = stat.rfind(')') + 2
        zombie = stat[:tail] + 'Z' + stat[tail + 1:]
        incomplete_status = 'Pid: ' + str(identity['proc_pid']) + '\n'
        clock = ProbeClock()
        with mock.patch.object(observer.resources, 'read_at', side_effect=[stat, incomplete_status, zombie]), \
             mock.patch.object(observer.time, 'monotonic_ns', side_effect=clock.read), \
             mock.patch.object(observer.time, 'sleep', side_effect=clock.sleep):
            row = observer.process_sample(-1, identity)
        self.assertEqual(row['state'], 'Z')
        self.assertTrue(row['exit_raced'])
        self.assertNotIn('metrics', row)
        oracle.exit_probe(row)
        clock = ProbeClock()
        with mock.patch.object(observer.resources, 'read_at', side_effect=[stat, incomplete_status, *([stat] * 8)]), \
             mock.patch.object(observer.time, 'monotonic_ns', side_effect=clock.read), \
             mock.patch.object(observer.time, 'sleep', side_effect=clock.sleep):
            with self.assertRaises(observer.ExitProbeFailure):
                observer.process_sample(-1, identity)

    def test_independent_sqlite_geometry_rejects_extra_table_and_freelist(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'unit.sqlite'
            connection = sqlite3.connect(path)
            connection.execute(spec.DDL)
            connection.execute('INSERT INTO paired VALUES(?,?,?)', (0, spec.payload(0), 3))
            connection.commit()
            image = path.read_bytes()
            result = oracle.sqlite_geometry(image, [[0, spec.payload(0), 3]])
            self.assertEqual(result['rows'], 1)
            connection.execute('CREATE TABLE other(v)')
            connection.commit()
            with self.assertRaisesRegex(oracle.Rejected, 'fixed-image-schema'):
                oracle.sqlite_geometry(path.read_bytes(), [[0, spec.payload(0), 3]])
            connection.close()
            changed = bytearray(image)
            changed[36:40] = (1).to_bytes(4, 'big')
            with self.assertRaisesRegex(oracle.Rejected, 'image-freelist'):
                oracle.sqlite_geometry(bytes(changed), [[0, spec.payload(0), 3]])

    def test_current_owned_proc_read_and_aggregate_backend_ceiling(self):
        descriptor = os.open('/proc/self', os.O_RDONLY | os.O_DIRECTORY)
        try:
            identity = observer.resources.stat_identity(observer.resources.read_at(descriptor, 'stat'))
            value = observer.process_sample(descriptor, identity)
            self.assertEqual(oracle.process_fields(value['status_raw']), value['metrics'])
            observer.accept_processes([{**value, 'role': 'observer'}])
        finally:
            os.close(descriptor)
        example = {'role': 'backend', 'metrics': {'VmRSS': spec.GIB + 1}, 'fd_names': ['1'], 'task_names': ['1']}
        with self.assertRaisesRegex(ValueError, 'backend'):
            observer.accept_processes([example, example])

    def test_filesystem_sealed_prefix_and_symlink(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'one').write_bytes(b'original')
            (root / 'cell').mkdir()
            (root / 'cell' / 'two').write_bytes(b'active')
            whole = observer.tree(root)
            first, second = observer.entry_tree(root / 'one'), observer.entry_tree(root / 'cell')
            self.assertEqual(whole['allocated_bytes'], first['allocated_bytes'] + second['allocated_bytes'])
            self.assertEqual(whole['inodes'], first['inodes'] + second['inodes'])
            (root / 'bad').symlink_to(root / 'one')
            with self.assertRaisesRegex(ValueError, 'symlink'):
                observer.tree(root)

    def test_original_failure_and_primary_ack_gate(self):
        planned = {'load-0': {'phase': 'load', 'operation': 'execute'},
                   'load-control-0': {'phase': 'load', 'operation': 'status'}}
        calls = {'load-0': {'reply': {'ok': False}, 'rejection': {'reason': 'intake_data_requests_tenant'}},
                 'load-control-0': {'reply': {'ok': True}, 'rejection': None}}
        self.assertEqual(oracle.expected_cohort(planned, calls),
                         {'data': 0, 'control': 1, 'recovery': 0, 'catalogue': 0, 'restore': 0})
        calls['load-0']['reply'] = None
        with self.assertRaisesRegex(oracle.Rejected, 'cohort-acquire-unresolved'):
            oracle.expected_cohort(planned, calls)


class ObserverRaceTests(unittest.TestCase):
    def test_enumerated_child_directory_disappearance_is_a_counted_race(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            child = root / 'temporary-lock'
            child.mkdir()
            (root / 'retained').write_bytes(b'original')
            original_scandir = os.scandir
            def disappear(path):
                if Path(path) == child:
                    child.rmdir()
                return original_scandir(path)
            with mock.patch.object(observer.os, 'scandir', side_effect=disappear):
                observed = observer.tree(root)
            self.assertEqual(observed['races'], 1)
            self.assertEqual(observed['files'], 1)
            self.assertEqual(observed['file_bytes'], len(b'original'))
            # The directory already observed remains charged to this sample.
            self.assertEqual(observed['inodes'], 2)

    def test_missing_root_is_never_an_empty_successful_observation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'owned'
            with self.assertRaises(FileNotFoundError):
                observer.tree(root)
            root.mkdir()
            child = root / 'temporary'
            child.mkdir()
            original_scandir = os.scandir
            def remove_root(path):
                if Path(path) == child:
                    child.rmdir()
                    root.rmdir()
                return original_scandir(path)
            with mock.patch.object(observer.os, 'scandir', side_effect=remove_root):
                with self.assertRaises(FileNotFoundError) as caught:
                    observer.tree(root)
            self.assertEqual(caught.exception.filename, str(root))

    def test_replaced_root_and_other_io_errors_still_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'owned'
            root.mkdir()
            child = root / 'temporary'
            child.mkdir()
            original_scandir = os.scandir
            for failure in (PermissionError(errno.EACCES, 'denied', str(child)),
                            OSError(errno.EIO, 'I/O failure', str(child))):
                def fail_child(path):
                    if Path(path) == child:
                        raise failure
                    return original_scandir(path)
                with self.subTest(error=type(failure).__name__):
                    with mock.patch.object(observer.os, 'scandir', side_effect=fail_child):
                        with self.assertRaises(type(failure)) as caught:
                            observer.tree(root)
                    self.assertIs(caught.exception, failure)
            def replace_root(path):
                if Path(path) == child:
                    root.rename(root.with_name('original-owned'))
                    root.mkdir()
                return original_scandir(path)
            with mock.patch.object(observer.os, 'scandir', side_effect=replace_root):
                with self.assertRaisesRegex(ValueError, 'root was replaced'):
                    observer.tree(root)

    def test_root_disappearance_after_opening_scan_still_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'owned'
            root.mkdir()
            original_scandir = os.scandir
            def disappear(path):
                entries = original_scandir(path)
                root.rmdir()
                return entries
            with mock.patch.object(observer.os, 'scandir', side_effect=disappear):
                with self.assertRaises(FileNotFoundError):
                    observer.tree(root)

    def test_missing_proc_directory_requires_same_owned_identity_and_zombie(self):
        descriptor = os.open('/proc/self', os.O_RDONLY | os.O_DIRECTORY)
        try:
            original_stat = observer.resources.read_at(descriptor, 'stat')
            status = observer.resources.read_at(descriptor, 'status')
            identity = observer.resources.stat_identity(original_stat)
        finally:
            os.close(descriptor)
        offset = original_stat.rfind(')') + 2
        zombie = original_stat[:offset] + 'Z' + original_stat[offset + 1:]
        for final_stat in (original_stat, zombie):
            with self.subTest(zombie=final_stat == zombie):
                clock = ProbeClock()
                reads = [original_stat, status, *([final_stat] * (1 if final_stat == zombie else 8))]
                with mock.patch.object(observer.resources, 'read_at', side_effect=reads), \
                     mock.patch.object(observer.time, 'monotonic_ns', side_effect=clock.read), \
                     mock.patch.object(observer.time, 'sleep', side_effect=clock.sleep):
                    with mock.patch.object(observer.resources, 'names_at',
                                           side_effect=FileNotFoundError(errno.ENOENT, 'missing', 'fd')):
                        if final_stat == zombie:
                            row = observer.process_sample(-1, identity)
                            self.assertTrue(row['exit_raced'])
                            self.assertNotIn('metrics', row)
                            oracle.exit_probe(row)
                        else:
                            with self.assertRaises(observer.ExitProbeFailure):
                                observer.process_sample(-1, identity)

    def test_failure_provenance_has_path_context_and_actual_stack(self):
        def owned_scan_failure():
            raise FileNotFoundError(errno.ENOENT, 'missing original', '/owned/temporary')
        try:
            owned_scan_failure()
        except FileNotFoundError as error:
            result = observer.error_evidence(error, {'operation': 'filesystem_aggregate',
                'root': '/owned', 'phase': 'seed_rows', 'sample': 545, 'unrecorded': 'private-value'})
        self.assertEqual(result['error_type'], 'FileNotFoundError')
        self.assertEqual((result['errno'], result['filename']), (errno.ENOENT, '/owned/temporary'))
        self.assertEqual(result['context']['sample'], 545)
        self.assertNotIn('unrecorded', result['context'])
        self.assertIn('owned_scan_failure', result['traceback'])
        self.assertIn('/owned/temporary', result['traceback'])
        self.assertFalse(result['truncated'])

    def test_failure_provenance_is_bounded_after_json_escaping(self):
        large = ('\x00\n\t' + '\U0001f600') * 10000
        def deep_failure(depth):
            if depth:
                return deep_failure(depth - 1)
            raise FileNotFoundError(errno.ENOENT, large, large)
        try:
            deep_failure(20)
        except FileNotFoundError as error:
            result = observer.error_evidence(error, {
                **dict.fromkeys(('operation', 'role', 'root', 'path', 'phase'), large),
                'sample': (1 << 64) - 1, 'pid': (1 << 64) - 1, 'proc_pid': 1 << 1000})
        self.assertLessEqual(len(observer.encoded(result)), 16384)
        self.assertTrue(result['truncated'])
        self.assertEqual(result['traceback_frame_limit_per_exception'], 12)
        self.assertNotIn('proc_pid', result['context'])
        self.assertEqual(result['errno'], errno.ENOENT)

    def test_monitor_failure_stops_and_retains_bounded_provenance(self):
        for recording_error in (None, PermissionError(errno.EACCES, 'cannot record event')):
            with self.subTest(recording_error=recording_error is not None):
                monitor = observer.Monitor.__new__(observer.Monitor)
                monitor.stop = mock.Mock()
                monitor.stop.is_set.return_value = False
                monitor.errors, monitor.count = [], 544
                monitor.sampling_context = {'operation': 'filesystem_aggregate', 'root': '/owned'}
                monitor.phase = lambda: 'seed_rows'
                monitor.sample = mock.Mock(side_effect=FileNotFoundError(errno.ENOENT, 'missing', '/owned'))
                monitor.events = mock.Mock()
                monitor.events.emit.side_effect = recording_error
                monitor.run()
                monitor.sample.assert_called_once()
                self.assertEqual(len(monitor.errors), 1 if recording_error is None else 2)
                failure = monitor.errors[0]
                self.assertEqual(failure['context']['sample'], 545)
                self.assertIn('traceback', failure)
                self.assertLessEqual(len(observer.encoded(failure)), 16384)
                monitor.events.emit.assert_called_once_with('monitor_failed', failure=failure)
                if recording_error is not None:
                    self.assertEqual(monitor.errors[1]['context']['operation'], 'monitor_failure_record')
                with self.assertRaisesRegex(RuntimeError, 'monitor_errors'):
                    monitor.check()


class ExitProbeTests(unittest.TestCase):
    def setUp(self):
        descriptor = os.open('/proc/self', os.O_RDONLY | os.O_DIRECTORY)
        try:
            self.stat = observer.resources.read_at(descriptor, 'stat')
            self.status = observer.resources.read_at(descriptor, 'status')
        finally:
            os.close(descriptor)
        self.identity = observer.resources.stat_identity(self.stat)
        offset = self.stat.rfind(')') + 2
        self.zombie = self.stat[:offset] + 'Z' + self.stat[offset + 1:]
        self.missing = '\n'.join(line for line in self.status.splitlines()
                                 if not line.startswith(('VmRSS:', 'VmHWM:'))) + '\n'

    def collect(self, reads, status=None, clock=None):
        clock = clock or ProbeClock()
        with mock.patch.object(observer.resources, 'read_at',
                               side_effect=[self.stat, self.missing if status is None else status, *reads]), \
             mock.patch.object(observer.time, 'monotonic_ns', side_effect=clock.read), \
             mock.patch.object(observer.time, 'sleep', side_effect=clock.sleep):
            return observer.process_sample(-1, self.identity)

    def reject(self, rule, value):
        with self.assertRaises(oracle.Rejected) as caught:
            oracle.exit_probe(value)
        self.assertEqual(caught.exception.rule, rule)

    def test_missing_or_zero_fields_need_a_bounded_positive_zombie(self):
        zero = '\n'.join('VmRSS:\t0 kB' if line.startswith('VmRSS:') else line
                         for line in self.status.splitlines()) + '\n'
        for status in (self.missing, zero):
            with self.subTest(missing=status == self.missing):
                observed = self.collect([self.stat, self.stat, self.zombie], status=status)
                oracle.exit_probe(observed)
                self.assertEqual(len(observed['exit_probe']['reads']), 3)
                self.assertEqual(observed['exit_probe']['failed_status_raw'], status)
                self.assertLessEqual(observed['completed_ns'] - observed['started_ns'], 10_000_000)
                self.assertNotIn('metrics', observed)

    def test_eight_live_reads_fail_and_preserve_the_original_observations(self):
        with self.assertRaisesRegex(observer.ExitProbeFailure, 'read limit') as caught:
            self.collect([self.stat] * 8)
        original = caught.exception.sample
        self.assertEqual(original['initial_stat_raw'], self.stat)
        self.assertEqual(original['exit_probe']['failed_status_raw'], self.missing)
        self.assertEqual([row['stat_raw'] for row in original['exit_probe']['reads']], [self.stat] * 8)
        self.assertNotIn('metrics', original)
        self.assertNotIn('exit_raced', original)

    def test_late_zombie_does_not_satisfy_the_ten_ms_window(self):
        # Deadline expiry before the read, after it, or after identity parsing
        # cannot turn a late Z observation into a timely successful sample.
        for delayed_call in (3, 4, 5):
            with self.subTest(delayed_call=delayed_call):
                clock = ProbeClock()
                original_read = clock.read
                calls = 0
                def late_read():
                    nonlocal calls
                    calls += 1
                    if calls == delayed_call:
                        clock.now += 10_000_000
                    return original_read()
                clock.read = late_read
                with self.assertRaisesRegex(observer.ExitProbeFailure, 'deadline') as caught:
                    self.collect([self.zombie], clock=clock)
                reads = caught.exception.sample['exit_probe']['reads']
                self.assertEqual(len(reads), 0 if delayed_call == 3 else 1)
                if reads:
                    self.assertEqual(reads[0]['stat_raw'], self.zombie)

    def test_changed_identity_or_failed_confirmation_read_cannot_pass(self):
        changed = str(self.identity['proc_pid'] + 1) + self.zombie[self.zombie.index(' ('):]
        with self.assertRaisesRegex(observer.ExitProbeFailure, 'identity changed') as caught:
            self.collect([changed])
        self.assertEqual(caught.exception.sample['exit_probe']['reads'][0]['stat_raw'], changed)
        failure = FileNotFoundError(errno.ENOENT, 'missing original', 'stat')
        with self.assertRaisesRegex(observer.ExitProbeFailure, 'read failed') as caught:
            self.collect([failure])
        read = caught.exception.sample['exit_probe']['reads'][0]
        self.assertIsNone(read['stat_raw'])
        self.assertEqual(read['read_error']['errno'], errno.ENOENT)

    def test_unrelated_io_and_malformed_status_are_not_exit_evidence(self):
        with self.assertRaises(PermissionError):
            self.collect([], status=PermissionError(errno.EACCES, 'denied', 'status'))
        malformed = self.missing + 'VmRSS:\t12 GB\n'
        with self.assertRaisesRegex(ValueError, 'units changed'):
            self.collect([], status=malformed)
        observed = self.collect([self.zombie], status=FileNotFoundError(errno.ENOENT, 'missing', 'status'))
        oracle.exit_probe(observed)
        self.assertIsNone(observed['exit_probe']['failed_status_raw'])

    def test_independent_oracle_rejects_invalid_exit_proofs(self):
        original = self.collect([self.stat, self.zombie])
        mutations = []
        changed = copy.deepcopy(original)
        changed['exit_probe']['reads'] *= 5
        mutations.append(('resource-exit-probe-denominator', changed))
        changed = copy.deepcopy(original)
        changed['exit_probe']['reads'] = []
        mutations.append(('resource-exit-probe-denominator', changed))
        changed = copy.deepcopy(original)
        changed['exit_probe']['deadline_ns'] += 1
        mutations.append(('resource-exit-probe-clock', changed))
        changed = copy.deepcopy(original)
        changed['exit_probe']['reads'][1]['started_ns'] = changed['exit_probe']['reads'][0]['completed_ns']
        mutations.append(('resource-exit-probe-clock', changed))
        changed = copy.deepcopy(original)
        changed['exit_probe']['reads'][-1]['stat_raw'] = self.stat
        mutations.append(('resource-exit-probe-terminal', changed))
        changed = copy.deepcopy(original)
        changed['exit_probe']['reads'][0]['stat_raw'] = self.zombie
        mutations.append(('resource-exit-probe-terminal', changed))
        changed = copy.deepcopy(original)
        changed['exit_probe']['reads'][0]['stat_raw'] = str(self.identity['proc_pid'] + 1) + self.stat[self.stat.index(' ('):]
        mutations.append(('resource-exit-probe-identity', changed))
        changed = copy.deepcopy(original)
        del changed['exit_probe']['failed_status_raw']
        mutations.append(('resource-exit-probe-shape', changed))
        changed = copy.deepcopy(original)
        changed['exit_probe']['failed_status_raw'] = self.status
        mutations.append(('resource-exit-probe-status', changed))
        changed = copy.deepcopy(original)
        changed['metrics'] = {'VmRSS': 0}
        mutations.append(('resource-exit-race-proof', changed))
        for rule, changed in mutations:
            with self.subTest(rule=rule):
                self.reject(rule, changed)

    def test_failed_probe_is_retained_in_its_own_bounded_event(self):
        try:
            self.collect([self.stat] * 8)
        except observer.ExitProbeFailure as error:
            failure = error
        monitor = observer.Monitor.__new__(observer.Monitor)
        monitor.stop = mock.Mock()
        monitor.stop.is_set.return_value = False
        monitor.errors, monitor.count = [], 2066
        monitor.sampling_context = {'operation': 'owned_process_sample', 'role': 'service'}
        monitor.phase = lambda: 'verify'
        monitor.sample = mock.Mock(side_effect=failure)
        monitor.events = mock.Mock()
        monitor.run()
        rows = monitor.events.emit.call_args_list
        self.assertEqual([row.args[0] for row in rows], ['owned_exit_probe_failed', 'monitor_failed'])
        self.assertEqual(rows[0].kwargs['process'], failure.sample)
        self.assertEqual(rows[0].kwargs['context']['sample'], 2067)
        self.assertLess(len(observer.encoded(rows[0].kwargs)), 1024 * 1024)
        self.assertLess(len(observer.encoded(monitor.errors[0])), 16384)
        with self.assertRaisesRegex(RuntimeError, 'monitor_errors'):
            monitor.check()


class ControlledShutdownTests(unittest.TestCase):
    """Real sample ledger/locks/cleanup code with synthetic child descriptors."""

    def setUp(self):
        import run
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        m = self.monitor = observer.Monitor.__new__(observer.Monitor)
        m.directory = m.evidence = m.private = Path(folder.name)
        m.sealed, m.sealed_digest = {}, 'fixture'
        m.phase = lambda: 'verify'
        m.count = m.bytes = 0
        m.errors, m.owned, m.previous = [], {}, None
        m.lock, m.stop = threading.RLock(), threading.Event()
        m.thread = threading.Thread(target=m.stop.wait, args=(5,))
        m.start()
        self.addCleanup(m.thread.join, 5)
        self.addCleanup(m.stop.set)
        self.clock = ProbeClock()
        self.enterContext(mock.patch.object(observer.time, 'monotonic_ns', self.clock.read))
        m.events = run.EventTrace(m.directory / 'events.jsonl')
        m.events.emit('proxy_stopped')
        m.events.emit('backend_final_allocation')
        m.observer = {'role': 'observer', 'identity': {}, 'proc': None}
        b = self.backend = run.Backend.__new__(run.Backend)
        b.commands = [(role, []) for role in ('master', 'volume', 'filer', 's3')]
        b.processes = [SimpleNamespace(pid=i, returncode=None) for i in range(101, 105)]
        b.process_metadata = {p.pid: {'pid': p.pid, 'proc_pid': p.pid} for p in b.processes}
        self.original = b.identities()
        for process in b.processes:
            m.owned[process.pid] = dict(identity=b.process_metadata[process.pid], role='backend',
                                        proc=os.open(os.devnull, os.O_RDONLY))
        self.addCleanup(lambda: [os.close(item['proc']) for item in m.owned.values()])
        self.enterContext(mock.patch.object(observer, 'check_filesystem', return_value={}))
        self.sample = self.enterContext(mock.patch.object(observer, 'process_sample', side_effect=self.live))
        self.signal = self.enterContext(mock.patch.object(run.resources, 'signal_owned', return_value=True))
        usage = SimpleNamespace(ru_maxrss=42, ru_utime=.01, ru_stime=.01)
        self.enterContext(mock.patch.object(os, 'wait4', side_effect=lambda pid, _: (pid, 9, usage)))

    def live(self, _, identity):
        return dict(identity=identity, state='R', metrics={'VmRSS': 1024}, fd_names=['1'], task_names=['1'])

    def stop(self):
        m = self.monitor
        self.assertTrue(m.stop.is_set())
        self.assertFalse(m.thread.is_alive())
        # A different thread must not be able to enter the lock during the batch.
        acquired = []
        def check_lock():
            acquired.append(m.lock.acquire(blocking=False))
            if acquired[-1]:
                m.lock.release()
        other = threading.Thread(target=check_lock)
        other.start()
        other.join(timeout=1)
        self.assertEqual(acquired, [False])
        return self.backend.stop_owned(SimpleNamespace(monitor=m))

    def complete(self):
        m = self.monitor
        result = m.retire_backend(self.stop)
        m.events.emit('backend_stopped', processes=result)
        self.assertEqual(self.signal.call_count, 4)
        self.assertEqual(m.owned, {})
        events, samples = [oracle.base.rows(m.directory / name) for name in ('events.jsonl', 'envelope.jsonl')]
        return events, samples

    def test_last_live_tick_and_all_wait4_receipts_are_required(self):
        events, samples = self.complete()
        oracle.backend_shutdown(events, samples, self.original)
        self.assertEqual(self.sample.call_count, 5)
        self.assertEqual(self.monitor.bytes, (self.monitor.directory / 'envelope.jsonl').stat().st_size)
        for index, changes, rule in [
            (2, {'version': 0}, 'version'), (2, {'budget_ns': 1_000_000_001}, 'version'),
            (3, {'sample': 2}, 'sample'), (3, {'pids': [101] * 4}, 'targets'),
            (3, {'monotonic_ns': samples[0]['completed_ns']}, 'clock'),
            (4, {'identity': events[5]['identity']}, 'identity'), (4, {'status': 0}, 'wait4'),
            (4, {'usage': {**events[4]['usage'], 'maxrss_bytes': 0}}, 'wait4'),
        ]:
            changed = copy.deepcopy(events)
            changed[index].update(changes)
            with self.assertRaisesRegex(oracle.Rejected, 'backend-shutdown-' + rule):
                oracle.backend_shutdown(changed, samples, self.original)
        with self.assertRaisesRegex(oracle.Rejected, 'backend-shutdown-markers'):
            oracle.backend_shutdown(events[:2] + events[3:], samples, self.original)
        changed = copy.deepcopy(events)
        changed[-2]['monotonic_ns'] = events[2]['monotonic_ns'] + 1_000_000_001
        changed[-1]['monotonic_ns'] = changed[-2]['monotonic_ns'] + 1
        with self.assertRaisesRegex(oracle.Rejected, 'backend-shutdown-clock'):
            oracle.backend_shutdown(changed, samples, self.original)
        events[-1]['processes'][0]['signal_sent'] = False
        with self.assertRaisesRegex(oracle.Rejected, 'backend-shutdown-receipt'):
            oracle.backend_shutdown(events, samples, self.original)
        samples[-1]['processes'][1].pop('metrics')
        with self.assertRaisesRegex(oracle.Rejected, 'backend-shutdown-live'):
            oracle.backend_shutdown(events, samples, self.original)

    def test_in_flight_tick_precedes_the_final_live_sample(self):
        m = self.monitor
        m.stop.set()
        m.thread.join(timeout=1)
        m.stop.clear()
        started = threading.Event()
        def pending(proc, identity):
            if threading.current_thread() is m.thread:
                started.set()
                if not m.stop.wait(timeout=2):
                    raise RuntimeError('shutdown did not reach the in-flight tick')
            return self.live(proc, identity)
        self.sample.side_effect = pending
        m.thread = threading.Thread(target=m.run)
        m.start()
        self.assertTrue(started.wait(timeout=1))
        events, samples = self.complete()
        oracle.backend_shutdown(events, samples, self.original)
        first, final = samples
        self.assertLess(first['completed_ns'], events[2]['monotonic_ns'])
        self.assertEqual(final['interval_ns'], final['monotonic_ns'] - first['monotonic_ns'])
        self.assertGreater(final['interval_ns'], 0)

    def test_already_exited_backend_cannot_prove_live_shutdown(self):
        def exited(proc, identity):
            if identity.get('pid') == 103:
                return dict(identity=identity, state='Z')
            return self.live(proc, identity)
        self.sample.side_effect = exited
        with self.assertRaisesRegex(ValueError, 'backend not live'):
            self.complete()
        self.assertFalse(self.monitor.owned)

    def test_failed_signal_is_not_a_controlled_exit(self):
        self.signal.side_effect = [True, False, True, True]
        with self.assertRaisesRegex(RuntimeError, 'backend_premature_exit'):
            self.complete()
        self.assertFalse(self.monitor.owned)

    def test_late_retirement_fails_after_reaping(self):
        def delayed():
            self.clock.sleep(1)
            return self.stop()
        with self.assertRaisesRegex(TimeoutError, 'backend shutdown evidence deadline'):
            self.monitor.retire_backend(delayed)
        self.assertFalse(self.monitor.owned)

    def test_original_failure_is_not_repaired_by_reaping(self):
        self.monitor.errors.append('existing failure')
        with self.assertRaisesRegex(RuntimeError, 'existing failure'):
            self.complete()
        self.sample.assert_not_called()
        self.assertFalse(self.monitor.owned)

    def test_exit_probe_failure_retained_before_cleanup(self):
        self.sample.side_effect = observer.ExitProbeFailure('owned exit confirmation deadline', {'state': 'R'})
        with self.assertRaises(observer.ExitProbeFailure):
            self.complete()
        self.assertFalse(self.monitor.owned)
        rows = oracle.base.rows(self.monitor.events.path)
        self.assertEqual([r['event'] for r in rows[3:5]], ['owned_exit_probe_failed', 'monitor_failed'])
        self.assertEqual(rows[3]['process'], {'state': 'R'})

    def test_terminal_sample_uses_the_same_byte_ceiling(self):
        self.monitor.bytes = spec.BOUNDS['sample_bytes']
        with self.assertRaisesRegex(ValueError, 'aggregate resource sample budget'):
            self.complete()
        self.assertFalse(self.monitor.owned)
        self.assertFalse((self.monitor.directory / 'envelope.jsonl').exists())


class NodeShutdownTests(unittest.TestCase):
    """Exercise the actual wait/observer/oracle contract with bounded fixtures."""

    def setUp(self):
        import run
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        m = self.m = observer.Monitor.__new__(observer.Monitor)
        m.directory = m.evidence = m.private = Path(folder.name)
        m.sealed, m.sealed_digest = {}, 'sealed'
        m.phase = lambda: 'seed'
        m.count = m.bytes = 0
        m.errors, m.owned, m.previous = [], {}, None
        m.lock = threading.RLock()
        m.events = run.EventTrace(m.directory / 'events.jsonl')
        m.observer = {'role': 'observer', 'identity': {}, 'proc': None}
        self.process = SimpleNamespace(pid=135, returncode=None)
        self.identity = {'pid': 135, 'proc_pid': 135}
        self.enterContext(mock.patch.object(observer, 'check_filesystem', return_value={}))
        self.addCleanup(lambda: [os.close(item['proc']) for item in m.owned.values()])
        self.logs = m.directory / 'seed.stdout'

    def setup_synthetic(self):
        self.clock = ProbeClock()
        self.enterContext(mock.patch.object(observer.time, 'monotonic_ns', self.clock.read))
        self.enterContext(mock.patch.object(observer.time, 'monotonic', lambda: self.clock.read() / 1e9))
        self.report = SimpleNamespace(si_pid=135, si_status=signal.SIGSTOP, si_code=os.CLD_STOPPED)
        self.waitid = self.enterContext(mock.patch.object(os, 'waitid', return_value=self.report))
        self.proc = self.enterContext(mock.patch.object(observer, 'process_sample',
            side_effect=lambda fd, ident: dict(identity=ident, state='T' if ident else 'R',
                metrics={'VmRSS': 1024}, fd_names=['1'], task_names=['1'])))
        self.resume = self.enterContext(mock.patch.object(observer.resources, 'signal_owned', return_value=True))
        usage = SimpleNamespace(ru_maxrss=42, ru_utime=.01, ru_stime=.01)
        self.wait4 = self.enterContext(mock.patch.object(os, 'wait4', return_value=(135, 0, usage)))
        self.m.owned[135] = dict(identity=self.identity, role='node', process=self.process,
                                 proc=os.open(os.devnull, os.O_RDONLY))
        self.m.events.emit('node_started', phase='seed', identity=self.identity)
        self.sdk = [dict(event='phase_finished', phase='seed', pid=135, monotonic_ns=self.clock.read())]
        self.marker = dict(phase='seed', pid=135, code=0, monotonic_ns=str(self.clock.read()))
        self.logs.write_bytes(b'AHADB_NODE_STOP ' + observer.encoded(self.marker))

    def complete(self):
        status, usage = self.m.wait_node(self.process, 'seed', observer.time.monotonic() + 10)
        self.m.events.emit('node_stopped', phase='seed', identity=self.identity, status=status, usage=usage)
        events, samples = [oracle.base.rows(self.m.directory / name)
                           for name in ('events.jsonl', 'envelope.jsonl')]
        oracle.node_shutdown(self.m.directory, events, samples, self.sdk, ['seed'])
        return events, samples

    def test_observe_stopped_node_and_check_each_binding(self):
        self.setup_synthetic()
        self.waitid.side_effect = [None, self.report]
        events, samples = self.complete()
        self.assertEqual(self.m.owned, {})
        self.assertEqual(len(samples), 1)
        self.wait4.assert_called_once_with(135, os.WNOHANG)
        self.resume.assert_called_once_with(self.process, signal.SIGCONT)
        for i, patch, reason in [
            (1, {'phase': 'load'}, 'denominator'), (1, {'version': 2}, 'policy'),
            (1, {'identity': {}}, 'identity'), (1, {'signal': signal.SIGINT}, 'policy'),
            (1, {'sample': 2}, 'sample'), (1, {'budget_ns': 2_000_000_000}, 'policy'),
            (2, {'marker': {}}, 'marker-binding'), (2, {'signal': signal.SIGSTOP}, 'policy'),
            (2, {'sequence': 0}, 'clock'), (3, {'status': 1}, 'wait4'),
            (4, {'usage': {}}, 'wait4'), (4, {'monotonic_ns': 1}, 'clock'),
        ]:
            changed = copy.deepcopy(events)
            changed[i].update(patch)
            with self.subTest(i=i, patch=patch), self.assertRaisesRegex(oracle.Rejected, reason):
                oracle.node_shutdown(self.m.directory, changed, samples, self.sdk, ['seed'])
        for field, value in [('state', 'R'), ('fd_names', []), ('identity', {}), ('task_names', [])]:
            altered = copy.deepcopy(samples)
            altered[0]['processes'][1][field] = value
            with self.assertRaisesRegex(oracle.Rejected, 'node-shutdown-stopped'):
                oracle.node_shutdown(self.m.directory, events, altered, self.sdk, ['seed'])
        other = dict(samples[0], monotonic_ns=events[2]['monotonic_ns'])
        with self.assertRaisesRegex(oracle.Rejected, 'node-shutdown-interleaving'):
            oracle.node_shutdown(self.m.directory, events, samples + [other], self.sdk, ['seed'])
        self.sdk[0]['pid'] += 1
        with self.assertRaisesRegex(oracle.Rejected, 'node-shutdown-origin'):
            oracle.node_shutdown(self.m.directory, events, samples, self.sdk, ['seed'])
        self.logs.write_bytes(b'')
        with self.assertRaisesRegex(oracle.Rejected, 'node-shutdown-marker'):
            oracle.node_shutdown(self.m.directory, events, samples, self.sdk, ['seed'])

    def test_missing_or_unrelated_stop_does_not_release_or_reap(self):
        self.setup_synthetic()
        for attr, value in [('si_pid', 1), ('si_code', os.CLD_EXITED), ('si_status', signal.SIGINT)]:
            with mock.patch.object(self.report, attr, value), self.assertRaisesRegex(RuntimeError, 'did not stop'):
                self.complete()
        with self.assertRaisesRegex(TimeoutError, 'node stop deadline'):
            self.m.wait_node(self.process, 'seed', 0)
        with self.assertRaisesRegex(ValueError, 'phase or identity'):
            self.m.wait_node(self.process, 'verify', 2)
        original = self.logs.read_bytes()
        for data in [b'', original * 2, b'a' * (spec.BOUNDS['child_log_bytes'] + 1)]:
            self.logs.write_bytes(data)
            with self.assertRaisesRegex(ValueError, 'bounded node'):
                self.complete()
        for item in [dict(self.marker, code=1), dict(self.marker, phase='load'),
                     dict(self.marker, pid=136), dict(self.marker, monotonic_ns=str(10**18))]:
            self.logs.write_bytes(b'AHADB_NODE_STOP ' + observer.encoded(item))
            with self.assertRaisesRegex(ValueError, 'unexpected node stop'):
                self.complete()
        self.logs.write_bytes(original)
        self.proc.side_effect = PermissionError(errno.EACCES, 'access', 'fd')
        with self.assertRaises(PermissionError):
            self.complete()
        self.assertEqual(self.m.errors[0]['errno'], errno.EACCES)
        self.resume.assert_not_called()
        self.wait4.assert_not_called()

    def test_zero_exit_never_repairs_a_late_reap(self):
        self.setup_synthetic()
        def late(*_):
            self.clock.now += 1_000_000_001
            return self.wait4.return_value
        self.wait4.side_effect = late
        with self.assertRaisesRegex(TimeoutError, 'shutdown evidence'):
            self.complete()

    def test_stage_deadline_and_resume_failure_hold_the_child(self):
        self.setup_synthetic()
        with self.assertRaisesRegex(TimeoutError, 'release deadline'):
            self.m.wait_node(self.process, 'seed', (self.clock.now + 4000)/1e9)
        self.resume.return_value = False
        with self.assertRaisesRegex(RuntimeError, 'node resume'):
            self.complete()
        self.wait4.assert_not_called()

    @unittest.skipUnless(sys.platform == 'linux', 'requires Linux procfs and kernel wait4 KiB')
    def test_real_node_reports_its_original_proc_identity_until_wait4(self):
        import shutil
        import time
        node = shutil.which('node')
        self.assertIsNotNone(node)
        m = self.m
        here = Path(__file__).resolve().parent
        fd = os.open('/proc/self', os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, fd)
        m.observer = {'role':'observer','identity':observer.resources.stat_identity(
            observer.resources.read_at(fd, 'stat')), 'proc':fd}
        cmd = [node, '--input-type=module', '-e', "import {stopBeforeExit} from './record.mjs'; "
               "setTimeout(()=>stopBeforeExit('seed'), 100)"]
        request = time.monotonic_ns()
        child, proc, identity, proof = observer.resources.spawn_owned(
            cmd, dict(os.environ), here, self.logs, m.events.emit)
        self.process, self.identity = child, identity
        try:
            m.add('node', child, proc, identity, proof, node, request)
            m.events.emit('node_started', phase='seed', identity=identity)
            self.sdk = [dict(event='phase_finished', phase='seed', pid=child.pid, monotonic_ns=time.monotonic_ns())]
            _, samples = self.complete()
            self.assertEqual(child.returncode, 0)
            self.assertEqual(samples[-1]['processes'][1]['state'], 'T')
            self.assertEqual(m.owned, {})
            with self.assertRaises(ChildProcessError):
                os.wait4(child.pid, os.WNOHANG)
        finally:
            if child.returncode is None:
                observer.resources.signal_owned(child,signal.SIGKILL)
                m.wait(child,10,check=False)


if __name__ == '__main__':
    unittest.main()
