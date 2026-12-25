import errno
import sys
import tempfile
import unittest
import json
import math
from unittest import mock
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import casp
import protocol
from server import Server
from peer import Peer
from run_experiments import run_once
from analyze_results import analyze, check_pacing
from linux_netem import received_chunk_count, validate_run


class ProtocolTests(unittest.TestCase):
    def test_split_roles_and_bootstrap_intervals(self):
        from contextlib import ExitStack
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as resources:
            server = casp.Node(0, ('127.0.0.1', 0), tmp)
            address = server.sock.getsockname()
            peer = casp.Node(1, ('127.0.0.1', 0), tmp, address)
            for node in (server, peer):
                resources.callback(node.sock.close)
                resources.callback(node.log.close)
            self.assertIsInstance(server, Server)
            self.assertIsInstance(peer, Peer)
            self.assertIs(casp.packet, protocol.packet)
            self.assertEqual(len(server.chunks), 256)
            self.assertFalse(peer.chunks)
            with mock.patch.object(peer, 'send', return_value=1) as send:
                peer.tick(0)
                peer.tick(.05)
                peer.tick(.1)
                self.assertEqual(send.call_count, 2)
                peer.add_peer(0, address, .1)
                peer.tick(.2)
                joins = [c for c in send.call_args_list if c.args[0] == protocol.JOIN]
                self.assertEqual(len(joins), 2)
            sender = peer.sock.getsockname()
            join = protocol.packet(protocol.JOIN, 1, 1)
            with mock.patch.object(server, 'send') as send:
                server.handle(join, sender, 0)
                server.handle(join, sender, .75)
                server.handle(join, sender, 2)
                messages = [c.args[0] for c in send.call_args_list]
                self.assertEqual(messages.count(protocol.PEERS), 3)
                self.assertEqual(messages.count(protocol.BITMAP), 2)

    def test_wire_validation(self):
        raw = casp.packet(casp.REQUEST, 2**32-1, 65535, b'\x00\xff')
        self.assertEqual(casp.unpack(raw), (casp.REQUEST, 2**32-1, 65535, b'\x00\xff'))
        for bad in (b'', raw[:-1], raw+b'x', b'x'*1201, b'XX'+raw[2:],
                    raw[:2]+b'\xff'+raw[3:], raw[:3]+b'\xff'+raw[4:]):
            with self.assertRaises(ValueError):
                casp.unpack(bad)

    def test_bitmap_roundtrip(self):
        values = {0, 7, 8, 127, 255}
        self.assertEqual(casp.indices(casp.bitmap(values)), values)

    def test_corruption_duplicates_and_reordering(self):
        with tempfile.TemporaryDirectory() as tmp:
            node = casp.Node(1, ('127.0.0.1', 0), tmp)
            addr = ('127.0.0.1', 12345)
            node.add_peer(2, addr, 0)
            def deliver(chunk, data):
                body = chunk.to_bytes(2, 'big') + casp.HASHES[chunk][:16] + data
                node.handle(casp.packet(casp.DATA, 1, 2, body), addr, 1)
            deliver(255, casp.CHUNKS[255])
            deliver(0, b'x'*64)
            deliver(0, casp.CHUNKS[0])
            deliver(255, casp.CHUNKS[255])
            self.assertEqual(set(node.chunks), {0, 255})
            self.assertEqual(node.stats['duplicate_chunk_count'], 1)
            self.assertEqual(node.stats['corrupt_chunk_count'], 1)
            node.log.close()
            node.sock.close()

    def test_four_client_baseline(self):
        with tempfile.TemporaryDirectory() as tmp:
            rows = run_once('baseline', tmp, timeout=10)
            self.assertTrue(all(r['verified'] and r['chunks'] == 256 for r in rows))
            maps = [Path(tmp, f'map-{i}.bin').read_bytes() for i in range(1, 5)]
            self.assertTrue(all(m == b''.join(casp.CHUNKS) for m in maps))

    def test_send_timestamp_and_no_catchup_burst(self):
        from contextlib import ExitStack
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as resources:
            node = casp.Node(0, ('127.0.0.1', 0), tmp)
            resources.callback(node.sock.close)
            resources.callback(node.log.close)
            address = ('127.0.0.1', 12345)
            for _ in range(2):
                node.send(casp.HEARTBEAT, address, b'\x01')
            clock = [100_000_000_000]
            original_event = node.event
            def slow_log(*args, **kwargs):
                clock[0] += 700_000  # delay recording without changing the send instant
                original_event(*args, **kwargs)
            with mock.patch('casp.time.monotonic_ns', side_effect=lambda: clock[0]), \
                    mock.patch.object(node, 'event', side_effect=slow_log):
                node.flush(float('inf'))
                self.assertEqual(len(node.queue), 1)
                clock[0] = 100_000_000_000 + math.ceil(41*1_000_000_000/6250)
                node.flush(float('inf'))
                self.assertFalse(node.queue)
            events = [json.loads(line) for line in Path(tmp, 'packets-0.jsonl').read_text().splitlines()]
            self.assertTrue(check_pacing(events))
            self.assertEqual(events[0]['send_monotonic_ns'], 100_000_000_000)
            self.assertEqual(events[0]['outbound_ip_bytes'], 41)

    def test_pacing_rejects_real_violation_and_legacy_logs(self):
        first = dict(direction='send', send_monotonic_ns=1_000_000_000,
                     bytes=100, outbound_ip_bytes=128, rate_limit_bps=6250, elapsed=0)
        second = dict(first, send_monotonic_ns=1_001_000_000, elapsed=10)
        self.assertFalse(check_pacing([first, second]))
        self.assertIsNone(check_pacing([dict(direction='send', elapsed=0, bytes=100)]))
        self.assertIsNone(check_pacing([{key: value for key, value in first.items() if key != 'outbound_ip_bytes'}]))
        self.assertIsNone(check_pacing([]))

    def test_server_enforces_rolling_ip_byte_limit(self):
        from contextlib import ExitStack
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as resources:
            node = Server(('127.0.0.1', 0), tmp, server_bps=100)
            resources.callback(node.sock.close)
            resources.callback(node.log.close)
            for _ in range(3):
                node.send(protocol.HEARTBEAT, ('127.0.0.1', 12345), b'\x01')
            clock = [1_000_000_000]
            with mock.patch('casp.time.monotonic_ns', side_effect=lambda: clock[0]):
                for stamp in (1_000_000_000, 1_410_000_000, 1_820_000_000):
                    clock[0] = stamp
                    node.flush(float('inf'))
                self.assertEqual(len(node.queue), 1)
                clock[0] = 2_000_000_000
                node.flush(float('inf'))
                self.assertFalse(node.queue)
            events = [json.loads(line) for line in Path(tmp, 'packets-0.jsonl').read_text().splitlines()]
            self.assertTrue(check_pacing(events, rate=100))
            events[-1]['send_monotonic_ns'] = 1_820_000_000
            self.assertFalse(check_pacing(events, rate=100))

    def test_malformed_bitmap_and_out_of_range_chunk(self):
        from contextlib import ExitStack
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as resources:
            node = casp.Node(1, ('127.0.0.1', 0), tmp)
            resources.callback(node.sock.close)
            resources.callback(node.log.close)
            addr = ('127.0.0.1', 12345)
            node.add_peer(2, addr, 0)
            with self.assertRaises(ValueError):
                node.handle(casp.packet(casp.BITMAP, 1, 2, b'\x00'), addr, 1)
            body = b'\xff\xff'+bytes(16+casp.CHUNK_SIZE)
            node.handle(casp.packet(casp.DATA, 2, 2, body), addr, 1)
            self.assertFalse(node.chunks)
            self.assertEqual(node.stats['corrupt_chunk_count'], 1)

    def test_linux_runner_detects_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = validate_run(Path(tmp), 'churn', [0, 0, 0, 1, 0], False, False)
            self.assertFalse(result['success'])
            self.assertIn('process 3 exited with 1', result['errors'])
            self.assertIn('peer 2 was not killed at half completion', result['errors'])

    def test_linux_runner_retries_a_live_log_read(self):
        log = mock.Mock(spec=Path)
        packet = json.dumps({'direction': 'receive', 'type': 'CHUNK_DATA', 'chunk': 7})
        batch = json.dumps({'direction': 'receive', 'type': 'CHUNK_DATA', 'chunk': 7,
                            'chunks': [7, 9, 11]})
        log.read_text.side_effect = [OSError(errno.ENODATA, 'No data available'),
                                     f'{packet}\n{batch}\n{{']
        self.assertEqual(received_chunk_count(log), 0)
        self.assertEqual(received_chunk_count(log), 3)

    def test_linux_runner_verifies_outputs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for peer in (1, 2, 3, 4):
                (root/f'metrics-{peer}.json').write_text(json.dumps(dict(peer_id=peer, chunks=256, verified=True)))
                (root/f'map-{peer}.bin').write_bytes(b''.join(casp.CHUNKS))
            self.assertTrue(validate_run(root, 'baseline', [0]*5, False, True)['success'])
            (root/'map-3.bin').write_bytes(b'corrupt')
            self.assertFalse(validate_run(root, 'baseline', [0]*5, False, True)['success'])


class AcceptanceTests(unittest.TestCase):
    def exercise(self, scenario):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rows = run_once(scenario, root/scenario/'run-1', seed=361, timeout=20)
            checked = analyze(root)
            self.assertEqual(len(checked), 1)
            self.assertTrue(checked[0]['acceptance_passed'], checked[0])
            for result in rows:
                if scenario == 'churn' and result['peer_id'] == 2:
                    self.assertGreaterEqual(result['chunks'], 128)
                    self.assertLess(result['chunks'], 256)
                    continue
                self.assertEqual((root/scenario/'run-1'/f'map-{result["peer_id"]}.bin').read_bytes(),
                                 b''.join(casp.CHUNKS))

    def test_baseline_acceptance(self):
        self.exercise('baseline')

    def test_loss_acceptance(self):
        self.exercise('loss')

    def test_delay_acceptance(self):
        self.exercise('delay')

    def test_churn_acceptance(self):
        self.exercise('churn')


if __name__ == '__main__':
    unittest.main()
