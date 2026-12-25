import json
import socket
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path

from protocol import CHUNKS, COUNT


PROJECT = Path(__file__).resolve().parents[1]


class ProcessTests(unittest.TestCase):
    def test_split_cli_transfers_and_verifies_the_map(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reservation:
                reservation.bind(('127.0.0.1', 0))
                server_port = str(reservation.getsockname()[1])

            common = ['--output', directory, '--duration', '10']
            commands = [
                ['server.py', '--port', server_port],
                ['peer.py', '--id', '1', '--port', '0', '--tracker-port', server_port],
                ['casp.py', 'client', '--id', '2', '--port', '0', '--tracker-port', server_port],
            ]
            with ExitStack() as resources:
                processes = [resources.enter_context(subprocess.Popen(
                    [sys.executable, '-B', *command, *common], cwd=PROJECT,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                )) for command in commands]
                try:
                    for command, process in zip(commands, processes):
                        console, _ = process.communicate(timeout=15)
                        self.assertEqual(process.returncode, 0, f'{command}:\n{console}')
                finally:
                    for process in processes:
                        if process.poll() is None:
                            process.kill()

            for peer_id in (1, 2):
                with self.subTest(peer=peer_id):
                    metrics = json.loads((output / f'metrics-{peer_id}.json').read_text())
                    self.assertTrue(metrics['verified'], metrics)
                    self.assertEqual(metrics['chunks'], COUNT)
                    self.assertEqual((output / f'map-{peer_id}.bin').read_bytes(), b''.join(CHUNKS))
