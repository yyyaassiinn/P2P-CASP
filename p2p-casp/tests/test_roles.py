import struct
import tempfile
import unittest
from unittest import mock

import protocol
from peer import Peer
from server import Server


class RoleTests(unittest.TestCase):
    def setUp(self):
        output = tempfile.TemporaryDirectory()
        self.addCleanup(output.cleanup)
        self.output = output.name
        self.bind = ('127.0.0.1', 0)

    def close_after_test(self, node):
        self.addCleanup(node.log.close)
        self.addCleanup(node.sock.close)

    def test_peer_retries_the_same_chunk_with_another_source(self):
        peer = Peer(1, self.bind, self.output, ('127.0.0.1', 9000))
        self.close_after_test(peer)
        first, second = ('127.0.0.1', 9102), ('127.0.0.1', 9103)
        chunk = 12
        for peer_id, address, rtt in ((2, first, .01), (3, second, .1)):
            peer.add_peer(peer_id, address, 0)
            peer.peers[peer_id]['bits'] = {chunk}
            peer.peers[peer_id]['rtt'] = rtt

        with mock.patch.object(peer, 'send', return_value=1) as send:
            peer.tick(0)
            peer.tick(.49)
            self.assertEqual(peer.pending[chunk][0], 2)
            peer.tick(.5)
            requests = [call for call in send.call_args_list if call.args[0] == protocol.REQUEST]

        body = struct.pack('!H', chunk)
        self.assertEqual(requests, [mock.call(protocol.REQUEST, first, body),
                                    mock.call(protocol.REQUEST, second, body)])
        self.assertEqual(peer.pending[chunk][0], 3)
        self.assertEqual(peer.stats['request_timeouts'], 1)

    def test_server_verifies_only_the_expected_map_root(self):
        server = Server(self.bind, self.output)
        self.close_after_test(server)
        sender = ('127.0.0.1', 9101)
        server.handle(protocol.packet(protocol.JOIN, 1, 1), sender, 0)

        with mock.patch.object(server, 'send') as send:
            wrong_root = bytes(len(protocol.ROOT))
            server.handle(protocol.packet(protocol.COMPLETE, 2, 1, wrong_root), sender, .1)
            self.assertFalse(server.completions)
            send.assert_not_called()
            server.handle(protocol.packet(protocol.COMPLETE, 3, 1, protocol.ROOT), sender, .2)
            send.assert_called_once_with(protocol.VERIFIED, sender, protocol.ROOT)

        self.assertEqual(server.completions, {1})

    def test_tracker_listings_do_not_keep_a_disconnected_peers_bitmap_alive(self):
        tracker = ('127.0.0.1', 9000)
        peer = Peer(1, self.bind, self.output, tracker)
        self.close_after_test(peer)
        other = ('127.0.0.1', 9102)
        live = ('127.0.0.1', 9103)
        peer.add_peer(2, other, 0)
        peer.add_peer(3, live, .9)
        bitmap = protocol.bitmap({9})
        packet = protocol.packet(protocol.BITMAP, 1, 2, bitmap)
        peer.handle(packet, other, 0)
        peer.handle(protocol.packet(protocol.BITMAP, 1, 3, bitmap), live, .9)
        listing = struct.pack('!H4sH', 2, bytes((127, 0, 0, 1)), other[1])
        peer.handle(protocol.packet(protocol.PEERS, 2, 0, listing), tracker, .99)
        peer.tick(1)
        self.assertFalse(peer.peers[2]['bits'])
        self.assertEqual(peer.peers[3]['bits'], {9})
        self.assertEqual(peer.pending[9][0], 3)
        peer.handle(protocol.packet(protocol.HEARTBEAT, 3, 2, b'\x01'), other, 1.1)
        self.assertFalse(peer.peers[2]['bits'])
        peer.handle(packet, other, 1.2)
        self.assertEqual(peer.peers[2]['bits'], {9})

    def test_seeder_accepts_legacy_and_batched_requests(self):
        server = Server(self.bind, self.output)
        self.close_after_test(server)
        tracker = server.sock.getsockname()
        peer = Peer(1, self.bind, self.output, tracker)
        self.close_after_test(peer)
        sender = peer.sock.getsockname()
        peer.add_peer(0, tracker, 0)
        self.assertEqual(peer.server_batch_size, 1)
        server.handle(protocol.packet(protocol.JOIN, 1, 1), sender, 0)
        peer.handle(protocol.packet(protocol.CAPABILITIES, 1, 0, protocol.BATCH_SUPPORT), tracker, 0)
        self.assertEqual(peer.server_batch_size, protocol.SERVER_BATCH_SIZE)

        with mock.patch.object(server, 'send') as send:
            for sequence, indices in ((2, (5,)), (3, (4, 0, 3, 6, 7, 8))):
                request = struct.pack(f'!{len(indices)}H', *indices)
                server.handle(protocol.packet(protocol.REQUEST, sequence, 1, request), sender, .1)
                kind, destination, response, echoed_sequence = send.call_args.args
                self.assertEqual((kind, destination, echoed_sequence), (protocol.DATA, sender, sequence))
                self.assertEqual(len(response), len(indices)*protocol.DATA_RECORD_SIZE)
                peer.handle(protocol.packet(kind, echoed_sequence, 0, response), tracker, .2)
                for index in indices:
                    self.assertEqual(peer.chunks[index], protocol.CHUNKS[index])
