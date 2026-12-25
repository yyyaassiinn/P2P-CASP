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
