"""Tracker and rate-limited initial seeder for Atlas-CASP/1."""
import json
import struct
from ipaddress import IPv4Address

from casp import UDPNode, SERVER_RATE_BYTES_PER_SECOND, parse_args
from protocol import (CHUNKS, HASHES, ROOT, JOIN, PEERS, BITMAP, REQUEST, DATA, COMPLETE,
                      VERIFIED, CAPABILITIES, BATCH_SUPPORT, SERVER_BATCH_SIZE, bitmap)


class Server(UDPNode):
    def __init__(self, bind, output, *, loss=0, delay=0, jitter=0, seed=1,
                 server_bps=SERVER_RATE_BYTES_PER_SECOND):
        super().__init__(0, bind, output, loss=loss, delay=delay, jitter=jitter,
                         seed=seed, server_bps=server_bps)
        self.chunks = dict(enumerate(CHUNKS))

    def handle_message(self, kind, seq, peer, body, addr, now):
        if kind == JOIN and peer != 0 and not body:
            if peer in self.peers and self.peers[peer]['addr'] != addr:
                return
            self.add_peer(peer, addr, now)
            # Each response fits MTU; this project supports up to 100 peers.
            active = [(p, v) for p, v in self.peers.items() if now-v['seen'] < 2]
            listing = b''.join(struct.pack('!H4sH', p, IPv4Address(v['addr'][0]).packed, v['addr'][1])
                               for p, v in active[:100])
            self.send(PEERS, addr, listing)
            state = self.peers[peer]
            if now-state.get('last_bitmap_advertised', -1e9) >= 2:
                self.send(BITMAP, addr, bitmap(self.chunks))
                if not state.get('batching_used'):
                    self.send(CAPABILITIES, addr, BATCH_SUPPORT)
                state['last_bitmap_advertised'] = now
            return

        state = self.accept_sender(peer, addr, now)
        if state is None:
            return
        if kind == COMPLETE and body == ROOT:
            self.completions.add(peer)
            self.send(VERIFIED, addr, ROOT)
        elif kind == REQUEST and 4 <= len(body) <= 2*SERVER_BATCH_SIZE and len(body) % 2 == 0:
            chunks = [chunk for chunk, in struct.iter_unpack('!H', body)]
            key = (peer, seq)
            if key not in self.seen_requests and all(chunk in self.chunks for chunk in chunks):
                self.seen_requests[key] = now
                state['batching_used'] = True
                records = b''.join(struct.pack('!H', chunk) + HASHES[chunk][:16] + self.chunks[chunk]
                                   for chunk in chunks)
                self.send(DATA, addr, records, seq)
        else:
            self.handle_shared_message(kind, seq, peer, body, addr, now, state)


def launch(args):
    server = Server((args.host, args.port), args.output)
    print(json.dumps(server.run(args.duration), indent=2))


if __name__ == '__main__':
    launch(parse_args('server'))
