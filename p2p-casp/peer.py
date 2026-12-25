"""Peer discovery, RTT/loss tracking, requests and verified map assembly."""
import hashlib
import json
import struct
from ipaddress import IPv4Address

from casp import UDPNode, parse_args, resolve_address
from protocol import (HASHES, ROOT, COUNT, CHUNK_SIZE, JOIN, PEERS, BITMAP,
                      HEARTBEAT, REQUEST, DATA, COMPLETE, VERIFIED, bitmap)


class Peer(UDPNode):
    def __init__(self, peer_id, bind, output, tracker=None, *, loss=0, delay=0, jitter=0, seed=1):
        super().__init__(peer_id, bind, output, tracker, loss=loss, delay=delay,
                         jitter=jitter, seed=seed)
        self.pending, self.pings, self.cooldown = {}, {}, {}
        self.last_join = self.last_bitmap = self.last_ping = self.last_complete = -1e9

    def handle_message(self, kind, seq, peer, body, addr, now):
        if kind == PEERS and peer == 0 and addr == self.tracker and len(body) % 8 == 0:
            self.add_peer(0, addr, now)
            for offset in range(0, len(body), 8):
                p, ip, port = struct.unpack_from('!H4sH', body, offset)
                self.add_peer(p, (str(IPv4Address(ip)), port), now)
            return

        state = self.accept_sender(peer, addr, now)
        if state is None:
            return
        if kind == HEARTBEAT and body == b'\x01':
            if (peer, seq) in self.pings:
                rtt = now-self.pings.pop((peer, seq))
                state['rtt'] = .75*state['rtt'] + .25*rtt
                state['rtt_sum'] += rtt
                state['rtt_count'] += 1
                state['loss'] *= .85
        elif kind == DATA and len(body) == 2+16+CHUNK_SIZE:
            chunk = struct.unpack_from('!H', body)[0]
            data = body[18:]
            if chunk >= COUNT or body[2:18] != HASHES[chunk][:16] or hashlib.sha256(data).digest() != HASHES[chunk]:
                self.stats['corrupt_chunk_count'] += 1
                return
            if chunk in self.chunks:
                self.stats['duplicate_chunk_count'] += 1
                return
            self.chunks[chunk] = data
            self.pending.pop(chunk, None)
            self.stats['p2p_chunks' if peer else 'server_chunks'] += 1
            self.stats['data_payload_bytes'] += len(data)
            if len(self.chunks) == COUNT:
                self.complete_at = now
                self.write_map()
        elif kind == VERIFIED and peer == 0 and body == ROOT and len(self.chunks) == COUNT:
            self.verified = True
        else:
            self.handle_shared_message(kind, seq, peer, body, addr, now, state)

    def write_map(self):
        data = b''.join(self.chunks[i] for i in range(COUNT))
        (self.output / f'map-{self.id}.bin').write_bytes(data)

    def tick(self, now):
        join_interval = .1 if 0 not in self.peers else .75
        if now-self.last_join >= join_interval:
            self.send(JOIN, self.tracker)
            self.last_join = now
        if now-self.last_bitmap >= .15:
            for p, state in self.peers.items():
                if p and now-state['seen'] < 2:
                    self.send(BITMAP, state['addr'], bitmap(self.chunks))
            self.last_bitmap = now
        if now-self.last_ping >= .25:
            for p, state in self.peers.items():
                if now-state['seen'] < 2:
                    if p == 0 and now-state.get('last_probe', -1e9) < .75:
                        continue
                    seq = self.send(HEARTBEAT, state['addr'], b'\x00')
                    self.pings[p, seq] = now
                    state['last_probe'] = now
            self.last_ping = now
        for key, sent in list(self.pings.items()):
            if now-sent >= .5:
                self.peers[key[0]]['loss'] = .85*self.peers[key[0]]['loss'] + .15
                del self.pings[key]
        for chunk, (p, sent, seq) in list(self.pending.items()):
            if now-sent >= .5:
                del self.pending[chunk]
                self.cooldown[chunk, p] = now + 1
                self.stats['request_timeouts'] += 1
                self.peers[p]['loss'] = .85*self.peers[p]['loss'] + .15
        super().tick(now)
        if len(self.chunks) == COUNT:
            if not self.verified and now-self.last_complete > .3:
                self.send(COMPLETE, self.tracker, ROOT)
                self.last_complete = now
            return
        missing = [i for i in range(COUNT) if i not in self.chunks and i not in self.pending]
        # Rotated stripe ownership spreads rare initial chunks across bootstrap clients.
        missing.sort(key=lambda i: ((i % 4) != ((self.id-1) % 4), i))
        for chunk in missing:
            if len(self.pending) >= 12:
                break
            candidates = []
            for p, state in self.peers.items():
                if now-state['seen'] >= 1 or chunk not in state['bits'] or self.cooldown.get((chunk, p), 0) > now:
                    continue
                outstanding = sum(x[0] == p for x in self.pending.values())
                if outstanding >= (1 if p == 0 else 4):
                    continue
                if p == 0 and chunk % 4 != (self.id-1) % 4 and now-self.started < 2:
                    continue
                score = state['rtt'] * (1 + 5*state['loss']) * (1 + outstanding*.5)
                # Server is a last resort when any live peer owns this chunk.
                candidates.append((score + (1 if p == 0 else 0), p))
            if candidates:
                _, p = min(candidates)
                seq = self.send(REQUEST, self.peers[p]['addr'], struct.pack('!H', chunk))
                self.pending[chunk] = (p, now, seq)


def launch(args):
    tracker = resolve_address(args.tracker_host, args.tracker_port)
    peer = Peer(args.id, (args.host, args.port), args.output, tracker)
    print(json.dumps(peer.run(args.duration), indent=2))


if __name__ == '__main__':
    launch(parse_args('client'))
