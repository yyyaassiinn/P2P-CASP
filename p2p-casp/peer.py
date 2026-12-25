"""Peer discovery, RTT/loss tracking, requests and verified map assembly."""
import hashlib
import json
import struct
from ipaddress import IPv4Address

from casp import UDPNode, PEER_IDLE_SECONDS, parse_args, resolve_address
from protocol import (HASHES, ROOT, COUNT, DATA_RECORD_SIZE, JOIN, PEERS, BITMAP,
                      HEARTBEAT, REQUEST, DATA, COMPLETE, VERIFIED, CAPABILITIES,
                      BATCH_SUPPORT, SERVER_BATCH_SIZE, bitmap)

REQUEST_TIMEOUT_SECONDS = .5
FAST_RELAY_RTT_SECONDS = REQUEST_TIMEOUT_SECONDS / 8


class Peer(UDPNode):
    def __init__(self, peer_id, bind, output, tracker=None, *, loss=0, delay=0, jitter=0, seed=1):
        super().__init__(peer_id, bind, output, tracker, loss=loss, delay=delay,
                         jitter=jitter, seed=seed)
        self.pending, self.pings, self.cooldown = {}, {}, {}
        self.last_join = self.last_bitmap = self.last_ping = self.last_complete = -1e9
        self.server_batch_size = 1

    def handle_message(self, kind, seq, peer, body, addr, now):
        if kind == PEERS and peer == 0 and addr == self.tracker and len(body) % 8 == 0:
            self.add_peer(0, addr, now)
            for offset in range(0, len(body), 8):
                p, ip, port = struct.unpack_from('!H4sH', body, offset)
                # A tracker listing does not prove that this endpoint is still responsive.
                if p not in self.peers:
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
        elif kind == CAPABILITIES and peer == 0 and body == BATCH_SUPPORT:
            self.server_batch_size = SERVER_BATCH_SIZE
        elif kind == DATA:
            limit = 1 if peer else self.server_batch_size
            if DATA_RECORD_SIZE <= len(body) <= limit*DATA_RECORD_SIZE and len(body) % DATA_RECORD_SIZE == 0:
                for offset in range(0, len(body), DATA_RECORD_SIZE):
                    self.accept_chunk(body[offset:offset+DATA_RECORD_SIZE], peer, now)
        elif kind == VERIFIED and peer == 0 and body == ROOT and len(self.chunks) == COUNT:
            self.verified = True
        else:
            self.handle_shared_message(kind, seq, peer, body, addr, now, state)

    def accept_chunk(self, body, peer, now):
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

    def write_map(self):
        data = b''.join(self.chunks[i] for i in range(COUNT))
        (self.output / f'map-{self.id}.bin').write_bytes(data)

    def tick(self, now):
        for state in self.peers.values():
            if now-state['seen'] >= PEER_IDLE_SECONDS:
                state['bits'].clear()
        if 0 not in self.peers:
            join_interval = .1
        else:
            join_interval = 1.5 if len(self.peers) >= 4 else .75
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
                    if p == 0 and (now-state['seen'] < .5 or now-state.get('last_probe', -1e9) < .75):
                        continue
                    seq = self.send(HEARTBEAT, state['addr'], b'\x00')
                    self.pings[p, seq] = now
                    state['last_probe'] = now
            self.last_ping = now
        for key, sent in list(self.pings.items()):
            if now-sent >= REQUEST_TIMEOUT_SECONDS:
                self.peers[key[0]]['loss'] = .85*self.peers[key[0]]['loss'] + .15
                del self.pings[key]
        for chunk, (p, sent, seq) in list(self.pending.items()):
            if now-sent >= REQUEST_TIMEOUT_SECONDS:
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
        batch_size = self.seeder_batch_limit(now)
        for index, chunk in enumerate(missing):
            if len(self.pending) >= 12:
                break
            if chunk in self.pending:
                continue
            source = self.choose_source(chunk, now)
            if source is None:
                continue
            requested = [chunk]
            limit = min(batch_size if source == 0 else 1, 12-len(self.pending))
            if limit > 1:
                for candidate in missing[index+1:]:
                    if candidate not in self.pending and self.choose_source(candidate, now) == 0:
                        requested.append(candidate)
                        if len(requested) == limit:
                            break
            seq = self.send(REQUEST, self.peers[source]['addr'], struct.pack(f'!{len(requested)}H', *requested))
            for requested_chunk in requested:
                self.pending[requested_chunk] = (source, now, seq)

    def seeder_batch_limit(self, now):
        # Reserve efficient seeding for clients with a measured fast relay path.
        for peer, state in self.peers.items():
            if (peer and now-state['seen'] < PEER_IDLE_SECONDS and state['rtt_count']
                    and state['rtt_sum']/state['rtt_count'] <= FAST_RELAY_RTT_SECONDS):
                return self.server_batch_size
        return 1

    def choose_source(self, chunk, now):
        candidates = []
        for peer, state in self.peers.items():
            if now-state['seen'] >= PEER_IDLE_SECONDS or chunk not in state['bits'] or self.cooldown.get((chunk, peer), 0) > now:
                continue
            outstanding = sum(request[0] == peer for request in self.pending.values())
            if outstanding >= (1 if peer == 0 else 4):
                continue
            if peer == 0 and chunk % 4 != (self.id-1) % 4 and now-self.started < 2:
                continue
            score = state['rtt'] * (1 + 5*state['loss']) * (1 + outstanding*.5)
            # Server is a last resort when any live peer owns this chunk.
            candidates.append((score + (1 if peer == 0 else 0), peer))
        return min(candidates)[1] if candidates else None


def launch(args):
    tracker = resolve_address(args.tracker_host, args.tracker_port)
    peer = Peer(args.id, (args.host, args.port), args.output, tracker)
    print(json.dumps(peer.run(args.duration), indent=2))


if __name__ == '__main__':
    launch(parse_args('client'))
