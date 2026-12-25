"""Shared UDP endpoint, packet scheduling, logging and event loop for Atlas-CASP/1."""
import argparse
import heapq
import json
import math
import random
import socket
import struct
import time
from collections import deque
from pathlib import Path

from protocol import (
    HEADER, MAGIC, VERSION, JOIN, PEERS, HEARTBEAT, BITMAP, REQUEST, DATA,
    COMPLETE, VERIFIED, NAMES, COUNT, CHUNK_SIZE, MAX_PACKET,
    CHUNKS, HASHES, ROOT, DATA_RECORD_SIZE, packet, unpack, bitmap, indices,
)

IPV4_UDP_HEADER_BYTES = 28
SERVER_RATE_BYTES_PER_SECOND = 6250
ONE_SECOND_NS = 1_000_000_000
PEER_IDLE_SECONDS = 1


class UDPNode:
    def __init__(self, peer_id, bind, output, tracker=None, loss=0, delay=0, jitter=0,
                 seed=1, server_bps=SERVER_RATE_BYTES_PER_SECOND):
        if server_bps <= 0:
            raise ValueError('Server rate must be positive')
        self.id, self.tracker = peer_id, tracker
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(bind)
        self.sock.setblocking(False)
        self.output = Path(output)
        self.output.mkdir(parents=True, exist_ok=True)
        self.log = (self.output / f'packets-{peer_id}.jsonl').open('w', encoding='utf-8', buffering=1)
        self.rng = random.Random(seed + peer_id)
        self.loss, self.delay, self.jitter = loss, delay/1000, jitter/1000
        self.rate = min(server_bps, SERVER_RATE_BYTES_PER_SECOND)
        self.last_actual_send_ns = None
        self.sent_window = deque()
        self.sent_window_bytes = 0
        self.queue, self.serial, self.seq = [], 0, 0
        self.peers = {}
        self.chunks = {}
        self.started = time.monotonic()
        self.complete_at, self.verified = None, False
        self.stats = dict(peer_id=peer_id, duplicate_chunk_count=0, corrupt_chunk_count=0,
                          p2p_chunks=0, server_chunks=0, request_timeouts=0,
                          signaling_bytes=0, data_payload_bytes=0, sent_bytes=0,
                          received_bytes=0, invalid_packets=0)
        self.completions = set()
        self.seen_requests = {}

    def event(self, direction, raw, addr, **extra):
        try:
            kind, seq, peer, body = unpack(raw)
            meta = dict(type=NAMES[kind], sequence=seq, peer_id=peer, payload_length=len(body))
            if kind in (REQUEST, DATA) and len(body) >= 2:
                meta['chunk'] = struct.unpack_from('!H', body)[0]
                record_size = 2 if kind == REQUEST else DATA_RECORD_SIZE
                if len(body) > record_size and len(body) % record_size == 0:
                    meta['chunks'] = [struct.unpack_from('!H', body, offset)[0]
                                      for offset in range(0, len(body), record_size)]
        except ValueError:
            meta = dict(type='INVALID')
        self.log.write(json.dumps(dict(timestamp=time.time(), elapsed=time.monotonic()-self.started,
                                      direction=direction, address=list(addr), bytes=len(raw),
                                      **meta, **extra)) + '\n')

    def send(self, kind, addr, body=b'', seq=None):
        self.seq = (self.seq + 1) & 0xffffffff
        seq = self.seq if seq is None else seq
        raw = packet(kind, seq, self.id, body)
        now = time.monotonic()
        due = now + max(0, self.delay + self.rng.gauss(0, self.jitter))
        self.serial += 1
        heapq.heappush(self.queue, (due, self.serial, raw, addr))
        return seq

    def server_can_send(self, ip_bytes, now_ns):
        while self.sent_window and now_ns-self.sent_window[0][0] >= ONE_SECOND_NS:
            _, expired_bytes = self.sent_window.popleft()
            self.sent_window_bytes -= expired_bytes
        spacing_ns = math.ceil(ip_bytes*ONE_SECOND_NS/self.rate)
        return (self.sent_window_bytes + ip_bytes <= self.rate
                and (self.last_actual_send_ns is None or now_ns-self.last_actual_send_ns >= spacing_ns))

    def flush(self, now):
        while self.queue and self.queue[0][0] <= now:
            ip_bytes = len(self.queue[0][2]) + IPV4_UDP_HEADER_BYTES
            if self.id == 0 and not self.server_can_send(ip_bytes, time.monotonic_ns()):
                break
            _, _, raw, addr = heapq.heappop(self.queue)
            if self.rng.random() < self.loss:
                self.event('simulated_drop', raw, addr)
                continue
            try:
                self.sock.sendto(raw, addr)
                sent_ns = time.monotonic_ns()
                self.last_actual_send_ns = sent_ns
                self.stats['sent_bytes'] += len(raw)
                if self.id == 0:
                    self.sent_window.append((sent_ns, ip_bytes))
                    self.sent_window_bytes += ip_bytes
                self.event('send', raw, addr, send_monotonic_ns=sent_ns,
                           outbound_ip_bytes=ip_bytes,
                           rate_limit_bps=self.rate if self.id == 0 else None)
            except OSError as exc:
                self.event('send_error', raw, addr, error=str(exc))

    def add_peer(self, peer, addr, now):
        if peer == self.id:
            return
        if peer not in self.peers:
            self.peers[peer] = dict(addr=addr, seen=now, bits=set(), rtt=.05,
                                    rtt_sum=0., rtt_count=0, loss=0.)
        else:
            self.accept_sender(peer, addr, now)

    def handle(self, raw, addr, now):
        kind, seq, peer, body = unpack(raw)
        self.handle_message(kind, seq, peer, body, addr, now)

    def handle_message(self, kind, seq, peer, body, addr, now):
        raise NotImplementedError("Server or Peer must handle protocol messages")

    def accept_sender(self, peer, addr, now):
        state = self.peers.get(peer)
        if state is None or state['addr'] != addr:
            return None
        if now-state['seen'] >= PEER_IDLE_SECONDS:
            state['bits'].clear()
        state['seen'] = now
        return state

    def handle_shared_message(self, kind, seq, peer, body, addr, now, state):
        if kind == HEARTBEAT and body == b'\x00':
            self.send(HEARTBEAT, addr, b'\x01', seq)
        elif kind == BITMAP:
            state['bits'] = indices(body)
        elif kind == REQUEST and len(body) == 2:
            chunk = struct.unpack('!H', body)[0]
            key = (peer, seq)
            if chunk in self.chunks and key not in self.seen_requests:
                self.seen_requests[key] = now
                self.send(DATA, addr, body + HASHES[chunk][:16] + self.chunks[chunk], seq)

    def tick(self, now):
        # Forget old request IDs on both server and peers.
        self.seen_requests = {k: t for k, t in self.seen_requests.items() if now-t < 2}

    def summary(self):
        total = self.stats['p2p_chunks'] + self.stats['server_chunks']
        return dict(self.stats, chunks=len(self.chunks), verified=self.verified,
                    completion_time_ms=None if self.complete_at is None else (self.complete_at-self.started)*1000,
                    p2p_transfer_ratio=self.stats['p2p_chunks']/max(1, total),
                    duplicate_ratio=self.stats['duplicate_chunk_count']/max(1, total+self.stats['duplicate_chunk_count']),
                    signaling_overhead=self.stats['signaling_bytes']/max(1, self.stats['data_payload_bytes']),
                    mean_rtt_per_peer={str(p): 1000*s['rtt_sum']/max(1, s['rtt_count']) for p, s in self.peers.items()},
                    complete_peers=sorted(self.completions))

    def run(self, duration=30, stop_at_half=False, stop=None):
        try:
            while time.monotonic()-self.started < duration:
                if stop is not None and stop.is_set():
                    break
                now = time.monotonic()
                for _ in range(200):
                    try:
                        raw, addr = self.sock.recvfrom(65535)
                    except (BlockingIOError, ConnectionResetError):
                        break
                    self.stats['received_bytes'] += len(raw)
                    self.event('receive', raw, addr)
                    try:
                        kind, *_ = unpack(raw)
                        if kind in (BITMAP, HEARTBEAT):
                            self.stats['signaling_bytes'] += len(raw)
                        self.handle(raw, addr, now)
                    except (ValueError, struct.error):
                        self.stats['invalid_packets'] += 1
                self.tick(now)
                self.flush(now)
                if stop_at_half and len(self.chunks) >= COUNT//2:
                    break
                time.sleep(.0001 if self.id == 0 else .001)
        finally:
            result = self.summary()
            (self.output / f'metrics-{self.id}.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
            self.log.close()
            self.sock.close()
        return result


def Node(peer_id, bind, output, tracker=None, loss=0, delay=0, jitter=0,
         seed=1, server_bps=SERVER_RATE_BYTES_PER_SECOND):
    """Compatibility factory for existing callers and experiment tests."""
    if peer_id == 0:
        from server import Server
        return Server(bind, output, loss=loss, delay=delay, jitter=jitter,
                      seed=seed, server_bps=server_bps)
    from peer import Peer
    return Peer(peer_id, bind, output, tracker, loss=loss, delay=delay,
                jitter=jitter, seed=seed)


def parse_args(role=None):
    parser = argparse.ArgumentParser(description=__doc__)
    if role is None:
        parser.add_argument('role', choices=['server', 'client'])
    else:
        parser.set_defaults(role=role)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9000)
    parser.add_argument('--id', type=int, default=1)
    parser.add_argument('--tracker-host', default='127.0.0.1')
    parser.add_argument('--tracker-port', type=int, default=9000)
    parser.add_argument('--output', default='results/manual')
    parser.add_argument('--duration', type=float, default=30)
    args = parser.parse_args()
    if args.role == 'client' and not 1 <= args.id <= 65535:
        parser.error('client ID must be 1..65535')
    return args


def resolve_address(host, port):
    return socket.gethostbyname(host), port


def main():
    args = parse_args()
    if args.role == 'server':
        from server import launch
    else:
        from peer import launch
    launch(args)


if __name__ == '__main__':
    main()
