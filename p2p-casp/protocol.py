"""Atlas-CASP/1 wire format, bitmap encoding and synthetic map manifest."""
import hashlib
import struct

HEADER = struct.Struct('!2sBBIHH')  # 12 bytes
MAGIC, VERSION = b'AC', 1
JOIN, PEERS, HEARTBEAT, BITMAP, REQUEST, DATA, COMPLETE, VERIFIED, CAPABILITIES = range(1, 10)
NAMES = dict(enumerate(('JOIN', 'PEERS', 'PEER_HEARTBEAT', 'CHUNK_BITMAP',
                        'CHUNK_REQ', 'CHUNK_DATA', 'MAP_COMPLETE', 'VERIFIED', 'CAPABILITIES'), 1))
COUNT, CHUNK_SIZE, MAX_PACKET = 256, 64, 1200
DATA_RECORD_SIZE = 2 + 16 + CHUNK_SIZE
SERVER_BATCH_SIZE = 6
BATCH_SUPPORT = b'\x01'
CHUNKS = tuple(hashlib.shake_256(b'Atlas-CASP/1:' + struct.pack('!H', i)).digest(CHUNK_SIZE)
               for i in range(COUNT))
HASHES = tuple(hashlib.sha256(c).digest() for c in CHUNKS)
ROOT = hashlib.sha256(b''.join(HASHES)).digest()


def packet(kind, seq, peer, payload=b''):
    if len(payload) + HEADER.size > MAX_PACKET:
        raise ValueError('datagram exceeds 1200 bytes')
    return HEADER.pack(MAGIC, VERSION, kind, seq, peer, len(payload)) + payload


def unpack(raw):
    if not HEADER.size <= len(raw) <= MAX_PACKET:
        raise ValueError('invalid datagram size')
    magic, version, kind, seq, peer, length = HEADER.unpack_from(raw)
    if magic != MAGIC or version != VERSION or kind not in NAMES or length != len(raw)-HEADER.size:
        raise ValueError('invalid header')
    return kind, seq, peer, raw[HEADER.size:]


def bitmap(indices):
    result = bytearray(32)
    for i in indices:
        result[i // 8] |= 1 << (i % 8)
    return bytes(result)


def indices(bits):
    if len(bits) != 32:
        raise ValueError('bitmap must contain 256 bits')
    return {i for i in range(COUNT) if bits[i // 8] & (1 << (i % 8))}


