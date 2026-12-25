# Atlas-CASP/1 Mini-RFC

## 1. Introduction

Atlas-CASP distributes a deterministic 64x64 environment over UDP. Each tile
contains sixteen four-byte cells (64 bytes). There are 256 addressable chunks.
Only the Python standard library is required. Assume mutually trusted peers on
an IPv4 LAN, no NAT and unique client IDs. Datagrams never exceed 1200 bytes,
including the application header. This document specifies version 1.

The synthetic manifest is computed locally: chunk i is the first 64 bytes of
SHAKE-256(`b'Atlas-CASP/1:' + struct.pack('!H', i)`). The content address is
SHA-256(chunk). The map root is SHA-256 of the 256 ordered full chunk hashes.
Knowing the generator lets a client verify without distributing a large manifest;
clients deliberately fetch the bytes through sockets rather than generate them.

## 2. Protocol Architecture

The implementation separates wire encoding and map hashes (`protocol.py`), common
UDP transport and pacing (`casp.py`), tracker/seeder behavior (`server.py`), and
peer-side discovery, recovery and assembly (`peer.py`).

The tracker (ID 0) registers endpoints, advertises active clients, supplies missing
initial chunks under a shared throttle, and checks final map-root declarations.
Clients discover each other via tracker responses and exchange chunks directly.
Tracker entries older than two seconds are excluded from listings. Clients stop
scheduling against a peer after one second without an authenticated-by-endpoint
message; existing requests still expire within 500 ms. No cryptographic identity
authentication is claimed.

```text
Client -> Tracker: JOIN
Tracker -> Client: PEERS, CHUNK_BITMAP
Client <-> Peers:  PEER_HEARTBEAT, CHUNK_BITMAP
Client -> Source: CHUNK_REQ(index)
Source -> Client: CHUNK_DATA(index, fingerprint, bytes)
Client -> Tracker: MAP_COMPLETE(root)
Tracker -> Client: VERIFIED(root)

BOOTSTRAP --PEERS--> FETCHING --256 verified chunks--> DECLARING
DECLARING --VERIFIED--> SEEDING
FETCHING/DECLARING/SEEDING --duration/shutdown--> CLOSED
```

Fetching and declaring clients also serve every chunk they already own. A lost
VERIFIED never stops seeding. Finished clients retry the declaration until verified.

## 3. Message Formats

All integers are unsigned and network byte order. Header packing: `!2sBBIHH`.

| Offset | Field | Bytes | Meaning |
|---|---|---|---|
| 0 | Protocol_ID | 2 | ASCII AC (0x4143) |
| 2 | Version | 1 | 1 |
| 3 | Message_Type | 1 | Values below |
| 4 | Sequence_Num | 4 | Sender sequence; responses echo requests |
| 8 | Peer_ID | 2 | 0=tracker, 1..65535=client |
| 10 | Payload_Length | 2 | Exact body length, excluding 12-byte header |

| Type | Value | Body |
|---|---|---|
| JOIN | 1 | Empty |
| PEERS | 2 | Repeated `!H4sH`: ID, IPv4 bytes, port (8 bytes/entry) |
| PEER_HEARTBEAT | 3 | One byte: 0=probe, 1=reply |
| CHUNK_BITMAP | 4 | 32 bytes; bit i is byte i//8, mask 1<<(i%8) |
| CHUNK_REQ | 5 | `!H` chunk index |
| CHUNK_DATA | 6 | `!H` index, 16-byte hash prefix, 64-byte chunk |
| MAP_COMPLETE | 7 | 32-byte map root |
| VERIFIED | 8 | 32-byte expected map root |

The full SHA-256 hash must match the manifest even though the wire fingerprint is
truncated to 128 bits. Index is a compact manifest address, never a substitute for
content validation. No fragmentation is needed: largest message is PEERS with at
most 100 entries (812 total bytes). More than 100 registered peers is outside the
supported session size. Sequence wraps modulo 2^32; deduplication stores only two
seconds of request IDs. No sequence ordering dependency exists.

Example request: `41 43 01 05 00 00 00 01 00 02 00 02 00 ff` is peer 2,
sequence 1, requesting chunk 255. It contains a 12-byte header and two-byte body.
Unknown versions/types, inconsistent lengths, oversized packets and invalid
bitmaps are discarded. Non-tracker endpoints must already appear in the peer table.

## 4. Communication Procedures

JOIN retries every 100 ms until the tracker responds, then every 750 ms,
both discovering new peers and refreshing the lease. The shorter bootstrap retry
avoids a 750 ms stall if the first JOIN precedes server readiness or is lost.
Clients broadcast their complete bitmap every 150 ms to live peers. The server's
unchanging full bitmap is sent on the first JOIN, then on a JOIN at least two
seconds after its previous advertisement. Heartbeat probes repeat every 250 ms
to other clients and every 750 ms to the server; a reply echoes its sequence. Clients maintain up to
twelve concurrent requests, at most four per peer and one to the initial seeder.
Received valid chunks are placed in an index-keyed dictionary, so arrival order
does not affect assembly. Already owned chunks increment a duplicate counter and
are discarded. Once all chunks pass SHA-256 checks, clients concatenate them in
index order and send MAP_COMPLETE. The server checks the root against its manifest.
This is a consistency declaration, not remote proof of storage.

## 5. Reliability & Performance Features

RTT uses a monotonic clock and EWMA: rtt=0.75*rtt+0.25*sample. Heartbeat failures
and request timeouts increase a loss EWMA: loss=0.85*loss+0.15. Successful
heartbeat replies multiply loss by 0.85. Selection minimizes
`rtt * (1+5*loss) * (1+0.5*outstanding_requests)`. Unknown RTT begins at 50 ms.
Server scores add a one-second penalty so available P2P sources are preferred.
This is a congestion heuristic, not an unbiased statistical loss estimator.

Requests expire at 500 ms. That source is excluded for that chunk for another
second, allowing another source to be selected; if none has it, a later retry
can revisit the source. A source suppresses identical (requester ID, sequence)
requests for two seconds. Valid late data is accepted, and any second copy is
discarded. No CHUNK_DATA ACK is needed because possession appears in bitmaps.

Two project-specific design choices are (1) four-way rotating bootstrap stripes:
peer i initially requests server tiles where index%4=(i-1)%4, avoiding redundant
initial seeding, and (2) per-chunk/per-source cooldown, avoiding repeated selection
of a temporarily failing source without suppressing that source's other chunks.
After two seconds the stripe restriction relaxes so absent clients cannot strand
tiles. These are design choices for this implementation; novelty relative to all
published protocols is not claimed. Unlike a full BitTorrent client, there is no
TCP stream, tit-for-tat, external torrent manifest or complex piece negotiation.

The server serializes all outbound datagrams against 6250 application bytes/sec.
The actual-send guard prevents catch-up bursts after scheduler stalls. It is
deliberately burst-free, so any interval is bounded by rate*duration plus at most
one packet due to packetized transmission. Budget includes every 12-byte header
and every server control message; excludes IP/UDP headers. Real byte accounting
should be checked in captures against the instructor's interpretation of 50 kbps.

## 6. Experimental Evaluation Plan

Use `python run_experiments.py --scenario all --runs 5`. Each run starts a fresh
tracker and four clients, with seeds 361..365. Scenarios are baseline, 5% outbound
loss on all endpoints, outbound 100 ms delay with Gaussian 20 ms jitter on peers
1/2, and silent peer-2 departure at approximately 128 verified chunks. Threads
use independent sockets; this is not a simulated packet transport. Impairments
are simulated before socket transmission and labeled as such in run metadata.

For genuine netem and captures, run `sudo python3 linux_netem.py --runs 5` in a
clean Linux VM. Exact tc commands are in that script. It saves tcpdump captures
for every repetition. Churn uses an actual process kill. Windows tests use the
portable harness. The Linux runner checks exit codes, survivor metrics, map bytes
and capture readability; completion and acceptance checks are recorded separately.
On old tc versions without seed support, run.json records a null seed and
environment.json records the limitation. Kernel-selected netem randomness is not
claimed to be deterministic.

Per-client completion_time_ms spans node initialization to final valid chunk.
p2p_transfer_ratio counts unique received chunks from nonzero IDs / all unique
received chunks. duplicate_chunk_count counts valid duplicate deliveries;
duplicate_ratio divides duplicates by all valid deliveries. signaling_overhead
is received bitmap+heartbeat datagram bytes / accepted unique chunk bytes.
mean_rtt_per_peer is the arithmetic mean of successful heartbeat samples in ms;
selection uses the EWMA instead. Request timeout and packet byte counters are
also exported. Packet logs distinguish simulated drops from actual transmissions.

Measurements CSV is raw per-client data; summary.json reports min/median/max of
completed client times across repeated runs. Report unsuccessful runs separately,
never silently treat their missing times as zero. Compare run completion (maximum
surviving client time) across five repetitions for the final report. Scheduling,
timer resolution, queueing, and randomized losses explain expected variance.
For delay acceptance, count P2P CHUNK_DATA deliveries from peers 3/4 divided by all
P2P deliveries, using received packet logs; completion alone is insufficient.

## 7. Example Use Case Walkthrough

Peer 1 registers and learns peers 2..4. It obtains tile 0 from the server, broadcasts
its bitmap, and serves tile 0 when peer 3 requests it. In parallel it fetches tile 1
from peer 2. If that request disappears, its 500 ms deadline expires; peer 2 enters
tile-1 cooldown and another advertised source is chosen. A delayed original copy
is checked against SHA-256, then suppressed if a valid copy already arrived.
After 256 tiles, the client writes map-1.bin and declares ROOT. The server echoes
VERIFIED. Actual timestamped examples are in results/*/run-*/packets-*.jsonl;
pcap excerpts must be taken from genuine Linux captures after running that harness.

## 8. Limitations & Future Work

No encryption, malicious-peer protection, NAT traversal, dynamic external-file
manifest, fair congestion control, or explicit choke wire message. A dropped or
nonresponsive source is handled through expiry/cooldown. Loss and delay need real
netem verification on the intended grading host, even when WSL results are available.
The simulated churn closes an endpoint instead of killing a
process; Linux testing covers hard kill. All peers share the trusted synthetic
manifest and tracker. The final root declaration cannot prove a remote peer holds
the map. A peer with a reused ID/address during a session is unsupported. Cross-platform
portability follows standard APIs but still needs execution on the Linux testbed.
The current timeout may cause duplicates on paths slower than 500 ms, as imposed
by the project's TTL. Adaptive bitmap delta compression and authenticated
manifests would be useful future work.

## 9. References

- Supplied CSE361 Computer Networks Major Task, Fall 2026, Project 1.
- Python standard library modules socket, struct, hashlib, time and random.
- UDP wire transport: RFC 768. SHA-256: FIPS 180-4. SHAKE-256: FIPS 202.
