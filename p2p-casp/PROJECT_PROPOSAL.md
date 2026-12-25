# Phase 1 Project Proposal: Atlas-CASP/1

## Assigned scenario

Project 1: P2P-CASP (Decentralized Cartographer). Design a UDP application-layer
protocol that distributes a content-addressed, chunked environment among at least
four clients and one tracker/initial seeder.

## Motivation

A single server can become a bottleneck when many clients need the same map.
Clients can reduce that bottleneck by serving verified chunks to one another.
UDP makes discovery, loss recovery, peer selection and duplicate handling explicit
application responsibilities, allowing their effect on performance to be measured.

## Proposed protocol approach

Atlas-CASP/1 uses Python's standard socket, serialization and hashing libraries.
The map is a deterministic 64x64 grid divided into 256 tiles. Each 4x4 tile has
sixteen four-byte cells, giving 64 bytes per chunk and a 16 KiB complete map.
SHA-256 hashes identify and validate chunks; the synthetic generator lets every
participant independently compute the expected manifest.

Every UDP message has a 12-byte network-order binary header containing protocol
ID, version, message type, sequence number, peer ID and payload length. Messages
remain below 1200 bytes. JOIN and PEERS provide initialization and discovery.
CHUNK_BITMAP advertises possession, CHUNK_REQ pulls a tile, and CHUNK_DATA carries
the tile and a hash fingerprint. PEER_HEARTBEAT measures RTT. MAP_COMPLETE and
VERIFIED implement final state declaration and confirmation.

The tracker supplies endpoints and initial chunks. It limits all outbound
application traffic to 50,000 bits/s, including application headers and control
messages. IP/UDP link overhead is outside this accounting convention. Clients
make parallel requests, select sources using RTT, estimated loss and pending
load, and switch sources after a 500 ms request timeout. Received chunks are
indexed for out-of-order assembly, checked against full SHA-256 hashes, and
deduplicated. Completed clients continue seeding.

Two implementation-specific mechanisms are rotating bootstrap stripes to spread
initial chunks among clients, and per-chunk/source cooldowns to avoid immediately
retrying a source that just timed out. The Mini-RFC documents their limitations;
we do not claim universal novelty.

## Validation plan and Phase 1 scope

Phase 1 demonstrates initialization and data exchange using a tracker and four
clients, with timestamped packet logs and a repeatable baseline experiment.
Tests check framing, bitmaps, integrity, complete map assembly and the server's
pacing. Baseline trials measure every client's completion time against the
five-second target and validate the final map bytes.

Later-phase evaluation covers 5% loss, asymmetric delay and peer churn, with
five repetitions, min/median/max summaries, routing-share and duplicate metrics,
and genuine Linux netem/tcpdump evidence. Portable simulated impairments are
kept distinct from kernel-level experiments.

## Submission preparation

The team must review this draft, confirm it meets the three-page limit in the
chosen submission format, and provide its actual five-minute demonstration video
link in README.txt with viewing access enabled. No video or team details are
invented in this draft.
