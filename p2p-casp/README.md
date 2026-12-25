# Atlas-CASP/1 - Project 1

A Python 3, standard-library implementation of the P2P-CASP networking project.
All protocol traffic uses real IPv4 UDP sockets. Existing course samples are unchanged.

## Source architecture

Each of the four core modules implements its own responsibilities:

- `protocol.py`: 12-byte binary header, packet encoding/validation, bitmaps and hashed map manifest.
- `casp.py`: shared UDP socket setup, packet queue, paced sending, receiving, logging, metrics and common request/reply handling.
- `server.py`: tracker registration, active peer lists, initial seeding, bitmap refresh policy and completion verification.
- `peer.py`: discovery, heartbeat/RTT and loss estimates, parallel requests, source selection, timeout recovery, chunk validation and map assembly.

The original `python casp.py server|client ...` entry point continues to work.
[Testing instructions](tests/README.md) cover the unit suite, CLI integration test,
and Linux packet-capture runs for this layout.

## Run

From this folder (Python 3.10 or later):

```text
python run_experiments.py --scenario baseline --runs 5
python run_experiments.py --scenario all --runs 5
python -m unittest discover -s tests -v
python analyze_results.py results
```

The runner starts one tracker/seeder and four independent socket endpoints in threads.
Completed peers continue serving until every surviving peer is verified. Results include
packet JSONL logs, individual metrics, validated binary maps, measurements.csv,
summary.json with min/median/max, and a completion.svg plot. Seeds control injected
impairments; operating-system scheduling remains nondeterministic.

For separate processes, start the server first, then four clients in separate terminals:

```text
python server.py --port 9000 --duration 30
python peer.py --id 1 --port 9101 --duration 30
python peer.py --id 2 --port 9102 --duration 30
python peer.py --id 3 --port 9103 --duration 30
python peer.py --id 4 --port 9104 --duration 30
```

For multiple machines, bind with `--host 0.0.0.0` and give each client the server's
IPv4 address using `--tracker-host`. Allow inbound UDP on the selected ports.
Use unique nonzero IDs. No NAT traversal is implemented.

## Experiments and captures

The portable runner simulates outbound loss (5% on all nodes), outbound asymmetric
delay (100 +/- 20 ms on peers 1 and 2), and abrupt endpoint departure at half completion.
The churn simulation closes peer 2's socket without sending departure notification;
the Linux harness instead kills its process. These are explicitly separate from netem.
Other clients clear its advertised chunk bitmap after one second without traffic
from that endpoint. A tracker listing can introduce an endpoint but does not reset
the direct-traffic timeout or restore an expired bitmap.

On a clean Linux test VM with iproute2 and tcpdump installed:

```sh
sudo python3 linux_netem.py --runs 5
# Equivalent entry point:
sudo bash run_experiments.sh --netem --runs 5
```

This temporarily changes the loopback qdisc, captures genuine packets for every run,
and removes the qdisc in a finally block. It refuses an existing non-default qdisc.
Do not run it on a shared production host. Interruption by SIGKILL cannot execute cleanup;
in that case remove the test qdisc with `sudo tc qdisc del dev lo root`.
The loss command is `tc qdisc add dev lo root netem loss 5% seed 361`.
The delay test attaches `netem delay 100ms 20ms` to a prio class filtered by UDP source
ports 9101 and 9102. This models impaired outbound links, not symmetric delay.
All five repetitions include .pcap files, exceeding the two-capture minimum once run.
The harness validates process exit codes, survivor metrics, exact map contents and
capture readability before reporting PASS. It uses an absolute path to the client
program, so it can run from another working directory. Each run also goes through
the timing, pacing, duplicate and routing-share acceptance checks.
The analyzer exports Linux per-client metrics to `measurements.csv`, including failed
and intentionally killed clients with unavailable measurements left blank.

For isolation on Linux, bring up loopback in a fresh network namespace:

```sh
sudo unshare --net -- python3 /absolute/path/to/linux_netem.py --loopback-up --runs 5
```

If the installed `tc` supports `seed`, the harness uses seeds 361..365. Older
versions use kernel-selected randomness and explicitly record `seed: null` and
`netem_seed_supported: false` in the results. Portable experiments remain seeded.

Use Wireshark display filter `udp && udp.payload[0:2] == 41:43` for Atlas packets.
The JSONL logs record packet type, sequence, peer, timestamp, address, length and chunk.
Logs include simulated drops separately from actual sends. There are no invented pcaps.

### Revised bandwidth and churn evidence

The result files in `results-netem-refactor/` are the historical Linux batch, before
IP-header accounting and bitmap expiration. The revised checkout passes 21 tests.
Two fresh Windows loopback captures each peak at 6,248 IP bytes in one second
(49.984 kbps). See [the verification log](results-bandwidth-churn/verification.txt)
for the exact capture windows and the replay showing the expired bitmap and retry.
A new Linux run awaits recovery of the WSL environment.

## Scope and remaining submission work

See [MINI_RFC.md](MINI_RFC.md) for the wire specification, algorithms, FSM and limitations.
The deterministic 64x64 map has 256 tiles of 4x4 cells; each cell is four bytes.
This gives 64-byte chunks and a 16 KiB map. The server limits its outbound traffic
to 6,250 bytes (50,000 bits) in any rolling one-second interval. Every datagram
counts its application bytes, 20-byte IPv4 header and 8-byte UDP header. The seeder
advertises support for requests of up to six chunks per datagram to spread this
overhead across chunks. The single-chunk request and response are still supported.

Review measured acceptance criteria in the generated data; completion alone does
not prove the asymmetric transfer-share target. Pacing is checked using integer
monotonic timestamps and IP byte counts recorded immediately after actual socket
sends. Earlier application-only logs cannot establish the IP-level limit. To
check a new capture, filter for `ip && udp.srcport == 9000` in Wireshark and use
the IP total length field (`ip.len`) for the one-second byte total.
The server now refreshes its unchanging bitmap less often and clients probe the
server less often, reserving more of the limited bandwidth for data.
The implementation is a starting
point for the team's own design and experiments. Prepare the team's proposal,
report, slides and actual demo video; no submission, external upload, or video link
has been fabricated. The supplied brief has conflicting RFC length limits
(four pages in Project 1 versus five to eight in final-phase instructions); confirm
the required phase with the instructor before formatting the final document.
