"""Run real localhost UDP sockets with seeded outbound loss/delay simulation."""
import argparse
import csv
import json
import statistics
import threading
import time
from pathlib import Path
from server import Server
from peer import Peer


def run_once(scenario, output, seed=1, timeout=20):
    output = Path(output)
    stop = threading.Event()
    server = Server(('127.0.0.1', 0), output, seed=seed)
    tracker = server.sock.getsockname()
    clients = [Peer(i, ('127.0.0.1', 0), output, tracker,
                    loss=.05 if scenario == 'loss' else 0,
                    delay=100 if scenario == 'delay' and i in (1, 2) else 0,
                    jitter=20 if scenario == 'delay' and i in (1, 2) else 0,
                    seed=seed) for i in range(1, 5)]
    if scenario == 'loss':
        server.loss = .05
    nodes = [server] + clients
    threads = [threading.Thread(target=n.run, kwargs=dict(duration=timeout, stop=stop,
                               stop_at_half=scenario == 'churn' and n.id == 2)) for n in nodes]
    started = time.monotonic()
    for t in threads:
        t.start()
    survivors = [c for c in clients if not (scenario == 'churn' and c.id == 2)]
    try:
        while time.monotonic()-started < timeout:
            if all(c.verified for c in survivors):
                break
            time.sleep(.01)
    finally:
        stop.set()
        for t in threads:
            t.join()
    results = [c.summary() for c in clients]
    for result in results:
        result.update(scenario=scenario, seed=seed)
    (output / 'run.json').write_text(json.dumps(dict(scenario=scenario, seed=seed,
        simulation='seeded outbound impairment; not Linux netem',
        success=all(c.verified for c in survivors), clients=results), indent=2), encoding='utf-8')
    return results


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--scenario', choices=['baseline', 'loss', 'delay', 'churn', 'all'], default='baseline')
    p.add_argument('--runs', type=int, default=5)
    p.add_argument('--seed', type=int, default=361)
    p.add_argument('--timeout', type=float, default=20)
    p.add_argument('--output', default='results')
    args = p.parse_args()
    rows = []
    scenarios = ['baseline', 'loss', 'delay', 'churn'] if args.scenario == 'all' else [args.scenario]
    for scenario in scenarios:
        for repeat in range(args.runs):
            rows.extend(run_once(scenario, Path(args.output)/scenario/f'run-{repeat+1}',
                                 args.seed+repeat, args.timeout))
            print(f'{scenario} run {repeat+1}: ' + ', '.join(
                f"peer {r['peer_id']}={r['chunks']}/256" for r in rows[-4:]), flush=True)
    # Refresh aggregate artifacts from all runs already in this output directory.
    rows = [client for path in sorted(Path(args.output).glob('*/run-*/run.json'))
            for client in json.loads(path.read_text(encoding='utf-8'))['clients']]
    scenarios = [name for name in ('baseline', 'loss', 'delay', 'churn')
                 if any(r['scenario'] == name for r in rows)]
    fields = ['scenario', 'seed', 'peer_id', 'chunks', 'verified', 'completion_time_ms',
              'p2p_transfer_ratio', 'duplicate_chunk_count', 'duplicate_ratio', 'signaling_overhead',
              'request_timeouts', 'sent_bytes', 'received_bytes']
    with (Path(args.output)/'measurements.csv').open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fields, extrasaction='ignore')
        writer.writeheader()
        writer.writerows(rows)
    summaries = []
    for scenario in scenarios:
        data = [r for r in rows if r['scenario'] == scenario]
        times = [r['completion_time_ms'] for r in data if r['completion_time_ms'] is not None]
        summary = dict(scenario=scenario, completed=len(times), expected=len(data)-(len(data)//4 if scenario == 'churn' else 0),
                       min_ms=min(times) if times else None, median_ms=statistics.median(times) if times else None,
                       max_ms=max(times) if times else None)
        summaries.append(summary)
    (Path(args.output)/'summary.json').write_text(json.dumps(summaries, indent=2), encoding='utf-8')
    # Portable SVG plot; no external plotting packages required.
    bars = []
    maximum = max((s['max_ms'] or 1) for s in summaries)
    for i, s in enumerate(summaries):
        x = 100 + i*145
        height = 220*(s['median_ms'] or 0)/maximum
        bars.append(f'<rect x="{x}" y="{280-height}" width="65" height="{height}" fill="#2563eb"/>'
                    f'<text x="{x}" y="305">{s["scenario"]}</text>'
                    f'<text x="{x}" y="{265-height}">{s["median_ms"] or 0:.0f} ms</text>')
    (Path(args.output)/'completion.svg').write_text(
        '<svg xmlns="http://www.w3.org/2000/svg" width="760" height="340">'
        '<rect width="100%" height="100%" fill="white"/>'
        '<g font-family="sans-serif" font-size="14" fill="#111827">'
        '<text x="30" y="30">Median completion time (seeded socket simulation)</text>'
        + ''.join(bars) + '</g></svg>', encoding='utf-8')
    print(json.dumps(summaries, indent=2))


if __name__ == '__main__':
    main()
