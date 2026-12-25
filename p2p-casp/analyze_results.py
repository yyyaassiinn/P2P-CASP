"""Check recorded portable experiment acceptance criteria without inventing data."""
import argparse
import collections
import csv
import json
import math
import statistics
from pathlib import Path

from casp import IPV4_UDP_HEADER_BYTES, ONE_SECOND_NS, SERVER_RATE_BYTES_PER_SECOND


def check_pacing(events, rate=SERVER_RATE_BYTES_PER_SECOND):
    """Check the IPv4 byte budget and spacing using actual send timestamps."""
    previous = None
    count = 0
    window = collections.deque()
    window_bytes = 0
    for event in events:
        if event['direction'] != 'send':
            continue
        stamp = event.get('send_monotonic_ns')
        ip_bytes = event.get('outbound_ip_bytes')
        if not isinstance(stamp, int) or not isinstance(ip_bytes, int) or event.get('rate_limit_bps') != rate:
            return None
        if ip_bytes != event['bytes'] + IPV4_UDP_HEADER_BYTES or ip_bytes <= IPV4_UDP_HEADER_BYTES:
            return False
        if previous is not None and stamp-previous < math.ceil(ip_bytes*ONE_SECOND_NS/rate):
            return False
        while window and stamp-window[0][0] >= ONE_SECOND_NS:
            _, expired_bytes = window.popleft()
            window_bytes -= expired_bytes
        window_bytes += ip_bytes
        if window_bytes > rate:
            return False
        window.append((stamp, ip_bytes))
        previous = stamp
        count += 1
    return True if count >= 2 else None


def analyze(root):
    rows = []
    linux_measurements = []
    modes = set()
    for scenario in ('baseline', 'loss', 'delay', 'churn'):
        for folder in sorted((root/scenario).glob('run-*')):
            run = json.loads((folder/'run.json').read_text())
            description = run.get('simulation', '')
            linux_run = description.startswith('Linux')
            if linux_run:
                # Preserve every peer, even when a killed or failed process has no metrics.
                by_id = {client['peer_id']: client for client in run['clients']}
                exit_codes = run.get('exit_codes', [])
                for peer_id in range(1, 5):
                    client = by_id.get(peer_id, {})
                    exit_code = exit_codes[peer_id] if len(exit_codes) > peer_id else None
                    killed = scenario == 'churn' and peer_id == 2 and run.get('peer_2_killed')
                    record = dict(client, peer_id=peer_id, scenario=scenario, run=folder.name,
                                  seed=run.get('seed'), exit_code=exit_code,
                                  status='killed' if killed else 'finished' if exit_code == 0 and client else 'failed')
                    if 'mean_rtt_per_peer' in record:
                        record['mean_rtt_per_peer'] = json.dumps(record['mean_rtt_per_peer'], sort_keys=True)
                    linux_measurements.append(record)
            modes.add('Linux netem' if description.startswith('Linux') else
                      'independent baseline' if description.startswith('none;') else 'portable simulation')
            clients = [c for c in run['clients'] if not (scenario == 'churn' and c['peer_id'] == 2)]
            expected = {1, 3, 4} if scenario == 'churn' else {1, 2, 3, 4}
            complete = ({c['peer_id'] for c in clients} == expected
                        and all(c['verified'] and c['chunks'] == 256 for c in clients))
            times = [c['completion_time_ms'] for c in clients if c['completion_time_ms'] is not None]
            counts = collections.Counter()
            for log in folder.glob('packets-[1-4].jsonl'):
                with log.open() as stream:
                    for line in stream:
                        event = json.loads(line)
                        if event['direction'] == 'receive' and event['type'] == 'CHUNK_DATA' and event['peer_id']:
                            counts[event['peer_id']] += 1
            share = (counts[3]+counts[4])/sum(counts.values()) if counts else 0
            duplicates = max((c['duplicate_ratio'] for c in clients), default=0)
            with (folder/'packets-0.jsonl').open() as stream:
                pacing_ok = check_pacing(json.loads(line) for line in stream)
            passed = complete and pacing_ok is True
            if linux_run:
                passed &= run.get('success') is True
            if scenario == 'baseline':
                passed &= len(times) == 4 and max(times) < 5000
            elif scenario == 'loss':
                passed &= duplicates <= .02
            elif scenario == 'delay':
                passed &= share > .75
            rows.append(dict(scenario=scenario, run=folder.name, complete=complete,
                             run_completion_ms=max(times) if times else None,
                             duplicate_ratio=duplicates, unimpaired_p2p_share=share,
                             server_pacing_ok=pacing_ok, acceptance_passed=bool(passed)))
    if linux_measurements:
        fields = ('scenario', 'run', 'seed', 'peer_id', 'status', 'exit_code', 'verified', 'chunks',
                  'completion_time_ms', 'p2p_transfer_ratio', 'duplicate_chunk_count', 'duplicate_ratio',
                  'signaling_overhead', 'mean_rtt_per_peer', 'request_timeouts', 'sent_bytes', 'received_bytes')
        with (root/'measurements.csv').open('w', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=fields, extrasaction='ignore')
            writer.writeheader()
            writer.writerows(linux_measurements)
    linux = modes == {'Linux netem'}
    lines = ['# Experiment measurements', '',
             ('Linux tc/netem with independent processes and genuine tcpdump captures.' if linux else
              'Unimpaired real localhost UDP sockets: one server and four independent client processes.'
              if modes == {'independent baseline'} else
              'Real localhost UDP sockets with seeded application-level impairments; not Linux netem.'), '',
             '| Scenario | Runs passed | Run completion min/median/max (ms) |',
             '|---|---|---|']
    for scenario in ('baseline', 'loss', 'delay', 'churn'):
        selected = [r for r in rows if r['scenario'] == scenario]
        times = [r['run_completion_ms'] for r in selected if r['run_completion_ms'] is not None]
        if times:
            lines.append(f'| {scenario} | {sum(r["acceptance_passed"] for r in selected)}/{len(selected)} | '
                         f'{min(times):.1f} / {statistics.median(times):.1f} / {max(times):.1f} |')
    lines.extend(['', 'A run completes when the last surviving client gets its final verified chunk.',
                  'Churn excludes the intentionally disconnected peer 2. Full checks are in acceptance.json.',
                  ('Kernel/netem seed support is recorded in environment.json; the final student report remains separate.' if linux else
                   'Linux netem, genuine .pcap evidence, and the final student report remain separate validation tasks.'), ''])
    (root/'acceptance.json').write_text(json.dumps(rows, indent=2), encoding='utf-8')
    (root/'MEASUREMENTS.md').write_text('\n'.join(lines), encoding='utf-8')
    print('\n'.join(lines))
    return rows


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', nargs='?', default='results')
    analyze(Path(parser.parse_args().results))
