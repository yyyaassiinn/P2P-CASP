"""Linux-only real tc/netem and tcpdump harness. Run explicitly as root in a test VM."""
import argparse
import errno
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path
from protocol import CHUNKS

PROJECT = Path(__file__).resolve().parent


def validate_run(out, scenario, exit_codes, killed, capture_ok):
    """A finished process is not necessarily a successful experiment."""
    survivors = {1, 3, 4} if scenario == 'churn' else {1, 2, 3, 4}
    errors, clients = [], []
    if scenario == 'churn' and not killed:
        errors.append('peer 2 was not killed at half completion')
    for peer, code in enumerate(exit_codes):
        if peer == 2 and scenario == 'churn' and killed and code == -9:
            continue
        if code != 0:
            errors.append(f'process {peer} exited with {code}')
    for peer in sorted(survivors):
        try:
            metrics = json.loads((out/f'metrics-{peer}.json').read_text())
            clients.append(dict(metrics, scenario=scenario))
            if metrics['peer_id'] != peer or metrics['chunks'] != 256 or not metrics['verified']:
                errors.append(f'peer {peer} incomplete or unverified')
            if (out/f'map-{peer}.bin').read_bytes() != b''.join(CHUNKS):
                errors.append(f'peer {peer} map mismatch')
        except (OSError, ValueError, KeyError) as exc:
            errors.append(f'peer {peer} missing/invalid output: {exc}')
    if not capture_ok:
        errors.append('capture missing, unreadable, or empty')
    return dict(scenario=scenario, success=not errors, errors=errors, clients=clients,
                exit_codes=exit_codes, peer_2_killed=killed, capture_valid=capture_ok,
                simulation='Linux tc/netem; independent processes; genuine tcpdump capture')


def command(*args):
    subprocess.run(args, check=True)


def received_chunk_count(log_path):
    """Read a live JSONL log, retrying on the next poll if no data is available."""
    try:
        lines = log_path.read_text(encoding='utf-8').splitlines()
    except FileNotFoundError:
        return 0
    except OSError as exc:
        if exc.errno != errno.ENODATA:
            raise
        return 0

    chunks = set()
    for line in lines:
        try:
            event = json.loads(line)
            if event['direction'] == 'receive' and event['type'] == 'CHUNK_DATA':
                chunks.update(event.get('chunks') or (event['chunk'],))
        except (ValueError, KeyError):
            pass  # The client may still be writing the last line.
    return len(chunks)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runs', type=int, default=5)
    p.add_argument('--duration', type=float, default=20)
    p.add_argument('--output', default='results-netem')
    p.add_argument('--loopback-up', action='store_true', help='bring up loopback in a fresh network namespace')
    args = p.parse_args()
    if args.runs < 1 or args.duration <= 0:
        p.error('runs and duration must be positive')
    if sys.platform != 'linux' or os.geteuid() != 0:
        p.error('requires Linux root: sudo python3 linux_netem.py')
    if not all(shutil.which(tool) for tool in ('tc', 'tcpdump')):
        p.error('install iproute2 and tcpdump first')
    if args.loopback_up:
        command('ip', 'link', 'set', 'lo', 'up')
    help_result = subprocess.run(['tc', 'qdisc', 'add', 'dev', 'lo', 'root', 'netem', 'help'],
                                 capture_output=True, text=True)
    supports_seed = 'seed' in help_result.stdout+help_result.stderr
    output_root = Path(args.output).resolve()
    output_root.mkdir(parents=True, exist_ok=True)
    (output_root/'environment.json').write_text(json.dumps(dict(
        python=sys.version, platform=platform.platform(), netem_seed_supported=supports_seed,
        tc_version=subprocess.check_output(['tc', '-V'], text=True)), indent=2))
    if not supports_seed:
        print('tc lacks seed support: netem randomness is kernel-selected; recorded as unseeded.', flush=True)
    # Refuse to overwrite an existing user qdisc on loopback.
    existing = subprocess.check_output(['tc', 'qdisc', 'show', 'dev', 'lo'], text=True)
    if any(line and 'noqueue' not in line for line in existing.splitlines()):
        p.error('loopback already has a qdisc; use a clean test VM')
    failed = False
    for scenario in ('baseline', 'loss', 'delay', 'churn'):
        for repeat in range(args.runs):
            out = (Path(args.output)/scenario/f'run-{repeat+1}').resolve()
            out.mkdir(parents=True, exist_ok=True)
            processes, handles, capture = [], [], None
            installed = False
            killed = False
            seed_args = ['seed', str(361+repeat)] if supports_seed else []
            try:
                if scenario == 'loss':
                    command('tc', 'qdisc', 'add', 'dev', 'lo', 'root', 'netem', 'loss', '5%', *seed_args)
                    installed = True
                elif scenario == 'delay':
                    command('tc', 'qdisc', 'add', 'dev', 'lo', 'root', 'handle', '1:', 'prio')
                    installed = True
                    command('tc', 'qdisc', 'add', 'dev', 'lo', 'parent', '1:3', 'handle', '30:',
                            'netem', 'delay', '100ms', '20ms', *seed_args)
                    for port in (9101, 9102):
                        command('tc', 'filter', 'add', 'dev', 'lo', 'protocol', 'ip', 'parent', '1:',
                                'prio', '1', 'u32', 'match', 'ip', 'protocol', '17', '0xff',
                                'match', 'ip', 'sport', str(port), '0xffff', 'flowid', '1:3')
                capture = subprocess.Popen(['tcpdump', '-U', '-i', 'lo', '-w', str(out/'trace.pcap'),
                                            'udp', 'and', 'portrange', '9000-9104'],
                                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                time.sleep(.3)
                if capture.poll() is not None:
                    raise RuntimeError('tcpdump failed to start')
                for peer in range(5):
                    log = (out/f'console-{peer}.txt').open('w')
                    handles.append(log)
                    cmd = [sys.executable, str(PROJECT/('server.py' if peer == 0 else 'peer.py')),
                           '--port', str(9000 if peer == 0 else 9100+peer), '--id', str(peer),
                           '--output', str(out), '--duration', str(args.duration)]
                    processes.append(subprocess.Popen(cmd, cwd=PROJECT, stdout=log, stderr=subprocess.STDOUT))
                deadline = time.monotonic()+args.duration
                while time.monotonic() < deadline and any(x.poll() is None for x in processes):
                    if (scenario == 'churn' and not killed
                            and received_chunk_count(out/'packets-2.jsonl') >= len(CHUNKS) // 2):
                        processes[2].kill()
                        killed = True
                    time.sleep(.02)
                for proc in processes:
                    proc.wait(timeout=3)
            finally:
                for proc in processes:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()
                if capture is not None:
                    capture.terminate()
                    capture.communicate(timeout=5)
                for handle in handles:
                    handle.close()
                if installed:
                    command('tc', 'qdisc', 'del', 'dev', 'lo', 'root')
            inspected = subprocess.run(['tcpdump', '-n', '-r', str(out/'trace.pcap'), '-c', '1'],
                                       capture_output=True, text=True)
            capture_ok = inspected.returncode == 0 and 'UDP' in inspected.stdout
            result = validate_run(out, scenario, [proc.returncode for proc in processes], killed, capture_ok)
            result['seed'] = 361+repeat if supports_seed else None
            (out/'run.json').write_text(json.dumps(result, indent=2), encoding='utf-8')
            failed |= not result['success']
            print(scenario, repeat+1, 'PASS' if result['success'] else 'FAIL', result['errors'], flush=True)
    from analyze_results import analyze
    checks = analyze(Path(args.output))
    failed |= any(not row['acceptance_passed'] for row in checks)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
