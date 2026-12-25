# Testing Atlas-CASP

Run commands from `P2P-CASP/p2p-casp`. The suite uses standard-library `unittest`.

```sh
python3 -B -m unittest discover -s tests -v
```

- `test_casp.py` covers wire format, map integrity, pacing, all four portable scenarios, and Linux harness validation.
- `test_roles.py` checks retry through an alternate peer after 500 ms and server verification of the map root.
- `test_processes.py` starts the split server and peer CLIs and the original `casp.py client` entry point over real localhost UDP sockets.

## Linux or WSL2 packet captures

The portable tests run without root. The capture suite requires Python 3.10+, `iproute2`, and `tcpdump`. Use a fresh network namespace so the queue discipline applies only to the experiment.

```sh
sudo unshare --net -- python3 -B linux_netem.py --loopback-up --runs 1 --output results-netem-smoke
```

Check `results-netem-smoke/MEASUREMENTS.md` for `1/1` in baseline, loss, delay, and churn. Then run five repetitions per scenario in a new directory.

```sh
sudo unshare --net -- python3 -B linux_netem.py --loopback-up --runs 5 --output results-netem-refactor
find results-netem-refactor -name trace.pcap -size +0c | wc -l
```

Expect `5/5` for each scenario in `results-netem-refactor/MEASUREMENTS.md` and 20 nonempty captures. `acceptance.json` has the per-run checks, and `measurements.csv` has the per-client data. On WSL2, the checkout is normally under `/mnt/d/networking/proj/P2P-CASP/p2p-casp`.
