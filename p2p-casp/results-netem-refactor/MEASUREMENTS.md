# Experiment measurements

Linux tc/netem with independent processes and genuine tcpdump captures.

| Scenario | Runs passed | Run completion min/median/max (ms) |
|---|---|---|
| baseline | 5/5 | 4317.1 / 4326.3 / 4366.4 |
| loss | 5/5 | 6659.0 / 6724.4 / 8277.5 |
| delay | 5/5 | 6810.1 / 6857.3 / 6917.7 |
| churn | 5/5 | 5125.2 / 5162.6 / 5181.5 |

A run completes when the last surviving client gets its final verified chunk.
Churn excludes the intentionally disconnected peer 2. Full checks are in acceptance.json.
Kernel/netem seed support is recorded in environment.json; the final student report remains separate.
