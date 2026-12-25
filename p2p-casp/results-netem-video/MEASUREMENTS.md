# Experiment measurements

Linux tc/netem with independent processes and genuine tcpdump captures.

| Scenario | Runs passed | Run completion min/median/max (ms) |
|---|---|---|
| baseline | 1/1 | 4662.2 / 4662.2 / 4662.2 |
| loss | 1/1 | 7422.7 / 7422.7 / 7422.7 |
| delay | 1/1 | 6941.4 / 6941.4 / 6941.4 |
| churn | 1/1 | 5110.1 / 5110.1 / 5110.1 |

A run completes when the last surviving client gets its final verified chunk.
Churn excludes the intentionally disconnected peer 2. Full checks are in acceptance.json.
Kernel/netem seed support is recorded in environment.json; the final student report remains separate.
