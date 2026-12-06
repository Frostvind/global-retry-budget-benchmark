# Global Retry Budget Benchmark

A benchmark for global retry budgets in microservices: how should one fixed
budget of retries be shared between the services of a workflow? It runs Online Boutique on a local kind cluster. Four services (frontend, checkout, shipping, recommendation) retry failed calls, and every retry needs a token from a central coordinator that holds the budget: a token bucket with refill rate β (tokens/s) and capacity C. The coordinator shares the budget with a strategy:

- `equal`: one bucket per service with a fixed share β/4, C/4.
- `fcfs`: one shared bucket: first come, first served.
- `adaptive`: one bucket per service; the shares are recomputed every second from the failure rates the services observe.

The Envoy sidecars inject faults from seeded hashes, so every strategy meets
the same faults on the same carts. The main metric is M_order(391), the
time until 391 orders have been created (lower is better).

## Requirements

- Docker (reference: Docker Desktop 28.3.2, 16 CPUs, 10 GB memory, Intel Core i9-9980HK)
- [kind](https://kind.sigs.k8s.io) (reference: v0.33.0) and kubectl
- Python 3.11 or newer (standard library only)
- Internet access for the first setup, and about 2.5 GB of disk per experiment

## Running

```sh
./run.sh check                  # offline: list the batches and runs of both experiments
./run.sh basis                  # 104 runs, about 9 hours
./run.sh scarcity               # 216 runs, about 19 hours
./run.sh all                    # both, about 28 hours
./run.sh setup                  # only create the cluster, build the images and deploy
./run.sh stop                   # scale the benchmark to zero (the cluster stays)
./run.sh summary results/basis  # analyse a results directory again
```

`basis`, `scarcity` and `all` set up the kind cluster `retry-budget` first. Options: `--strategies equal,fcfs,adaptive,mystrategy` compares other strategies, and `--out DIR` (`basis` and `scarcity` only) replaces
`results/<experiment>`. Delete the cluster with `kind delete cluster --name retry-budget`.

If a run stops, run the same command again: finished runs are kept, and failed runs are repeated automatically. The metric is a time, so keep the computer quiet: charger connected, no heavy applications, no other kind clusters.

## The two experiments

Both use the same workload and faults, with every setting in `experiments/*.toml`: 1,371 workflows per run, 4 virtual users, 3 fault profiles (homogeneous, heterogeneous, changing) and at most 3 attempts per call.

- Basis
  - Question: which strategy is fastest?
  - Budget: β = 6 tokens/s, C = 12.
  - Runs: 10 blocks, 90 runs + 14 controls.
- Scarcity
  - Question: does that depend on how scarce the budget is?
  - Budget: β = 3, 6 and 12 tokens/s, C = 12.
  - Runs: 8 blocks, 216 runs.

A block is a set of runs that share a seed, and with it the same carts and faults. Strategies are compared within blocks. The controls are runs without
faults, without retries and with an unlimited budget.

## Results

The analysis is in `results/<experiment>/analysis/summary.md`. For each budget level and fault profile, it gives the mean M_order of every strategy, the paired differences with 95% block-bootstrap intervals, and the mechanism behind them. Every run is validated before it counts: the logs, the coordinator's ledger and the recomputed fault decisions must agree. Runs whose frontend used unusually much CPU are flagged, because the computer was probably busy. Consider running those blocks again.

## Testing a new strategy

1. In `services/rb-coordinator/coordinator.go`, add a name next to `PolicyEqual`, `PolicyFCFS` and `PolicyAdaptive`, and a case in `New` that creates its buckets. For shares that change over time, follow `adaptive` (`reallocate`). A strategy may use only what the services report, never the configured fault rates.
2. Add the name to `POLICIES` in `benchmark/config.py`.
3. Run the tests (Go in Docker):

   ```sh
   docker run --rm -v "$PWD/services":/src golang:1.23.0-bookworm \
     sh -c 'cd /src/rb-coordinator && go test -race ./... && cd /src/rbclient && go test -race ./...'
   ```

4. Run an experiment with the new strategy next to the others:

   ```sh
   ./run.sh basis --strategies equal,fcfs,adaptive,mystrategy --out results/basis-mystrategy
   ```

## Repository layout

- `run.sh`: the one script.
- `experiments/`: the two experiments.
- `benchmark/`: planning, running, validation and analysis (Python).
- `services/`: the coordinator, the retry library and the four modified Online Boutique services.
- `deploy/`: the Kubernetes manifests.
- `workload/`: the k6 load generator.

## License

Written by Victor Månsson, 14th September 2026, under the Apache License 2.0
(`LICENSE`). Two parts come from others:

- The four services in `services/` are modified Online Boutique services (Google LLC, Apache License 2.0). Each changed file says so under Google's copyright header, and `benchmark/products.json` is Online Boutique's product catalog.
- `deploy/online-boutique/` holds unchanged manifests from the ECSA 2026 artifact (CC BY 4.0).

`NOTICE` gives the full attributions.
