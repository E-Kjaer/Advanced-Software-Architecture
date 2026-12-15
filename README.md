# Gel Production Line: Advanced Software Architecture

A simulated gel production line with one sealer and three tappers, coordinated by a Production Control System (PCS). When the sealer reports that it is overloaded, the PCS stops the tappers on the same line, and starts them again once the sealer has recovered. The project measures how long that reaction takes.

Github link: https://github.com/E-Kjaer/Advanced-Software-Architecture

## How it works

| Compose service | Source | Role |
| --- | --- | --- |
| `coordination-system` | [src/pcs](src/pcs) | The PCS. Starts the machines and reacts to overloads using the configuration in Redis. |
| `sealer` | [src/gel_sealer](src/gel_sealer) | Simulated sealer (machine 1). Sends a series of overload events. |
| `tapper-1`, `tapper-2`, `tapper-3` | [src/gel_tapper](src/gel_tapper) | Simulated tappers. Obey `START` and `STOP` commands. |
| `kafka` | `apache/kafka` image | Carries all messages between the PCS and the machines. |
| `kafka-init` | [src/scripts/kafka-setup.sh](src/scripts/kafka-setup.sh) | Creates the Kafka topics, then exits. |
| `redis` | `redis` image | Stores which machines are on which line, and the overload rule. |
| `redis-init` | [src/scripts/redis-setup.sh](src/scripts/redis-setup.sh) | Loads that configuration into Redis, then exits. |

Machines report their status on the `sealers-messages` and `tappers-messages` topics. The PCS sends commands on the `sealers-commands` and `tappers-commands` topics.

## Prerequisites

- Docker with Docker Compose v2
- Ports `6379` and `9092` free on your machine
- Python 3, only for analysing the results

The commands below are for a Unix-like shell. On Windows, use WSL or Git Bash. Run them from the repository root.

## Running the system

### 1. Start everything

For a short trial run of 20 overloads:

```bash
OVERLOAD_MESSAGE_COUNT=20 OVERLOAD_MESSAGE_INTERVAL_MS=200 docker compose up --build
```

This starts Redis and Kafka, loads the production line configuration into Redis, creates the Kafka topics, and then starts the PCS and the machines.

With plain `docker compose up --build`, the sealer sends 1000 overloads one second apart, which takes about 17 minutes.

### 2. Check that it works

```bash
docker compose logs -f sealer tapper-1
```

After a 5 second warm-up, `tapper-1` should receive a `STOP` command for each overload. When the sealer prints `Sent 20 overload messages`, the tapper should receive a `START`. Press `Ctrl+C` to stop following the logs.

The services also write log files to `src/logging/`:

| File | Contents |
| --- | --- |
| `pcs.log` | Overloads received and handled by the PCS |
| `sealer.log` | Every overload event sent |
| `tapper1.log`, `tapper2.log`, `tapper3.log` | The tapper's resulting status for each command received |

### 3. Stop

The containers keep running after the last overload. To stop them:

```bash
docker compose down
```

## Settings

These environment variables can be used when starting the system:

| Variable | Default | Meaning |
| --- | --- | --- |
| `OVERLOAD_MESSAGE_COUNT` | `1000` | Number of overload events to send. Must be at least 1. |
| `OVERLOAD_MESSAGE_INTERVAL_MS` | `1000` | Time between overload events |
| `BENCHMARK_WARMUP_MS` | `5000` | Wait before the first overload event |

## Running the latency experiment

The latency is the time from the sealer sending an overload event to a tapper having reacted to the resulting `STOP` command.

The number of machines is simulated through the overload rate, with each machine contributing one overload per second. The system always runs one sealer and three tappers.

| Simulated machines | `OVERLOAD_MESSAGE_INTERVAL_MS` |
| --- | --- |
| 10 | 1000 |
| 25 | 400 |
| 50 | 200 |
| 100 | 100 |

1. Stop the system and remove the old logs. New runs are appended to existing files, and mixing runs gives wrong latencies. Copy any logs you want to keep first.

   ```bash
   docker compose down && rm -f src/logging/*.log
   ```

2. Start a run, here for 100 machines:

   ```bash
   OVERLOAD_MESSAGE_COUNT=1000 OVERLOAD_MESSAGE_INTERVAL_MS=100 docker compose up -d --build
   ```

3. Wait until `docker compose logs sealer` shows `Sent 1000 overload messages`.

4. Install the analysis dependencies (first time only):

   ```bash
   python3 -m venv .venv && .venv/bin/pip install -r tools/requirements.txt
   ```

5. Analyse the logs:

   ```bash
   .venv/bin/python tools/analyze_latency.py --sealer src/logging/sealer.log --tapper src/logging/tapper1.log --csv latency.csv --plot latency.png --distribution-plot latency-distribution.png
   ```

This prints the minimum, maximum, mean, median and percentiles. `--csv`, `--plot` and `--distribution-plot` are optional. Our own results are in [tools/Batch 1](tools/Batch%201) and [tools/Batch 2](tools/Batch%202).

## Troubleshooting

| Problem | Fix |
| --- | --- |
| Tappers never receive commands, or `pcs.log` says `has no line_id in config` | The configuration was not loaded into Redis. Check `docker compose logs redis-init`, then run `docker compose down` and start the system again. |
| Containers keep restarting with `Unable to bootstrap from kafka:9092` | Kafka is not running. Run `docker compose down`, then start the system again. |
| A port or container name is already in use | Stop whatever is using port `6379` or `9092`, or remove the old container with that name. |

## Repository structure

| Path | Contents |
| --- | --- |
| [src/docker-compose.yaml](src/docker-compose.yaml) | Deployment for the whole system |
| [src](src) | Source code for the PCS, sealer and tappers, and the setup scripts |
| [src/tools](/src/tools) | Latency analysis script and experiment results |
| [UPPAAL](UPPAAL) | UPPAAL model of the system |
| [report](report) | LaTeX source for the group report |
| [.github/workflows](.github/workflows) | CI/CD and hand-in workflows |

## Building the report

With Docker running:

```bash
docker compose -f report/docker-compose-latex.yml run --rm latex groupreport
```

The PDF is written to `report/GroupTemplate/main.pdf`. The hand-in workflow on GitHub also builds the report and packages it with the source code.
