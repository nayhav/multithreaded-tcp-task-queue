# Loopback benchmarks

The benchmark drives the Q1 protocol from Python 3.8 or later using only its standard library. It launches a fresh `queue_server` on an ephemeral loopback port for each combination of workload mode, client count, and repetition. The CTest correctness suite runs separately.

## Run the sustained matrix

Build the Release server using the [Windows quick start](../README.md#quick-start-on-windows), then run these PowerShell commands from the project root.

```powershell
python benchmarks/run.py --server .\build-win\queue_server.exe --clients 1 2 4 8 12 `
  --timeout-ms 1000 --duration-seconds 10 --warmup-seconds 1 --repeats 3 --shuffle-seed 42 `
  --output .\build-win\bench.json
python benchmarks/summarize.py .\build-win\bench.json --output .\build-win\bench.md
```

An attached Windows console lets the runner stop the server with a control event. The runner records whether it requested graceful shutdown or forcibly terminated the process. For a quicker smoke run, use the [README example](../README.md#benchmarks).

| Option | Default | Meaning |
| --- | --- | --- |
| `--mode` | `persistent churn` | One or both connection modes. |
| `--clients` | `2 4 12` | Matrix of logical client counts. Each client has one thread and at most one operation in flight. |
| `--workers` | `4` | Server worker count. |
| `--pending-capacity` | `2` | Server FIFO capacity for accepted connections waiting for a worker. |
| `--task-capacity` | `256` | Server task queue capacity. Each case starts with an empty queue. |
| `--host` | `127.0.0.1` | Numeric loopback address, also used for the server bind. |
| `--server-timeout-ms` | `5000` | Server per-message I/O deadline. |
| `--timeout-ms` | `250` | Client deadline for initial persistent admission or one operation attempt. |
| `--operation` | `stats` | `stats` or `push-pop`. |
| `--payload-bytes` | `64` | Printable task payload used by `push-pop`. |
| `--duration-seconds` | Off | Fixed shared measurement window. |
| `--operations-per-client` | `1000` when no duration is supplied | Alternative attempt limit per client. Use an even count for `push-pop`. |
| `--warmup-seconds` | `0.5` | Target warm-up window, followed by any in-flight warm-up operation. Set `0` to omit warm-up traffic. |
| `--repeats` | `1` | Runs the full matrix this many times. |
| `--shuffle-seed` | Off | Seed for reproducibly shuffling the matrix within each repetition. |
| `--output` | stdout | JSON output path. The parent directory must exist. |

## Workloads

- **Persistent.** All clients attempt admission together. Connections that receive `READY` stay open while the other admission attempts finish. Admitted clients reuse their connection through warm-up and measurement. A client that receives `BUSY`, times out during admission, or loses its session stops issuing commands. Initial connection attempts and their outcomes are recorded separately. A persistent client occupies its worker even while idle. With every worker occupied, a waiting client can run out of time before it receives `READY`. When the pending FIFO fills, further connections can receive `BUSY`.
- **Churn.** Each attempt opens a socket, waits for `READY`, sends one command, reads one reply, and closes. `BUSY` ends the attempt before a command is sent. A pending connection can be admitted as soon as a previous session exits, so both admission and operation results reflect connection turnover.
- **`stats`.** Each measured operation sends `Q1 STATS`. This is a small, read-only exchange that takes a mutex-protected snapshot of queue depth and capacity. Task-transfer measurements use `PUSH` and `POP`.
- **`push-pop`.** Each client alternates one `PUSH` and one `POP`, starting with `PUSH`. A churn client uses a different connection for each command. Clients operate on the same queue and may pop another client's task. `PUSHED` and `TASK` count as successful operations and are reported separately. `FULL` and `EMPTY` are completed replies without a successful transfer. A small task capacity makes these outcomes more likely. An interrupted or rejected attempt may leave one side of a pair unexecuted.

## Timing and accounting

Server startup, initial persistent admission, warm-up, measurement, and teardown are distinct. Both modes warm up with `STATS` so the task queue starts the measured phase empty. The runner waits for in-flight warm-up attempts to finish before releasing the measurement barrier. For persistent overload, a client timeout shorter than the server read timeout helps admitted sessions stay open while the other clients finish their admission attempts.

- **Shared interval.** A barrier timestamps the start of each phase with Python's monotonic `perf_counter_ns` after all client threads are ready. With `--duration-seconds`, clients start attempts in the half-open interval `[start, cutoff)`. In-flight attempts retain their original deadlines and may finish after the cutoff. Sends, valid replies, errors, and timeouts are counted in the interval where the client observes them. Only in-window events contribute to throughput or measured latency. Events at or after the cutoff go in `after_cutoff`. If all clients stop first, the runner records the shorter elapsed interval and flags the trial as having no sustained completions. The older fixed-count mode measures through the last client's finish.
- **Throughput and coverage.** Completed operations divided by measured seconds is throughput. A valid command reply, including `FULL`, `EMPTY`, or a server error, completes an operation. `STATS`, `PUSHED`, and `TASK` separately count as successes for their commands. Admission `BUSY` ends an attempt before a command is sent. A timeout or transport failure without a command reply adds no completion. The rate still reflects time spent on failed attempts inside the window. The stop reasons show how many clients sustained offered load through the cutoff. Treat `partial_client_count` as the rate of the participating subset. `no_sustained_completions` trials still report their counters and elapsed duration.
- **Latency.** Persistent latency starts just before the command write and ends when Python observes the complete response frame. Churn latency also includes TCP connect, the pending wait, and `READY`. Validation determines whether a frame contributes a sample. Connection closure is excluded from a latency sample, although closing each connection before the next churn attempt can affect throughput. Per-trial series cover completed commands, successful commands, and admission replies. Missing replies yield timeout or error counts without command samples.
- **Percentiles.** Nearest rank is calculated over fixed histogram buckets. The result is the upper bound of the bucket containing the rank. Buckets have 1 µs steps at small latencies and grow by about 1% at higher latencies. The finite bounds extend past 60 seconds, with a separate overflow bucket. An empty series or a rank in the overflow bucket yields `null`. Measured series retain sparse bucket counts and the JSON lists the bounds in nanoseconds. The summary reports the range of individual trials' percentiles. A percentile for pooled samples requires merging their bucket counts first.
- **Diagnostics.** The report records client stop reasons, first-attempt spread, and client-process CPU time across each phase and its drain. CPU time is coarse diagnostic context for interpreting shared host costs. It includes time until the parent collects the worker results. Measuring server CPU or attributing individual timeouts would require separate instrumentation. Client errors are grouped by stage, exception type, and native error code when present. A valid `Q1 ERR TIMEOUT` contributes to both command response counts and the server timeout count.

Client metric storage is prepared before the barrier and aggregated after the phase. Per-attempt timing, socket management, parsing, histogram updates, thread scheduling, and Python runtime costs still influence the load the runner can generate. This closed-loop benchmark lets each client wait for its reply before issuing another command. Tail percentiles describe the completed replies the client observed under that load. Inspect client timeouts and admission failures alongside them.

## Verification and interpretation

```powershell
python -m unittest discover -s benchmarks -p 'test_*.py' -v
```

The JSON contains the invocation, settings, server and runner SHA-256 hashes, actual listening port, exit status, and runtime and clock details. Every trial starts a fresh server. Loopback avoids a physical network path, and the Python client and C++ server share CPU and OS resources. The host's TCP state, cache state, and background scheduling carry across trials. See the [recorded results](results/README.md) for measurements and exact commands.
