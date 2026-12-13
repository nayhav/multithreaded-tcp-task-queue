# Recorded benchmark runs

These runs used IPv4 loopback on a Windows x64 machine with an AMD Ryzen 7 5700U and 16 logical processors. The OS reported build 22631.6199. The server was a Release build with MSVC 19.44.35215.0 and Ninja. The benchmark used CPython 3.11.9. The JSON files record the precise client clock, run timestamps, server binary hash, and individual case outcomes.

## Sustained `STATS` matrix

The [per-trial and summary tables](windows-loopback-sustained.md) come from the [raw sustained runs](windows-loopback-sustained.json). The matrix uses a separate server per trial, three repetitions, and a seeded shuffle of case order within each repetition. Both modes use 1, 2, 4, 8, and 12 logical clients, four workers, two pending slots, an empty 256-slot task queue, a 1 s client deadline, and a 5 s server message deadline. The two pending slots keep admission overload visible once workers are occupied. The client deadline lets the pending sessions expire before the server's idle read deadline on already admitted sessions. The warm-up target is 1 s and the measured command window is 10 s. Initial persistent admission and post-cutoff activity have separate counters.

The clock is `QueryPerformanceCounter` through `time.perf_counter_ns`, with a reported 100 ns resolution. Reported latency uses histogram upper bounds, and the timer resolution gives no estimate for network timing accuracy. The tables list successful-reply percentiles per trial and their minima and maxima across trials. An unlisted response status has a count of zero, and “At cutoff” is the number of client loops that stayed active through the end of the window. `BUSY` replies in churn signal pending-queue rejection. Client timeouts have several possible causes, including server waits and delays in the host TCP stack or the Python client scheduler.

Use the [Release build in the Windows quick start](../../README.md#quick-start-on-windows), then run these commands from the project root in PowerShell with an attached console. Reproduction outputs go under `build-win/`. The archived JSON retains the executable paths and arguments recorded on the benchmark machine.

```powershell
python benchmarks/run.py --server .\build-win\queue_server.exe --host 127.0.0.1 `
  --workers 4 --pending-capacity 2 --task-capacity 256 --server-timeout-ms 5000 --timeout-ms 1000 `
  --clients 1 2 4 8 12 --mode persistent churn --operation stats --duration-seconds 10 `
  --warmup-seconds 1 --repeats 3 --shuffle-seed 42 --output .\build-win\windows-loopback-sustained.json
python benchmarks/summarize.py .\build-win\windows-loopback-sustained.json `
  --output .\build-win\windows-loopback-sustained.md
```

### What the longer trials showed

- **Four persistent clients.** The three 10 s windows completed 154,166, 164,097, and 177,326 `STATS` requests. The median rate was **16,409.7 completed requests/s**, with a range of 15,416.6–17,732.6 requests/s and per-trial p99 of 0.521–0.532 ms. The earlier ~18.5k/s result came from two roughly 0.17 s windows. The longer runs used the same Release binary, a fixed-window runner, and a longer client deadline. They showed a lower rate in every trial. The runs give no basis to assign the difference to any one change.
- **Persistent admission above four clients.** All trials at 8 and 12 requested clients kept four command clients active through the cutoff. At 8, two clients received `BUSY` and two timed out waiting for `READY` in each trial. At 12, six received `BUSY` and two timed out in each trial. The table marks these as partial-load trials. Their command rate describes the four admitted clients, and their admission failures appear separately.
- **Connection churn.** Median completed rates rose from 65.8 requests/s with one client to 452.1 with four, 641.8 with eight, and 699.8 with 12. The 8- and 12-client rate ranges overlapped. The three trials at 12 recorded 3,229–3,966 `BUSY` replies each, compared with 1,283–1,658 at eight. This establishes pending-queue rejection under load. Connection setup, teardown, the host TCP stack, and client scheduling all contribute to the measured churn results. The runs cannot attribute the latency spikes or throughput differences to any one of those factors.
- **Window accounting.** All 30 trials ran a 1 s warm-up and a full 10 s measured window. There were zero measured client non-timeout errors and three measured client timeouts, all in two-client churn. Two expired before `READY` and one while reading a command reply. Another 94 command replies and four timeouts were observed after the cutoff and are recorded separately. The largest measured spread between clients' first attempts in a trial was 1.113 ms.

The read-only `STATS` payload, shared client/server machine, and IPv4 loopback define the scope of these numbers. For a resume, a reproducible statement is “Measured a median 16.4k completed `STATS` requests/s at p99 ≤0.54 ms across three 10 s Windows loopback trials with four persistent clients and four server workers.” That describes this workload and setup.

### Correctness checks

```powershell
python -m unittest discover -s benchmarks -p 'test_*.py' -v
ctest --test-dir build-win -C Release --output-on-failure
```

All five benchmark accounting checks passed. The Release integration suite passed 14 tests and skipped the POSIX-only descriptor-exhaustion case on Windows. The raw sustained report was checked for all 30 expected configuration and trial combinations, exact window lengths, completion and timeout accounting, histogram percentile ranks, and matching runner and server checksums.

## Earlier fixed-count runs

### Reproduction commands

Run these commands from the repository root after building the Release server. The archived runs used an earlier version of the benchmark runner. The commands below use its current fixed-count mode with the recorded workload settings.

```powershell
$common = @('--server', 'build-win/queue_server.exe', '--host', '127.0.0.1',
  '--workers', '4', '--server-timeout-ms', '5000', '--timeout-ms', '500',
  '--mode', 'persistent', 'churn', '--warmup-seconds', '0.3')
python benchmarks/run.py @common --pending-capacity 2 --task-capacity 256 --clients 2 4 12 `
  --operation stats --operations-per-client 800 --repeats 2 --output .\build-win\windows-loopback-stats.json
python benchmarks/run.py @common --pending-capacity 8 --task-capacity 256 --clients 12 `
  --operation stats --operations-per-client 800 --repeats 1 --output .\build-win\windows-loopback-pending8.json
python benchmarks/run.py @common --pending-capacity 2 --task-capacity 1 --clients 4 `
  --operation push-pop --payload-bytes 64 --operations-per-client 200 --repeats 1 `
  --output .\build-win\windows-loopback-push-pop.json
```

### `STATS` matrix with two pending connections

The [raw matrix](windows-loopback-stats.json) contains two repetitions. The table reports ranges across those repetitions and rounds percentiles to three decimal places. All completed commands returned `STATS`. The timed command phases recorded zero non-timeout errors.

| Mode | Clients | Completed / planned per run | Completed ops/s | p50 / p95 / p99 (ms) | `BUSY` during measurement | Timeouts during measurement |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| Persistent | 2 | 1,600 / 1,600 | 16,239–18,336 | 0.094–0.102 / 0.178–0.192 / 0.225–0.269 | 0 | 0 |
| Persistent | 4 | 3,200 / 3,200 | 18,482–18,503 | 0.196–0.200 / 0.341–0.348 / 0.433–0.459 | 0 | 0 |
| Persistent | 12 | 3,200 / 9,600 | 17,778–18,363 | 0.196–0.204 / 0.348–0.355 / 0.433–0.459 | 0 | 0 |
| Churn | 2 | 1,584–1,600 / 1,600 | 108–205 | 11.583–14.120 / 16.219–16.543 / 28.802–30.565 | 0 | 0–16 |
| Churn | 4 | 3,199–3,200 / 3,200 | 407–499 | 1.212–1.911 / 16.874–21.829 / 26.609–36.528 | 0 | 0–1 |
| Churn | 12 | 6,739–6,779 / 9,600 | 441–448 | 11.583–13.843 / 30.565 / 35.110–122.247 | 2,821–2,861 | 0 |

With 12 persistent clients, each repetition admitted four, rejected six with `BUSY`, and timed out waiting for the greeting on two. The four admitted connections held their workers throughout the initial admission phase. The similar four- and 12-client operation rates describe those admitted connections. The rejected and timed-out clients never reached the measured command phase.

Connection churn completed fewer commands per second and had higher measured latency than connection reuse. The churn timing includes TCP setup and admission, so extra connection work is a plausible contributor. The runs did not isolate TCP handling, server scheduling, and Python client scheduling. Increasing churn concurrency from four to 12 produced thousands of `BUSY` responses without a consistent increase in completed throughput. The wide p99 range at 12 clients shows why the raw runs and timeout counts matter when comparing tail latency.

### Increasing pending capacity from two to eight

The [pending-capacity comparison](windows-loopback-pending8.json) repeated the 12-client case once with eight pending slots. Persistent admission still yielded four `READY` replies. All eight remaining clients timed out waiting for admission, compared with six `BUSY` replies and two timeouts in each two-slot run.

With churn, the larger pending FIFO returned four `BUSY` replies and completed 9,413 of 9,600 attempts, compared with 6,739–6,779 completions with two pending slots. The wider queue run also recorded 183 timeouts and completed 342 commands/s, compared with 441–448 commands/s in the two-slot runs. The recorded timeouts comprised 166 waiting for admission and 17 waiting for a reply. Queuing more attempts instead of rejecting them immediately can extend a closed-loop run. This single comparison did not isolate the effect of capacity from run-to-run changes in scheduling and socket behavior.

### `PUSH` and `POP` with one task slot

The [mixed-operation run](windows-loopback-push-pop.json) used four clients and planned 800 commands per mode. Latency in the table covers successful operations.

| Mode | Completed | `PUSHED` | `TASK` | `FULL` | `EMPTY` | `BUSY` | Timeouts | Completed / successful ops/s | p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| Persistent | 800 | 206 | 206 | 194 | 194 | 0 | 0 | 18,149 / 9,347 | 0.196 / 0.341 / 0.408 |
| Churn | 784 | 227 | 226 | 165 | 166 | 1 | 15 | 158 / 91 | 2.068 / 24.101 / 27.684 |

The pending FIFO governs socket admission. The one-slot task queue governs whether an admitted client's command can submit or retrieve a task. Counting every command reply as a successful transfer would overstate useful work in both modes.
