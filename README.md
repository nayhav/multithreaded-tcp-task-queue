# TCP Task Queue

A C++17 TCP server and command-line client for sharing an in-memory, first-in, first-out task queue. Clients submit text tasks with `push`, take the oldest task with `pop`, and check queue depth and capacity with `stats`. The project demonstrates how a network service bounds concurrent work, handles TCP message framing, and responds when it reaches capacity.

## Quick start on Windows

The build and tests below were verified on Windows x64 with MSVC and Ninja. The code also has a POSIX socket implementation. Linux and macOS builds are unverified.

- Visual Studio 2022 or Build Tools with the **Desktop development with C++** workload
- CMake 3.20 or later and Ninja on `PATH`
- Python 3.8 or later on `PATH` for tests and benchmarks. For a C++-only build, configure a separate directory with `-DBUILD_TESTING=OFF` and omit the Python option.

From the project root in an x64 Visual Studio Developer PowerShell, run the following commands.

```powershell
$python = Get-Command python -CommandType Application | Select-Object -First 1 -ExpandProperty Source
cmake -S . -B build-win -G Ninja -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON "-DPython3_EXECUTABLE=$python"
cmake --build build-win
```

Start the server in one terminal. Press Ctrl+C to stop it.

```powershell
.\build-win\queue_server.exe --host 127.0.0.1 --port 5555 --workers 4 --pending-capacity 16 --task-capacity 256 --timeout-ms 5000
```

From the same project directory in a second terminal, submit, inspect, and retrieve a task.

```powershell
.\build-win\queue_client.exe --host 127.0.0.1 --port 5555 push "run backup"
.\build-win\queue_client.exe --host 127.0.0.1 --port 5555 stats
.\build-win\queue_client.exe --host 127.0.0.1 --port 5555 pop
```

Each CLI command opens one connection. Pass options before the command and quote task text containing spaces. Both programs accept `--help`. Client exits are `0` for a successful response (including an empty queue), `2` for a server error response, and `1` for an argument, connection, or protocol error.

## Architecture

```mermaid
flowchart LR
    clients[TCP clients] --> accept[Accept loop]
    accept --> pending[Bounded pending-connection FIFO]
    pending --> workers[Fixed worker pool]
    workers --> tasks[Bounded in-memory task FIFO]
```

- **Connection admission.** The accept loop hands sockets to a bounded pending-connection queue. If it fills, the server attempts to send `Q1 ERR BUSY` and closes the excess connection. The operating system maintains a separate TCP listen backlog.
- **Fixed worker pool.** Each worker handles one connection at a time. It sends `Q1 OK READY` on admission and processes requests in order. The protocol uses LF-delimited frames, handles partial reads and writes, and applies deadlines to socket I/O. Shutdown stops admission, cancels active socket waits, and joins the workers.
- **Bounded task queue.** A mutex protects each push, pop, and depth snapshot. A full task queue returns `Q1 ERR FULL`, while an empty pop returns `Q1 OK EMPTY`. Workers release the task lock before sending replies.

### Protocol example

The server sends `READY` before the client sends its first request. Each line below ends in LF. The task queue starts empty with a capacity of 256.

| Direction | Line |
| --- | --- |
| Server → client | `Q1 OK READY` |
| Client → server | `Q1 PUSH run backup` |
| Server → client | `Q1 OK PUSHED` |
| Client → server | `Q1 STATS` |
| Server → client | `Q1 OK STATS 1 256` |
| Client → server | `Q1 POP` |
| Server → client | `Q1 OK TASK run backup` |

See the [Q1 protocol specification](docs/protocol.md) for request grammar, byte limits, and error responses.

### Configuration

| Option | Applies to | Default | Values |
| --- | --- | --- | --- |
| `--host` | Both | `127.0.0.1` | IPv4 or IPv6 address or resolvable hostname. The server binds one address. |
| `--port` | Both | `5555` | `1`–`65535`. The server also accepts `0` and logs the assigned port. |
| `--timeout-ms` | Both | Server `5000`, client `10000` | `1`–`60000`. I/O deadlines per message and a client connect deadline after address resolution. |
| `--workers` | Server | `4` | `1`–`64` active connections. |
| `--pending-capacity` | Server | `16` | `1`–`1024` accepted connections waiting for a worker. |
| `--task-capacity` | Server | `256` | `1`–`10000` queued tasks. |

## Tests

```powershell
ctest --test-dir build-win -C Release --output-on-failure
python -m unittest discover -s benchmarks -p 'test_*.py' -v
```

CTest starts real servers on ephemeral loopback ports and covers FIFO behavior, concurrent clients, admission and task limits, malformed frames, disconnects, and shutdown. On Windows, use an attached console to exercise shutdown and expect the POSIX descriptor-exhaustion case to skip. The benchmark accounting tests run separately and need no server.

## Benchmarks

Four persistent clients and four workers completed a median **16.4k `STATS` requests/s** across **three 10-second trials**. Individual trials had **0.521–0.532 ms p99** latency. The Python load generator and Release server shared one Windows x64 machine over IPv4 loopback. `STATS` is a small read-only exchange. Task transfers use `PUSH` and `POP`. These numbers describe the local benchmark workload.

Run a short benchmark and render its report with the commands below. Both outputs go in the build directory.

```powershell
python benchmarks/run.py --server .\build-win\queue_server.exe --clients 1 4 --mode persistent churn --duration-seconds 1 --warmup-seconds 0.2 --timeout-ms 1000 --output .\build-win\benchmark-smoke.json
python benchmarks/summarize.py .\build-win\benchmark-smoke.json --output .\build-win\benchmark-smoke.md
```

See the [methodology](benchmarks/README.md), [trial tables and reproduction commands](benchmarks/results/README.md), and [raw sustained results](benchmarks/results/windows-loopback-sustained.json).

## Limitations

- Tasks live in memory and disappear when the server stops. Payloads are limited to 4000 printable ASCII bytes.
- Idle connections occupy workers until a read deadline, so they can delay or block admission of other clients.
- A lost reply leaves the outcome of a `PUSH` or `POP` uncertain. Retrying a `PUSH` can add a duplicate. A `POP` can remove a task the client never receives.
- The service uses plaintext and has no authentication. Its default loopback binding suits local use.

## Repository layout

| Path | Contents |
| --- | --- |
| [`src/`](src/) | Server, CLI, socket abstraction, protocol parser, and task queue. |
| [`docs/`](docs/) | Wire protocol specification. |
| [`tests/`](tests/) | TCP integration tests run by CTest. |
| [`benchmarks/`](benchmarks/) | Load runner, report generator, and metric-accounting tests. |
| [`benchmarks/results/`](benchmarks/results/) | Archived benchmark JSON, tables, and commands. |
| [`CMakeLists.txt`](CMakeLists.txt) | Build targets and CTest configuration. |
