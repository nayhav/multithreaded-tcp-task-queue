"""Run local Q1 workloads against a fresh queue_server for each matrix case."""

import argparse
from bisect import bisect_left
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import platform
import queue
import random
import re
import signal
import socket
import subprocess
import sys
import threading
import time


NS_PER_SECOND = 1_000_000_000
OTHER_ERRORS = ("BAD_REQUEST", "VERSION", "LINE_TOO_LONG", "TRUNCATED", "TIMEOUT")
STATUSES = ("READY", "BUSY", "STATS", "PUSHED", "TASK", "EMPTY", "FULL", *OTHER_ERRORS)
SUCCESS = {"STATS": "STATS", "PUSH": "PUSHED", "POP": "TASK"}
COMMAND_ERRORS = {b"Q1 ERR " + status.encode(): status for status in OTHER_ERRORS}
STATS_REPLY = re.compile(rb"Q1 OK STATS ([0-9]{1,5}) ([0-9]{1,5})")
TASK_REPLY = re.compile(rb"Q1 OK TASK [\x20-\x7e]{1,4000}")


def latency_bounds():
    bounds = [1_000]
    while bounds[-1] < 60 * NS_PER_SECOND:
        bounds.append(bounds[-1] + max(1_000, bounds[-1] // 100))
    return tuple(bounds)


LATENCY_BOUNDS_NS = latency_bounds()


class Histogram:
    def __init__(self):
        self.bins = [0] * (len(LATENCY_BOUNDS_NS) + 1)

    def add(self, elapsed_ns):
        self.bins[bisect_left(LATENCY_BOUNDS_NS, elapsed_ns)] += 1

    def merge(self, other):
        for i, count in enumerate(other.bins):
            self.bins[i] += count

    def summary(self, include_buckets=False):
        count = sum(self.bins)
        summary = {"samples": count, "overflow_samples": self.bins[-1]}
        for name, percent in (("median_ms", 50), ("p95_ms", 95), ("p99_ms", 99)):
            rank = (count * percent + 99) // 100
            summary[name] = None
            for bound, in_bin in zip(LATENCY_BOUNDS_NS, self.bins):
                if rank == 0:
                    break
                rank -= in_bin
                if rank <= 0:
                    summary[name] = bound / 1_000_000
                    break
        if include_buckets:
            summary["bucket_counts"] = {i: count for i, count in enumerate(self.bins) if count}
        return summary


class Metrics:
    def __init__(self):
        self.attempted = 0
        self.sent = 0
        self.completed = 0
        self.successful = 0
        self.responses = Counter()
        self.errors = Counter()
        self.timeouts = Counter()
        self.admission_latency = Histogram()
        self.completed_latency = Histogram()
        self.successful_latency = Histogram()

    def merge(self, other):
        self.attempted += other.attempted
        self.sent += other.sent
        self.completed += other.completed
        self.successful += other.successful
        self.responses.update(other.responses)
        self.errors.update(other.errors)
        self.timeouts.update(other.timeouts)
        self.admission_latency.merge(other.admission_latency)
        self.completed_latency.merge(other.completed_latency)
        self.successful_latency.merge(other.successful_latency)

    def record_reply(self, command, status, elapsed_ns):
        self.responses[status] += 1
        self.completed += 1
        self.completed_latency.add(elapsed_ns)
        if status == SUCCESS[command]:
            self.successful += 1
            self.successful_latency.add(elapsed_ns)
        elif status == "TIMEOUT":
            self.timeouts["server_read"] += 1
        elif status not in ("FULL", "EMPTY"):
            self.errors["server_" + status] += 1

    def counts(self):
        return {
            "attempted_operations": self.attempted,
            "sent_operations": self.sent,
            "completed_operations": self.completed,
            "successful_operations": self.successful,
            "tasks_pushed": self.responses["PUSHED"],
            "tasks_popped": self.responses["TASK"],
            "response_counts": {status: self.responses[status] for status in STATUSES},
            "error_count": sum(self.errors.values()),
            "errors_by_kind": dict(self.errors),
            "timeout_count": sum(self.timeouts.values()),
            "timeouts_by_stage": dict(self.timeouts),
        }

    def summary(self, seconds, planned=None, include_buckets=False):
        return {
            **self.counts(),
            "duration_seconds": seconds,
            "planned_operations": planned,
            "skipped_operations": None if planned is None else planned - self.attempted,
            "completed_operations_per_second": self.completed / seconds if seconds else None,
            "successful_operations_per_second": self.successful / seconds if seconds else None,
            "latency": {
                "admission_responses": self.admission_latency.summary(include_buckets),
                "completed_operations": self.completed_latency.summary(include_buckets),
                "successful_operations": self.successful_latency.summary(include_buckets),
            },
        }


class ClientPhase:
    def __init__(self, timed):
        self.during = Metrics()
        self.after = Metrics() if timed else None
        self.cutoff = None
        self.first_attempt = None
        self.stop_reason = None

    def record_attempt(self, started):
        if self.cutoff is not None and started >= self.cutoff:
            return False
        if self.first_attempt is None:
            self.first_attempt = started
        self.during.attempted += 1
        return True

    def at(self, observed):
        if self.cutoff is not None and observed >= self.cutoff:
            return self.after
        return self.during

    def record_failure(self, stage, error):
        metrics = self.at(time.perf_counter_ns())
        if isinstance(error, (socket.timeout, TimeoutError)):
            metrics.timeouts[stage] += 1
        else:
            code = getattr(error, "winerror", None) or getattr(error, "errno", None)
            kind = f"{stage}_{type(error).__name__}"
            metrics.errors[f"{kind}_{code}" if code is not None else kind] += 1


class ProtocolError(Exception):
    pass


def remaining_seconds(deadline):
    remaining = deadline - time.perf_counter_ns()
    if remaining <= 0:
        raise socket.timeout("deadline expired")
    return remaining / NS_PER_SECOND


class Session:
    def __init__(self, sock):
        self.sock = sock
        self.buffer = bytearray()

    def close(self):
        self.sock.close()

    def read_line(self, deadline):
        while True:
            newline = self.buffer.find(b"\n")
            if newline != -1:
                observed = time.perf_counter_ns()
                if observed >= deadline:
                    raise socket.timeout("deadline expired")
                line = bytes(self.buffer[:newline])
                del self.buffer[:newline + 1]
                return line, observed
            space_left = 4097 - len(self.buffer)
            if space_left == 0:
                raise ProtocolError("reply exceeds line limit")
            self.sock.settimeout(remaining_seconds(deadline))
            chunk = self.sock.recv(space_left)
            if not chunk:
                if self.buffer:
                    raise ProtocolError("truncated reply")
                raise EOFError("connection closed before reply")
            self.buffer.extend(chunk)


def reply_status(command, line):
    if command == "STATS":
        match = STATS_REPLY.fullmatch(line)
        if match:
            depth, capacity = map(int, match.groups())
            if depth <= capacity and 0 < capacity <= 10_000:
                return "STATS"
    elif command == "PUSH":
        if line == b"Q1 OK PUSHED":
            return "PUSHED"
        if line == b"Q1 ERR FULL":
            return "FULL"
    elif command == "POP":
        if TASK_REPLY.fullmatch(line):
            return "TASK"
        if line == b"Q1 OK EMPTY":
            return "EMPTY"
    if line in COMMAND_ERRORS:
        return COMMAND_ERRORS[line]
    raise ProtocolError("unexpected command reply")


def admit(family, address, started, deadline, phase):
    sock = None
    ready = False
    stage = "connect"
    try:
        sock = socket.socket(family, socket.SOCK_STREAM)
        sock.settimeout(remaining_seconds(deadline))
        sock.connect(address)
        stage = "admission_read"
        session = Session(sock)
        greeting, observed = session.read_line(deadline)
        if greeting == b"Q1 OK READY":
            status = "READY"
        elif greeting == b"Q1 ERR BUSY":
            status = "BUSY"
        else:
            raise ProtocolError("unexpected admission reply")
        metrics = phase.at(observed)
        metrics.responses[status] += 1
        metrics.admission_latency.add(observed - started)
        ready = status == "READY"
        return session if ready else None
    except (OSError, EOFError, ProtocolError) as error:
        phase.record_failure(stage, error)
    finally:
        if sock is not None and not ready:
            sock.close()
    return None


def exchange(session, command, data, started, deadline, phase):
    stage = "request_write"
    try:
        session.sock.settimeout(remaining_seconds(deadline))
        session.sock.sendall(data)
        phase.at(time.perf_counter_ns()).sent += 1
        stage = "response_read"
        line, observed = session.read_line(deadline)
        status = reply_status(command, line)
        phase.at(observed).record_reply(command, status, observed - started)
        return status not in ("LINE_TOO_LONG", "TRUNCATED", "TIMEOUT")
    except (OSError, EOFError, ProtocolError) as error:
        phase.record_failure(stage, error)
    return False


def parallel_phase(pool, clients, work, cancelled, window_ns=None, planned=None, include_buckets=False):
    phases = [ClientPhase(window_ns is not None) for _ in range(clients)]
    started = 0
    cpu_start = 0

    def record_start():
        nonlocal started, cpu_start
        cpu_start = time.process_time_ns()
        started = time.perf_counter_ns()

    gate = threading.Barrier(clients + 1, action=record_start, timeout=10)

    def run_client(index):
        phase = phases[index]
        gate.wait()
        if window_ns is not None:
            phase.cutoff = started + window_ns
        phase.stop_reason = work(index, phase)
        return time.perf_counter_ns()

    try:
        jobs = [pool.submit(run_client, index) for index in range(clients)]
        gate.wait()
        ended = max(job.result() for job in jobs)
        client_cpu = time.process_time_ns() - cpu_start
    except BaseException:
        cancelled.set()
        gate.abort()
        raise

    aggregate, drain = Metrics(), Metrics()
    for phase in phases:
        aggregate.merge(phase.during)
        if phase.after is not None:
            drain.merge(phase.after)
    cutoff = started + window_ns if window_ns is not None else ended
    first_attempts = [phase.first_attempt for phase in phases if phase.first_attempt is not None]
    result = aggregate.summary((min(ended, cutoff) - started) / NS_PER_SECOND,
                               planned, include_buckets)
    result.update(
        target_duration_seconds=None if window_ns is None else window_ns / NS_PER_SECOND,
        drain_seconds=max(0, ended - cutoff) / NS_PER_SECOND,
        after_cutoff=drain.counts() if window_ns is not None else None,
        client_process_cpu_seconds_including_drain=client_cpu / NS_PER_SECOND,
        clients_with_attempts=len(first_attempts),
        clients_with_successes=sum(phase.during.successful > 0 for phase in phases),
        first_attempt_spread_ms=None if not first_attempts else
            (max(first_attempts) - min(first_attempts)) / 1_000_000,
        client_stop_reasons=dict(Counter(phase.stop_reason for phase in phases)),
    )
    return result


def run_case(args, mode, clients, port):
    ipv6 = args.host.version == 6
    family = socket.AF_INET6 if ipv6 else socket.AF_INET
    address = (str(args.host), port, 0, 0) if ipv6 else (str(args.host), port)
    timeout_ns = args.timeout_ms * 1_000_000
    warmup_ns = int(args.warmup_seconds * NS_PER_SECOND)
    measurement_ns = None if args.duration_seconds is None else int(args.duration_seconds * NS_PER_SECOND)
    stats = ("STATS", b"Q1 STATS\n")
    if args.operation == "stats":
        workload = (stats,)
    else:
        workload = (("PUSH", b"Q1 PUSH " + b"x" * args.payload_bytes + b"\n"),
                    ("POP", b"Q1 POP\n"))
    sessions = [None] * clients
    cancelled = threading.Event()

    def open_persistent(index, phase):
        started = time.perf_counter_ns()
        sessions[index] = admit(family, address, started, started + timeout_ns, phase)
        return "ready" if sessions[index] is not None else "not_admitted"

    def operate(index, request, phase, started):
        session = sessions[index]
        deadline = started + timeout_ns
        if mode == "churn":
            session = admit(family, address, started, deadline, phase)
            if session is None:
                return True
        command, data = request
        reusable = False
        try:
            reusable = exchange(session, command, data, started, deadline, phase)
        finally:
            if mode == "churn" or not reusable:
                session.close()
                sessions[index] = None
        return mode == "churn" or reusable

    def operate_loop(index, phase, requests, limit=None):
        if mode == "persistent" and sessions[index] is None:
            return "no_session"
        attempt = 0
        while limit is None or attempt < limit:
            if cancelled.is_set():
                return "cancelled"
            started = time.perf_counter_ns()
            if not phase.record_attempt(started):
                return "window_elapsed"
            if not operate(index, requests[attempt % len(requests)], phase, started):
                if phase.cutoff is not None and time.perf_counter_ns() >= phase.cutoff:
                    return "window_elapsed"
                return "session_lost"
            attempt += 1
        return "operation_limit"

    try:
        with ThreadPoolExecutor(max_workers=clients) as pool:
            admission = None
            if mode == "persistent":
                admission = parallel_phase(pool, clients, open_persistent, cancelled)
                admission["connection_attempts"] = clients
            warmed = parallel_phase(pool, clients, lambda i, phase: operate_loop(i, phase, (stats,)),
                                    cancelled, window_ns=warmup_ns)
            planned = None if measurement_ns is not None else clients * args.operations_per_client
            measured = parallel_phase(
                pool, clients, lambda i, phase: operate_loop(i, phase, workload, args.operations_per_client),
                cancelled, window_ns=measurement_ns, planned=planned, include_buckets=True,
            )
    finally:
        for session in sessions:
            if session is not None:
                session.close()
    participants = measured["client_stop_reasons"].get("window_elapsed", 0)
    if measurement_ns is None:
        load_status = "fixed_count"
    elif participants == 0 or measured["completed_operations"] == 0:
        load_status = "no_sustained_completions"
    elif participants < clients:
        load_status = "partial_client_count"
    else:
        load_status = "full_client_count"
    return {
        "mode": mode,
        "clients": clients,
        "load_status": load_status,
        "initial_admission": admission,
        "warmup": warmed,
        "measurement": measured,
    }


@contextmanager
def local_server(command):
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    with subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                          stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace",
                          creationflags=flags) as process:
        first_line = queue.Queue(maxsize=1)
        logs = deque(maxlen=16)

        def read_stderr():
            line = process.stderr.readline()
            logs.append(line.rstrip())
            first_line.put(line)
            for line in process.stderr:
                logs.append(line.rstrip())

        reader = threading.Thread(target=read_stderr, daemon=True)
        reader.start()
        server = {"command": command}
        try:
            try:
                line = first_line.get(timeout=10)
            except queue.Empty as error:
                raise RuntimeError("server did not report its listening port") from error
            match = re.match(r"INFO listening port=(\d+) ", line)
            if not match:
                raise RuntimeError(f"server startup failed: {line.strip() or 'no startup log'}")
            server["port"] = int(match[1])
            yield server
        finally:
            shutdown = "exited_before_stop"
            if process.poll() is None:
                try:
                    process.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
                    process.wait(timeout=3)
                    shutdown = "requested"
                except (OSError, subprocess.TimeoutExpired):
                    process.kill()
                    process.wait(timeout=3)
                    shutdown = "forced"
            reader.join()
            server.update(exit_code=process.returncode, shutdown=shutdown, stderr_tail=list(logs))


def integer_between(minimum, maximum):
    def parse(text):
        value = int(text)
        if not minimum <= value <= maximum:
            raise argparse.ArgumentTypeError(f"expected an integer from {minimum} to {maximum}")
        return value
    return parse


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path, help="path to the compiled queue_server")
    parser.add_argument("--host", type=ipaddress.ip_address, default="127.0.0.1", help="numeric loopback address")
    parser.add_argument("--workers", type=integer_between(1, 64), default=4)
    parser.add_argument("--pending-capacity", type=integer_between(1, 1024), default=2)
    parser.add_argument("--task-capacity", type=integer_between(1, 10000), default=256)
    parser.add_argument("--server-timeout-ms", type=integer_between(1, 60000), default=5000)
    parser.add_argument("--timeout-ms", type=integer_between(1, 60000), default=250,
                        help="client deadline for one operation or initial persistent admission")
    parser.add_argument("--clients", nargs="+", type=integer_between(1, 256), default=[2, 4, 12])
    parser.add_argument("--mode", nargs="+", choices=("persistent", "churn"), default=["persistent", "churn"])
    parser.add_argument("--operation", choices=("stats", "push-pop"), default="stats")
    parser.add_argument("--payload-bytes", type=integer_between(1, 4000), default=64)
    limit = parser.add_mutually_exclusive_group()
    limit.add_argument("--operations-per-client", type=integer_between(1, 10**9))
    limit.add_argument("--duration-seconds", type=float, help="shared fixed measurement window")
    parser.add_argument("--warmup-seconds", type=float, default=0.5)
    parser.add_argument("--repeats", type=integer_between(1, 100), default=1)
    parser.add_argument("--shuffle-seed", type=int, help="reproducibly shuffle case order within each repetition")
    parser.add_argument("--output", type=Path, help="write JSON here instead of stdout")
    args = parser.parse_args()
    if not args.server.is_file():
        parser.error(f"server binary does not exist: {args.server}")
    if args.output is not None and args.output.resolve() == args.server.resolve():
        parser.error("--output must differ from the server binary")
    if not args.host.is_loopback:
        parser.error("--host must be a numeric loopback address")
    if not math.isfinite(args.warmup_seconds) or not 0 <= args.warmup_seconds <= 60:
        parser.error("--warmup-seconds must be from 0 to 60")
    if args.duration_seconds is None:
        args.operations_per_client = args.operations_per_client or 1000
    elif not math.isfinite(args.duration_seconds) or not 0.001 <= args.duration_seconds <= 3600:
        parser.error("--duration-seconds must be from 0.001 to 3600")
    if args.operation == "push-pop" and args.operations_per_client is not None and args.operations_per_client % 2:
        parser.error("push-pop requires an even --operations-per-client")
    return args


def binary_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main():
    args = parse_args()
    clock = time.get_clock_info("perf_counter")
    if not clock.monotonic:
        raise RuntimeError("the performance counter must be monotonic")
    server_path = args.server.resolve()
    command = [str(server_path), "--host", str(args.host), "--port", "0",
               "--workers", str(args.workers), "--pending-capacity", str(args.pending_capacity),
               "--task-capacity", str(args.task_capacity), "--timeout-ms", str(args.server_timeout_ms)]
    report = {
        "schema_version": 2,
        "protocol": "Q1",
        "started_utc": datetime.now(timezone.utc).isoformat(),
        "invocation": [sys.executable, *sys.argv],
        "environment": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "processor": platform.processor(),
            "logical_cpu_count": os.cpu_count(),
            "python": platform.python_version(),
            "clock": "time.perf_counter_ns",
            "clock_implementation": clock.implementation,
            "clock_resolution_seconds": clock.resolution,
        },
        "server_sha256": binary_hash(server_path),
        "runner_sha256": binary_hash(Path(__file__)),
        "latency_bucket_upper_bounds_ns": LATENCY_BOUNDS_NS,
        "configuration": {
            "host": str(args.host), "workers": args.workers, "pending_capacity": args.pending_capacity,
            "task_capacity": args.task_capacity, "server_timeout_ms": args.server_timeout_ms,
            "client_timeout_ms": args.timeout_ms, "client_counts": args.clients, "modes": args.mode,
            "operation": args.operation, "payload_bytes": args.payload_bytes,
            "operations_per_client": args.operations_per_client, "warmup_seconds": args.warmup_seconds,
            "duration_seconds": args.duration_seconds,
            "repeats": args.repeats, "shuffle_seed": args.shuffle_seed,
        },
        "cases": [],
    }
    matrix = [(mode, clients) for mode in args.mode for clients in args.clients]
    random_order = random.Random(args.shuffle_seed) if args.shuffle_seed is not None else None
    try:
        for repetition in range(1, args.repeats + 1):
            order = matrix.copy()
            if random_order is not None:
                random_order.shuffle(order)
            for mode, clients in order:
                started = time.perf_counter_ns()
                with local_server(command) as server:
                    case = run_case(args, mode, clients, server["port"])
                case.update(repetition=repetition, server=server,
                            total_duration_seconds=(time.perf_counter_ns() - started) / NS_PER_SECOND)
                report["cases"].append(case)
                print(f"trial {repetition} {mode} {clients} clients: "
                      f"{case['measurement']['completed_operations']} completions, {case['load_status']}",
                      file=sys.stderr)
    finally:
        report["complete"] = len(report["cases"]) == len(matrix) * args.repeats
        encoded = json.dumps(report, indent=2, allow_nan=False) + "\n"
        if args.output is None:
            sys.stdout.write(encoded)
        else:
            args.output.write_text(encoded, encoding="utf-8")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, threading.BrokenBarrierError) as error:
        print(f"benchmark failed: {error}", file=sys.stderr)
        sys.exit(1)
