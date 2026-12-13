import concurrent.futures
import contextlib
import ctypes
import os
import queue
import re
import select
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
import unittest


SERVER, CLIENT = sys.argv[1:3]
del sys.argv[1:3]

WAIT = 5
READY = b"Q1 OK READY\n"


@contextlib.contextmanager
def running_server(*options, drain_logs=True, descriptor_limit=None):
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    command = [SERVER, "--port", "0", *options]
    if descriptor_limit is not None:
        command = [sys.executable, "-c", (
            "import os, resource, sys\n"
            "limit = int(sys.argv[1])\n"
            "resource.setrlimit(resource.RLIMIT_NOFILE, (limit, limit))\n"
            "os.execv(sys.argv[2], sys.argv[2:])\n"
        ), str(descriptor_limit), *command]
    with subprocess.Popen(
        command,
        stderr=subprocess.PIPE,
        text=True,
        creationflags=flags,
    ) as process:
        first_line = queue.Queue()
        logs = []

        def read_logs():
            first_line.put(process.stderr.readline())
            if drain_logs:
                logs.extend(process.stderr)

        reader = threading.Thread(target=read_logs, daemon=True)
        reader.start()
        try:
            line = first_line.get(timeout=WAIT)
            match = re.match(r"INFO listening port=(\d+) ", line)
            if not match:
                raise AssertionError(f"Server failed to start: {line.strip()}")
            yield process, int(match.group(1))
        except queue.Empty as error:
            raise AssertionError("Server did not report its port") from error
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=WAIT)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=WAIT)
            reader.join(timeout=WAIT)
            if sys.exc_info()[0] is not None and logs:
                sys.stderr.writelines(logs)


@contextlib.contextmanager
def peer(port, host="127.0.0.1"):
    with socket.create_connection((host, port), timeout=WAIT) as connection:
        with connection.makefile("rb") as stream:
            yield connection, stream


def console_stop_signal():
    if os.name != "nt":
        return signal.SIGTERM
    console_processes = (ctypes.c_ulong * 1)()
    if not ctypes.windll.kernel32.GetConsoleProcessList(console_processes, 1):
        raise unittest.SkipTest("Windows console required to deliver a control event")
    return signal.CTRL_BREAK_EVENT


class IntegrationTests(unittest.TestCase):
    def request(self, connection, stream, request, expected):
        connection.sendall(request)
        self.assertEqual(stream.readline(4098), expected)

    def run_client(self, port, *command, host="127.0.0.1"):
        return subprocess.run(
            [CLIENT, "--host", host, "--port", str(port), *command],
            capture_output=True,
            text=True,
            timeout=WAIT,
        )

    def test_cli_fifo_full_and_empty(self):
        with running_server("--task-capacity", "2") as (_, port):
            for command, code, expected in [
                (("push", "first task"), 0, "Q1 OK PUSHED\n"),
                (("push", " second task "), 0, "Q1 OK PUSHED\n"),
                (("stats",), 0, "Q1 OK STATS 2 2\n"),
                (("push", "rejected"), 2, "Q1 ERR FULL\n"),
                (("pop",), 0, "Q1 OK TASK first task\n"),
                (("push", "after pop"), 0, "Q1 OK PUSHED\n"),
                (("pop",), 0, "Q1 OK TASK  second task \n"),
                (("pop",), 0, "Q1 OK TASK after pop\n"),
                (("pop",), 0, "Q1 OK EMPTY\n"),
            ]:
                with self.subTest(command=command, expected=expected):
                    result = self.run_client(port, *command)
                    self.assertEqual(result.returncode, code, result.stderr)
                    self.assertEqual(result.stdout, expected if code == 0 else "")
                    self.assertEqual(result.stderr, expected if code == 2 else "")

    def test_concurrent_producers_and_consumers(self):
        client_count = 8
        tasks_per_client = 4
        capacity = client_count * tasks_per_client
        barrier = threading.Barrier(client_count, timeout=WAIT)

        def producer(index):
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                barrier.wait()
                for task_index in range(tasks_per_client):
                    task = f"producer-{index} task-{task_index}".encode("ascii")
                    self.request(connection, stream, b"Q1 PUSH " + task + b"\n", b"Q1 OK PUSHED\n")

        def consumer(_):
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                barrier.wait()
                tasks = []
                for _ in range(tasks_per_client):
                    connection.sendall(b"Q1 POP\n")
                    line = stream.readline()
                    self.assertTrue(line.startswith(b"Q1 OK TASK "), line)
                    tasks.append(line[len(b"Q1 OK TASK "):-1])
                return tasks

        with running_server("--workers", str(client_count), "--task-capacity", str(capacity)) as (_, port):
            with concurrent.futures.ThreadPoolExecutor(max_workers=client_count) as executor:
                list(executor.map(producer, range(client_count)))
                results = list(executor.map(consumer, range(client_count)))
            expected = [
                f"producer-{index} task-{task_index}".encode("ascii")
                for index in range(client_count)
                for task_index in range(tasks_per_client)
            ]
            self.assertCountEqual([task for tasks in results for task in tasks], expected)
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                self.request(connection, stream, b"Q1 STATS\n", f"Q1 OK STATS 0 {capacity}\n".encode())

    def test_concurrent_pushes_enforce_capacity(self):
        clients = 8
        capacity = 3
        barrier = threading.Barrier(clients, timeout=WAIT)

        def submit(index):
            task = f"task {index}".encode("ascii")
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                barrier.wait()
                connection.sendall(b"Q1 PUSH " + task + b"\n")
                reply = stream.readline()
                self.assertIn(reply, (b"Q1 OK PUSHED\n", b"Q1 ERR FULL\n"))
                return task, reply

        with running_server("--workers", str(clients), "--task-capacity", str(capacity)) as (_, port):
            with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as executor:
                accepted = [task for task, reply in executor.map(submit, range(clients))
                            if reply == b"Q1 OK PUSHED\n"]
            self.assertEqual(len(accepted), capacity)
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                self.request(connection, stream, b"Q1 STATS\n", b"Q1 OK STATS 3 3\n")
                replies = []
                for _ in range(capacity):
                    connection.sendall(b"Q1 POP\n")
                    replies.append(stream.readline())
                self.assertCountEqual(replies, [b"Q1 OK TASK " + task + b"\n" for task in accepted])
                self.request(connection, stream, b"Q1 POP\n", b"Q1 OK EMPTY\n")

    def test_worker_and_pending_connection_limits(self):
        with running_server("--workers", "1", "--pending-capacity", "1") as (_, port):
            with contextlib.ExitStack() as active_session:
                active, active_stream = active_session.enter_context(peer(port))
                self.assertEqual(active_stream.readline(), READY)
                with peer(port) as (waiting, waiting_stream):
                    with peer(port) as (_, busy_stream):
                        self.assertEqual(busy_stream.readline(), b"Q1 ERR BUSY\n")
                        self.assertEqual(busy_stream.read(1), b"")
                    result = self.run_client(port, "stats")
                    self.assertEqual(result.returncode, 2)
                    self.assertEqual(result.stderr, "Q1 ERR BUSY\n")
                    self.request(active, active_stream, b"Q1 STATS\n", b"Q1 OK STATS 0 256\n")
                    active_session.close()
                    self.assertEqual(waiting_stream.readline(), READY)
                    self.request(waiting, waiting_stream, b"Q1 POP\n", b"Q1 OK EMPTY\n")

    def test_fragmented_and_coalesced_frames(self):
        with running_server() as (_, port), peer(port) as (connection, stream):
            self.assertEqual(stream.readline(), READY)
            connection.sendall(b"Q1 PU")
            readable, _, _ = select.select([connection], [], [], 0.05)
            self.assertEqual(readable, [])
            connection.sendall(b"SH " + b"x" * 2000)
            connection.sendall(b"x" * 2000 + b"\nQ1 STATS\nQ1 POP\n")
            self.assertEqual(stream.readline(), b"Q1 OK PUSHED\n")
            self.assertEqual(stream.readline(), b"Q1 OK STATS 1 256\n")
            self.assertEqual(stream.readline(), b"Q1 OK TASK " + b"x" * 4000 + b"\n")

    def test_malformed_frames_leave_connection_usable(self):
        with running_server() as (_, port), peer(port) as (connection, stream):
            self.assertEqual(stream.readline(), READY)
            for line in (b"", b"Q1", b"Q1 POP extra", b"Q1 STATS\r", b"Q1 PUSH\tbad", b"Q1 PUSH ",
                         b"Q1 PUSH xxx\0", b"Q1 PUSH \xff", b"Q1 PUSH " + b"x" * 4001,
                         b"Q1 " + b"x" * 4093):
                self.request(connection, stream, line + b"\n", b"Q1 ERR BAD_REQUEST\n")
            self.request(connection, stream, b"Q2 POP\n", b"Q1 ERR VERSION\n")
            self.request(connection, stream, b"Q1 STATS\n", b"Q1 OK STATS 0 256\n")

    def test_oversized_and_truncated_frames_close_without_mutation(self):
        with running_server("--workers", "1") as (_, port):
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                self.request(connection, stream, b"Q1 PUSH " + b"x" * 4089, b"Q1 ERR LINE_TOO_LONG\n")
                self.assertEqual(stream.read(1), b"")
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                connection.sendall(b"Q1 PUSH unterminated")
                connection.shutdown(socket.SHUT_WR)
                self.assertEqual(stream.readline(), b"Q1 ERR TRUNCATED\n")
                self.assertEqual(stream.read(1), b"")
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                self.request(connection, stream, b"Q1 STATS\n", b"Q1 OK STATS 0 256\n")

    def test_reset_during_request_releases_worker(self):
        with running_server("--workers", "1") as (_, port):
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                connection.sendall(b"Q1 PUSH partial")
                linger = "HH" if os.name == "nt" else "ii"
                connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack(linger, 1, 0))
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                self.request(connection, stream, b"Q1 STATS\n", b"Q1 OK STATS 0 256\n")

    def test_read_timeout_releases_worker(self):
        with running_server("--workers", "1", "--timeout-ms", "750") as (_, port):
            with peer(port) as (connection, stream):
                self.assertEqual(stream.readline(), READY)
                connection.sendall(b"Q1 PUSH partial")
                with peer(port) as (waiting, waiting_stream):
                    self.assertEqual(stream.readline(), b"Q1 ERR TIMEOUT\n")
                    self.assertEqual(stream.read(1), b"")
                    self.assertEqual(waiting_stream.readline(), READY)
                    self.request(waiting, waiting_stream, b"Q1 POP\n", b"Q1 OK EMPTY\n")

    def test_client_reports_truncated_response(self):
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(WAIT)
            port = listener.getsockname()[1]
            with subprocess.Popen(
                [CLIENT, "--port", str(port), "--timeout-ms", "3000", "stats"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            ) as process:
                connection, _ = listener.accept()
                with connection, connection.makefile("rb") as stream:
                    connection.settimeout(WAIT)
                    connection.sendall(b"Q1 OK ")
                    connection.sendall(b"READY\n")
                    self.assertEqual(stream.readline(), b"Q1 STATS\n")
                    connection.sendall(b"Q1 OK STATS 0")
                output, error = process.communicate(timeout=WAIT)
                self.assertEqual(process.returncode, 1)
                self.assertEqual(output, "")
                self.assertIn("truncated", error)

    def test_configured_ipv6_host(self):
        try:
            with socket.socket(socket.AF_INET6) as probe:
                probe.bind(("::1", 0))
        except OSError as error:
            self.skipTest(f"IPv6 loopback is unavailable: {error}")
        with running_server("--host", "::1", "--task-capacity", "3") as (_, port):
            result = self.run_client(port, "stats", host="::1")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "Q1 OK STATS 0 3\n")

    def test_graceful_shutdown_with_active_and_pending_connections(self):
        stop_signal = console_stop_signal()
        with running_server("--workers", "1", "--pending-capacity", "1",
                            "--timeout-ms", "10000") as (process, port):
            with peer(port) as (_, active_stream):
                self.assertEqual(active_stream.readline(), READY)
                with peer(port) as (_, waiting_stream):
                    # Confirm that shutdown will exercise an accepted, queued socket.
                    with peer(port) as (_, probe_stream):
                        self.assertEqual(probe_stream.readline(), b"Q1 ERR BUSY\n")
                    process.send_signal(stop_signal)
                    self.assertEqual(process.wait(timeout=WAIT), 0)
                    self.assertEqual(active_stream.read(1), b"")
                    self.assertEqual(waiting_stream.read(1), b"")

    def test_graceful_shutdown_while_response_write_is_stalled(self):
        stop_signal = console_stop_signal()
        task_count = 2048
        task = b"x" * 4000
        with running_server("--workers", "2", "--task-capacity", str(task_count),
                            "--timeout-ms", "60000") as (process, port):
            with peer(port) as (admin, admin_stream), socket.socket() as slow:
                self.assertEqual(admin_stream.readline(), READY)
                for _ in range(task_count // 64):
                    admin.sendall((b"Q1 PUSH " + task + b"\n") * 64)
                    for _ in range(64):
                        self.assertEqual(admin_stream.readline(), b"Q1 OK PUSHED\n")

                slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
                slow.settimeout(WAIT)
                slow.connect(("127.0.0.1", port))
                with slow.makefile("rb") as stream:
                    self.assertEqual(stream.readline(), READY)
                    slow.sendall(b"Q1 POP\n" * task_count)
                    # A stable, partially consumed queue confirms that the worker has stopped making progress.
                    previous_depth = task_count
                    deadline = time.monotonic() + WAIT
                    while time.monotonic() < deadline:
                        admin.sendall(b"Q1 STATS\n")
                        reply = admin_stream.readline()
                        self.assertTrue(reply.startswith(b"Q1 OK STATS "), reply)
                        depth = int(reply.split()[3])
                        if 0 < depth < task_count and depth == previous_depth:
                            break
                        previous_depth = depth
                        time.sleep(0.2)
                    else:
                        self.fail("The slow client did not stall a response write")

                    process.send_signal(stop_signal)
                    self.assertEqual(process.wait(timeout=WAIT), 0)

    def test_undrained_stderr_does_not_block_admission(self):
        with running_server("--workers", "1", "--pending-capacity", "1", "--timeout-ms", "60000",
                            drain_logs=False) as (_, port):
            with peer(port) as (active, active_stream):
                self.assertEqual(active_stream.readline(), READY)
                with peer(port):
                    for _ in range(2300):
                        with peer(port) as (_, stream):
                            self.assertEqual(stream.readline(), b"Q1 ERR BUSY\n")
                    self.request(active, active_stream, b"Q1 STATS\n", b"Q1 OK STATS 0 256\n")

    @unittest.skipIf(os.name == "nt", "POSIX file descriptor limits required")
    def test_accept_recovers_after_descriptor_exhaustion(self):
        with running_server("--workers", "1", "--pending-capacity", "64", "--timeout-ms", "10000",
                            drain_logs=False, descriptor_limit=16) as (process, port):
            with contextlib.ExitStack() as waiting:
                with peer(port) as (active, active_stream):
                    self.assertEqual(active_stream.readline(), READY)
                    _, next_stream = waiting.enter_context(peer(port))
                    for _ in range(23):
                        waiting.enter_context(peer(port))
                    time.sleep(0.2)
                    self.request(active, active_stream, b"Q1 POP\n", b"Q1 OK EMPTY\n")
                self.assertEqual(next_stream.readline(), READY)
                process.send_signal(console_stop_signal())
                self.assertEqual(process.wait(timeout=WAIT), 0)
                self.assertRegex(process.stderr.read(), r"accept_resource_retries=[1-9]\d*")


if __name__ == "__main__":
    unittest.main(verbosity=2)
