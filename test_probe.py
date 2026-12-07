from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
import unittest

from probe import Probe


@contextmanager
def target():
    entered, release = Event(), Event()
    statuses = iter((200, 503))

    class Target(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_GET(self):
            entered.set()
            if not release.wait(3):
                self.send_error(500)
                return
            self.send_response(next(statuses))
            self.send_header("Content-Length", "0")
            self.end_headers()

    with ThreadingHTTPServer(("127.0.0.1", 0), Target) as server:
        server.daemon_threads = False
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server.server_address, entered, release
        finally:
            release.set()
            server.shutdown()
            thread.join()


def exercise():
    with target() as (address, entered, release):
        with Probe(*address, [0, 1, 2, 3], slots=1) as probe:
            try:
                probe.tick(0)
                if not entered.wait(2):
                    raise RuntimeError("target did not receive probe")
                probe.tick(1)
            finally:
                release.set()
            probe.drain()
            probe.tick(3)
            return probe.drain()


class ProbeTests(unittest.TestCase):
    def test_slow_target_cannot_erase_planned_samples(self):
        results = exercise()
        self.assertEqual([(r.index, r.planned, r.outcome, r.status) for r in results], [
            (0, 0, "http", 200), (1, 1, "capacity", None),
            (2, 2, "late_tick", None), (3, 3, "http", 503),
        ])
        self.assertIsNotNone(results[0].service_ns)
        self.assertIsNone(results[1].service_ns)

    def test_connection_refusal_is_a_dispatched_sample(self):
        import socket
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))  # Own the port without listening on it.
            with Probe(*reserved.getsockname(), [0], slots=1) as probe:
                probe.tick(0)
                result, = probe.drain()
        self.assertEqual(result.outcome, "transport_error")
        self.assertIsNone(result.status)
        self.assertIsNotNone(result.service_ns)
