"""Tests for the windowed, spill-backed ``Campaign`` probe.

Includes the exact two-million-index capacity acceptance scenario from the
task specification (one slot, plan 300/300 + 1,999,995x301 + 302/302 + 303).
All network traffic uses real loopback HTTP servers with synchronization
events; no external service or fixed port is required.
"""

import os
import shutil
import struct
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from probe import Campaign, Result


def wait_until(predicate, timeout=5.0, message="condition not reached"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError(message)


def write_plan(path, ticks):
    with open(path, "wb") as f:
        for tick in ticks:
            f.write(struct.pack("<Q", tick))


def write_full_acceptance_plan(path):
    """300, 300, 1,999,995 x 301, 302, 302, 303 -> exactly 2,000,000 ticks."""
    with open(path, "wb") as f:
        f.write(struct.pack("<QQ", 300, 300))
        block = struct.pack("<Q", 301) * 65536
        remaining = 1_999_995
        while remaining:
            chunk = min(remaining, 65536)
            f.write(block if chunk == 65536 else block[: chunk * 8])
            remaining -= chunk
        f.write(struct.pack("<QQQ", 302, 302, 303))
    assert os.path.getsize(path) == 8 * 2_000_000


class _FastHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def do_GET(self):
        state = self.server.campaign_state  # type: ignore[attr-defined]
        with state.lock:
            state.gets += 1
        if state.hold is not None:
            state.entered.set()
            state.hold.wait(10)
        status = state.status
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()


class Server:
    def __init__(self, status=200, hold=None):
        self.state = type("S", (), {})()
        self.state.lock = threading.Lock()
        self.state.gets = 0
        self.state.status = status
        self.state.hold = hold
        self.state.entered = threading.Event()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _FastHandler)
        self.server.campaign_state = self.state
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        self.thread.start()

    @property
    def host(self):
        return self.server.server_address[0]

    @property
    def port(self):
        return self.server.server_address[1]

    def close(self):
        if self.state.hold is not None:
            self.state.hold.set()
        self.server.shutdown()
        self.thread.join(5)
        self.server.server_close()


class TempRun:
    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="campaign-test-")
        self.plan = os.path.join(self.root, "plan.bin")
        self.scratch = os.path.join(self.root, "scratch")
        os.mkdir(self.scratch)

    def cleanup(self):
        shutil.rmtree(self.root, ignore_errors=True)


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.run = TempRun()

    def tearDown(self):
        self.run.cleanup()

    def test_valid_minimal_plan(self):
        write_plan(self.run.plan, [0])
        with Campaign("127.0.0.1", 1, self.run.plan, self.run.scratch,
                      slots=1) as campaign:
            self.assertEqual(campaign.plan_count, 1)
            self.assertEqual(campaign.cut(), 0)
        self.assertEqual(os.listdir(self.run.scratch), [])

    def test_malformed_plans_raise_value_error(self):
        cases = [
            ("empty", b""),
            ("truncated", struct.pack("<Q", 1)[:-3]),
            ("not_multiple_of_8", b"\x01\x02\x03"),
            ("decreasing", struct.pack("<QQ", 5, 4)),
        ]
        for name, data in cases:
            path = os.path.join(self.run.root, f"{name}.bin")
            with open(path, "wb") as f:
                f.write(data)
            with self.assertRaises(ValueError, msg=name):
                Campaign("127.0.0.1", 1, path, self.run.scratch, slots=1)
            # A failed construction must not leave spill files behind.
            self.assertEqual(os.listdir(self.run.scratch), [], msg=name)

        # Over-size plan: sparse file whose declared length exceeds the cap.
        too_many = os.path.join(self.run.root, "too_many.bin")
        with open(too_many, "wb") as f:
            f.truncate(8 * (2_000_001))
        with self.assertRaises(ValueError):
            Campaign("127.0.0.1", 1, too_many, self.run.scratch, slots=1)
        self.assertEqual(os.listdir(self.run.scratch), [])

    def test_missing_plan_raises_value_error(self):
        with self.assertRaises(ValueError):
            Campaign("127.0.0.1", 1, os.path.join(self.run.root, "nope"),
                     self.run.scratch, slots=1)

    def test_bad_endpoint_and_slots(self):
        write_plan(self.run.plan, [0])
        for host in ("localhost", "8.8.8.8", "not-an-ip"):
            with self.assertRaises(ValueError):
                Campaign(host, 1, self.run.plan, self.run.scratch, slots=1)
        for slots in (0, 5, -1, 1.0, True):
            with self.assertRaises(ValueError):
                Campaign("127.0.0.1", 1, self.run.plan, self.run.scratch,
                         slots=slots)
        with self.assertRaises(ValueError):
            Campaign("127.0.0.1", 1, self.run.plan,
                     os.path.join(self.run.root, "no-such-dir"), slots=1)

    def test_publish_argument_validation(self):
        write_plan(self.run.plan, [0, 1, 2])
        with Campaign("127.0.0.1", 1, self.run.plan, self.run.scratch,
                      slots=1) as campaign:
            campaign.tick(2)  # all three ticks (0,1,2) expire
            for args in [
                (4, 0, 1),    # cut above current cut
                (2, -1, 1),   # negative start
                (2, 3, 1),    # start above cut
                (2, 0, 0),    # limit zero
                (2, 0, 257),  # limit too large
                ("2", 0, 1),  # non-int cut
                (2, 0.0, 1),  # non-int start
                (2, 0, True), # bool limit
            ]:
                with self.assertRaises(ValueError, msg=str(args)):
                    campaign.publish(*args, lambda *a: None)


class PagingTests(unittest.TestCase):
    def setUp(self):
        self.run = TempRun()
        self.server = Server(status=200)

    def tearDown(self):
        self.server.close()
        self.run.cleanup()

    def test_pages_terminal_rows_in_order(self):
        write_plan(self.run.plan, [0] * 10)
        with Campaign(self.server.host, self.server.port, self.run.plan,
                      self.run.scratch, slots=2, timeout=3) as campaign:
            campaign.tick(0)
            self.assertEqual(campaign.cut(), 10)
            campaign.drain()

            pages = []

            def sink(cut, start, rows):
                pages.append((cut, start, rows))

            nxt = campaign.publish(10, 0, 3, sink)
            self.assertEqual(nxt, 3)
            self.assertEqual(len(pages), 1)
            cut, start, rows = pages[0]
            self.assertEqual((cut, start), (10, 0))
            self.assertEqual([r.index for r in rows], [0, 1, 2])
            self.assertEqual([r.outcome for r in rows],
                             ["http", "http", "capacity"])
            self.assertEqual([r.status for r in rows], [200, 200, None])
            self.assertIsNotNone(rows[0].service_ns)
            self.assertIsNotNone(rows[1].service_ns)
            self.assertIsNone(rows[2].service_ns)

            nxt = campaign.publish(10, nxt, 256, sink)
            self.assertEqual(nxt, 10)
            self.assertEqual([r.index for r in pages[1][2]],
                             list(range(3, 10)))
            self.assertEqual([r.outcome for r in pages[1][2]],
                             ["capacity"] * 7)

            # Empty tail page returns start and never calls the sink.
            before = len(pages)
            self.assertEqual(campaign.publish(10, 10, 4, sink), 10)
            self.assertEqual(len(pages), before)

    def test_unready_page_returns_start_without_sink_or_wait(self):
        hold = threading.Event()
        server = Server(status=200, hold=hold)
        try:
            write_plan(self.run.plan, [0, 0])
            with Campaign(server.host, server.port, self.run.plan,
                          self.run.scratch, slots=1, timeout=3) as campaign:
                campaign.tick(0)
                self.assertTrue(server.state.entered.wait(5))
                calls = []
                self.assertEqual(
                    campaign.publish(2, 0, 2, lambda *a: calls.append(a)), 0)
                self.assertEqual(calls, [])
                # The already-terminal second row pages independently.
                got = {}
                self.assertEqual(campaign.publish(2, 1, 1,
                                                  lambda c, s, r: got.update(r=r)),
                                 2)
                self.assertEqual(got["r"][0].outcome, "capacity")
                hold.set()
                self.assertIsNone(campaign.drain())
                row = campaign.result(0)
                self.assertEqual((row.outcome, row.status), ("http", 200))
        finally:
            server.close()

    def test_sink_failure_retry_is_idempotent(self):
        write_plan(self.run.plan, [0, 1])
        with Campaign(self.server.host, self.server.port, self.run.plan,
                      self.run.scratch, slots=2, timeout=3) as campaign:
            campaign.tick(1)
            campaign.drain()
            calls = {"n": 0}

            def failing_sink(cut, start, rows):
                calls["n"] += 1
                calls["rows"] = rows
                raise RuntimeError("boom")

            with self.assertRaises(RuntimeError):
                campaign.publish(2, 0, 2, failing_sink)
            self.assertEqual(calls["n"], 1)

            captured = {}

            def ok_sink(cut, start, rows):
                captured["rows"] = rows

            nxt = campaign.publish(2, 0, 2, ok_sink)
            self.assertEqual(nxt, 2)
            self.assertEqual(captured["rows"], calls["rows"])
            # A third identical call publishes the same page/identity again.
            again = {}
            self.assertEqual(campaign.publish(2, 0, 2,
                                             lambda c, s, r: again.update(r=r)), 2)
            self.assertEqual(again["r"], calls["rows"])

    def test_paused_sink_does_not_block_control_thread(self):
        write_plan(self.run.plan, [0, 0, 5])
        pause_entered = threading.Event()
        release_sink = threading.Event()
        sink_rows = {}

        def paused_sink(cut, start, rows):
            sink_rows["rows"] = rows
            pause_entered.set()
            release_sink.wait(10)

        outcome = {}

        def archive():
            try:
                outcome["ret"] = campaign.publish(2, 0, 2, paused_sink)
            except BaseException as exc:  # pragma: no cover - debug aid
                outcome["exc"] = exc

        with Campaign(self.server.host, self.server.port, self.run.plan,
                      self.run.scratch, slots=2, timeout=3) as campaign:
            campaign.tick(0)  # both tick-0 entries dispatch on two slots
            self.assertEqual(campaign.cut(), 2)
            campaign.drain()
            thread = threading.Thread(target=archive, daemon=True)
            thread.start()
            self.assertTrue(pause_entered.wait(5))
            # While the sink is parked, control still advances the plan.
            campaign.tick(5)
            self.assertEqual(campaign.cut(), 3)
            campaign.drain()
            release_sink.set()
            thread.join(5)
            self.assertFalse(thread.is_alive())
            self.assertEqual(outcome.get("ret"), 2)
            self.assertNotIn("exc", outcome)
            self.assertEqual([r.index for r in sink_rows["rows"]], [0, 1])
            self.assertEqual([r.outcome for r in sink_rows["rows"]],
                             ["http", "http"])

    def test_atomic_plan_replacement_does_not_change_bound_run(self):
        hold = threading.Event()
        server = Server(status=200, hold=hold)
        try:
            write_plan(self.run.plan, [0, 0])
            with Campaign(server.host, server.port, self.run.plan,
                          self.run.scratch, slots=1, timeout=3) as campaign:
                campaign.tick(0)
                self.assertTrue(server.state.entered.wait(5))
                # Atomically replace the path with an unrelated plan.
                replacement = os.path.join(self.run.root, "new.bin")
                write_plan(replacement, [999])
                os.replace(replacement, self.run.plan)
                hold.set()
                campaign.drain()
                # The bound plan still had two tick-0 entries: index 1 was
                # capacity while index 0 occupied the single slot.
                rows = []
                campaign.publish(2, 0, 2, lambda c, s, r: rows.extend(r))
                self.assertEqual([(r.index, r.planned, r.outcome) for r in rows],
                                 [(0, 0, "http"), (1, 0, "capacity")])
        finally:
            server.close()

    def test_slots_bound_4_dispatches_four(self):
        write_plan(self.run.plan, [0] * 6)
        with Campaign(self.server.host, self.server.port, self.run.plan,
                      self.run.scratch, slots=4, timeout=3) as campaign:
            campaign.tick(0)
            self.assertEqual(campaign.cut(), 6)
            campaign.drain()
            rows = []
            campaign.publish(6, 0, 6, lambda c, s, r: rows.extend(r))
            self.assertEqual(sum(r.outcome == "http" for r in rows), 4)
            self.assertEqual(sum(r.outcome == "capacity" for r in rows), 2)
            self.assertEqual(self.server.state.gets, 4)

    def test_connection_refusal_is_transport_error(self):
        import socket
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))  # bound but not listening
            dead_host, dead_port = reserved.getsockname()
            write_plan(self.run.plan, [0])
            with Campaign(dead_host, dead_port, self.run.plan, self.run.scratch,
                          slots=1, timeout=2) as campaign:
                campaign.tick(0)
                self.assertIsNone(campaign.drain())
                row = campaign.result(0)
                self.assertEqual(row.outcome, "transport_error")
                self.assertIsNone(row.status)
                self.assertIsNotNone(row.service_ns)
                page = {}
                campaign.publish(1, 0, 1, lambda c, s, r: page.update(r=r))
                self.assertEqual(page["r"][0], row)


class FullScaleAcceptanceTests(unittest.TestCase):
    """The exact scenario from the task statement (2,000,000 indices)."""

    def test_two_million_plan_windowed_acceptance(self):
        run = TempRun()
        hold_first = threading.Event()
        server = Server(status=200, hold=hold_first)
        # The generic Server answers every GET with one status; customize the
        # ledger/status behavior for the two-GET scenario.
        server.state.status = 200
        second_entered = threading.Event()
        orig_do = _FastHandler.do_GET

        def scenario_do_GET(self):  # noqa: N802
            state = self.server.campaign_state
            with state.lock:
                state.gets += 1
                which = state.gets
            if which == 1:
                state.entered.set()
                if not state.hold.wait(20):
                    self.send_error(500)
                    return
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
            else:
                second_entered.set()
                self.send_response(503)
                self.send_header("Content-Length", "0")
                self.end_headers()

        _FastHandler.do_GET = scenario_do_GET
        OLD_CUT = 1_999_999
        NEW_CUT = 2_000_000
        paused = {}
        archive_outcome = {}
        try:
            write_full_acceptance_plan(run.plan)
            with Campaign(server.host, server.port, run.plan, run.scratch,
                          slots=1, path="/health", timeout=10) as campaign:
                self.assertEqual(campaign.plan_count, NEW_CUT)

                campaign.tick(300)
                wait_until(lambda: server.state.gets == 1, message="first GET")
                self.assertEqual(campaign.cut(), 2)

                campaign.tick(302)
                self.assertEqual(campaign.cut(), OLD_CUT)

                calls = []
                self.assertEqual(
                    campaign.publish(OLD_CUT, 0, 3,
                                     lambda c, s, r: calls.append(r)), 0)
                self.assertEqual(calls, [])

                last4 = {}
                self.assertEqual(
                    campaign.publish(OLD_CUT, OLD_CUT - 4, 4,
                                     lambda c, s, r: last4.update(rows=r)),
                    OLD_CUT)
                self.assertEqual(
                    [r.outcome for r in last4["rows"]],
                    ["late_tick", "late_tick", "capacity", "capacity"])

                replacement = os.path.join(run.root, "plan-999.bin")
                write_plan(replacement, [999])
                os.replace(replacement, run.plan)

                hold_first.set()
                self.assertIsNone(campaign.drain())
                r0 = campaign.result(0)
                self.assertEqual((r0.outcome, r0.status), ("http", 200))
                self.assertIsNotNone(r0.service_ns)

                sink_entered = threading.Event()
                sink_release = threading.Event()
                sink_fail = threading.Event()

                def paused_sink(cut, start, rows):
                    paused["rows"] = rows
                    paused["args"] = (cut, start)
                    sink_entered.set()
                    sink_release.wait(20)
                    if sink_fail.is_set():
                        raise RuntimeError("sink intentionally failed")

                def archive():
                    try:
                        archive_outcome["ret"] = campaign.publish(
                            OLD_CUT, 0, 3, paused_sink)
                    except BaseException as exc:
                        archive_outcome["exc"] = exc

                thread = threading.Thread(target=archive, daemon=True)
                thread.start()
                self.assertTrue(sink_entered.wait(10))
                self.assertEqual(paused["args"], (OLD_CUT, 0))
                old_rows = paused["rows"]
                self.assertEqual(
                    [(r.index, r.outcome, r.status) for r in old_rows],
                    [(0, "http", 200), (1, "capacity", None),
                     (2, "late_tick", None)])

                campaign.tick(303)
                self.assertEqual(campaign.cut(), NEW_CUT)
                self.assertTrue(second_entered.wait(10))
                wait_until(lambda: server.state.gets == 2, message="second GET")

                campaign.drain()
                tail = campaign.result(NEW_CUT - 1)
                self.assertEqual((tail.outcome, tail.status), ("http", 503))
                self.assertEqual(tail.planned, 303)
                self.assertIsNotNone(tail.service_ns)

                sink_fail.set()
                sink_release.set()
                thread.join(15)
                self.assertFalse(thread.is_alive())
                self.assertIsInstance(archive_outcome.get("exc"), RuntimeError)
                self.assertEqual(str(archive_outcome["exc"]),
                                 "sink intentionally failed")

                retry = {}
                self.assertEqual(
                    campaign.publish(OLD_CUT, 0, 3,
                                     lambda c, s, r: retry.update(rows=r)), 3)
                self.assertEqual(retry["rows"], old_rows)

                self.assertEqual(server.state.gets, 2)

                final_page = {}
                self.assertEqual(
                    campaign.publish(NEW_CUT, NEW_CUT - 1, 1,
                                     lambda c, s, r: final_page.update(rows=r)),
                    NEW_CUT)
                final_row = final_page["rows"][0]
                self.assertEqual((final_row.index, final_row.outcome,
                                  final_row.status),
                                 (NEW_CUT - 1, "http", 503))

                total = sum(os.path.getsize(os.path.join(run.scratch, n))
                            for n in os.listdir(run.scratch)
                            if os.path.isfile(os.path.join(run.scratch, n)))
                self.assertLessEqual(total, 96 * 1024 * 1024)

            self.assertEqual(os.listdir(run.scratch), [])
        finally:
            _FastHandler.do_GET = orig_do
            hold_first.set()
            server.close()
            run.cleanup()


if __name__ == "__main__":
    unittest.main(verbosity=2)
