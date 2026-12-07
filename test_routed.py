"""Acceptance tests for qualification and routed ordinary/protected probing.

All scenarios use real loopback HTTP servers and real sockets, mirroring the
capacity-acceptance script: calibrate first, then drive ordinary (tick 0) and
protected (tick 1) waves with slot contention and cancellation.
"""

import socket
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread

from probe import Result, RoutedProbe, qualify


def wait_until(predicate, timeout=5.0, message="condition not reached"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError(message)


class _WaveHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def do_GET(self):
        header = self.headers.get("X-Probe-Wave")
        wave = 0 if header == "0" else 1 if header == "1" else None
        state = self.server.state  # type: ignore[attr-defined]

        with state.lock:
            state.log.append((wave, time.perf_counter()))
            state.counts[wave] += 1
            if wave == 0:
                state.active_wave0 += 1

        if wave == 0:
            state.entered0.set()
            # Hold ordinary response headers until the acceptance script releases.
            state.hold.wait(10)
            try:
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()
            except OSError as exc:
                with state.lock:
                    state.late_send_errors.append(type(exc).__name__)
            finally:
                with state.lock:
                    state.active_wave0 -= 1
        else:
            # Protected probes and calibration (no wave header) answer at once.
            if wave == 1:
                state.entered1.set()
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()


class _ThreadingServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, handler, address_family):
        self.address_family = address_family
        super().__init__(address, handler)


class ServerState:
    def __init__(self, name, hold, address_family=socket.AF_INET):
        self.name = name
        self.hold = hold
        self.lock = Lock()
        self.log = []
        self.counts = {None: 0, 0: 0, 1: 0}
        self.active_wave0 = 0
        self.late_send_errors = []
        self.entered0 = Event()
        self.entered1 = Event()
        bind = ("::1", 0) if address_family == socket.AF_INET6 else ("127.0.0.1", 0)
        self.server = _ThreadingServer(bind, _WaveHandler, address_family)
        self.server.state = self
        self.thread = Thread(target=self.server.serve_forever,
                             kwargs={"poll_interval": 0.005}, daemon=True)
        self.thread.start()

    @property
    def host(self):
        return self.server.server_address[0]

    @property
    def port(self):
        return self.server.server_address[1]

    def endpoint(self, path="/"):
        return (self.host, self.port, path)

    def close(self):
        self.server.shutdown()
        self.thread.join(5)
        self.server.server_close()


def start_cluster(names, hold=None, address_family=socket.AF_INET):
    hold = hold if hold is not None else Event()
    return {name: ServerState(name, hold, address_family) for name in names}, hold


def calibrate(name, state, plan=(0, 1)):
    """Run the original Probe plan against a real endpoint and build evidence."""
    from probe import Probe

    arrivals = list(plan)
    with Probe(state.host, state.port, arrivals, slots=1, path="/", timeout=3) as probe:
        probe.tick(plan[0])
        probe.drain()  # let the single slot free before the next planned tick
        for tick in plan[1:]:
            probe.tick(tick)
        results = probe.drain()
    return arrivals, list(results)


def synthetic_evidence(names, status=200, plan=(0,)):
    return {
        name: (list(plan), [Result(index, tick, "http", status)
                            for index, tick in enumerate(plan)])
        for name in names
    }


class QualifyTests(unittest.TestCase):
    def test_real_calibration_evidence_qualifies(self):
        states, _ = start_cluster(("X", "Y", "Z"))
        try:
            evidence = {name: calibrate(name, st) for name, st in states.items()}
            self.assertEqual(qualify(evidence), {"X", "Y", "Z"})
        finally:
            for st in states.values():
                st.close()

    def test_empty_plan_does_not_qualify(self):
        self.assertEqual(qualify({"W": ([], [])}), set())

    def test_missing_row_success_sample_does_not_qualify(self):
        # A successful present row is not enough: the plan has two indices but
        # only one result exists.
        arrivals, results = ([0, 1], [Result(0, 0, "http", 200)])
        self.assertEqual(qualify({"W": (arrivals, results)}), set())

    def test_missing_row_from_real_probe_run(self):
        states, _ = start_cluster(("W",))
        try:
            from probe import Probe

            st = states["W"]
            with Probe(st.host, st.port, [0, 1], slots=1, path="/", timeout=3) as probe:
                probe.tick(0)
                probe.drain()
                # Never tick(1): the second plan item has no row at all.
                evidence = {"W": ([0, 1], probe.results)}
            self.assertEqual(qualify(evidence), set())
        finally:
            states["W"].close()

    def test_duplicate_index_does_not_qualify(self):
        rows = [Result(0, 0, "http", 200), Result(1, 1, "http", 200),
                Result(0, 0, "http", 200)]
        self.assertEqual(qualify({"W": ([0, 1], rows)}), set())

    def test_wrong_planned_time_does_not_qualify(self):
        rows = [Result(0, 0, "http", 200), Result(1, 9, "http", 200)]
        self.assertEqual(qualify({"W": ([0, 1], rows)}), set())

    def test_dropped_samples_do_not_qualify(self):
        self.assertEqual(qualify({"W": ([0], [Result(0, 0, "capacity")])}), set())
        self.assertEqual(qualify({"W": ([0], [Result(0, 0, "late_tick")])}), set())

    def test_transport_error_does_not_qualify(self):
        self.assertEqual(
            qualify({"W": ([0], [Result(0, 0, "transport_error")])}), set())

    def test_non_2xx_does_not_qualify(self):
        for status in (301, 400, 404, 500, 503):
            self.assertEqual(
                qualify({"W": ([0], [Result(0, 0, "http", status)])}), set(),
                msg=f"status {status} must not qualify")

    def test_2xx_boundaries_qualify(self):
        self.assertEqual(qualify({"W": ([0], [Result(0, 0, "http", 201)])}), {"W"})
        self.assertEqual(qualify({"W": ([0], [Result(0, 0, "http", 299)])}), {"W"})

    def test_stray_index_row_does_not_qualify(self):
        rows = [Result(0, 0, "http", 200), Result(5, 5, "http", 200)]
        self.assertEqual(qualify({"W": ([0], rows)}), set())

    def test_garbage_evidence_is_skipped_not_raised(self):
        self.assertEqual(qualify(None), set())
        self.assertEqual(qualify({"W": 123}), set())
        self.assertEqual(qualify({"W": ([0], "not-rows")}), set())
        self.assertEqual(qualify({"W": ("x", [])}), set())


class RoutedValidationTests(unittest.TestCase):
    def test_endpoint_count_bounds(self):
        with self.assertRaises(ValueError):
            RoutedProbe({f"E{i}": ("127.0.0.1", 1, "/") for i in range(25)},
                        {}, [], [], slots=3)
        endpoints = {f"E{i}": ("127.0.0.1", 1, "/") for i in range(24)}
        with RoutedProbe(endpoints, {}, [], [], slots=24) as probe:
            self.assertEqual(len(probe._endpoints), 24)

    def test_host_must_be_numeric_loopback(self):
        for host in ("localhost", "not-an-ip", "8.8.8.8", "127.0.0.256"):
            with self.assertRaises(ValueError):
                RoutedProbe({"X": (host, 1, "/")}, {}, [["X"]], [], slots=1)
        with RoutedProbe({"V": ("::1", 1, "/")}, {}, [], [], slots=1) as probe:
            self.assertIn("V", probe._endpoints)

    def test_invalid_plans_raise_value_error(self):
        endpoints = {"X": ("127.0.0.1", 1, "/"),
                     "Y": ("127.0.0.1", 1, "/"),
                     "Z": ("127.0.0.1", 1, "/")}
        bad_plans = [
            ([["X", "Q"]], []),          # unregistered candidate
            ([[]], []),                  # empty candidate list
            (["X"], []),                 # bare string entry
            ([["X"] for _ in range(65)], []),  # too many entries
            ([["X"]], [["Y"] for _ in range(65)]),
        ]
        for ordinary, protected in bad_plans:
            with self.assertRaises(ValueError):
                RoutedProbe(endpoints, {}, ordinary, protected, slots=3)
        # Boundary: 64 entries accepted.
        with RoutedProbe(endpoints, {}, [["X"] for _ in range(64)],
                         [["Y"]], slots=3) as probe:
            self.assertEqual(len(probe._ordinary), 64)

    def test_slots_and_timeout_validation(self):
        endpoints = {"X": ("127.0.0.1", 1, "/")}
        for slots in (0, -1, 1.0, True):
            with self.assertRaises(ValueError):
                RoutedProbe(endpoints, {}, [["X"]], [], slots=slots)
        for timeout in (0, -1, "2"):
            with self.assertRaises(ValueError):
                RoutedProbe(endpoints, {}, [["X"]], [], slots=1, timeout=timeout)

    def test_tick_must_be_strict_nonnegative_int(self):
        endpoints = {"X": ("127.0.0.1", 1, "/")}
        with RoutedProbe(endpoints, {}, [], [], slots=1) as probe:
            probe.tick(0)
            for bad in (0, -1, "0", True, 1.0):
                with self.assertRaises(ValueError):
                    probe.tick(bad)
            probe.tick(2)  # later ticks remain valid once waves are settled


class SchedulingTests(unittest.TestCase):
    def test_global_slots_binds_batch(self):
        states, hold = start_cluster(("X", "Y"))
        hold.set()  # scheduling-only test: ordinary responses answer immediately
        try:
            endpoints = {n: st.endpoint() for n, st in states.items()}
            evidence = synthetic_evidence(("X", "Y"))
            with RoutedProbe(endpoints, evidence, [["X"], ["Y"]], [], slots=1) as probe:
                probe.tick(0)
                rows = probe.drain()
            self.assertEqual(rows, [
                (0, 0, "X", "http", 200),
                (0, 1, None, "capacity", None),
            ])
            self.assertEqual(states["X"].counts[None], 0)  # no calibration here
            self.assertEqual(states["X"].counts[0], 1)
            self.assertEqual(states["Y"].counts[0], 0)
        finally:
            for st in states.values():
                st.close()

    def test_one_slot_per_endpoint_within_wave(self):
        states, hold = start_cluster(("X",))
        hold.set()
        try:
            endpoints = {"X": states["X"].endpoint()}
            evidence = synthetic_evidence(("X",))
            with RoutedProbe(endpoints, evidence, [["X"], ["X"]], [], slots=3) as probe:
                probe.tick(0)
                rows = probe.drain()
            self.assertEqual(rows, [
                (0, 0, "X", "http", 200),
                (0, 1, None, "capacity", None),
            ])
            wait_until(lambda: states["X"].counts[0] == 1)
        finally:
            states["X"].close()

    def test_skipped_ordinary_wave_is_late_tick_and_protected_runs(self):
        states, hold = start_cluster(("X", "Y"))
        hold.set()
        try:
            endpoints = {n: st.endpoint() for n, st in states.items()}
            evidence = synthetic_evidence(("X", "Y"))
            with RoutedProbe(endpoints, evidence, [["X"]], [["Y"]], slots=2) as probe:
                probe.tick(1)  # tick 0 (ordinary) was skipped
                rows = probe.drain()
            self.assertEqual(rows, [
                (0, 0, None, "late_tick", None),
                (1, 0, "Y", "http", 200),
            ])
            self.assertEqual(states["X"].counts[0], 0)
            self.assertEqual(states["Y"].counts[1], 1)
        finally:
            for st in states.values():
                st.close()

    def test_skipped_protected_wave_is_late_tick(self):
        states, hold = start_cluster(("X", "Y"))
        hold.set()
        try:
            endpoints = {n: st.endpoint() for n, st in states.items()}
            evidence = synthetic_evidence(("X", "Y"))
            with RoutedProbe(endpoints, evidence, [["X"]], [["Y"]], slots=2) as probe:
                probe.tick(0)
                self.assertEqual(probe.drain(), [(0, 0, "X", "http", 200)])
                probe.tick(2)  # protected due at 1 is skipped
                rows = probe.drain()
            self.assertEqual(rows, [
                (0, 0, "X", "http", 200),
                (1, 0, None, "late_tick", None),
            ])
        finally:
            for st in states.values():
                st.close()

    def test_connection_refusal_is_transport_error_with_endpoint(self):
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))  # bound but not listening -> refused
            dead_host, dead_port = reserved.getsockname()
            endpoints = {"D": (dead_host, dead_port, "/")}
            with RoutedProbe(endpoints, {}, [["D"]], [], slots=1, timeout=1) as probe:
                probe.tick(0)
                rows = probe.drain()
        self.assertEqual(rows, [(0, 0, "D", "transport_error", None)])

    def test_ipv6_loopback_endpoint_real_request(self):
        states, hold = start_cluster(("V",), address_family=socket.AF_INET6)
        hold.set()
        try:
            endpoints = {"V": states["V"].endpoint()}
            evidence = synthetic_evidence(("V",))
            with RoutedProbe(endpoints, evidence, [["V"]], [], slots=1) as probe:
                probe.tick(0)
                rows = probe.drain()
            self.assertEqual(rows, [(0, 0, "V", "http", 200)])
        finally:
            states["V"].close()


class ContentionAcceptanceTests(unittest.TestCase):
    def _cluster_with_evidence(self, corrupt_y_status=None):
        hold = Event()
        states = {name: ServerState(name, hold) for name in ("X", "Y", "Z")}
        endpoints = {name: st.endpoint() for name, st in states.items()}
        evidence = {name: calibrate(name, st) for name, st in states.items()}
        if corrupt_y_status is not None:
            arrivals, rows = evidence["Y"]
            evidence["Y"] = (
                arrivals,
                [Result(r.index, r.planned, "http", corrupt_y_status, r.service_ns)
                 for r in rows],
            )
        return hold, states, endpoints, evidence

    def test_scenario_a_borrow_y_slot_cancel_old_connection(self):
        hold, states, endpoints, evidence = self._cluster_with_evidence()
        try:
            self.assertEqual(qualify(evidence), {"X", "Y", "Z"})
            with RoutedProbe(endpoints, evidence,
                             [["Y", "Z"], ["Y"]],
                             [["X", "Y"], ["X"]],
                             slots=3) as probe:
                self.assertEqual(probe.qualified, frozenset({"X", "Y", "Z"}))

                probe.tick(0)
                self.assertTrue(states["Y"].entered0.wait(5))
                self.assertTrue(states["Z"].entered0.wait(5))
                self.assertEqual(states["Y"].counts[0], 1)
                self.assertEqual(states["Z"].counts[0], 1)
                self.assertEqual(states["X"].counts[0], 0)

                started = time.perf_counter()
                probe.tick(1)
                tick_elapsed = time.perf_counter() - started
                # The protected wave must not wait for held ordinary responses
                # or the socket timeout: cancellation teardown is immediate.
                self.assertLess(tick_elapsed, 2.0,
                                f"protected tick blocked for {tick_elapsed:.3f}s")

                # Protected batch reaches exactly Y and X (max size 2).
                self.assertTrue(states["Y"].entered1.wait(5))
                self.assertTrue(states["X"].entered1.wait(5))
                wait_until(lambda: states["Y"].counts[1] == 1)
                wait_until(lambda: states["X"].counts[1] == 1)
                self.assertEqual(states["Y"].counts[1], 1)
                self.assertEqual(states["X"].counts[1], 1)
                self.assertEqual(states["Z"].counts[1], 0)

                # Z's ordinary request is still blocked holding its slot; the
                # old Y ordinary handler is also still held server-side.
                self.assertEqual(states["Z"].active_wave0, 1)
                self.assertEqual(states["Y"].active_wave0, 1)

                # The borrowed Y ordinary row is already uniquely canceled.
                current = {(w, i): (ep, outcome, status)
                           for w, i, ep, outcome, status in probe.rows}
                self.assertEqual(current[(0, 1)], ("Y", "canceled", None))

                # Release the held ordinary headers.  The old Y connection is
                # already closed client-side, so its late server response fails.
                hold.set()
                wait_until(lambda: all(st.active_wave0 == 0 for st in states.values()))
                time.sleep(0.15)  # let late write attempts record / threads retire

                rows = probe.drain()

            self.assertEqual(rows, [
                (0, 0, "Z", "http", 200),
                (0, 1, "Y", "canceled", None),
                (1, 0, "Y", "http", 200),
                (1, 1, "X", "http", 200),
            ])

            canceled = [row for row in rows if row[3] == "canceled"]
            self.assertEqual(len(canceled), 1)
            self.assertEqual(canceled[0][:2], (0, 1))

            # A second drain is stable: the old late response cannot rewrite
            # the canceled result or produce another row (checked in the
            # dedicated repeated-drain test as well).

            # Server-side request ledger (calibration hits carry no wave
            # header and are logged as None): Y saw one old ordinary wave-0
            # request and exactly one new protected wave-1 request, in order.
            y_waves = [wave for wave, _t in states["Y"].log if wave in (0, 1)]
            self.assertEqual(y_waves.count(0), 1)
            self.assertEqual(y_waves.count(1), 1)
            y_times = [t for wave, t in states["Y"].log if wave in (0, 1)]
            self.assertLess(y_times[0], y_times[1])
            self.assertEqual([w for w, _ in states["Z"].log if w == 0], [0])
            self.assertEqual([w for w, _ in states["X"].log if w == 1], [1])

            # Whether the server's late write surfaces as OSError is platform
            # timing; the client-side unique canceled row is the contract and
            # is asserted exactly above.
        finally:
            hold.set()
            for st in states.values():
                st.close()

    def test_scenario_b_y_unqualified_protected_only_x_second_capacity(self):
        hold, states, endpoints, evidence = self._cluster_with_evidence(corrupt_y_status=503)
        try:
            self.assertEqual(qualify(evidence), {"X", "Z"})
            with RoutedProbe(endpoints, evidence,
                             [["Y", "Z"], ["Y"]],
                             [["X", "Y"], ["X"]],
                             slots=3) as probe:
                probe.tick(0)
                self.assertTrue(states["Y"].entered0.wait(5))
                self.assertTrue(states["Z"].entered0.wait(5))

                probe.tick(1)
                self.assertTrue(states["X"].entered1.wait(5))
                wait_until(lambda: states["X"].counts[1] == 1)

                # Y is unqualified: the protected wave never sends there.
                self.assertFalse(states["Y"].entered1.wait(0.4))
                self.assertEqual(states["Y"].counts[1], 0)
                self.assertEqual(states["X"].counts[1], 1)

                # Earlier protected plan index wins X; the second entry is capacity.
                self.assertEqual(probe._rows[(1, 0)].endpoint, "X")
                self.assertEqual(probe._rows[(1, 0)].outcome, None)  # in flight / reaped later
                self.assertEqual(probe._rows[(1, 1)].endpoint, None)
                self.assertEqual(probe._rows[(1, 1)].outcome, "capacity")

                # Ordinary requests to Z and Y both remain live and uncanceled.
                self.assertIsNone(probe._rows[(0, 0)].outcome)
                self.assertIsNone(probe._rows[(0, 1)].outcome)
                self.assertEqual(probe._owners["Z"].index, 0)
                self.assertEqual(probe._owners["Y"].index, 1)

                hold.set()
                wait_until(lambda: all(st.active_wave0 == 0 for st in states.values()))
                rows = probe.drain()

            self.assertEqual(rows, [
                (0, 0, "Z", "http", 200),
                (0, 1, "Y", "http", 200),
                (1, 0, "X", "http", 200),
                (1, 1, None, "capacity", None),
            ])
            self.assertFalse(any(row[3] == "canceled" for row in rows))
            self.assertEqual(states["Y"].counts[0], 1)
            self.assertEqual(states["Z"].counts[0], 1)
        finally:
            hold.set()
            for st in states.values():
                st.close()

    def test_cancellation_result_is_stable_across_repeated_drain(self):
        """Explicitly re-drain while the old server handler is still finishing."""
        hold, states, endpoints, evidence = self._cluster_with_evidence()
        try:
            with RoutedProbe(endpoints, evidence,
                             [["Y", "Z"], ["Y"]],
                             [["X", "Y"], ["X"]],
                             slots=3) as probe:
                probe.tick(0)
                self.assertTrue(states["Y"].entered0.wait(5))
                self.assertTrue(states["Z"].entered0.wait(5))
                probe.tick(1)
                self.assertTrue(states["Y"].entered1.wait(5))
                self.assertTrue(states["X"].entered1.wait(5))
                hold.set()
                wait_until(lambda: all(st.active_wave0 == 0 for st in states.values()))
                first = probe.drain()
                time.sleep(0.2)
                second = probe.drain()
            self.assertEqual(first, second)
            self.assertEqual(sum(1 for r in first if r[3] == "canceled"), 1)
        finally:
            hold.set()
            for st in states.values():
                st.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
