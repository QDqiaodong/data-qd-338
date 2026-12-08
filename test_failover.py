"""Acceptance tests for the restart-tolerant ``FailoverProbe``.

The headline scenario spans real processes: a first control subprocess claims a
term, gets index 0 accepted by the cooperative target while its response is
held, and is then force-killed.  A fresh driver process attaches over the
supervisor's string address, claims a new term and continues the same plan.
In-flight sampling state survives in the long-lived supervisor and in the
target's per-identity ledger.
"""

import multiprocessing
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from probe import (
    FAILOVER_MAX_CLAIMS,
    FailoverProbe,
    attach,
)


def wait_until(predicate, timeout=5.0, message="condition not reached"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError(message)


class CooperativeState:
    """Target-side ledger for one run: retained sampling state plus holds."""

    def __init__(self, run_id, status_for=None, disconnect=(), reset=()):
        self.run_id = run_id
        self.status_for = status_for or (lambda index: 200)
        self.disconnect = set(disconnect)
        self.reset = set(reset)
        self.lock = threading.Lock()
        self.received = {}        # identity -> {"status": int | None, "sealed": bool}
        self.sealed = set()       # identities sealed by a 404 HEAD before receipt
        self.get_identities = []  # order of actual GET identities
        self.head_log = []        # (identity, status_answered)
        self.hold_events = {}     # index -> Event

    def hold(self, index):
        event = threading.Event()
        self.hold_events[index] = event
        return event

    def identity(self, index):
        return self.run_id, index

    def status_of(self, index):
        with self.lock:
            entry = self.received.get(self.identity(index))
            return None if entry is None else entry["status"]


class CooperativeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, *args):
        pass

    def _identity(self):
        run_id = self.headers.get("X-Probe-Run")
        raw_index = self.headers.get("X-Probe-Index")
        if run_id is None or raw_index is None:
            return None, None
        try:
            return (run_id, int(raw_index)), int(raw_index)
        except ValueError:
            return None, None

    def _drop_connection(self):
        self.close_connection = True
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def _finish_in_background(self, identity, index):
        hold = self.server.state.hold_events.get(index)  # type: ignore[attr-defined]
        if hold is not None:
            hold.wait(10)
        status = self.server.state.status_for(index)  # type: ignore[attr-defined]
        with self.server.state.lock:  # type: ignore[attr-defined]
            entry = self.server.state.received.get(identity)  # type: ignore[attr-defined]
            if entry is not None:
                entry["status"] = status

    def do_GET(self):
        state = self.server.state  # type: ignore[attr-defined]
        identity, index = self._identity()
        if identity is None:
            self.send_error(400)
            return
        with state.lock:
            if identity in state.sealed:
                # A sealed identity rejects any GET that arrives afterwards.
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if identity in state.received:
                # One identity gets at most one GET; duplicates are refused.
                self.send_error(400)
                return
            should_reset = identity in state.reset
            should_disconnect = identity in state.disconnect
            hold = state.hold_events.get(index)
            if should_reset:
                # The transport vanishes before the target records the sample;
                # a later sealed HEAD therefore observes a genuine 404.
                self._drop_connection()
                return
            state.received[identity] = {"status": None}
            state.get_identities.append(identity)

        if should_disconnect:
            # The target accepted the sample and keeps processing it, but the
            # client's transport dies mid-flight.
            self._drop_connection()
            thread = threading.Thread(
                target=self._finish_in_background, args=(identity, index),
                daemon=True)
            thread.start()
            return

        if hold is not None:
            hold.wait(10)
        status = state.status_for(index)
        try:
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()
        except OSError:
            return
        with state.lock:
            entry = state.received.get(identity)
            if entry is not None:
                entry["status"] = status

    def do_HEAD(self):
        state = self.server.state  # type: ignore[attr-defined]
        identity, index = self._identity()
        if identity is None:
            self.send_error(400)
            return
        seal = self.headers.get("X-Probe-Seal") == "1"
        with state.lock:
            entry = state.received.get(identity)
            if entry is None:
                if seal:
                    state.sealed.add(identity)
                answer = 404
                final = None
            elif entry["status"] is None:
                answer = 202
                final = None
            else:
                answer = 200
                final = entry["status"]
            state.head_log.append((identity, answer))
        self.send_response(answer)
        if final is not None:
            self.send_header("X-Probe-Status", str(final))
        self.send_header("Content-Length", "0")
        self.end_headers()


class CooperativeTarget:
    def __init__(self, run_id, **kwargs):
        self.state = CooperativeState(run_id, **kwargs)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), CooperativeHandler)
        self.server.state = self.state
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()

    @property
    def host(self):
        return self.server.server_address[0]

    @property
    def port(self):
        return self.server.server_address[1]

    def wait_received(self, index):
        wait_until(lambda: self.state.identity(index) in self.state.received,
                   message=f"target never received index {index}")

    def close(self):
        for event in self.state.hold_events.values():
            event.set()
        self.server.shutdown()
        self.thread.join(5)
        self.server.server_close()


# ---------------------------------------------------------------------------
# Driver process entry points (top-level so the spawn start method can pickle).
# ---------------------------------------------------------------------------

def driver_first(addr, host, port, queue, park):
    try:
        client = attach(addr)
        term = client.claim()
        due = client.tick(0)
        queue.put(("first", term, due))
        # Block on a one-way queue rather than an Event: a spawned process
        # inherits an Event's semaphores, so force-killing a waiter would
        # deadlock the supervisor's later set().
        park.get(20)
    except BaseException as exc:  # pragma: no cover - failure aid
        queue.put(("error", repr(exc)))


def driver_second(addr, queue, proceed):
    try:
        old = attach(addr)
        term_old = old.claim()
        replayed = old.tick(0)

        current = attach(addr)
        term_new = current.claim()
        try:
            old.tick(3)  # stale term: must be rejected
            stale = "accepted"
        except ValueError as exc:
            stale = str(exc)

        # Replaying the most recent tick under the new term returns the same
        # count and does not advance the plan, though term 1 accepted it.
        replay_one = current.tick(0)
        # Jump from accepted tick 0 straight to tick 2 (tick value 1 is never
        # accepted).  Plan positions 1 (planned 0), 2 (planned 1) and 3
        # (planned 2) are expired overall; this tick newly processes positions
        # 2 and 3, hence a due count of two.
        jump = current.tick(2)
        queue.put(("second", term_old, term_new, replayed, replay_one,
                   stale, jump))

        proceed.get(20)  # parent releases index 0 and drains the supervisor
        due = current.tick(3)
        queue.put(("second-tick3", due))
        current.drain()
        queue.put(("second-done",))
    except BaseException as exc:  # pragma: no cover - failure aid
        queue.put(("error", repr(exc)))


def get_message(queue):
    message = queue.get(20)
    if message[0] == "error":
        raise AssertionError(f"driver failed: {message[1]}")
    return message


class FailoverAcceptanceTests(unittest.TestCase):
    """The exact rolling-restart scenario from the task statement."""

    def test_control_process_failover_preserves_open_loop(self):
        ctx = multiprocessing.get_context("spawn")
        queue = ctx.Queue()
        park = ctx.Queue()
        proceed = ctx.Queue()
        run_id = "accept0001"
        target = CooperativeTarget(
            run_id, status_for=lambda index: 503 if index == 0 else 200)
        hold0 = target.state.hold(0)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 0, 1, 2, 3], slots=1, timeout=10) as probe:
                addr = probe.address

                first = ctx.Process(
                    target=driver_first,
                    args=(addr, target.host, target.port, queue, park))
                first.start()
                _, term_one, due = get_message(queue)
                self.assertEqual(term_one, 1)
                self.assertEqual(due, 2)

                target.wait_received(0)
                # The response is held while the control process is killed.
                first.kill()
                first.join(10)
                self.assertFalse(first.is_alive())

                # Only index 0's GET exists, and it is unfinished server-side.
                self.assertEqual(target.state.get_identities,
                                 [target.state.identity(0)])
                self.assertIsNone(target.state.status_of(0))
                self.assertIsNone(probe.result(0))

                second = ctx.Process(
                    target=driver_second, args=(addr, queue, proceed))
                second.start()
                (_, term_old, term_new, replayed, replay_one,
                 stale, jump) = get_message(queue)
                self.assertEqual((term_old, term_new), (2, 3))
                # Replays of the previous term's last tick return the same
                # count under either the old or the new term.
                self.assertEqual(replayed, 2)
                self.assertEqual(replay_one, 2)
                self.assertNotEqual(stale, "accepted")
                # The jump newly processes plan positions 2 and 3; position 1
                # was already consumed at tick 0.
                self.assertEqual(jump, 2)

                # Outcomes match the reference Probe's open-loop decisions:
                # the slot stays held by index 0 across the term change.
                self.assertEqual(probe.result(1), (1, 0, "capacity", None))
                self.assertEqual(probe.result(2), (2, 1, "late_tick", None))
                self.assertEqual(probe.result(3), (3, 2, "capacity", None))
                self.assertIsNone(probe.result(0))
                # No new GET was sent: index 0 still occupies the single slot.
                self.assertEqual(target.state.get_identities,
                                 [target.state.identity(0)])

                hold0.set()
                self.assertIsNone(probe.drain())
                self.assertEqual(probe.result(0), (0, 0, "http", 503))

                proceed.put(("go",))
                self.assertEqual(get_message(queue), ("second-tick3", 1))
                self.assertEqual(get_message(queue), ("second-done",))
                second.join(10)
                self.assertFalse(second.is_alive())

                target.wait_received(4)
                self.assertEqual(probe.result(4), (4, 3, "http", 200))
                # The actual GET identity sequence is exactly [0, 4]; HEADs do
                # not count as load and every identity got at most one GET.
                self.assertEqual(target.state.get_identities,
                                 [target.state.identity(0),
                                  target.state.identity(4)])
                self.assertEqual(
                    [index for _run, index in target.state.get_identities],
                    [0, 4])
        finally:
            park.put(("park",))
            target.close()

    def test_disconnected_transport_keeps_slot_until_target_finishes(self):
        run_id = "disconn1"
        target = CooperativeTarget(
            run_id, disconnect={(run_id, 0)},
            status_for=lambda index: 503 if index == 0 else 200)
        hold0 = target.state.hold(0)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 0, 1], slots=1, timeout=3) as probe:
                self.assertEqual(probe.tick(0), 2)
                target.wait_received(0)

                # The target is still processing; reconciliation polls 202 and
                # the sample keeps occupying the slot.
                wait_until(lambda: any(answer == 202
                                       for _id, answer in target.state.head_log),
                           message="reconciliation never observed 202")
                self.assertIsNone(probe.result(0))
                self.assertEqual(probe.result(1), (1, 0, "capacity", None))
                self.assertEqual(target.state.get_identities,
                                 [target.state.identity(0)])

                hold0.set()
                wait_until(lambda: target.state.status_of(0) == 503)
                self.assertIsNone(probe.drain())
                self.assertEqual(probe.result(0), (0, 0, "http", 503))
                # HEAD traffic is not load: still exactly one GET identity.
                self.assertEqual(target.state.get_identities,
                                 [target.state.identity(0)])
        finally:
            target.close()

    def test_sealed_404_ends_sample_as_transport_error_and_blocks_late_get(self):
        from http.client import HTTPConnection

        run_id = "sealed01"
        target = CooperativeTarget(run_id, reset={(run_id, 0)})
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 1], slots=1, timeout=3) as probe:
                self.assertEqual(probe.tick(0), 1)
                self.assertIsNone(probe.drain())
                self.assertEqual(probe.result(0),
                                 (0, 0, "transport_error", None))
                # The sealed 404 was observed on the HEAD ledger.
                self.assertIn((target.state.identity(0), 404),
                              target.state.head_log)
                self.assertIn(target.state.identity(0), target.state.sealed)
                # The target never recorded a GET for index 0.
                self.assertEqual(target.state.get_identities, [])

                # A GET arriving after the seal is rejected by the target.
                conn = HTTPConnection(target.host, target.port, timeout=3)
                try:
                    conn.request("GET", "/health", headers={
                        "X-Probe-Run": run_id, "X-Probe-Index": "0"})
                    with conn.getresponse() as response:
                        self.assertEqual(response.status, 404)
                finally:
                    conn.close()

                # Freed slot: the next plan index dispatches normally.
                self.assertEqual(probe.tick(1), 1)
                self.assertIsNone(probe.drain())
                self.assertEqual(probe.result(1), (1, 1, "http", 200))
                self.assertEqual(target.state.get_identities,
                                 [target.state.identity(1)])
        finally:
            target.close()


class FailoverInProcessTests(unittest.TestCase):
    def test_happy_path_capacity_and_no_head_for_successful_get(self):
        run_id = "happy001"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 0], slots=1, timeout=3) as probe:
                self.assertEqual(probe.tick(0), 2)
                self.assertIsNone(probe.drain())
                self.assertEqual(probe.result(0), (0, 0, "http", 200))
                self.assertEqual(probe.result(1), (1, 0, "capacity", None))
                self.assertEqual(target.state.get_identities,
                                 [target.state.identity(0)])
                self.assertEqual(target.state.head_log, [])
        finally:
            target.close()

    def test_replay_returns_same_due_count_without_advancing(self):
        run_id = "replay01"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 1, 2], slots=2, timeout=3) as probe:
                self.assertEqual(probe.tick(0), 1)
                self.assertEqual(probe.tick(0), 1)  # same value, same count
                self.assertEqual(probe.tick(2), 2)
                self.assertEqual(probe.tick(2), 2)
                self.assertIsNone(probe.drain())
                self.assertEqual(probe.result(2), (2, 2, "http", 200))
        finally:
            target.close()

    def test_stale_term_is_rejected_after_new_claim(self):
        run_id = "terms001"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 1], slots=1, timeout=3) as probe:
                old = attach(probe.address)
                term = old.claim()
                self.assertEqual(term, 1)
                self.assertEqual(old.tick(0), 1)
                new = attach(probe.address)
                self.assertEqual(new.claim(), 2)
                with self.assertRaises(ValueError):
                    old.tick(1)
                # The rejected tick changed nothing; the new term drives on.
                self.assertEqual(new.tick(1), 1)
                self.assertIsNone(probe.drain())
        finally:
            target.close()

    def test_claim_limit(self):
        run_id = "claims01"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0], slots=1, timeout=3) as probe:
                for expected in range(1, FAILOVER_MAX_CLAIMS + 1):
                    self.assertEqual(probe.claim(), expected)
                with self.assertRaises(ValueError):
                    probe.claim()
                # The failed ninth claim did not move the active term.
                self.assertEqual(probe._term, FAILOVER_MAX_CLAIMS)
        finally:
            target.close()

    def test_failed_claim_keeps_term_and_tick_unchanged(self):
        run_id = "claimfk1"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 1], slots=1, timeout=3) as probe:
                for _ in range(FAILOVER_MAX_CLAIMS):
                    probe.claim()
                with self.assertRaises(ValueError):
                    probe.claim()
                # The eighth term still controls the run.
                self.assertEqual(probe.tick(0), 1)
        finally:
            target.close()

    def test_backward_tick_is_rejected_without_dispatch_or_advance(self):
        run_id = "backwd1"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 1, 2], slots=2, timeout=3) as probe:
                self.assertEqual(probe.tick(1), 2)  # positions 0, 1 expire
                self.assertIsNone(probe.drain())
                with self.assertRaises(ValueError):
                    probe.tick(0)  # backwards
                # The rejected tick advanced nothing; position 2 is still due.
                self.assertEqual(probe.tick(2), 1)
        finally:
            target.close()

    def test_drain_does_not_advance_the_plan(self):
        run_id = "drain01"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 1, 2], slots=2, timeout=3) as probe:
                self.assertEqual(probe.tick(0), 1)
                self.assertIsNone(probe.drain())
                # Later plan positions are untouched after drain.
                self.assertIsNone(probe.result(1))
                self.assertIsNone(probe.result(2))
                self.assertEqual(probe._next, 1)
                self.assertEqual(probe.tick(2), 2)
        finally:
            target.close()

    def test_attach_client_matches_supervisor_results(self):
        run_id = "attach1"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 0], slots=1, timeout=3) as probe:
                client = attach(probe.address)
                client.claim()
                self.assertEqual(client.tick(0), 2)
                # Replaying the same tick under the same live term is idempotent.
                self.assertEqual(client.tick(0), 2)
                self.assertIsNone(client.drain())
                self.assertEqual(client.result(0), probe.result(0))
                self.assertEqual(client.result(1), probe.result(1))
                with self.assertRaises(ValueError):
                    client.result(5)
        finally:
            target.close()

    def test_result_index_validation(self):
        run_id = "result01"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0], slots=1, timeout=3) as probe:
                self.assertIsNone(probe.result(0))  # not due yet
                for bad in (-1, 1, "0", True):
                    with self.assertRaises(ValueError):
                        probe.result(bad)
        finally:
            target.close()

    def test_tick_validation_and_backwards_rejection(self):
        run_id = "tickval1"
        target = CooperativeTarget(run_id)
        try:
            with FailoverProbe(target.host, target.port, run_id,
                               [0, 1, 2], slots=1, timeout=3) as probe:
                for bad in (-1, "0", 1.0, True):
                    with self.assertRaises(ValueError):
                        probe.tick(bad)
                self.assertEqual(probe.tick(0), 1)
                with self.assertRaises(ValueError):
                    probe.tick(-1)  # backwards
                # Equal value is the replay, not a backwards tick.
                self.assertEqual(probe.tick(0), 1)
        finally:
            target.close()


class FailoverValidationTests(unittest.TestCase):
    def _kwargs(self, **overrides):
        kwargs = dict(host="127.0.0.1", port=1, run_id="run1",
                      arrivals=[0], slots=1)
        kwargs.update(overrides)
        return kwargs

    def test_constructor_rejects_bad_arguments(self):
        bad_hosts = ("localhost", "8.8.8.8", "not-an-ip", "127.0.0.256")
        for host in bad_hosts:
            with self.assertRaises(ValueError):
                FailoverProbe(**self._kwargs(host=host))
        for run_id in ("", "a" * 33, "bad-id", "héllo", b"abc", 7, "x y"):
            with self.assertRaises(ValueError):
                FailoverProbe(**self._kwargs(run_id=run_id))
        for arrivals in ([], [0] * 65, [1, 0], [-1], [0, "1"], "01",
                         [2, 1, 3]):
            with self.assertRaises(ValueError):
                FailoverProbe(**self._kwargs(arrivals=arrivals))
        for slots in (0, 5, -1, 1.0, True):
            with self.assertRaises(ValueError):
                FailoverProbe(**self._kwargs(slots=slots))
        for port in (-1, 65536, "80", 1.0):
            with self.assertRaises(ValueError):
                FailoverProbe(**self._kwargs(port=port))

    def test_constructor_accepts_boundaries(self):
        with FailoverProbe(**self._kwargs(
                run_id="A" * 32, arrivals=[0] * 64, slots=4)) as probe:
            self.assertEqual(len(probe.arrivals), 64)
            self.assertTrue(probe.address)

    def test_attach_requires_address(self):
        with self.assertRaises(ValueError):
            attach("")
        with self.assertRaises(ValueError):
            attach(None)


if __name__ == "__main__":
    unittest.main(verbosity=2)
