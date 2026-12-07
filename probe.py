"""Open-loop HTTP probes: fixed-plan ``Probe`` plus routed capacity waves."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from ipaddress import ip_address
from collections.abc import Mapping
import socket
from time import perf_counter_ns
from typing import Optional


@dataclass(frozen=True)
class Result:
    index: int
    planned: int
    outcome: str
    status: Optional[int] = None
    service_ns: Optional[int] = None


def _request(index, planned, host, port, path, timeout):
    conn = HTTPConnection(host, port, timeout=timeout)
    start = perf_counter_ns()
    try:
        conn.request("GET", path)
        with conn.getresponse() as response:
            # The health response body is outside the measurement contract.
            return Result(index, planned, "http", response.status, perf_counter_ns() - start)
    except (OSError, HTTPException):
        return Result(index, planned, "transport_error", service_ns=perf_counter_ns() - start)
    finally:
        conn.close()


class Probe:
    """Single controller calls tick and drain; worker threads handle network I/O."""

    def __init__(self, host, port, arrivals, *, slots, path="/health", timeout=2):
        if not ip_address(host).is_loopback:
            raise ValueError("only numeric loopback endpoints are supported")
        self.arrivals = tuple(arrivals)
        if (any(type(tick) is not int or tick < 0 for tick in self.arrivals)
                or any(left > right for left, right in zip(self.arrivals, self.arrivals[1:]))):
            raise ValueError("arrivals must be nonnegative and ordered")
        if type(slots) is not int or slots < 1 or timeout <= 0:
            raise ValueError("positive slots and timeout required")
        self._pool = ThreadPoolExecutor(max_workers=slots)
        self._slots = slots
        self._endpoint = host, port, path, timeout
        self._last_tick = -1
        self._next = 0
        self._pending = {}
        self._results = {}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self._pool.shutdown()

    @property
    def results(self):
        return tuple(self._results[index] for index in sorted(self._results))

    def _collect(self, *, wait):
        for index, future in tuple(self._pending.items()):
            if wait or future.done():
                self._results[index] = future.result()
                del self._pending[index]

    def drain(self):
        self._collect(wait=True)
        return self.results

    def tick(self, now):
        if type(now) is not int or now <= self._last_tick:
            raise ValueError("ticks must strictly increase")
        self._last_tick = now
        self._collect(wait=False)
        while self._next < len(self.arrivals) and self.arrivals[self._next] <= now:
            index = self._next
            planned = self.arrivals[index]
            self._next += 1
            if planned < now:
                self._results[index] = Result(index, planned, "late_tick")
            elif len(self._pending) == self._slots:
                self._results[index] = Result(index, planned, "capacity")
            else:
                self._pending[index] = self._pool.submit(_request, index, planned, *self._endpoint)


# ---------------------------------------------------------------------------
# Routed (ordinary + protected) capacity probing with endpoint calibration.
# ---------------------------------------------------------------------------

MAX_ENDPOINTS = 24
MAX_PLAN_ENTRIES = 64
WAVE_ORDINARY = 0
WAVE_PROTECTED = 1
WAVE_DUE_TICK = (0, 1)


def _is_qualified_evidence(arrivals, results):
    """Validate one endpoint's calibration evidence.

    The plan must be non-empty; every plan index must have exactly one result
    whose index and planned tick match the plan item; and every result must be
    a unique HTTP 2xx observation.  Missing/duplicate rows, wrong timestamps,
    dropped (capacity/late_tick) samples, transport failures and non-2xx
    statuses all disqualify the endpoint.
    """
    if isinstance(arrivals, (str, bytes)) or not isinstance(arrivals, (list, tuple)):
        return False
    plan_len = len(arrivals)
    if plan_len == 0:
        return False
    for tick in arrivals:
        if type(tick) is not int or tick < 0:
            return False

    if isinstance(results, (str, bytes)):
        return False
    try:
        rows = list(results)
    except TypeError:
        return False

    by_index = {}
    for row in rows:
        index = getattr(row, "index", None)
        if type(index) is not int:
            return False
        if index in by_index:
            # Duplicate result row for one plan index.
            return False
        by_index[index] = row

    if set(by_index) != set(range(plan_len)):
        # Missing rows (or stray indices outside the plan).
        return False

    for index, planned in enumerate(arrivals):
        row = by_index[index]
        if getattr(row, "planned", None) != planned:
            return False
        if getattr(row, "outcome", None) != "http":
            # capacity / late_tick / transport_error / anything else.
            return False
        status = getattr(row, "status", None)
        if type(status) is not int or status < 200 or status >= 300:
            return False
    return True


def qualify(evidence):
    """Return the set of endpoint names whose calibration evidence is valid.

    ``evidence`` maps endpoint names to ``(arrivals, results)`` exactly as
    produced by the original :class:`Probe` plan and :class:`Result` rows.
    Defective evidence simply omits the name; this function never raises for
    bad evidence content.
    """
    qualified = set()
    try:
        items = evidence.items()
    except AttributeError:
        return qualified
    for name, pair in items:
        try:
            arrivals, results = pair
        except (TypeError, ValueError):
            continue
        if _is_qualified_evidence(arrivals, results):
            qualified.add(name)
    return qualified


def _validate_candidate_plan(plan, endpoints, label):
    if isinstance(plan, (str, bytes)) or not isinstance(plan, (list, tuple)):
        raise ValueError(f"{label} must be a list of candidate-name entries")
    if len(plan) > MAX_PLAN_ENTRIES:
        raise ValueError(f"{label} may contain at most {MAX_PLAN_ENTRIES} entries")
    validated = []
    for entry in plan:
        if isinstance(entry, (str, bytes)) or not isinstance(entry, (list, tuple)):
            raise ValueError(f"{label} entry must be a non-empty list of endpoint names")
        names = tuple(entry)
        if not names:
            raise ValueError(f"{label} entry must list at least one candidate endpoint")
        for name in names:
            if not isinstance(name, str) or name not in endpoints:
                raise ValueError(f"{label} references unregistered candidate endpoint: {name!r}")
        validated.append(names)
    return tuple(validated)


def _allocate_batch(plan, allowed, busy, global_cap):
    """Assign as many plan entries as possible to distinct candidate endpoints.

    Each endpoint has one slot per batch (and ``busy`` endpoints are already
    occupied by an earlier wave).  ``global_cap`` bounds simultaneously
    dispatched requests.  Entries are processed in plan order with an
    augmenting matching, so earlier plan indices win ties: every earlier entry
    stays assigned while later entries are added, and candidate order is the
    per-entry preference.

    Returns ``{plan_index: endpoint_name}``.
    """
    match = {}  # endpoint name -> assigned plan index
    if global_cap <= 0:
        return {}

    def augment(entry_index, seen):
        for name in plan[entry_index]:
            if name in seen or name in busy or name not in allowed:
                continue
            seen.add(name)
            occupant = match.get(name)
            if occupant is None or augment(occupant, seen):
                match[name] = entry_index
                return True
        return False

    for entry_index in range(len(plan)):
        if len(match) >= global_cap:
            break
        augment(entry_index, set())

    return {entry_index: name for name, entry_index in match.items()}


@dataclass
class _Row:
    wave: int
    index: int
    endpoint: Optional[str]
    outcome: Optional[str] = None
    status: Optional[int] = None

    def as_tuple(self):
        return (self.wave, self.index, self.endpoint, self.outcome, self.status)


class _Handle:
    __slots__ = ("wave", "index", "endpoint", "conn", "future", "canceled", "released")

    def __init__(self, wave, index, endpoint, conn):
        self.wave = wave
        self.index = index
        self.endpoint = endpoint
        self.conn = conn
        self.future = None
        self.canceled = False
        self.released = False


def _routed_request(wave, index, path, conn):
    start = perf_counter_ns()
    try:
        conn.request("GET", path, headers={"X-Probe-Wave": str(wave)})
        with conn.getresponse() as response:
            # Sampling ends when the response headers arrive; the body is ignored.
            return Result(index, wave, "http", response.status, perf_counter_ns() - start)
    except (OSError, HTTPException):
        return Result(index, wave, "transport_error", service_ns=perf_counter_ns() - start)
    finally:
        conn.close()


class RoutedProbe:
    """Drive ordinary (tick 0) and protected (tick 1) routed probe waves.

    Endpoints map names to ``(host, port, path)`` with numeric loopback hosts.
    ``evidence`` is the per-endpoint ``(arrivals, results)`` calibration data;
    qualification is computed once at construction and frozen for all real
    dispatch ("creation-time qualification").
    """

    def __init__(self, endpoints, evidence, ordinary, protected, *, slots, timeout=2):
        if not isinstance(endpoints, Mapping):
            raise ValueError("endpoints must map endpoint names to (host, port, path)")
        if not 1 <= len(endpoints) <= MAX_ENDPOINTS:
            raise ValueError(f"between 1 and {MAX_ENDPOINTS} endpoints are supported")

        self._endpoints = {}
        for name, target in endpoints.items():
            if not isinstance(name, str) or not name:
                raise ValueError("endpoint names must be non-empty strings")
            try:
                host, port, path = target
            except (TypeError, ValueError):
                raise ValueError(f"endpoint {name!r} must be (host, port, path)")
            if not isinstance(host, str):
                raise ValueError(f"endpoint {name!r} host must be a numeric loopback address")
            try:
                address = ip_address(host)
            except ValueError:
                raise ValueError(f"endpoint {name!r} host {host!r} is not a numeric IP address")
            if not address.is_loopback:
                raise ValueError("only numeric loopback endpoints are supported")
            if type(port) is not int or port < 0 or port > 65535:
                raise ValueError(f"endpoint {name!r} port must be an integer in 0..65535")
            if not isinstance(path, str) or not path:
                raise ValueError(f"endpoint {name!r} path must be a non-empty string")
            self._endpoints[name] = (host, port, path)

        if type(slots) is not int or slots < 1:
            raise ValueError("slots must be a positive integer")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout must be positive")
        self._slots = slots
        self._timeout = float(timeout)

        self._ordinary = _validate_candidate_plan(ordinary, self._endpoints, "ordinary")
        self._protected = _validate_candidate_plan(protected, self._endpoints, "protected")

        # Calibration plans obey the same per-endpoint size bound.
        if isinstance(evidence, Mapping):
            for name, pair in evidence.items():
                try:
                    arrivals, _results = pair
                except (TypeError, ValueError):
                    continue
                if isinstance(arrivals, (list, tuple)) and len(arrivals) > MAX_PLAN_ENTRIES:
                    raise ValueError(f"calibration plan for {name!r} exceeds {MAX_PLAN_ENTRIES} entries")

        # Freeze creation-time qualification: protected dispatch never re-evaluates.
        self.qualified = frozenset(qualify(evidence)) & frozenset(self._endpoints)

        self._pool = ThreadPoolExecutor(max_workers=slots)
        self._last_tick = -1
        self._wave_done = [False, False]
        self._rows = {}        # (wave, plan_index) -> _Row
        self._pending = {}     # (wave, plan_index) -> _Handle
        self._owners = {}      # endpoint name -> active _Handle (one slot per endpoint)
        self._active = 0       # total occupied slots (global bound)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        # Tear down anything still in flight (e.g. a test that leaves servers
        # holding headers); completed handles are left to the pool shutdown.
        for handle in tuple(self._pending.values()):
            if not handle.future.done():
                self._cancel(handle)
        self._pool.shutdown(wait=True)
        return False

    @property
    def rows(self):
        """Rows for every wave already reached by a tick, in (wave, index) order."""
        return [self._rows[key].as_tuple() for key in sorted(self._rows)]

    def drain(self):
        """Wait for all dispatched requests and return rows in wave/index order.

        Each expired plan has exactly one row:
        ``(wave, plan_index, actual_endpoint_or_None, outcome, status_or_None)``.
        """
        self._collect(wait=True)
        return self.rows

    def tick(self, now):
        if type(now) is not int or now < 0 or now <= self._last_tick:
            raise ValueError("ticks must be strictly increasing nonnegative integers")
        self._last_tick = now
        self._collect(wait=False)

        for wave, due in ((WAVE_ORDINARY, WAVE_DUE_TICK[WAVE_ORDINARY]),
                          (WAVE_PROTECTED, WAVE_DUE_TICK[WAVE_PROTECTED])):
            if self._wave_done[wave]:
                continue
            if due > now:
                continue
            self._wave_done[wave] = True
            if due < now:
                self._mark_late(wave)
            else:
                self._schedule_wave(wave)

    def _mark_late(self, wave):
        plan = self._ordinary if wave == WAVE_ORDINARY else self._protected
        for index in range(len(plan)):
            self._rows[(wave, index)] = _Row(wave, index, None, "late_tick", None)

    def _schedule_wave(self, wave):
        plan = self._ordinary if wave == WAVE_ORDINARY else self._protected

        if wave == WAVE_ORDINARY:
            # Ordinary traffic may use every registered endpoint; fill the batch
            # maximally against the slots currently occupied.
            allowed = set(self._endpoints)
            assignment = _allocate_batch(
                plan, allowed, frozenset(self._owners), self._slots - self._active)
            for index in range(len(plan)):
                key = (wave, index)
                if index in assignment:
                    name = assignment[index]
                    self._rows[key] = _Row(wave, index, name, None, None)
                    self._submit(wave, index, name)
                else:
                    self._rows[key] = _Row(wave, index, None, "capacity", None)
            return

        # Protected wave: only qualified endpoints, and the batch must reach the
        # maximum size achievable with no ordinary occupation.  The ideal
        # assignment is the canonical target ("the same protected result").
        ideal = _allocate_batch(plan, set(self.qualified), frozenset(), self._slots)

        # Reconcile the ideal batch with requests still occupying slots.  Force
        # cancel only the ordinary holders of endpoints the protected batch
        # needs; then cancel the minimum extra ordinary requests needed for the
        # global slot bound.  This cancels as few ordinary requests as possible.
        victims = []
        victim_keys = set()
        for _index, name in sorted(ideal.items()):
            owner = self._owners.get(name)
            if owner is not None and (owner.wave, owner.index) not in victim_keys:
                victim_keys.add((owner.wave, owner.index))
                victims.append(owner)

        active = list(self._pending.values())
        extra_needed = (len(active) - len(victims)) + len(ideal) - self._slots
        if extra_needed > 0:
            victim_ids = {id(handle) for handle in victims}
            extras = [handle for handle in active if id(handle) not in victim_ids]
            # Deterministic choice when global pressure needs extra victims:
            # sacrifice later ordinary plan entries first.
            extras.sort(key=lambda handle: (handle.wave, handle.index), reverse=True)
            victims.extend(extras[:extra_needed])

        # Close (and fully reap) old connections BEFORE reusing any endpoint.
        for handle in victims:
            self._cancel(handle)

        for index in range(len(plan)):
            key = (wave, index)
            if index in ideal:
                name = ideal[index]
                self._rows[key] = _Row(wave, index, name, None, None)
                self._submit(wave, index, name)
            else:
                # Earlier entries win ties; the losing entry is due but unsent.
                self._rows[key] = _Row(wave, index, None, "capacity", None)

    def _submit(self, wave, index, name):
        host, port, path = self._endpoints[name]
        conn = HTTPConnection(host, port, timeout=self._timeout)
        handle = _Handle(wave, index, name, conn)
        handle.future = self._pool.submit(_routed_request, wave, index, path, conn)
        self._pending[(wave, index)] = handle
        self._owners[name] = handle
        self._active += 1
        return handle

    def _collect(self, *, wait):
        for key, handle in tuple(self._pending.items()):
            if not wait and not handle.future.done():
                continue
            try:
                result = handle.future.result()
            except Exception:
                result = Result(handle.index, handle.wave, "transport_error")
            self._pending.pop(key, None)
            self._release(handle)
            row = self._rows.get(key)
            # A canceled row is terminal: a late worker response must not change
            # the outcome or release the slot a second time.
            if row is not None and not handle.canceled and row.outcome is None:
                row.outcome = result.outcome
                row.status = result.status

    def _release(self, handle):
        if handle.released:
            return
        handle.released = True
        if self._owners.get(handle.endpoint) is handle:
            del self._owners[handle.endpoint]
        self._active -= 1

    def _cancel(self, handle):
        if handle.canceled:
            return
        handle.canceled = True
        row = self._rows.get((handle.wave, handle.index))
        if row is not None:
            row.outcome = "canceled"
            row.status = None

        conn = handle.conn
        try:
            sock = getattr(conn, "sock", None)
            if sock is not None:
                # Shutdown wakes a worker blocked in header I/O immediately;
                # close() alone can leave a cross-thread blocked read stuck.
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            conn.close()
        except Exception:
            pass

        # Hold the slot until the worker's I/O has stopped and its finally
        # closed the connection; only then may the endpoint be reused.  This
        # waits for teardown, never for the server's response or timeout.
        try:
            handle.future.result()
        except Exception:
            pass
        self._pending.pop((handle.wave, handle.index), None)
        self._release(handle)
