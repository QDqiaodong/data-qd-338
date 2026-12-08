"""Open-loop HTTP probes: fixed-plan ``Probe`` plus routed capacity waves."""

from array import array
from bisect import bisect_right
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from ipaddress import ip_address
from collections.abc import Mapping
import json
import os
import re
import socket
import stat
import struct
import tempfile
import threading
from socketserver import StreamRequestHandler, ThreadingMixIn, UnixStreamServer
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


# ---------------------------------------------------------------------------
# Campaign: windowed forensic collection over a very large fixed-tick plan.
# ---------------------------------------------------------------------------

CAMPAIGN_MAX_PLAN = 2_000_000
CAMPAIGN_MIN_SLOTS = 1
CAMPAIGN_MAX_SLOTS = 4
CAMPAIGN_MIN_LIMIT = 1
CAMPAIGN_MAX_LIMIT = 256

# Fixed-width per-index record in the scratch spill file.  Little-endian and
# intentionally free of Python object overhead:
#   u8 state (0=pending, 1=http, 2=transport_error, 3=late_tick, 4=capacity)
#   u8 reserved
#   u16 HTTP status (0 when there is none)
#   u32 reserved
#   u64 service_ns (0 when the row has no network sample)
#   u64 planned tick
_CAMPAIGN_RECORD = struct.Struct("<BBHIQQ")
CAMPAIGN_RECORD_SIZE = _CAMPAIGN_RECORD.size  # 24 bytes -> 48 MiB at full scale
_CAMPAIGN_WRITE_CHUNK = 1 << 20

# The full-scale acceptance is required to run inside a 64 MiB address space.
# Default pthread stacks reserve ~8 MiB of virtual address space per thread,
# which dominates the budget once the (slots <= 4) probe workers, the
# caller's archive thread and the loopback server's handler threads coexist.
# Campaign lowers the stack ceiling for threads created after construction;
# the probe call chains are shallow (socket I/O + http.client), so 512 KiB
# is ample while cutting each reservation by an order of magnitude.
_CAMPAIGN_THREAD_STACK = 512 * 1024

_STATE_PENDING = 0
_STATE_HTTP = 1
_STATE_TRANSPORT_ERROR = 2
_STATE_LATE_TICK = 3
_STATE_CAPACITY = 4
_CAMPAIGN_STATE_OUTCOME = {
    _STATE_HTTP: "http",
    _STATE_TRANSPORT_ERROR: "transport_error",
    _STATE_LATE_TICK: "late_tick",
    _STATE_CAPACITY: "capacity",
}
_CAMPAIGN_OUTCOME_STATE = {
    outcome: state for state, outcome in _CAMPAIGN_STATE_OUTCOME.items()
}


class _TickReader:
    """Sequential little-endian u64 reader with one-tick lookahead.

    Reads through the bound plan descriptor with ``os.read`` (its offset is
    never used by the random-access ``os.pread`` page reads).  Chunks are
    multiples of eight bytes, so the cursor stays tick aligned.
    """

    __slots__ = ("_fd", "_chunk", "_pos")

    def __init__(self, fd):
        self._fd = fd
        self._chunk = b""
        self._pos = 0

    def peek(self):
        """Return the next tick without consuming it, or ``None`` at EOF."""
        if self._pos + 8 > len(self._chunk):
            chunk = os.read(self._fd, 1 << 20)
            if not chunk:
                return None
            self._chunk = chunk
            self._pos = 0
        return struct.unpack_from("<Q", self._chunk, self._pos)[0]

    def advance(self):
        self._pos += 8


class Campaign:
    """Drive a large bound tick plan and archive terminal ``Result`` pages.

    The control thread drives :meth:`tick` with the same strict-increasing,
    non-negative integer and index/slot semantics as :class:`Probe`: due
    indices are consumed in plan order, skipped ticks become ``late_tick``,
    indices due with no free slot become ``capacity`` and neither is ever
    redelivered; a free slot dispatches the original GET and sampling ends at
    the response headers (``http`` or ``transport_error``).

    The plan is bound to the opened inode at construction and fully validated
    then; atomically replacing ``plan_path`` afterwards does not affect the
    run and the bound file is never written.  Terminal rows live in a compact
    fixed-width spill file inside the caller-owned empty ``scratch`` directory
    so a two-million-index run does not materialize two million Python objects.

    The archive thread reads windows with :meth:`publish`.  A page is handed
    to ``sink`` only when every row in it is terminal; the callback runs
    outside the state lock, so a paused or failing sink never blocks the
    control thread's ``tick``/``cut``/``drain``.
    """

    def __init__(self, host, port, plan_path, scratch, *, slots,
                 path="/health", timeout=2):
        if not isinstance(host, str):
            raise ValueError("host must be a numeric loopback address")
        try:
            address = ip_address(host)
        except ValueError as exc:
            raise ValueError(f"host {host!r} is not a numeric IP address") from exc
        if not address.is_loopback:
            raise ValueError("only numeric loopback endpoints are supported")
        if type(port) is not int or isinstance(port, bool) or not 0 <= port <= 65535:
            raise ValueError("port must be an integer in 0..65535")
        if not isinstance(path, str) or not path:
            raise ValueError("path must be a non-empty string")
        if type(slots) is not int or isinstance(slots, bool):
            raise ValueError("slots must be an integer")
        if not CAMPAIGN_MIN_SLOTS <= slots <= CAMPAIGN_MAX_SLOTS:
            raise ValueError(
                f"slots must be in {CAMPAIGN_MIN_SLOTS}..{CAMPAIGN_MAX_SLOTS}")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout must be positive")

        scratch = os.fspath(scratch)
        if not os.path.isdir(scratch):
            raise ValueError("scratch must be an existing directory")
        if not os.access(scratch, os.W_OK):
            raise ValueError("scratch must be writable")

        self._plan_fd = self._bind_plan(os.fspath(plan_path))
        try:
            plan_size = os.fstat(self._plan_fd).st_size
            self._plan_count = plan_size // 8

            store_fd, store_path = tempfile.mkstemp(
                prefix="campaign-results-", suffix=".bin", dir=scratch)
            self._store_fd = store_fd
            self._store_path = store_path
            try:
                # Logical length is count * 24 (at most 48 MiB); holes read
                # back as the pending state record.
                os.ftruncate(store_fd, self._plan_count * CAMPAIGN_RECORD_SIZE)
            except BaseException:
                os.close(store_fd)
                try:
                    os.remove(store_path)
                except OSError:
                    pass
                raise
        except BaseException:
            os.close(self._plan_fd)
            raise

        os.lseek(self._plan_fd, 0, os.SEEK_SET)
        self._ticks = _TickReader(self._plan_fd)

        self._endpoint = (host, port, path, float(timeout))
        self._slots = slots
        self._lock = threading.Lock()
        self._archive_gate = threading.Condition()
        self._archive_active = 0
        self._last_tick = -1
        self._next = 0
        self._pending = {}   # index -> concurrent.futures.Future
        self._wbuf = bytearray()
        self._wbuf_start = 0
        try:
            threading.stack_size(_CAMPAIGN_THREAD_STACK)
        except (ValueError, RuntimeError):
            # Platforms with unusual stack constraints keep the default.
            pass
        self._pool = ThreadPoolExecutor(max_workers=slots)

    @staticmethod
    def _bind_plan(plan_path):
        """Open the plan inode and validate every little-endian u64 tick."""
        try:
            fd = os.open(plan_path, os.O_RDONLY | getattr(os, "O_CLOEXEC", 0))
        except OSError as exc:
            raise ValueError(f"cannot open plan file {plan_path!r}: {exc}") from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("plan_path must name a regular file")
            size = info.st_size
            if size == 0 or size % 8 != 0:
                raise ValueError(
                    "plan must be a non-empty file of little-endian u64 ticks")
            count = size // 8
            if count > CAMPAIGN_MAX_PLAN:
                raise ValueError(
                    f"plan may contain at most {CAMPAIGN_MAX_PLAN} ticks")
            previous = None
            offset = 0
            while offset < size:
                chunk = os.pread(fd, min(1 << 20, size - offset), offset)
                if not chunk:
                    raise ValueError("short read while validating plan")
                for (tick,) in struct.iter_unpack("<Q", chunk):
                    if previous is not None and tick < previous:
                        raise ValueError("plan ticks must be non-decreasing")
                    previous = tick
                offset += len(chunk)
            return fd
        except ValueError:
            os.close(fd)
            raise
        except OSError as exc:
            os.close(fd)
            raise ValueError(f"cannot validate plan file: {exc}") from exc

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        # Do not tear down the spill files while an archive publish call is
        # still inside its sink.  The caller drives archive threads and must
        # release/fail any paused callback before leaving the context.
        with self._archive_gate:
            while self._archive_active:
                self._archive_gate.wait()
        try:
            self._pool.shutdown(wait=True)
        finally:
            for fd in (self._plan_fd, self._store_fd):
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                os.remove(self._store_path)
            except FileNotFoundError:
                pass
        return False

    @property
    def plan_count(self):
        return self._plan_count

    def cut(self):
        """Number of plan indices expired by the last successful ``tick``.

        Includes dispatched requests that have not finished yet.  Returns 0
        before the first successful tick.
        """
        with self._lock:
            return self._next

    def drain(self):
        """Wait for every dispatched request to reach its terminal Result.

        Returns ``None``.  Terminal rows are persisted to the spill store.
        """
        while True:
            with self._lock:
                if not self._pending:
                    return None
                futures = list(self._pending.values())
            for future in futures:
                try:
                    future.result()
                except Exception:
                    # _request converts network failures into Results; this
                    # only guards an unexpected worker failure so the index
                    # still reaches a terminal row.
                    pass
            with self._lock:
                self._reap_done_locked()

    def tick(self, now):
        """Consume every plan item with ``planned <= now``.

        ``now`` must be a strictly increasing non-negative int; invalid input
        raises ``ValueError`` and changes no state.
        """
        if type(now) is not int or now <= self._last_tick:
            raise ValueError("ticks must be strictly increasing non-negative integers")
        with self._lock:
            self._last_tick = now
            self._reap_done_locked()
            try:
                while self._next < self._plan_count:
                    planned = self._ticks.peek()
                    if planned is None or planned > now:
                        break
                    self._ticks.advance()
                    index = self._next
                    self._next += 1

                    if planned < now:
                        record = _CAMPAIGN_RECORD.pack(
                            _STATE_LATE_TICK, 0, 0, 0, 0, planned)
                        self._buffer_record_locked(index, record)
                    elif len(self._pending) == self._slots:
                        record = _CAMPAIGN_RECORD.pack(
                            _STATE_CAPACITY, 0, 0, 0, 0, planned)
                        self._buffer_record_locked(index, record)
                    else:
                        future = self._pool.submit(
                            _request, index, planned,
                            self._endpoint[0], self._endpoint[1],
                            self._endpoint[2], self._endpoint[3])
                        self._pending[index] = future
                        record = _CAMPAIGN_RECORD.pack(
                            _STATE_PENDING, 0, 0, 0, 0, planned)
                        self._buffer_record_locked(index, record)
            finally:
                self._flush_wbuf_locked()

    def publish(self, cut, start, limit, sink):
        """Publish the ready page ``[start, min(cut, start + limit))``.

        Validation: all three numbers are strict ints,
        ``0 <= start <= cut <= self.cut()`` and ``1 <= limit <= 256``;
        violations raise ``ValueError``.  An empty page or a page containing
        any non-terminal row returns ``start`` without calling ``sink`` and
        without waiting for requests.  A fully ready page invokes
        ``sink(cut, start, rows)`` exactly once with a tuple of ``Result``
        rows in index order; only a successful callback returns the next
        page index (``min(cut, start + limit)``).  A callback exception is
        propagated unchanged; retrying the same arguments yields the same
        page and the same pagination identity.
        """
        if (type(cut) is not int or type(start) is not int
                or type(limit) is not int):
            raise ValueError("cut, start and limit must be integers")
        if not CAMPAIGN_MIN_LIMIT <= limit <= CAMPAIGN_MAX_LIMIT:
            raise ValueError("limit must be in 1..256")

        with self._archive_gate:
            self._archive_active += 1
        try:
            with self._lock:
                if not (0 <= start <= cut <= self._next):
                    raise ValueError(
                        "require 0 <= start <= cut <= campaign.cut()")
                end = min(cut, start + limit)
                if start == end:
                    return start

                # Non-blocking reaping only: completed workers are stored,
                # never waited on here.
                self._reap_done_locked()

                count = end - start
                raw = os.pread(self._store_fd,
                               count * CAMPAIGN_RECORD_SIZE,
                               start * CAMPAIGN_RECORD_SIZE)
                if len(raw) != count * CAMPAIGN_RECORD_SIZE:
                    return start
                rows = []
                for offset in range(0, len(raw), CAMPAIGN_RECORD_SIZE):
                    state, _reserved, status, _pad, service_ns, planned = (
                        _CAMPAIGN_RECORD.unpack_from(raw, offset))
                    if state == _STATE_PENDING:
                        return start
                    rows.append(Result(
                        start + offset // CAMPAIGN_RECORD_SIZE,
                        planned,
                        _CAMPAIGN_STATE_OUTCOME[state],
                        status if status else None,
                        service_ns or None))
                rows = tuple(rows)

            # The callback runs without the state lock: a paused sink must
            # not delay tick/cut/drain on the control thread.
            sink(cut, start, rows)
            return end
        finally:
            with self._archive_gate:
                self._archive_active -= 1
                self._archive_gate.notify_all()

    def result(self, index):
        """Return the unique terminal ``Result`` for one index, or ``None``.

        ``None`` means the index has been consumed but its request (if any)
        has not reached a terminal state yet.
        """
        with self._lock:
            raw = os.pread(self._store_fd, CAMPAIGN_RECORD_SIZE,
                           index * CAMPAIGN_RECORD_SIZE)
            state, _reserved, status, _pad, service_ns, planned = (
                _CAMPAIGN_RECORD.unpack(raw))
            if state == _STATE_PENDING:
                return None
            return Result(index, planned, _CAMPAIGN_STATE_OUTCOME[state],
                          status if status else None, service_ns or None)

    def _read_planned(self, index):
        data = os.pread(self._plan_fd, 8, index * 8)
        return struct.unpack("<Q", data)[0]

    def _reap_done_locked(self):
        for index, future in tuple(self._pending.items()):
            if future.done():
                self._complete_locked(index, future)

    def _complete_locked(self, index, future):
        try:
            result = future.result()
        except Exception:
            result = Result(index, self._read_planned(index), "transport_error")
        self._pending.pop(index, None)
        record = _CAMPAIGN_RECORD.pack(
            _CAMPAIGN_OUTCOME_STATE[result.outcome],
            0,
            result.status if result.status is not None else 0,
            0,
            result.service_ns if result.service_ns is not None else 0,
            result.planned)
        os.pwrite(self._store_fd, record, index * CAMPAIGN_RECORD_SIZE)
        return result

    def _buffer_record_locked(self, index, record):
        if self._wbuf:
            expected = self._wbuf_start + len(self._wbuf) // CAMPAIGN_RECORD_SIZE
            if index != expected:
                self._flush_wbuf_locked()
        if not self._wbuf:
            self._wbuf_start = index
        self._wbuf.extend(record)
        if len(self._wbuf) >= _CAMPAIGN_WRITE_CHUNK:
            self._flush_wbuf_locked()

    def _flush_wbuf_locked(self):
        if not self._wbuf:
            return
        offset = self._wbuf_start * CAMPAIGN_RECORD_SIZE
        view = memoryview(self._wbuf)
        while view:
            written = os.pwrite(self._store_fd, view, offset)
            offset += written
            view = view[written:]
        self._wbuf = bytearray()
        self._wbuf_start = 0


# ---------------------------------------------------------------------------
# FailoverProbe: a long-lived supervisor that survives its control process.
#
# The supervisor owns the plan state and every HTTP worker.  Control processes
# ("drivers") attach over a local Unix-domain socket and may exit independently;
# killing a driver never tears down an in-flight GET.  Each ``claim`` starts a
# fresh term and revokes the previous term's control eligibility; only the
# current term may drive ``tick``.  Samples that were accepted but never reached
# a terminal state keep occupying their slots across terms, so an index due with
# every slot busy is recorded as ``capacity`` and never retried.
#
# Targets are cooperative and retain per-sample state.  When the supervisor can
# no longer observe the GET itself (the driver that owned its socket was killed,
# the connection was reset, ...) the worker reconciles the outcome with HEAD
# requests on the same path carrying the same run/index identity:
#   * 202: received, still processing -> keep the slot, poll again;
#   * 200 + X-Probe-Status: the GET's final HTTP status -> terminal ``http``;
#   * 404: never received.  Only after the local I/O has stopped may the worker
#     add ``X-Probe-Seal: 1``; a sealed 404 also seals the identity, so a later
#     GET for it is rejected by the target.  The sample ends as
#     ``transport_error`` with no status.
# A HEAD never counts as load and an identity never gets more than one GET.
# ---------------------------------------------------------------------------

FAILOVER_MIN_SLOTS = 1
FAILOVER_MAX_SLOTS = 4
FAILOVER_MIN_PLAN = 1
FAILOVER_MAX_PLAN = 64
FAILOVER_MAX_CLAIMS = 8
_RUN_ID_RE = re.compile(r"[A-Za-z0-9]{1,32}\Z")
_RECONCILE_POLL = 0.02
_HEADER_RUN = "X-Probe-Run"
_HEADER_INDEX = "X-Probe-Index"
_HEADER_STATUS = "X-Probe-Status"
_HEADER_SEAL = "X-Probe-Seal"


def _failover_get(index, run_id, host, port, path, timeout):
    """Issue the unique GET for one identity and return its HTTP status."""
    conn = HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request("GET", path, headers={
            _HEADER_RUN: run_id,
            _HEADER_INDEX: str(index),
        })
        with conn.getresponse() as response:
            status = response.status
            # Drain so the connection is fully settled before it is closed.
            response.read()
            return status
    finally:
        conn.close()


def _failover_reconcile(index, run_id, host, port, path, timeout, closing):
    """Determine a lost sample's outcome from the cooperative target ledger.

    The local GET I/O has already stopped, so sealing is permitted from the
    first poll.  Runs until a terminal observation appears or the supervisor
    shuts down; targets used with this probe guarantee completion.
    """
    while not closing.is_set():
        conn = HTTPConnection(host, port, timeout=timeout)
        try:
            conn.request("HEAD", path, headers={
                _HEADER_RUN: run_id,
                _HEADER_INDEX: str(index),
                _HEADER_SEAL: "1",
            })
            with conn.getresponse() as response:
                status = response.status
                final = response.getheader(_HEADER_STATUS)
                response.read()
        except (OSError, HTTPException):
            closing.wait(_RECONCILE_POLL)
            continue
        finally:
            conn.close()

        if status == 202:
            # Received but unfinished: the sample still occupies its slot.
            closing.wait(_RECONCILE_POLL)
            continue
        if status == 200:
            try:
                return "http", int(final)
            except (TypeError, ValueError):
                # A ledger that claims completion without a status is not a
                # terminal observation; keep polling for a consistent one.
                closing.wait(_RECONCILE_POLL)
                continue
        if status == 404:
            # Sealed before the target ever received the GET.
            return "transport_error", None
        closing.wait(_RECONCILE_POLL)
    return "transport_error", None


def _failover_worker(index, planned, run_id, endpoint, closing):
    """Run one accepted sample to its terminal ``(outcome, status)`` pair."""
    host, port, path, timeout = endpoint
    try:
        status = _failover_get(index, run_id, host, port, path, timeout)
        return "http", status
    except (OSError, HTTPException):
        # The local I/O has stopped by the time the exception is raised; the
        # target ledger now owns the truth about this identity.
        return _failover_reconcile(index, run_id, host, port, path, timeout,
                                   closing)


class _FailoverServer(ThreadingMixIn, UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, socket_path, handler, probe):
        super().__init__(socket_path, handler)
        self.probe = probe
        self.socket_path = socket_path


class _FailoverHandler(StreamRequestHandler):
    def _write(self, payload):
        data = (json.dumps(payload) + "\n").encode("utf-8")
        self.wfile.write(data)
        self.wfile.flush()

    def handle(self):
        probe = self.server.probe  # type: ignore[attr-defined]
        try:
            raw = self.rfile.readline()
            if not raw:
                return
            request = json.loads(raw.decode("utf-8"))
            op = request.get("op")
            if op == "claim":
                self._write({"ok": True, "term": probe.claim()})
            elif op == "tick":
                due = probe.tick(request["now"], term=request["term"])
                self._write({"ok": True, "due": due})
            elif op == "result":
                row = probe.result(request["index"])
                self._write({"ok": True, "row": row})
            elif op == "drain":
                probe.drain()
                self._write({"ok": True})
            else:
                self._write({"ok": False, "error": "ValueError",
                             "message": f"unknown operation {op!r}"})
        except ValueError as exc:
            self._write({"ok": False, "error": "ValueError",
                         "message": str(exc)})
        except (OSError, json.JSONDecodeError, KeyError, TypeError) as exc:
            self._write({"ok": False, "error": "ValueError",
                         "message": f"malformed control request: {exc}"})


class _FailoverClient:
    """Driver-side proxy for a supervisor reachable at ``address``."""

    def __init__(self, address, timeout=30):
        self._address = address
        self._timeout = timeout
        self._term = None

    def _call(self, payload):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(self._timeout)
            sock.connect(self._address)
            sock.sendall((json.dumps(payload) + "\n").encode("utf-8"))
            chunks = []
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
        if not chunks:
            raise ValueError("supervisor closed the control connection")
        response = json.loads(b"".join(chunks).decode("utf-8"))
        if not response.get("ok"):
            raise ValueError(response.get("message", "supervisor rejected request"))
        return response

    def claim(self):
        """Start a new term on the supervisor and bind this client to it."""
        term = self._call({"op": "claim"})["term"]
        self._term = term
        return term

    def tick(self, now):
        if self._term is None:
            raise ValueError("claim() must succeed before tick()")
        return self._call({"op": "tick", "now": now,
                           "term": self._term})["due"]

    def result(self, index):
        row = self._call({"op": "result", "index": index})["row"]
        if row is None:
            return None
        return tuple(row)

    def drain(self):
        self._call({"op": "drain"})
        return None


def attach(address, *, timeout=30):
    """Connect to a live :class:`FailoverProbe` supervisor.

    Returns a client exposing ``claim``, ``tick``, ``result`` and ``drain``
    with the same semantics as the supervisor object (``tick`` is eligible only
    after this client's own successful ``claim``).  The client never owns the
    run state and may exit at any time without disturbing in-flight samples.
    """
    if not isinstance(address, str) or not address:
        raise ValueError("address must be a non-empty string")
    return _FailoverClient(address, timeout)


class FailoverProbe:
    """Restart-tolerant open-loop probe driven through replaceable terms.

    The supervisor lives in a long-lived process (typically via ``with``).
    Independently exiting driver processes connect through the string returned
    by :attr:`address` and :func:`attach`; their death never cancels accepted
    HTTP work.  ``claim`` starts a new term and revokes the previous term; only
    the current term may accept ticks.  Slot accounting, terminal outcomes and
    the target-side sample ledger all survive term changes.
    """

    def __init__(self, host, port, run_id, arrivals, *, slots,
                 path="/health", timeout=2):
        if not isinstance(host, str):
            raise ValueError("host must be a numeric loopback address")
        try:
            address = ip_address(host)
        except ValueError as exc:
            raise ValueError(f"host {host!r} is not a numeric IP address") from exc
        if not address.is_loopback:
            raise ValueError("only numeric loopback endpoints are supported")
        if type(port) is not int or isinstance(port, bool) or not 0 <= port <= 65535:
            raise ValueError("port must be an integer in 0..65535")
        if not isinstance(path, str) or not path:
            raise ValueError("path must be a non-empty string")
        if not isinstance(run_id, str) or _RUN_ID_RE.fullmatch(run_id) is None:
            raise ValueError(
                "run_id must be 1..32 ASCII letters or digits and unique on the target")
        if isinstance(arrivals, (str, bytes)) or not isinstance(arrivals, (list, tuple)):
            raise ValueError("arrivals must be a list or tuple of ticks")
        plan = tuple(arrivals)
        if not FAILOVER_MIN_PLAN <= len(plan) <= FAILOVER_MAX_PLAN:
            raise ValueError(
                f"arrivals must contain {FAILOVER_MIN_PLAN}..{FAILOVER_MAX_PLAN} ticks")
        if any(type(tick) is not int or tick < 0 for tick in plan):
            raise ValueError("arrivals must be nonnegative integers")
        if any(left > right for left, right in zip(plan, plan[1:])):
            raise ValueError("arrivals must be non-decreasing")
        if type(slots) is not int or isinstance(slots, bool):
            raise ValueError("slots must be an integer")
        if not FAILOVER_MIN_SLOTS <= slots <= FAILOVER_MAX_SLOTS:
            raise ValueError(
                f"slots must be in {FAILOVER_MIN_SLOTS}..{FAILOVER_MAX_SLOTS}")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout must be positive")

        self.arrivals = plan
        self.run_id = run_id
        self._endpoint = (host, port, path, float(timeout))
        self._slots = slots

        self._lock = threading.Lock()
        self._term = 0
        self._claims = 0
        self._last_tick = -1
        self._last_due = 0
        self._next = 0
        self._pending = {}    # index -> Future
        self._results = {}    # index -> (index, planned, outcome, status)
        self._closing = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=slots)

        self._tmpdir = tempfile.mkdtemp(prefix="failover-probe-")
        self._socket_path = os.path.join(self._tmpdir, "control.sock")
        self._server = None
        self._server_thread = None
        try:
            self._server = _FailoverServer(
                self._socket_path, _FailoverHandler, self)
            self._server_thread = threading.Thread(
                target=self._server.serve_forever,
                kwargs={"poll_interval": 0.02}, daemon=True)
            self._server_thread.start()
        except BaseException:
            # Never leak the socket directory or worker pool on a failed start.
            self.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    @property
    def address(self):
        """Opaque string address passable to :func:`attach` in another process."""
        return self._socket_path

    def close(self):
        """Stop accepting control and release local resources.

        Accepted samples whose target guarantees completion are best drained
        first; shutdown does not wait for held HTTP responses.
        """
        if self._closing.is_set():
            return
        self._closing.set()
        if self._server is not None:
            try:
                self._server.shutdown()
            except Exception:
                pass
            self._server.server_close()
        self._pool.shutdown(wait=False)
        try:
            os.unlink(self._socket_path)
        except OSError:
            pass
        try:
            os.rmdir(self._tmpdir)
        except OSError:
            pass

    def claim(self):
        """Start a new term, revoke the previous term, and return its integer.

        At most :data:`FAILOVER_MAX_CLAIMS` terms may be started; the ninth
        call raises ``ValueError`` without changing the active term.  Never
        waits for in-flight HTTP work.
        """
        with self._lock:
            if self._closing.is_set():
                raise ValueError("supervisor is closing")
            if self._claims >= FAILOVER_MAX_CLAIMS:
                raise ValueError(
                    f"at most {FAILOVER_MAX_CLAIMS} claim() calls are allowed")
            self._claims += 1
            self._term += 1
            return self._term

    def tick(self, now, *, term=None):
        """Process every plan item due at ``now`` and return how many were due.

        ``now`` must be a strictly increasing nonnegative int; calling with the
        most recently accepted value replays that tick and returns the same due
        count without advancing the plan, even when the original tick was
        accepted by a previous term.  Backward ticks, stale terms and invalid
        arguments raise ``ValueError`` and change nothing.  Dispatch decisions
        for all due indices are fixed before this returns; the call never waits
        for HTTP completion.
        """
        if type(now) is not int or isinstance(now, bool) or now < 0:
            raise ValueError("ticks must be strictly increasing nonnegative integers")
        if term is not None and (type(term) is not int or isinstance(term, bool)):
            raise ValueError("term must be the integer returned by claim()")

        with self._lock:
            if self._closing.is_set():
                raise ValueError("supervisor is closing")
            if term is not None and term != self._term:
                raise ValueError("tick rejected: term is no longer in control")
            if now < self._last_tick:
                raise ValueError("ticks must not go backwards")
            if now == self._last_tick:
                # Idempotent replay, including ticks accepted by an old term.
                return self._last_due
            self._reap_done_locked()

            due = 0
            while self._next < len(self.arrivals) and self.arrivals[self._next] <= now:
                index = self._next
                planned = self.arrivals[index]
                self._next += 1
                due += 1
                if planned < now:
                    self._results[index] = (index, planned, "late_tick", None)
                elif len(self._pending) == self._slots:
                    # Accepted-but-unfinished samples keep their slots across
                    # terms, so a full slot table is capacity, not a retry.
                    self._results[index] = (index, planned, "capacity", None)
                else:
                    future = self._pool.submit(
                        _failover_worker, index, planned, self.run_id,
                        self._endpoint, self._closing)
                    self._pending[index] = future

            self._last_tick = now
            self._last_due = due
            return due

    def result(self, index):
        """Return ``(index, planned, outcome, status)`` for a terminal index.

        Out-of-range indices raise ``ValueError``; an index that has not come
        due, or whose accepted sample is still in flight, returns ``None``.
        Non-HTTP outcomes carry ``status=None``.
        """
        if type(index) is not int or isinstance(index, bool) or not 0 <= index < len(self.arrivals):
            raise ValueError("index is outside the plan")
        with self._lock:
            self._reap_done_locked()
            row = self._results.get(index)
            return None if row is None else tuple(row)

    def drain(self):
        """Wait for every dispatched sample to reach a terminal state.

        Returns ``None`` and never advances the plan.
        """
        while True:
            with self._lock:
                futures = list(self._pending.values())
                if not futures:
                    return None
            for future in futures:
                try:
                    future.result()
                except Exception:
                    # _failover_worker already converts failures into outcomes;
                    # guard an unexpected worker death so the index still ends.
                    pass
            with self._lock:
                self._reap_done_locked()

    def _reap_done_locked(self):
        for index, future in tuple(self._pending.items()):
            if not future.done():
                continue
            try:
                outcome, status = future.result()
            except Exception:
                outcome, status = "transport_error", None
            self._pending.pop(index, None)
            self._results[index] = (index, self.arrivals[index], outcome, status)


# ---------------------------------------------------------------------------
# RangeCanary: body-level acceptance for a download candidate.
#
# The original probes only measure response headers.  RangeCanary verifies the
# actual bytes a candidate source delivers against a guaranteed-unchanged
# numeric-loopback reference object of the same strong ETag and length.
# Bodies are processed in 1 MiB blocks (numbered from zero, the last block may
# be short) and the verified reference body is spooled to the caller's
# exclusive scratch directory so later delivery can re-check every candidate
# block against the audit-time reference without holding the object in RAM.
# ---------------------------------------------------------------------------

RANGE_CHUNK_SIZE = 1 << 20
RANGE_MIN_SIZE = 1
RANGE_MAX_SIZE = 128 << 20
_RANGE_CONTENT_RANGE_RE = re.compile(
    r"^\s*bytes\s+(\d+)-(\d+)/(\d+|\*)\s*\Z", re.IGNORECASE)


def _validate_loopback_target(target, label):
    """Validate a ``(host, port, path)`` numeric-loopback endpoint."""
    try:
        host, port, path = target
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{label} must be (host, port, path)") from exc
    if not isinstance(host, str):
        raise ValueError(f"{label} host must be a numeric loopback address")
    try:
        address = ip_address(host)
    except ValueError as exc:
        raise ValueError(
            f"{label} host {host!r} is not a numeric IP address") from exc
    if not address.is_loopback:
        raise ValueError("only numeric loopback endpoints are supported")
    if type(port) is not int or isinstance(port, bool) or not 0 <= port <= 65535:
        raise ValueError(f"{label} port must be an integer in 0..65535")
    if not isinstance(path, str) or not path:
        raise ValueError(f"{label} path must be a non-empty string")
    return host, port, path


def _parse_content_length(value):
    if value is None:
        return None
    try:
        length = int(value)
    except (TypeError, ValueError):
        return None
    return length if length >= 0 else None


def _read_response_block(response, size):
    """Read one block of at most ``size`` bytes from an HTTP response.

    Loops bounded ``read`` calls so a buffered reader cannot return a partial
    block as if it were complete.  Returns the bytes actually received; a
    result shorter than ``size`` denotes a truncated body.  All allocations
    are bounded by the 1 MiB block plus the response reader's small buffers.
    """
    parts = []
    remaining = size
    while remaining > 0:
        part = response.read(remaining)
        if not part:
            break
        parts.append(part)
        remaining -= len(part)
    if not parts:
        return b""
    if len(parts) == 1:
        return parts[0]
    return b"".join(parts)


def _first_difference_within(left, right):
    """Return the first offset within two equal-length blocks that differs."""
    scan = 4096
    for start in range(0, len(left), scan):
        end = min(start + scan, len(left))
        if left[start:end] != right[start:end]:
            for index in range(start, end):
                if left[index] != right[index]:
                    return index
    return None


def _check_plain_identity(response, etag, size):
    """A plain audit GET is usable only with 200 + exact ETag + exact length."""
    if response.status != 200:
        return False
    if response.getheader("ETag") != etag:
        return False
    if _parse_content_length(response.getheader("Content-Length")) != size:
        return False
    return True


def _check_range_identity(response, etag, start, end_inclusive, total, length):
    """Verify a conditional range response; raise ``OSError`` on any mismatch.

    Checks the 206 status, the strong ETag, the ``Content-Range``
    ``bytes start-end/total`` and the declared range length.
    """
    if response.status != 206:
        raise OSError(f"range GET expected HTTP 206, got {response.status}")
    if response.getheader("ETag") != etag:
        raise OSError("range GET ETag does not match the verified object")
    match = _RANGE_CONTENT_RANGE_RE.match(
        response.getheader("Content-Range") or "")
    if match is None:
        raise OSError(
            "range GET has no valid Content-Range: "
            f"{response.getheader('Content-Range')!r}")
    range_start, range_end, range_total = match.groups()
    if (int(range_start), int(range_end)) != (start, end_inclusive):
        raise OSError(
            f"Content-Range covers {range_start}-{range_end}, "
            f"expected {start}-{end_inclusive}")
    if range_total != "*" and int(range_total) != total:
        raise OSError(
            f"Content-Range total {range_total} does not match object size {total}")
    if _parse_content_length(response.getheader("Content-Length")) != length:
        raise OSError(
            "range GET Content-Length does not match the requested block length")


class _CanaryEvidence:
    """The frozen result of the latest successful :meth:`RangeCanary.audit`."""

    __slots__ = ("qualified", "qualified_set", "first_diff", "complete",
                 "size", "chunk_count", "etag", "ref_fd", "ref_path")

    def __init__(self, qualified, first_diff, complete, size, chunk_count,
                 etag, ref_fd, ref_path):
        self.qualified = qualified
        self.qualified_set = frozenset(qualified)
        self.first_diff = first_diff
        self.complete = complete
        self.size = size
        self.chunk_count = chunk_count
        self.etag = etag
        self.ref_fd = ref_fd
        self.ref_path = ref_path

    def chunk_length(self, index):
        return min(RANGE_CHUNK_SIZE, self.size - index * RANGE_CHUNK_SIZE)

    def close_spool(self):
        try:
            os.close(self.ref_fd)
        except OSError:
            pass
        try:
            os.unlink(self.ref_path)
        except FileNotFoundError:
            pass
        except OSError:
            pass


class RangeCanary:
    """Accept a download candidate by comparing delivered bytes blockwise.

    ``reference`` and ``candidate`` are numeric-loopback ``(host, port, path)``
    endpoints serving the same object: ``size`` bytes with the strong ``etag``.
    The reference object is guaranteed unchanged for the lifetime of the
    canary.  Bodies are cut into 1 MiB blocks numbered from zero (the final
    block can be short).

    :meth:`audit` issues one plain GET to each source (both requests are sent
    before either body is consumed), verifies status/ETag/length and compares
    the raw bytes block by block.  :meth:`deliver` streams the block interval
    ``[start, stop)`` to ``sink`` in order, taking adjacent audit-qualified
    blocks from the candidate via one conditional range GET per run and every
    other block (and every failed/mismatched candidate block) from the
    reference, each reference block requested at most once.

    The canary is a context manager; leaving the context closes the spool file
    and removes every temporary body file created in ``scratch``.
    """

    def __init__(self, reference, candidate, size, etag, scratch, *,
                 timeout=2):
        self._reference = _validate_loopback_target(reference, "reference")
        self._candidate = _validate_loopback_target(candidate, "candidate")

        if (type(size) is not int or isinstance(size, bool)
                or not RANGE_MIN_SIZE <= size <= RANGE_MAX_SIZE):
            raise ValueError(
                f"size must be an integer in "
                f"{RANGE_MIN_SIZE}..{RANGE_MAX_SIZE} bytes")
        if not isinstance(etag, str) or not etag:
            raise ValueError("etag must be the object's strong ETag string")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) \
                or timeout <= 0:
            raise ValueError("timeout must be positive")

        scratch = os.fspath(scratch)
        if not os.path.isdir(scratch):
            raise ValueError("scratch must be an existing directory")
        if not os.access(scratch, os.W_OK):
            raise ValueError("scratch must be writable")

        self._scratch = scratch
        self._size = size
        self._etag = etag
        self._timeout = float(timeout)
        self._chunk_count = (
            (size + RANGE_CHUNK_SIZE - 1) // RANGE_CHUNK_SIZE)
        self._audit = None
        self._closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    @property
    def chunk_count(self):
        """Number of 1 MiB blocks (the last may be short) covering the object."""
        return self._chunk_count

    @property
    def audit_evidence(self):
        """The latest successful audit evidence, or ``None`` before audit."""
        return self._audit

    def close(self):
        """Release the reference spool and remove its scratch temporary file."""
        if self._closed:
            return
        self._closed = True
        evidence = self._audit
        self._audit = None
        if evidence is not None:
            evidence.close_spool()

    # ------------------------------------------------------------------ audit

    def audit(self):
        """Compare one full plain GET from each source, block by block.

        Returns ``(qualified_chunk_indices, first_difference_offset,
        candidate_complete)``.  Only candidate blocks that were both fully
        received and byte-identical to the verified reference are qualified;
        the first-difference offset is reported only inside a block the
        candidate received completely.  A candidate without valid response
        headers yields an empty qualified tuple.  Any reference short read or
        identity failure raises :class:`OSError` and leaves the previous audit
        evidence in effect.
        """
        if self._closed:
            raise ValueError("RangeCanary is closed")

        ref_fd, ref_path = tempfile.mkstemp(
            prefix="range-canary-ref-", suffix=".body", dir=self._scratch)
        spool_owned = True
        ref_conn = HTTPConnection(
            self._reference[0], self._reference[1], timeout=self._timeout)
        cand_conn = HTTPConnection(
            self._candidate[0], self._candidate[1], timeout=self._timeout)
        try:
            try:
                # Reserve the full logical length; the cap on scratch body
                # files is one object (at most 128 MiB) for this spool.
                os.ftruncate(ref_fd, self._size)
            except BaseException:
                os.close(ref_fd)
                self._unlink_quiet(ref_path)
                spool_owned = False
                raise

            # Issue BOTH requests before reading any response body.  A
            # cooperative pair may synchronize the two transfers (the
            # reference can wait for the candidate GET to arrive while the
            # candidate withholds its body until the reference finishes);
            # sequencing one full body before the other request would deadlock.
            ref_conn.request("GET", self._reference[2])
            cand_conn.request("GET", self._candidate[2])

            ref_response = ref_conn.getresponse()
            if not _check_plain_identity(ref_response, self._etag, self._size):
                raise OSError(
                    "reference response identity mismatch: "
                    f"status={ref_response.status}, "
                    f"ETag={ref_response.getheader('ETag')!r}, "
                    f"Content-Length={ref_response.getheader('Content-Length')!r}")

            # Spool the verified reference body in exact 1 MiB blocks.  A
            # reference that is short or whose bytes cannot be fully read is
            # fatal: this audit's evidence must not take effect.
            offset = 0
            while offset < self._size:
                want = min(RANGE_CHUNK_SIZE, self._size - offset)
                block = _read_response_block(ref_response, want)
                if len(block) != want:
                    raise OSError(
                        "reference body ended before the declared length")
                view = memoryview(block)
                write_offset = offset
                while view:
                    written = os.pwrite(ref_fd, view, write_offset)
                    if written <= 0:
                        raise OSError("short write to reference spool")
                    write_offset += written
                    view = view[written:]
                offset += len(block)

            qualified = []
            first_diff = None
            candidate_complete = True

            # A missing/invalid candidate response header is not fatal: the
            # audit simply has no qualified blocks.
            try:
                cand_response = cand_conn.getresponse()
            except (OSError, HTTPException):
                cand_response = None

            if cand_response is not None and _check_plain_identity(
                    cand_response, self._etag, self._size):
                chunk_index = 0
                offset = 0
                while offset < self._size:
                    want = min(RANGE_CHUNK_SIZE, self._size - offset)
                    try:
                        block = _read_response_block(cand_response, want)
                    except (OSError, HTTPException):
                        candidate_complete = False
                        break
                    if len(block) != want:
                        # Truncated block: keep every earlier fully compared
                        # block; the partial block is neither qualified nor
                        # searched for a difference offset.
                        candidate_complete = False
                        break

                    ref_block = os.pread(ref_fd, want, offset)
                    if len(ref_block) != want:
                        raise OSError("failed to read back reference spool block")

                    if block == ref_block:
                        qualified.append(chunk_index)
                    elif first_diff is None:
                        local_diff = _first_difference_within(block, ref_block)
                        if local_diff is not None:
                            first_diff = offset + local_diff

                    offset += want
                    chunk_index += 1
            else:
                candidate_complete = False

            evidence = _CanaryEvidence(
                tuple(qualified), first_diff, candidate_complete,
                self._size, self._chunk_count, self._etag,
                ref_fd, ref_path)
            previous = self._audit
            self._audit = evidence
            # The spool fd/path now belong to the evidence; the finally block
            # must not close or unlink them.
            spool_owned = False
            if previous is not None:
                previous.close_spool()
            return evidence.qualified, evidence.first_diff, evidence.complete
        finally:
            for conn in (ref_conn, cand_conn):
                try:
                    conn.close()
                except Exception:
                    pass
            if spool_owned:
                try:
                    os.close(ref_fd)
                except OSError:
                    pass
                self._unlink_quiet(ref_path)

    # ---------------------------------------------------------------- deliver

    def deliver(self, start, stop, sink):
        """Deliver verified blocks of ``[start, stop)`` to ``sink`` in order.

        Adjacent blocks that were qualified by the latest successful audit are
        fetched from the candidate with one conditional range GET per maximal
        run; every other block is fetched from the reference with one
        conditional range GET.  Candidate blocks that are truncated, misread or
        byte-mismatched are replaced from the reference (the remainder of a
        still-readable candidate response keeps its later good blocks).  Each
        reference block is requested at most once.  Every delivered block is
        verified against the audit-time reference before the single
        ``sink(bytes)`` call; a sink exception propagates unchanged and triggers
        no further fetch.  Returns the number of delivered bytes.
        """
        if (type(start) is not int or isinstance(start, bool)
                or type(stop) is not int or isinstance(stop, bool)):
            raise ValueError("start and stop must be integers")
        if self._closed or self._audit is None:
            raise ValueError("deliver requires a successful audit first")
        evidence = self._audit
        if not (0 <= start <= stop <= evidence.chunk_count):
            raise ValueError(
                f"require 0 <= start <= stop <= chunk count "
                f"({evidence.chunk_count})")

        delivered_bytes = (
            min(stop * RANGE_CHUNK_SIZE, evidence.size)
            - start * RANGE_CHUNK_SIZE)

        index = start
        while index < stop:
            if index in evidence.qualified_set:
                run_end = index + 1
                while run_end < stop and run_end in evidence.qualified_set:
                    run_end += 1
                self._deliver_candidate_run(index, run_end, sink, evidence)
                index = run_end
            else:
                block = self._fetch_reference_block(index, evidence)
                sink(block)
                index += 1

        return delivered_bytes

    def _deliver_candidate_run(self, start_chunk, stop_chunk, sink, evidence):
        """Stream one candidate range GET covering ``[start_chunk, stop_chunk)``.

        Blocks are verified in order and handed to ``sink`` as soon as they
        are ready, so an order-preserving sink receives early blocks while
        later candidate blocks are still in flight.  A bad/truncated block is
        replaced from the reference; as long as the candidate response stream
        stays aligned, later candidate blocks are still used.
        """
        start_offset = start_chunk * RANGE_CHUNK_SIZE
        end_exclusive = min(stop_chunk * RANGE_CHUNK_SIZE, evidence.size)
        end_inclusive = end_exclusive - 1
        expected_length = end_exclusive - start_offset

        conn = HTTPConnection(
            self._candidate[0], self._candidate[1], timeout=self._timeout)
        try:
            try:
                conn.request("GET", self._candidate[2], headers={
                    "Range": f"bytes={start_offset}-{end_inclusive}",
                    "If-Match": evidence.etag,
                })
                response = conn.getresponse()
                _check_range_identity(
                    response, evidence.etag, start_offset, end_inclusive,
                    evidence.size, expected_length)
            except (OSError, HTTPException):
                # No usable candidate range response: every block in the run
                # is taken from the reference (each requested exactly once).
                for chunk in range(start_chunk, stop_chunk):
                    sink(self._fetch_reference_block(chunk, evidence))
                return

            stream_broken = False
            for chunk in range(start_chunk, stop_chunk):
                want = evidence.chunk_length(chunk)
                block = None
                if not stream_broken:
                    received = b""
                    try:
                        received = _read_response_block(response, want)
                    except (OSError, HTTPException):
                        received = b""

                    if len(received) == want:
                        reference_block = os.pread(
                            evidence.ref_fd, want,
                            chunk * RANGE_CHUNK_SIZE)
                        if (len(reference_block) == want
                                and received == reference_block):
                            block = received

                    if block is None:
                        if len(received) != want:
                            # The candidate framing is exhausted/desynced; later
                            # blocks cannot be read from this same response.
                            stream_broken = True
                        # Truncated, misread or content-mismatched block:
                        # only this affected block is补 from the reference.
                        block = self._fetch_reference_block(chunk, evidence)
                else:
                    block = self._fetch_reference_block(chunk, evidence)

                # The sink call is outside every network except block: a sink
                # exception propagates verbatim and causes no extra fetch.
                sink(block)
        finally:
            conn.close()

    def _fetch_reference_block(self, chunk, evidence):
        """Fetch and verify one complete block from the reference source.

        Uses a conditional range GET with ``Range`` and ``If-Match`` and
        validates 206/ETag/Content-Range/length plus the bytes against the
        audit-time reference spool.  Failure raises :class:`OSError`.
        """
        offset = chunk * RANGE_CHUNK_SIZE
        want = evidence.chunk_length(chunk)
        end_inclusive = offset + want - 1

        conn = HTTPConnection(
            self._reference[0], self._reference[1], timeout=self._timeout)
        try:
            try:
                conn.request("GET", self._reference[2], headers={
                    "Range": f"bytes={offset}-{end_inclusive}",
                    "If-Match": evidence.etag,
                })
                response = conn.getresponse()
                _check_range_identity(
                    response, evidence.etag, offset, end_inclusive,
                    evidence.size, want)
                block = _read_response_block(response, want)
            except HTTPException as exc:
                raise OSError(
                    f"reference range GET for block {chunk} failed: {exc}") from exc

            if len(block) != want:
                raise OSError(
                    f"reference block {chunk} truncated: "
                    f"{len(block)}/{want} bytes")
            expected = os.pread(evidence.ref_fd, want, offset)
            if len(expected) != want or block != expected:
                raise OSError(
                    f"reference block {chunk} failed verification against "
                    "the audit-time reference content")
            return block
        finally:
            conn.close()

    @staticmethod
    def _unlink_quiet(path):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass


# ---------------------------------------------------------------------------
# SlotAudit: offline reconciliation of the controller ledger against the
# target's receive/completion collectors.
#
# Two immutable little-endian files are read once at construction:
#   plan:         1..2,000,000 x <IB>  (planned:u32 tick, reported:u8 0/1)
#                 row number is the probe identity; planned is non-decreasing
#                 and equal ticks form one batch already advanced by the controller
#   observations: 0..6,000,000 x <IIBH> (index:u32, tick:u32, kind:u8,
#                 status:u16), unordered; kind 0 is a receive (status 0),
#                 kind 1 is a completion (status 100..599)
#
# Identical observation rows are merged.  Any conflict, unknown identity,
# half-seen identity, receive-before-plan, completion-not-after-receive or
# malformed/illegal input rejects the whole audit with ValueError and removes
# every scratch temporary file.
#
# Memory discipline for the 64 MiB address-space acceptance: the merged
# per-identity ledger lives in one fixed-width scratch file (10 bytes per
# index, at most 20 MiB logical); the only resident structures are compact
# ``array`` tables (batch starts, per-batch active counts and a tick difference
# array).  Every query is a random-access pread over the bound files plus an
# O(page) walk; no query rescans the plan or observations.
# ---------------------------------------------------------------------------

SLOT_AUDIT_MAX_PLAN = 2_000_000
SLOT_AUDIT_MAX_OBSERVATIONS = 6_000_000
SLOT_AUDIT_MAX_TICK = 2_000_000
SLOT_AUDIT_MIN_SLOTS = 1
SLOT_AUDIT_MAX_SLOTS = 4
SLOT_AUDIT_MIN_LIMIT = 1
SLOT_AUDIT_MAX_LIMIT = 256

# 5 bytes per plan row: little-endian u32 planned tick + u8 controller report.
_SLOT_PLAN_RECORD = struct.Struct("<IB")
SLOT_PLAN_RECORD_SIZE = _SLOT_PLAN_RECORD.size

# 11 bytes per observation row.
_SLOT_OBS_RECORD = struct.Struct("<IIBH")
SLOT_OBS_RECORD_SIZE = _SLOT_OBS_RECORD.size

# 10 bytes per identity in the merged scratch ledger:
#   recv tick (u32), completion tick (u32), completion status (u16).
# Ticks never exceed 2,000,000 and completion statuses are >= 100, so the
# u32 sentinel 0xFFFFFFFF and status 0 unambiguously mark absent fields.
_SLOT_LEDGER_RECORD = struct.Struct("<IIH")
SLOT_LEDGER_RECORD_SIZE = _SLOT_LEDGER_RECORD.size
_SLOT_TICK_ABSENT = 0xFFFFFFFF

_SLOT_PLAN_CHUNK = SLOT_PLAN_RECORD_SIZE * 200_000       # 1,000,000 bytes
_SLOT_OBS_CHUNK = SLOT_OBS_RECORD_SIZE * 100_000         # 1,100,000 bytes
_SLOT_LEDGER_CHUNK = SLOT_LEDGER_RECORD_SIZE * 100_000   # 1,000,000 bytes


def _iter_struct_records(fd, record, chunk_size):
    """Yield packed records from ``fd`` in bounded chunks via ``pread``.

    The fd's shared offset is never used, so several iterators (and random
    ``pread``/``pwrite`` callers) may coexist on one descriptor.  Every read
    chunk is a whole number of records because the caller validated the file
    length against the record size and the chunk size is record-aligned.
    """
    offset = 0
    while True:
        chunk = os.pread(fd, chunk_size, offset)
        if not chunk:
            return
        for row in record.iter_unpack(chunk):
            yield row
        offset += len(chunk)


class SlotAudit:
    """Offline audit of planned/reported slots versus target observations.

    Construct the audit once (the full validation and merge happen in
    ``__init__``) and then call :meth:`observed` for one identity and
    :meth:`review` for bounded ledger pages.  Use as a context manager so the
    scratch ledger and all descriptors are released on exit; construction
    failure also cleans every temporary file before ``ValueError`` propagates.
    """

    def __init__(self, plan_path, observations_path, scratch, *, slots):
        if type(slots) is not int:
            raise ValueError("slots must be an integer in 1..4")
        if not SLOT_AUDIT_MIN_SLOTS <= slots <= SLOT_AUDIT_MAX_SLOTS:
            raise ValueError(
                f"slots must be in {SLOT_AUDIT_MIN_SLOTS}..{SLOT_AUDIT_MAX_SLOTS}")

        scratch = os.fspath(scratch)
        if not isinstance(scratch, (str, bytes)) or not os.path.isdir(scratch):
            raise ValueError("scratch must be an existing directory")
        if not os.access(scratch, os.W_OK):
            raise ValueError("scratch must be writable")

        self._slots = slots
        self._closed = False
        self._plan_fd = -1
        self._obs_fd = -1
        self._ledger_fd = -1
        self._ledger_path = None
        self._plan_count = 0
        self._max_plan_tick = 0
        self._max_obs_tick = 0
        self._batch_starts = None   # array('I'), B+1 entries (last = plan count)
        self._batch_active = None   # array('I'), B entries, exact active counts

        try:
            self._plan_fd, plan_size = self._open_regular_file(plan_path, "plan")
            if plan_size <= 0 or plan_size % SLOT_PLAN_RECORD_SIZE != 0:
                raise ValueError(
                    "plan file must contain whole little-endian <IB> records")
            plan_count = plan_size // SLOT_PLAN_RECORD_SIZE
            if plan_count > SLOT_AUDIT_MAX_PLAN:
                raise ValueError(
                    f"plan may contain at most {SLOT_AUDIT_MAX_PLAN} records")
            self._plan_count = plan_count

            # First pass: validate the plan and record every batch boundary.
            starts = array("I", [0])
            previous_tick = None
            seen = 0
            for index, (planned, reported) in enumerate(
                    _iter_struct_records(
                        self._plan_fd, _SLOT_PLAN_RECORD, _SLOT_PLAN_CHUNK)):
                seen += 1
                if not 0 <= planned <= SLOT_AUDIT_MAX_TICK:
                    raise ValueError(f"plan tick {planned} is out of range")
                if reported not in (0, 1):
                    raise ValueError(
                        f"plan row {index} reported must be 0 or 1, got {reported}")
                if previous_tick is not None and planned < previous_tick:
                    raise ValueError("plan ticks must be non-decreasing")
                if previous_tick is not None and planned != previous_tick:
                    # A new equal-tick batch starts at this row.
                    starts.append(index)
                previous_tick = planned
            if seen != plan_count:
                raise ValueError("plan file length changed while reading")
            starts.append(plan_count)  # sentinel end boundary
            self._batch_starts = starts
            self._max_plan_tick = previous_tick if previous_tick is not None else 0
            batch_count = len(starts) - 1

            self._obs_fd, obs_size = self._open_regular_file(
                observations_path, "observations")
            if obs_size % SLOT_OBS_RECORD_SIZE != 0:
                raise ValueError(
                    "observations file contains a truncated <IIBH> record")
            obs_count = obs_size // SLOT_OBS_RECORD_SIZE
            if obs_count > SLOT_AUDIT_MAX_OBSERVATIONS:
                raise ValueError(
                    f"observations may contain at most "
                    f"{SLOT_AUDIT_MAX_OBSERVATIONS} records")

            # The merged per-identity ledger is the only scratch file.
            ledger_fd, ledger_path = tempfile.mkstemp(
                prefix="slot-audit-ledger-", suffix=".bin", dir=scratch)
            self._ledger_fd = ledger_fd
            self._ledger_path = ledger_path
            ledger_length = plan_count * SLOT_LEDGER_RECORD_SIZE
            os.ftruncate(ledger_fd, ledger_length)
            self._initialize_ledger(ledger_fd, ledger_length)

            # Second pass: merge/deduplicate/conflict-check observations.
            self._merge_observations(obs_count)

            # Third pass: cross-event validation and batch active counts.
            self._build_batch_active(batch_count)
        except ValueError:
            self.close()
            raise
        except OSError as exc:
            self.close()
            raise ValueError(f"SlotAudit could not read the audit files: {exc}") from exc
        except BaseException:
            self.close()
            raise

    # ------------------------------------------------------------------ setup

    @staticmethod
    def _open_regular_file(path, label):
        try:
            fd = os.open(os.fspath(path),
                         os.O_RDONLY | getattr(os, "O_CLOEXEC", 0))
        except OSError as exc:
            raise ValueError(
                f"cannot open {label} file {os.fspath(path)!r}: {exc}") from exc
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"{label} path must name a regular file")
            return fd, info.st_size
        except BaseException:
            try:
                os.close(fd)
            except OSError:
                pass
            raise

    @staticmethod
    def _initialize_ledger(fd, length):
        """Fill the ledger with the absent sentinel so zero bytes never read
        as a valid tick (tick 0 is legal)."""
        row = _SLOT_LEDGER_RECORD.pack(
            _SLOT_TICK_ABSENT, _SLOT_TICK_ABSENT, 0)
        chunk_records = min(
            _SLOT_LEDGER_CHUNK // SLOT_LEDGER_RECORD_SIZE,
            length // SLOT_LEDGER_RECORD_SIZE)
        block = row * max(1, chunk_records)
        offset = 0
        while offset < length:
            part = block[:min(len(block), length - offset)]
            view = memoryview(part)
            while view:
                written = os.pwrite(fd, view, offset)
                offset += written
                view = view[written:]

    def _merge_observations(self, obs_count):
        """Stream every observation and fold it into the per-index ledger.

        Exact duplicate rows leave the ledger untouched.  Two distinct rows for
        the same identity and event kind are a conflict and reject the audit.
        """
        ledger_fd = self._ledger_fd
        record = _SLOT_LEDGER_RECORD
        for parsed in _iter_struct_records(
                self._obs_fd, _SLOT_OBS_RECORD, _SLOT_OBS_CHUNK):
            index, tick, kind, status = parsed
            if index >= self._plan_count:
                raise ValueError(
                    f"observation references unknown identity {index}")
            if not 0 <= tick <= SLOT_AUDIT_MAX_TICK:
                raise ValueError(
                    f"observation tick {tick} for identity {index} out of range")
            if tick > self._max_obs_tick:
                self._max_obs_tick = tick

            offset = index * SLOT_LEDGER_RECORD_SIZE
            old_recv, old_comp, old_status = record.unpack(
                os.pread(ledger_fd, SLOT_LEDGER_RECORD_SIZE, offset))

            if kind == 0:
                # Receive event: its status field is fixed at zero by contract.
                if status != 0:
                    raise ValueError(
                        f"receive observation for identity {index} must have "
                        f"status 0, got {status}")
                if old_recv == _SLOT_TICK_ABSENT:
                    os.pwrite(ledger_fd, record.pack(
                        tick, old_comp, old_status), offset)
                elif old_recv != tick:
                    raise ValueError(
                        f"conflicting receive ticks for identity {index}: "
                        f"{old_recv} != {tick}")
                # Same identity/kind/tick is the merged identical observation.
            elif kind == 1:
                if not 100 <= status <= 599:
                    raise ValueError(
                        f"completion status for identity {index} must be in "
                        f"100..599, got {status}")
                if old_status == 0:
                    os.pwrite(ledger_fd, record.pack(
                        old_recv, tick, status), offset)
                elif old_comp != tick or old_status != status:
                    raise ValueError(
                        f"conflicting completion observations for identity "
                        f"{index}: ({old_comp}, {old_status}) vs "
                        f"({tick}, {status})")
                # Exact duplicate completion is merged.
            else:
                raise ValueError(
                    f"observation kind must be 0 (receive) or 1 (completion), "
                    f"got {kind} for identity {index}")

    def _build_batch_active(self, batch_count):
        """Validate every merged identity and compute each batch's active count.

        For a batch at tick T, ``active`` counts observed samples belonging to
        strictly earlier batches with ``recv <= T < completion``.  A tick
        difference array gives the interval coverage ``raw(T)`` for all ticks;
        the sweep also counts same-batch samples whose receive tick equals the
        batch tick (the one edge where the global interval coverage includes
        the batch's own probes), and subtracts that correction.
        """
        plan_count = self._plan_count
        starts = self._batch_starts

        # Difference array over the observed tick domain (bounded by the
        # 2,000,000 contract): each complete sample adds +1 at its receive
        # tick and -1 just after its completion tick.  Sizing to the actual
        # data keeps small audits at a few dozen bytes instead of 8 MiB.
        tick_domain = max(self._max_plan_tick, self._max_obs_tick)
        diff = array("i", [0]) * (tick_domain + 2)
        # Temporarily holds, per batch, the count of its own samples whose
        # receive tick equals the batch tick; repurposed into ``active``.
        same_batch = array("I", [0]) * batch_count

        plan_rows = _iter_struct_records(
            self._plan_fd, _SLOT_PLAN_RECORD, _SLOT_PLAN_CHUNK)
        ledger_rows = _iter_struct_records(
            self._ledger_fd, _SLOT_LEDGER_RECORD, _SLOT_LEDGER_CHUNK)

        batch = 0
        for index, (plan_row, ledger_row) in enumerate(zip(plan_rows, ledger_rows)):
            planned, _reported = plan_row
            recv, completed, status = ledger_row

            if index == starts[batch + 1]:
                batch += 1

            if recv == _SLOT_TICK_ABSENT:
                if completed != _SLOT_TICK_ABSENT:
                    raise ValueError(
                        f"identity {index} has a completion but no receive")
                continue
            if completed == _SLOT_TICK_ABSENT:
                raise ValueError(
                    f"identity {index} has a receive but no completion")
            if not 100 <= status <= 599:
                raise ValueError(
                    f"identity {index} has an illegal completion status {status}")
            if completed <= recv:
                raise ValueError(
                    f"identity {index} completion tick {completed} is not "
                    f"later than receive tick {recv}")
            if recv < planned:
                raise ValueError(
                    f"identity {index} received at tick {recv} before its "
                    f"planned tick {planned}")

            diff[recv] += 1
            diff[completed] -= 1
            if recv == planned:
                same_batch[batch] += 1

        # Prefix sum up to the largest batch tick: every queried batch tick is
        # a plan tick and the coverage at those ticks only depends on diff
        # entries at or below them.  ``diff[t]`` becomes the number of
        # intervals covering tick t.
        coverage = 0
        for tick in range(self._max_plan_tick + 1):
            coverage += diff[tick]
            diff[tick] = coverage

        # Resolve the per-batch exact active counts in the same compact array.
        active = same_batch
        for batch_id in range(batch_count):
            first_index = starts[batch_id]
            tick_raw = os.pread(
                self._plan_fd, 4, first_index * SLOT_PLAN_RECORD_SIZE)
            (batch_tick,) = struct.unpack("<I", tick_raw)
            active[batch_id] = diff[batch_tick] - active[batch_id]
        self._batch_active = active
        # diff is no longer needed; drop the reference before serving queries.
        del diff

    # ------------------------------------------------------------- context mgmt

    def __enter__(self):
        if self._closed:
            raise ValueError("SlotAudit is closed")
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def close(self):
        """Close descriptors and remove the scratch ledger (idempotent)."""
        if self._closed:
            return
        self._closed = True
        for attr in ("_plan_fd", "_obs_fd", "_ledger_fd"):
            fd = getattr(self, attr, -1)
            if isinstance(fd, int) and fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
                setattr(self, attr, -1)
        if self._ledger_path is not None:
            try:
                os.unlink(self._ledger_path)
            except FileNotFoundError:
                pass
            except OSError:
                pass
            self._ledger_path = None

    # ----------------------------------------------------------------- queries

    @staticmethod
    def _require_strict_int(value, label):
        # ``type(x) is int`` rejects bool (bool is a subclass but not int).
        if type(value) is not int:
            raise ValueError(f"{label} must be an integer")

    def observed(self, index):
        """Return ``(received_tick, completed_tick, status)`` for one identity.

        Returns ``None`` when the target has no merged observation for the
        identity.  This is the target-side truth and is independent of the
        controller's ``reported`` flag.  Out-of-range or non-integer indices
        (booleans included) raise :class:`ValueError`.
        """
        self._require_strict_int(index, "index")
        if not 0 <= index < self._plan_count:
            raise ValueError(
                f"index {index} is outside the plan (0..{self._plan_count - 1})")
        if self._closed:
            raise ValueError("SlotAudit is closed")

        raw = os.pread(
            self._ledger_fd, SLOT_LEDGER_RECORD_SIZE,
            index * SLOT_LEDGER_RECORD_SIZE)
        recv, completed, status = _SLOT_LEDGER_RECORD.unpack(raw)
        if recv == _SLOT_TICK_ABSENT and completed == _SLOT_TICK_ABSENT:
            return None
        return recv, completed, status

    def review(self, start, limit):
        """Return up to ``limit`` ledger rows starting at plan index ``start``.

        Each row is ``(index, planned, reported, active, expected)``.
        ``active`` is the exact number of earlier-batch samples still
        outstanding at this batch tick; ``expected`` is 1 for the first
        ``max(0, slots - active)`` probes of the batch in plan order and 0
        otherwise.  ``0 <= start <= plan_count`` and ``1 <= limit <= 256``
        are required; booleans are not accepted as integers.
        """
        self._require_strict_int(start, "start")
        self._require_strict_int(limit, "limit")
        if not 0 <= start <= self._plan_count:
            raise ValueError(
                f"start must be in 0..{self._plan_count}, got {start}")
        if not SLOT_AUDIT_MIN_LIMIT <= limit <= SLOT_AUDIT_MAX_LIMIT:
            raise ValueError(
                f"limit must be in {SLOT_AUDIT_MIN_LIMIT}.."
                f"{SLOT_AUDIT_MAX_LIMIT}")
        if self._closed:
            raise ValueError("SlotAudit is closed")

        count = min(limit, self._plan_count - start)
        if count == 0:
            return ()

        page = os.pread(
            self._plan_fd, count * SLOT_PLAN_RECORD_SIZE,
            start * SLOT_PLAN_RECORD_SIZE)
        if len(page) != count * SLOT_PLAN_RECORD_SIZE:
            raise OSError("short read while reading the plan page")

        starts = self._batch_starts
        actives = self._batch_active
        slots = self._slots
        batch = bisect_right(starts, start) - 1
        rows = []
        for offset in range(count):
            index = start + offset
            planned, reported = _SLOT_PLAN_RECORD.unpack_from(
                page, offset * SLOT_PLAN_RECORD_SIZE)
            while index >= starts[batch + 1]:
                batch += 1
            active = actives[batch]
            position = index - starts[batch]
            free_slots = slots - active
            if free_slots < 0:
                free_slots = 0
            expected = 1 if position < free_slots else 0
            rows.append((index, planned, reported, active, expected))
        return tuple(rows)
