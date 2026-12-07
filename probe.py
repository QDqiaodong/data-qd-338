"""Open-loop HTTP probes: fixed-plan ``Probe`` plus routed capacity waves."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from ipaddress import ip_address
from collections.abc import Mapping
import os
import socket
import stat
import struct
import tempfile
import threading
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
