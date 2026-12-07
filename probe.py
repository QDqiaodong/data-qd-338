"""Drive a fixed arrival plan through a bounded pool of real HTTP probes."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from ipaddress import ip_address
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
