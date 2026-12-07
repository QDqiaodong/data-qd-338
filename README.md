# Open-loop HTTP probe

`Probe` lets a test controller drive a fixed arrival plan against a numeric loopback HTTP endpoint. The controller supplies monotonically increasing integer ticks. On each tick the probe reaps completed work, records earlier unprocessed arrivals as `late_tick`, and dispatches arrivals due now up to the configured slot bound. Due arrivals that lack a slot are recorded as `capacity` and are never retried. `drain()` waits for the outstanding requests and returns completed observations in plan order.

Each dispatched request produces an HTTP status or a `transport_error`. The measured service time uses a monotonic clock from request start to response headers or transport failure. The body is outside the probe contract. Only arrivals through the most recent tick can have results. The caller controls pacing and supplies the arrival plan. The implementation targets a local capacity test with a single controller and endpoint.

## Routed capacity acceptance (`qualify` + `RoutedProbe`)

`qualify(evidence)` calibrates loopback endpoints before real traffic. `evidence` maps an endpoint name to `(arrivals, results)` using the original plan and `Result` rows. It returns the `set` of names whose plan is non-empty, whose plan indices and planned ticks match the rows item by item, and where every index has exactly one HTTP 2xx result. Missing rows, duplicates, wrong timestamps, dropped samples (`capacity`/`late_tick`), `transport_error`, and non-2xx statuses all omit the name.

`RoutedProbe(endpoints, evidence, ordinary, protected, *, slots, timeout=2)` is a context manager. `endpoints` maps names to `(host, port, path)` with numeric loopback hosts (at most 24 endpoints). `ordinary` and `protected` are the plans due at tick 0 and tick 1; each entry is a non-empty ordered list of registered candidate names (at most 64 entries per plan). `slots` is the positive total concurrency bound; each endpoint additionally has exactly one slot. Invalid configuration/plans raise `ValueError`. Qualification is computed once at construction and frozen; the protected wave dispatches only qualified endpoints and reaches the maximum batch size achievable without ordinary occupation, preferring earlier plan indices on ties.

At the protected tick the scheduler assigns the canonical maximum matching, then cancels the minimum number of still-running ordinary requests needed to free endpoint/global slots. Cancellation force-shuts the client socket, joins the worker until its connection is closed, and only then reuses the endpoint; canceled rows are terminal `canceled` and a late server response never rewrites them or releases quota twice. Protected requests carry `X-Probe-Wave: 1` (ordinary carry `0`); sampling ends at response headers.

`tick(now)` accepts only strictly increasing non-negative `int`s. A wave whose due tick is skipped becomes one `late_tick` row per entry; a due entry that cannot be dispatched becomes `capacity`; neither is redelivered. `drain()` waits for dispatched requests and returns one 5-tuple per expired plan entry, ordered by `(wave, plan_index)`:

```python
(wave, index, actual_endpoint_or_None, outcome, http_status_or_None)
```

Outcomes are `http`, `transport_error`, `canceled`, `capacity`, and `late_tick`.

`test_routed.py` drives the exact three-endpoint acceptance scenarios with real servers (contended borrow/cancel on Y with X/Y protected sends and Z ordinary surviving; Y calibration 503 restricting protected to X with the second entry `capacity`; missing-row evidence exclusion; slot/tick/validation edge cases; IPv6 loopback; and connection refusal).

## Run locally

Python 3.9+ with the standard library. The demos and tests use real local HTTP servers with synthetic responses and synchronization events; they require no external service or fixed port.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B -m unittest -v test_routed
```

```text
planned=4 dispatched=2
tick=0 outcome=http status=200
tick=1 outcome=capacity status=None
tick=2 outcome=late_tick status=None
tick=3 outcome=http status=503
```
