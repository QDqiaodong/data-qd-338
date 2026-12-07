# Open-loop HTTP probe

`Probe` lets a test controller drive a fixed arrival plan against a numeric loopback HTTP endpoint. The controller supplies monotonically increasing integer ticks. On each tick the probe reaps completed work, records earlier unprocessed arrivals as `late_tick`, and dispatches arrivals due now up to the configured slot bound. Due arrivals that lack a slot are recorded as `capacity` and are never retried. `drain()` waits for the outstanding requests and returns completed observations in plan order.

Each dispatched request produces an HTTP status or a `transport_error`. The measured service time uses a monotonic clock from request start to response headers or transport failure. The body is outside the probe contract. Only arrivals through the most recent tick can have results. The caller controls pacing and supplies the arrival plan. The implementation targets a local capacity test with a single controller and endpoint.

## Run locally

Python 3.9+ with the standard library. The demo uses a real local HTTP server, synthetic responses, and a synchronization event to hold the first response. It requires no external service or fixed port.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
planned=4 dispatched=2
tick=0 outcome=http status=200
tick=1 outcome=capacity status=None
tick=2 outcome=late_tick status=None
tick=3 outcome=http status=503
```
