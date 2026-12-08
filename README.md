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

## Long-plan windowed campaign (`Campaign`)

`Campaign(host, port, plan_path, scratch, *, slots, path="/health", timeout=2)` is a context manager for the long-period, windowed-evidence scenario. `plan_path` is a regular file of 1–2,000,000 little-endian unsigned 64-bit ticks that must be non-decreasing; the whole plan is bound to the opened inode and validated at construction (malformed content raises `ValueError`). Atomically replacing the path later leaves the bound run on the original file, which is never written. `host` is a numeric loopback address and `slots` is an integer in 1..4. `scratch` is the caller's exclusive directory: the compact fixed-width result store (`24` bytes per index, at most 48 MiB at full scale) is the only temp file and is removed on exit.

The control thread drives `tick(now)` with the same strict-increasing non-negative integer and index/slot semantics as `Probe`: skipped due ticks are `late_tick`, due items without a free slot are `capacity`, neither is redelivered, and a free slot sends the unchanged GET (sampling to response headers) yielding `http` or `transport_error` with `service_ns` on sampled rows. `cut()` returns the number of indices expired by the last successful tick (including in-flight requests; 0 before the first tick). `drain()` waits for dispatched requests and returns `None`.

The archive thread calls `publish(cut, start, limit, sink)` with strict integer arguments satisfying `0 <= start <= cut <= cut()` and `1 <= limit <= 256` (invalid input raises `ValueError`). One page covers `[start, min(cut, start + limit))`; an empty page or a page with any non-terminal row returns `start` without calling `sink` and without waiting. A complete page calls `sink(cut, start, rows)` exactly once with a tuple of `Result` rows in index order; a successful callback returns the next page index, while a callback exception propagates unchanged and retrying the same arguments reproduces the identical page and pagination identity. The sink runs outside the state lock, so a paused or failing archive callback never blocks `tick`, `cut`, or `drain`; context exit waits for in-flight publish calls to finish and then tears down the pool and spill files. `test_campaign.py` mirrors the exact two-million-index one-slot acceptance (held first GET, jump to 302 with cut 1,999,999, last-four `late_tick`/`capacity` page, atomic plan replacement to `[999]`, 200 release, paused/failed old page, second GET at 303 returning 503, exactly two GETs) plus validation, paging, retry identity, concurrency and refusal tests; the full module also passes under `ulimit -v 65536`.

## Restart-tolerant failover (`FailoverProbe` + `attach`)

`FailoverProbe(host, port, run_id, arrivals, *, slots, path="/health", timeout=2)` is a context manager whose **supervisor process stays alive while its control process is restarted**. The supervisor owns the plan state and every HTTP worker; control processes ("drivers") connect over the string returned by the `address` property and the `attach(address)` client, so a driver may exit or be force-killed without cancelling an in-flight GET. `host` is a numeric loopback address, `run_id` is 1–32 ASCII letters/digits unique on the target, `arrivals` is 1–64 non-decreasing nonnegative integer ticks, and `slots` is an integer in 1..4; bad configuration raises `ValueError`.

`claim()` starts a new term, returns its integer, and revokes the previous term's control eligibility; only the current term may drive ticks, and more than eight claims raise `ValueError`. `tick(now)` processes every plan item due at `now` (a strictly increasing nonnegative int): skipped arrivals are `late_tick`, a due item with every slot occupied is `capacity`, and neither is redelivered. It returns the number of items due on that tick. Replaying the most recently accepted tick returns the same count without advancing the plan, even when that tick was accepted by an earlier term; backward ticks, stale terms and invalid arguments raise `ValueError` with no dispatch or advancement. Dispatch decisions for all due indices are fixed before `tick` returns; neither `claim` nor `tick` waits for outstanding HTTP work. Accepted-but-unfinished samples keep occupying their slots across terms.

Each real GET carries `X-Probe-Run` and `X-Probe-Index`, and one identity receives at most one GET. The cooperative target retains this run's sampling state and answers a HEAD on the same path with the same two headers (a HEAD never counts as load): `202` means received but unfinished, `200` plus `X-Probe-Status` returns that GET's final status, and `404` means it has not been received. Only after the local I/O has stopped does the worker add `X-Probe-Seal: 1`; a sealed `404` also seals the identity so a later GET for it is rejected, and the sample ends as `transport_error`. A normal GET status is equally terminal. Term changes never alter an already-decided terminal state.

`result(index)` raises `ValueError` for an out-of-range index, returns `None` before the index is due or while its sample is still running, and otherwise returns `(index, planned, outcome, status)`; non-HTTP outcomes carry `status=None`. `drain()` waits for dispatched samples to finish, returns `None`, and never advances the plan. `test_failover.py` covers the exact rolling-restart acceptance with real subprocesses (one slot, plan `[0,0,1,2,3]`: the first driver gets index 0 accepted and is killed while the response is held; the new term replays tick 0 returning 2, a stale-term tick is rejected, the jump records `capacity`/`late_tick`/`capacity`, the held sample keeps its 503 after `drain`, and the target's actual GET identity sequence is exactly `[0,4]`), plus a mid-processing disconnect that still occupies the slot, a sealed-404 `transport_error`, term/tick validation and the eight-claim bound.

## Body-level download acceptance (`RangeCanary`)

`RangeCanary(reference, candidate, size, etag, scratch, *, timeout=2)` is a context manager for verifying the **actual bytes** a download candidate delivers before it is deployed. `reference` and `candidate` are numeric-loopback `(host, port, path)` endpoints serving the same object (`size` is 1 byte..128 MiB, `etag` is the object's strong ETag); the reference object is guaranteed unchanged for the context's lifetime. `scratch` is the caller's exclusive empty directory and holds at most one reference body spool (logical length `size`, ≤128 MiB); every temporary file is removed on exit. Bodies are cut into 1 MiB blocks numbered from zero (the last block may be short); all reads are block-bounded so a 128 MiB audit stays at a ~6 MiB `tracemalloc` peak.

`audit()` sends exactly one plain GET to each source and sends both requests before reading either body (a cooperative pair may gate each transfer on the other's request/body). Both responses must be `200` with the exact ETag and `Content-Length == size`; the verified reference body is spooled and the raw bytes are compared block by block. It returns `(qualified_chunk_indices, first_difference_absolute_offset_or_None, candidate_complete)`: a candidate block is qualified only when it was fully received and byte-identical to the reference; the first-difference offset is reported only inside a fully received candidate block; a candidate without valid response headers yields `((), None, False)`; a short read keeps every earlier complete-and-matching block and reports `complete=False`. A reference short read or identity mismatch raises `OSError` and leaves the previous audit evidence in effect.

`deliver(start, stop, sink)` delivers chunk interval `[start, stop)` from the latest successful audit (integer bounds with `0 <= start <= stop <= chunk_count`; no audit or bad bounds raise `ValueError`) and returns the delivered byte count. Each maximal run of adjacent audit-qualified chunks is fetched from the candidate with one conditional range GET carrying `Range` and `If-Match` (the `206`, ETag, `Content-Range` and length are all checked); every non-qualified block is fetched from the reference with the same conditional range request. Every block is re-compared against the audit-time reference spool before the single in-order `sink(bytes)` call, so a non-rewindable sink receives each ready block while later candidate blocks are still in flight. A truncated, misread or content-mismatched candidate block is replaced from the reference (only the affected block; a response that stays aligned keeps serving its later good candidate blocks); each reference block is requested at most once and its replacement is verified (failure raises `OSError` with the delivered prefix retained). A sink exception propagates unchanged and triggers no further fetch.

`test_rangecanary.py` mirrors the exact 80 MiB acceptance with synchronized servers: the reference writes only after the candidate GET arrives and the candidate audit body waits for the reference to finish; the candidate corrupts chunk 1 offset 17 so `audit()` returns qualified `(0, 2, …, 79)` with offset `1048593` and `complete=True`; `deliver([0,5), …)` produces candidate ranges `[0,1)` and `[2,5)` (the `[2,5)` server releases chunks 3/4 only after the sink receives chunk 2, with chunk 3 corrupt), reference fallback ranges exactly chunks 1 and 3, and five correct in-order sink blocks. It also covers mid-chunk-2 audit truncation (`((0,1), None, False)`), invalid candidate headers, reference identity/short-read failure retaining the prior evidence, validation, sink-exception semantics, delivery truncation recovery, the tracemalloc/scratch budgets at 1/1 MiB/128 MiB, and the legacy `Probe` still ending sampling at headers when a 200 response with a declared body is held.

## Offline slot-audit reconciliation (`SlotAudit`)

`SlotAudit(plan_path, observations_path, scratch, *, slots)` is a context manager for the post-run cross-check between the controller's ledger and the target's receive/completion collectors. It reads two immutable files once at construction and performs the whole audit; afterwards `observed(index)` and `review(start, limit)` answer from compact random-access state without rescanning either input. `slots` is a strict integer in 1..4 (booleans rejected).

The plan file holds 1–2,000,000 little-endian `<IB>` records `(planned, reported)` in original order; the row number is the probe identity, `planned` is non-decreasing and equal ticks form one batch already advanced by the controller, and `reported` is 0/1. The observations file holds 0–6,000,000 little-endian `<IIBH>` records `(index, tick, kind, status)` in arbitrary order: `kind=0` is a receive with `status=0`, `kind=1` is a completion with status 100–599; every tick lies in 0..2,000,000.

Byte-identical observations are merged. A conflicting value for the same identity and event, an unknown identity, an identity seen with only one event class, a receive earlier than the plan, a completion not strictly later than the receive, or any malformed/out-of-range record rejects the entire audit with `ValueError`; every scratch temporary file is removed on that failure and on context exit. Identities without observations are legal and `observed(index)` returns `None`; otherwise it returns `(received_tick, completed_tick, status)`, independent of the controller's `reported`.

`review(start, limit)` returns at most `limit` tuples `(index, planned, reported, active, expected)` for `0 <= start <= plan_count` and `1 <= limit <= 256` (strict ints, booleans rejected). For a batch at tick `T`, `active` counts only samples from strictly earlier batches that were received by `T` (`recv <= T`) and complete after `T` (`comp > T`); observed samples count even when the controller reported them unsent, and never-received probes occupy no slot. Within the batch, in plan order, the first `max(0, slots - active)` probes get `expected=1` and the rest `0`. `reported=0, expected=1` is a missed send; `reported=1, expected=0` is a false send.

The merged per-identity ledger is one fixed-width scratch file (10 bytes/index, at most 20 MiB logical; the total logical length of temporary files in the caller's exclusive empty `scratch` stays far below the 128 MiB budget and is cleaned on exit/failure). Resident state is compact `array` tables plus bounded chunk buffers, so the full 2,000,000-plan / 6,000,000-observation audit (with reverse-order completions and an exact duplicate per identity) completes inside `ulimit -v 65536` (measured peak VmSize ≈ 47 MiB) and both queries start at any legal index via bounded `pread` pages. `test_slot_audit.py` mirrors the exact one-slot acceptance (plan `[0,1,2,2,3,4,4]`, reports `[1,0,1,0,0,0,1]`; observations 0 `(1,3,200)`, 3 `(2,4,200)`, 6 `(4,5,200)` shuffled with a duplicated completion: `observed(2) is None`, `observed(3) == (2,4,200)`, index 2 false-send, index 4 still waiting, index 5 missed and index 6 false-send; moving identity 0's receive to tick 2 flips index 1 to missed; a conflicting completion rejects the audit) plus multi-slot allocation, the validation/cleanup matrix and a deterministic brute-force randomized oracle.

## Run locally

Python 3.9+ with the standard library. The demos and tests use real local HTTP servers with synthetic responses and synchronization events; they require no external service or fixed port.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B -m unittest -v test_probe
.venv/bin/python -B -m unittest -v test_slot_audit
.venv/bin/python -B -m unittest -v test_routed
.venv/bin/python -B -m unittest -v test_campaign
.venv/bin/python -B -m unittest -v test_failover
.venv/bin/python -B -m unittest -v test_rangecanary
```

```text
planned=4 dispatched=2
tick=0 outcome=http status=200
tick=1 outcome=capacity status=None
tick=2 outcome=late_tick status=None
tick=3 outcome=http status=503
```
