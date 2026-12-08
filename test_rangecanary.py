"""Acceptance tests for ``RangeCanary``.

Mirrors the task's exact 80 MiB delivery acceptance with real synchronized
loopback servers.  The two sources share a :class:`Gates` bundle, matching the
task's synchronization (the reference writes after the candidate GET arrives;
the candidate audit body waits for the reference to finish):

* the candidate audit body has one corrupted byte at absolute offset
  1048593 (chunk index 1, offset 17);
* ``deliver([0, 5))`` uses candidate ranges ``[0,1)`` and ``[2,5)``; the
  ``[2,5)`` response releases chunks 3/4 only after the sink has received
  chunk 2, and chunk 3 is deliberately corrupt;
* the reference fallback reads cover exactly chunks 1 and 3.

Also covers audit truncation mid chunk 2, invalid candidate headers,
reference failure semantics, argument validation, the tracemalloc/scratch
budgets at every legal size, sink exception propagation, truncation recovery
inside a delivery run, and the original ``Probe`` ending sampling at headers
even when a 200 response with a declared body is held.
"""

import os
import shutil
import struct
import tempfile
import threading
import time
import tracemalloc
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from probe import Probe, RangeCanary, RANGE_CHUNK_SIZE

MI = 1 << 20
ACCEPT_SIZE = 80 * MI
ACCEPT_ETAG = '"range-canary-acceptance-etag"'
BAD_ABS_OFFSET = 1 * MI + 17  # 1048593: chunk 1 (zero-based), byte 17


def deterministic_block(chunk_index, length):
    """Fast deterministic content for one block, identical on both sources."""
    tag = struct.pack("<QQ", chunk_index & 0xFFFFFFFFFFFFFFFF, length)
    repeats = (length + len(tag) - 1) // len(tag)
    return (tag * repeats)[:length]


def reference_full(size):
    """A deterministic ``size``-byte object built from 1 MiB blocks."""
    block_count = (size + RANGE_CHUNK_SIZE - 1) // RANGE_CHUNK_SIZE
    return b"".join(
        deterministic_block(c, min(RANGE_CHUNK_SIZE, size - c * RANGE_CHUNK_SIZE))
        for c in range(block_count))


def parse_range(header):
    spec = header.split("=", 1)[1].strip()
    start_s, end_s = spec.split("-", 1)
    return int(start_s), int(end_s)


class Gates:
    """Synchronization shared by the reference and candidate sources."""

    def __init__(self):
        # Audit cross-synchronization.
        self.cand_get_arrived = threading.Event()
        self.ref_finished = threading.Event()
        # Delivery [2,5) sink-gating.
        self.gate_entered = threading.Event()
        self.release_chunks_34 = threading.Event()
        self.rest_written = threading.Event()
        self.chunk2_flushed_at = None
        self.rest_released_at = None
        self.gate_wait_returned = None

    def release_all(self):
        self.cand_get_arrived.set()
        self.ref_finished.set()
        self.gate_entered.set()
        self.release_chunks_34.set()
        self.rest_written.set()


class RequestLog:
    def __init__(self):
        self.lock = threading.Lock()
        self.records = []

    def add(self, role, method, path, range_header, if_match):
        with self.lock:
            self.records.append({
                "role": role, "method": method, "path": path,
                "range": range_header, "if_match": if_match,
                "t": time.monotonic(),
            })

    def for_role(self, role):
        with self.lock:
            return [dict(r) for r in self.records if r["role"] == role]


class ScriptedHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _send(self, status, headers):
        self.send_response(status)
        for key, value in headers:
            self.send_header(key, value)
        self.end_headers()

    def _write_blocks(self, data, start_offset=0, end_offset=None):
        """Write ``data[start_offset:end_offset]`` in 1 MiB pieces."""
        if end_offset is None:
            end_offset = len(data)
        pos = start_offset
        while pos < end_offset:
            piece = data[pos:min(pos + RANGE_CHUNK_SIZE, end_offset)]
            self.wfile.write(piece)
            pos += len(piece)
        self.wfile.flush()

    def do_GET(self):  # noqa: N802
        server = self.server  # type: ignore[attr-defined]
        server.request_log.add(
            server.role, "GET", self.path,
            self.headers.get("Range"), self.headers.get("If-Match"))
        if server.role == "reference":
            self._reference_get(server, self.headers.get("Range"))
        else:
            self._candidate_get(server, self.headers.get("Range"))

    def _reference_get(self, server, range_header):
        gates = server.gates
        if range_header is None:
            if server.gate_audit:
                # The reference only writes after the candidate audit GET has
                # reached the shared candidate source.
                if not gates.cand_get_arrived.wait(15):
                    raise AssertionError(
                        "candidate GET never arrived at reference gate")
            self._send(200, [
                ("ETag", server.etag),
                ("Content-Length", str(server.size)),
            ])
            self._write_blocks(server.reference_data)
            gates.ref_finished.set()
            return

        start, end = parse_range(range_header)
        self._send(206, [
            ("ETag", server.etag),
            ("Content-Range", f"bytes {start}-{end}/{server.size}"),
            ("Content-Length", str(end - start + 1)),
        ])
        self._write_blocks(server.reference_data, start, end + 1)

    def _candidate_get(self, server, range_header):
        gates = server.gates
        if range_header is None:
            gates.cand_get_arrived.set()
            if server.gate_audit:
                # The candidate withholds its audit body until the reference
                # has finished sending its own body.
                if not gates.ref_finished.wait(15):
                    raise AssertionError(
                        "reference never finished at candidate gate")
            self._send(200, [
                ("ETag", server.etag),
                ("Content-Length", str(server.size)),
            ])
            self._write_blocks(server.candidate_audit_data)
            return

        start, end = parse_range(range_header)
        self._send(206, [
            ("ETag", server.etag),
            ("Content-Range", f"bytes {start}-{end}/{server.size}"),
            ("Content-Length", str(end - start + 1)),
        ])

        if start == 0 and end == RANGE_CHUNK_SIZE - 1:
            # Delivery run [0, 1): chunk 0 is correct.
            self._write_blocks(server.reference_data, start, end + 1)
            return

        if start == 2 * RANGE_CHUNK_SIZE and end == 5 * RANGE_CHUNK_SIZE - 1:
            # Delivery run [2, 5): release chunks 3 and 4 only after the
            # sink has received chunk 2 (the test sets release_chunks_34).
            self.wfile.write(server.reference_data[
                2 * RANGE_CHUNK_SIZE:3 * RANGE_CHUNK_SIZE])
            self.wfile.flush()
            gates.chunk2_flushed_at = time.monotonic()
            gates.gate_entered.set()
            gates.gate_wait_returned = gates.release_chunks_34.wait(15)
            gates.rest_released_at = time.monotonic()
            # Chunk 3 is deliberately corrupted; chunk 4 stays correct.
            self.wfile.write(server.corrupt_chunk3)
            self.wfile.write(server.reference_data[
                4 * RANGE_CHUNK_SIZE:5 * RANGE_CHUNK_SIZE])
            self.wfile.flush()
            gates.rest_written.set()
            return

        # Generic conditional range: serve scripted or reference bytes.
        payload = server.candidate_range_data or server.reference_data
        self._write_blocks(payload, start, end + 1)


class ScriptedSource:
    def __init__(self, role, size, etag, *, reference_data=None,
                 candidate_audit_data=None, corrupt_chunk3=None,
                 candidate_range_data=None, handler_cls=ScriptedHandler,
                 gates=None, gate_audit=True):
        self.role = role
        self.size = size
        self.etag = etag
        self.request_log = RequestLog()
        self.gates = gates if gates is not None else Gates()
        self.reference_data = reference_data
        self.candidate_audit_data = candidate_audit_data
        self.corrupt_chunk3 = corrupt_chunk3
        self.candidate_range_data = candidate_range_data
        self.server = ThreadingHTTPServer(
            ("127.0.0.1", 0), handler_cls)
        for name, value in {
            "request_log": self.request_log,
            "role": role, "etag": etag, "size": size,
            "gates": self.gates, "gate_audit": gate_audit,
            "reference_data": reference_data,
            "candidate_audit_data": candidate_audit_data,
            "corrupt_chunk3": corrupt_chunk3,
            "candidate_range_data": candidate_range_data,
        }.items():
            setattr(self.server, name, value)
        self.thread = threading.Thread(
            target=self.server.serve_forever,
            kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()

    @property
    def address(self):
        return self.server.server_address

    def endpoint(self, path="/obj"):
        host, port = self.address[:2]
        return host, port, path

    def close(self):
        self.gates.release_all()
        self.server.shutdown()
        self.thread.join(5)
        self.server.server_close()


class TempScratch:
    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="range-canary-test-")
        self.scratch = os.path.join(self.root, "scratch")
        os.mkdir(self.scratch)

    def cleanup(self):
        shutil.rmtree(self.root, ignore_errors=True)


class AcceptanceFlowTests(unittest.TestCase):
    """The exact 80 MiB acceptance scenario from the task statement."""

    def setUp(self):
        self.temp = TempScratch()
        self.gates = Gates()
        self.reference_data = reference_full(ACCEPT_SIZE)
        candidate_audit = bytearray(self.reference_data)
        candidate_audit[BAD_ABS_OFFSET] ^= 0xFF
        self.candidate_audit_data = bytes(candidate_audit)
        corrupt_chunk3 = bytearray(self.reference_data[3 * MI:4 * MI])
        corrupt_chunk3[100] ^= 0xFF
        self.corrupt_chunk3 = bytes(corrupt_chunk3)
        self.sink_chunk2_at = None

        self.reference = ScriptedSource(
            "reference", ACCEPT_SIZE, ACCEPT_ETAG,
            reference_data=self.reference_data, gates=self.gates)
        self.candidate = ScriptedSource(
            "candidate", ACCEPT_SIZE, ACCEPT_ETAG,
            reference_data=self.reference_data,
            candidate_audit_data=self.candidate_audit_data,
            corrupt_chunk3=self.corrupt_chunk3, gates=self.gates)

    def tearDown(self):
        self.candidate.close()
        self.reference.close()
        self.temp.cleanup()

    def test_exact_acceptance_flow(self):
        sink_chunk2 = threading.Event()
        hold_sink = threading.Event()
        received = []
        sink_lock = threading.Lock()
        gates = self.gates

        def sink(block):
            with sink_lock:
                call_index = len(received)
                received.append(bytes(block))
            if call_index == 2:  # delivery [0,5): third block is chunk 2
                self.sink_chunk2_at = time.monotonic()
                sink_chunk2.set()
                # The test harness wires "sink received chunk 2" to release
                # the candidate's gated chunks 3/4.
                gates.release_chunks_34.set()
                # Hold the sink return so the test can prove the client has
                # not moved on to chunks 3/4 while chunk 2 is being delivered.
                self.assertTrue(hold_sink.wait(15))

        canary = RangeCanary(
            self.reference.endpoint(), self.candidate.endpoint(),
            ACCEPT_SIZE, ACCEPT_ETAG, self.temp.scratch, timeout=10)
        try:
            qualified, first_diff, complete = canary.audit()
            self.assertEqual(qualified, (0,) + tuple(range(2, 80)))
            self.assertEqual(first_diff, BAD_ABS_OFFSET)
            self.assertTrue(complete)

            outcome = {}

            def worker():
                try:
                    outcome["bytes"] = canary.deliver(0, 5, sink)
                except BaseException as exc:  # reported on the main thread
                    outcome["error"] = exc

            thread = threading.Thread(target=worker, daemon=True)
            thread.start()

            # The sink has received chunk 2 and is held before returning.
            self.assertTrue(sink_chunk2.wait(15), "sink never got chunk 2")
            time.sleep(0.25)
            with sink_lock:
                self.assertEqual(len(received), 3)

            # Release the held sink; delivery must finish.
            hold_sink.set()
            thread.join(30)
            self.assertFalse(thread.is_alive(), "deliver did not finish")
            if "error" in outcome:
                raise outcome["error"]
            self.assertEqual(outcome["bytes"], 5 * MI)
        finally:
            canary.close()

        # Five correct blocks in strict order.
        self.assertEqual(len(received), 5)
        self.assertEqual([len(b) for b in received], [MI] * 5)
        self.assertEqual(b"".join(received), self.reference_data[:5 * MI])

        # The candidate gate really waited for the sink's chunk-2 receipt and
        # only then released chunks 3/4.
        self.assertTrue(gates.gate_entered.is_set())
        self.assertTrue(gates.gate_wait_returned)
        self.assertIsNotNone(gates.rest_released_at)
        self.assertIsNotNone(self.sink_chunk2_at)
        self.assertLessEqual(
            self.sink_chunk2_at, gates.rest_released_at + 0.2)

        ref_requests = self.reference.request_log.for_role("reference")
        cand_requests = self.candidate.request_log.for_role("candidate")

        self.assertEqual(
            len([r for r in ref_requests if r["range"] is None]), 1)
        self.assertEqual(
            len([r for r in cand_requests if r["range"] is None]), 1)

        cand_ranges = [r["range"] for r in cand_requests if r["range"]]
        ref_ranges = [r["range"] for r in ref_requests if r["range"]]
        self.assertEqual(cand_ranges, [
            "bytes=0-1048575",
            "bytes=2097152-5242879",
        ])
        self.assertEqual(ref_ranges, [
            "bytes=1048576-2097151",
            "bytes=3145728-4194303",
        ])
        for record in cand_requests + ref_requests:
            if record["range"]:
                self.assertEqual(record["if_match"], ACCEPT_ETAG)

        # Scratch spool is removed on close.
        self.assertEqual(os.listdir(self.temp.scratch), [])


class TruncatedAuditTests(unittest.TestCase):
    def setUp(self):
        self.temp = TempScratch()
        self.gates = Gates()
        self.size = 4 * MI
        self.etag = '"trunc-etag"'
        self.ref_data = reference_full(self.size)
        self.reference = ScriptedSource(
            "reference", self.size, self.etag,
            reference_data=self.ref_data, gates=self.gates)

        class TruncatedCandidateHandler(ScriptedHandler):
            def _candidate_get(handler, server, range_header):  # type: ignore[override]
                if range_header is not None:
                    return super()._candidate_get(server, range_header)
                server.gates.cand_get_arrived.set()
                handler._send(200, [
                    ("ETag", server.etag),
                    ("Content-Length", str(server.size)),
                ])
                handler.wfile.write(server.reference_data[:2 * MI])
                handler.wfile.write(
                    server.reference_data[2 * MI:2 * MI + 300_000])
                handler.wfile.flush()
                handler.close_connection = True

        self.candidate = ScriptedSource(
            "candidate", self.size, self.etag,
            reference_data=self.ref_data, gates=self.gates,
            handler_cls=TruncatedCandidateHandler)

    def tearDown(self):
        self.candidate.close()
        self.reference.close()
        self.temp.cleanup()

    def test_truncation_mid_chunk2_keeps_only_complete_matching_blocks(self):
        with RangeCanary(
                self.reference.endpoint(), self.candidate.endpoint(),
                self.size, self.etag, self.temp.scratch, timeout=10) as canary:
            qualified, first_diff, complete = canary.audit()
        self.assertEqual(qualified, (0, 1))
        self.assertIsNone(first_diff)
        self.assertFalse(complete)
        self.assertEqual(os.listdir(self.temp.scratch), [])


class InvalidCandidateHeadersTests(unittest.TestCase):
    def setUp(self):
        self.temp = TempScratch()
        self.size = 3 * MI
        self.etag = '"bad-headers-etag"'
        self.ref_data = reference_full(self.size)
        # Ungated reference: the candidate below never participates in gates.
        self.reference = ScriptedSource(
            "reference", self.size, self.etag,
            reference_data=self.ref_data, gate_audit=False)

        class BrokenHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):  # noqa: N802
                self.send_response(500)
                self.send_header("Content-Length", "0")
                self.end_headers()

        self.candidate_server = ThreadingHTTPServer(
            ("127.0.0.1", 0), BrokenHandler)
        self.thread = threading.Thread(
            target=self.candidate_server.serve_forever,
            kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.candidate_server.shutdown()
        self.candidate_server.server_close()
        self.thread.join(5)
        self.reference.close()
        self.temp.cleanup()

    def test_no_valid_candidate_headers_empty_qualified_ref_delivery(self):
        with RangeCanary(
                self.reference.endpoint(),
                ("127.0.0.1", self.candidate_server.server_address[1], "/obj"),
                self.size, self.etag, self.temp.scratch, timeout=10) as canary:
            self.assertEqual(canary.audit(), ((), None, False))
            received = []
            delivered = canary.deliver(0, canary.chunk_count, received.append)
            self.assertEqual(delivered, self.size)
            self.assertEqual(b"".join(received), self.ref_data)

        ref_ranges = [r["range"] for r in
                       self.reference.request_log.for_role("reference")
                       if r["range"]]
        self.assertEqual(ref_ranges, [
            "bytes=0-1048575",
            "bytes=1048576-2097151",
            "bytes=2097152-3145727",
        ])


class FlakyReferenceHandler(ScriptedHandler):
    """Reference that can reject identity or truncate the audit body."""

    def _reference_get(self, server, range_header):  # type: ignore[override]
        if range_header is not None:
            return super()._reference_get(server, range_header)
        if server.mode["bad_etag"]:
            self._send(200, [
                ("ETag", '"wrong-etag"'),
                ("Content-Length", str(server.size)),
            ])
            self._write_blocks(server.reference_data)
            return
        if server.mode["short"]:
            self._send(200, [
                ("ETag", server.etag),
                ("Content-Length", str(server.size)),
            ])
            self.wfile.write(server.reference_data[:MI])
            self.wfile.flush()
            self.close_connection = True
            return
        super()._reference_get(server, range_header)


class ReferenceFailureTests(unittest.TestCase):
    def setUp(self):
        self.temp = TempScratch()
        self.gates = Gates()
        self.size = 2 * MI
        self.etag = '"ref-fail-etag"'
        self.good_data = reference_full(self.size)
        self.mode = {"bad_etag": False, "short": False}
        self.reference = ScriptedSource(
            "reference", self.size, self.etag,
            reference_data=self.good_data, gates=self.gates,
            handler_cls=FlakyReferenceHandler)
        self.reference.server.mode = self.mode
        self.candidate = ScriptedSource(
            "candidate", self.size, self.etag,
            reference_data=self.good_data,
            candidate_audit_data=self.good_data, gates=self.gates)

    def tearDown(self):
        self.candidate.close()
        self.reference.close()
        self.temp.cleanup()

    def test_reference_failure_raises_and_keeps_previous_evidence(self):
        canary = RangeCanary(
            self.reference.endpoint(), self.candidate.endpoint(),
            self.size, self.etag, self.temp.scratch, timeout=10)
        try:
            self.assertEqual(canary.audit(), ((0, 1), None, True))
            evidence = canary.audit_evidence

            self.mode["bad_etag"] = True
            with self.assertRaises(OSError):
                canary.audit()
            # The failed audit did not replace the working evidence.
            self.assertIs(canary.audit_evidence, evidence)
            received = []
            self.assertEqual(canary.deliver(0, 2, received.append), self.size)
            self.assertEqual(b"".join(received), self.good_data)

            self.mode["bad_etag"] = False
            self.mode["short"] = True
            with self.assertRaises(OSError):
                canary.audit()
            self.assertIs(canary.audit_evidence, evidence)
        finally:
            canary.close()
        self.assertEqual(os.listdir(self.temp.scratch), [])


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.temp = TempScratch()
        self.ep = ("127.0.0.1", 1, "/obj")

    def tearDown(self):
        self.temp.cleanup()

    def test_constructor_arguments(self):
        for bad_size in (0, -1, 128 * MI + 1, 1.5, "80", True, False):
            with self.assertRaises(ValueError):
                RangeCanary(self.ep, self.ep, bad_size, '"e"',
                            self.temp.scratch)
        with self.assertRaises(ValueError):
            RangeCanary(self.ep, self.ep, MI, "", self.temp.scratch)
        with self.assertRaises(ValueError):
            RangeCanary(self.ep, self.ep, MI, '"e"', self.temp.scratch,
                        timeout=0)
        with self.assertRaises(ValueError):
            RangeCanary(self.ep, self.ep, MI, '"e"', self.temp.scratch,
                        timeout=-1)
        with self.assertRaises(ValueError):
            RangeCanary(("not-an-ip", 1, "/"), self.ep, MI, '"e"',
                        self.temp.scratch)
        with self.assertRaises(ValueError):
            RangeCanary(("8.8.8.8", 1, "/"), self.ep, MI, '"e"',
                        self.temp.scratch)
        with self.assertRaises(ValueError):
            RangeCanary(self.ep, self.ep, MI, '"e"',
                        os.path.join(self.temp.root, "missing"))

    def test_deliver_requires_audit_and_valid_bounds(self):
        canary = RangeCanary(self.ep, self.ep, 3 * MI, '"e"',
                             self.temp.scratch)
        with self.assertRaises(ValueError):
            canary.deliver(0, 3, lambda b: None)
        for args in ((0, 4), (-1, 1), (1, 0), (0, "2"), ("0", 2),
                     (True, 2), (0, True), (0.0, 2)):
            with self.assertRaises(ValueError):
                canary.deliver(*args, sink=lambda b: None)
        canary.close()

    def test_empty_delivery_range_after_audit(self):
        gates = Gates()
        data = reference_full(MI)
        ref = ScriptedSource("reference", MI, '"e"',
                              reference_data=data, gates=gates)
        cand = ScriptedSource("candidate", MI, '"e"',
                              reference_data=data,
                              candidate_audit_data=data, gates=gates)
        try:
            with RangeCanary(ref.endpoint(), cand.endpoint(), MI, '"e"',
                             self.temp.scratch, timeout=10) as canary:
                canary.audit()
                calls = []
                self.assertEqual(canary.deliver(0, 0, calls.append), 0)
                self.assertEqual(calls, [])
            self.assertEqual(
                [r for r in ref.request_log.for_role("reference") if r["range"]],
                [])
            self.assertEqual(
                [r for r in cand.request_log.for_role("candidate") if r["range"]],
                [])
        finally:
            cand.close()
            ref.close()


class SinkAndRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = TempScratch()
        self.gates = Gates()
        self.size = 4 * MI
        self.etag = '"sink-etag"'
        self.data = reference_full(self.size)
        self.reference = ScriptedSource(
            "reference", self.size, self.etag,
            reference_data=self.data, gates=self.gates)
        self.candidate = ScriptedSource(
            "candidate", self.size, self.etag,
            reference_data=self.data, candidate_audit_data=self.data,
            gates=self.gates)

    def tearDown(self):
        self.candidate.close()
        self.reference.close()
        self.temp.cleanup()

    def test_sink_exception_propagates_and_fetches_nothing_extra(self):
        def bad_sink(block):
            raise RuntimeError("sink blew up")

        with RangeCanary(
                self.reference.endpoint(), self.candidate.endpoint(),
                self.size, self.etag, self.temp.scratch, timeout=10) as canary:
            canary.audit()
            with self.assertRaises(RuntimeError):
                canary.deliver(0, 3, bad_sink)

        # The sink fails on the first block of the single candidate run; no
        # reference block may be requested as a consequence.
        self.assertEqual(
            [r["range"] for r in
             self.reference.request_log.for_role("reference") if r["range"]],
            [])
        self.assertEqual(
            [r["range"] for r in
             self.candidate.request_log.for_role("candidate") if r["range"]],
            ["bytes=0-3145727"])

    def test_candidate_truncation_in_delivery_falls_back_per_block(self):
        class TruncRunHandler(ScriptedHandler):
            def _candidate_get(handler, server, range_header):  # type: ignore[override]
                if range_header != "bytes=0-4194303":
                    return super()._candidate_get(server, range_header)
                handler._send(206, [
                    ("ETag", server.etag),
                    ("Content-Range", "bytes 0-4194303/4194304"),
                    ("Content-Length", "4194304"),
                ])
                handler.wfile.write(server.reference_data[:MI])
                handler.wfile.write(server.reference_data[MI:MI + 12345])
                handler.wfile.flush()
                handler.close_connection = True

        self.candidate.close()
        self.candidate = ScriptedSource(
            "candidate", self.size, self.etag,
            reference_data=self.data, candidate_audit_data=self.data,
            gates=self.gates, handler_cls=TruncRunHandler)

        received = []
        with RangeCanary(
                self.reference.endpoint(), self.candidate.endpoint(),
                self.size, self.etag, self.temp.scratch, timeout=10) as canary:
            canary.audit()  # plain audit GET takes the full good path
            delivered = canary.deliver(0, 4, received.append)

        self.assertEqual(delivered, self.size)
        self.assertEqual([len(b) for b in received], [MI] * 4)
        self.assertEqual(b"".join(received), self.data)
        self.assertEqual(
            [r["range"] for r in
             self.reference.request_log.for_role("reference") if r["range"]],
            [
                "bytes=1048576-2097151",
                "bytes=2097152-3145727",
                "bytes=3145728-4194303",
            ])


class MemoryAndScratchTests(unittest.TestCase):
    def run_size(self, size):
        temp = TempScratch()
        gates = Gates()
        source_data = reference_full(size)
        reference = ScriptedSource(
            "reference", size, '"mem-etag"',
            reference_data=source_data, gates=gates)
        candidate = ScriptedSource(
            "candidate", size, '"mem-etag"',
            reference_data=source_data, candidate_audit_data=source_data,
            gates=gates)
        sink_path = os.path.join(temp.root, "sink.bin")
        canary = None
        try:
            canary = RangeCanary(
                reference.endpoint(), candidate.endpoint(),
                size, '"mem-etag"', temp.scratch, timeout=10)
            tracemalloc.start(25)
            try:
                canary.audit()
                _cur, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            self.assertLessEqual(
                peak, 16 * MI,
                f"audit tracemalloc peak {peak / MI:.2f} MiB > 16 MiB "
                f"at size {size}")

            files = [os.path.join(temp.scratch, name)
                     for name in os.listdir(temp.scratch)]
            logical = sum(os.path.getsize(path) for path in files)
            self.assertEqual(len(files), 1)
            self.assertEqual(logical, size)
            self.assertLessEqual(logical, 256 * MI)

            sink_fd = os.open(
                sink_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                def sink(block):
                    view = memoryview(block)
                    while view:
                        written = os.write(sink_fd, view)
                        if written <= 0:
                            raise OSError("short sink write")
                        view = view[written:]

                count = min(4, canary.chunk_count)
                tracemalloc.start(25)
                try:
                    delivered = canary.deliver(0, count, sink)
                    _cur, peak_deliver = tracemalloc.get_traced_memory()
                finally:
                    tracemalloc.stop()
                self.assertLessEqual(
                    peak_deliver, 16 * MI,
                    f"deliver tracemalloc peak {peak_deliver / MI:.2f} MiB")
                self.assertEqual(delivered, min(4 * MI, size))
            finally:
                os.close(sink_fd)
            with open(sink_path, "rb") as f:
                self.assertEqual(f.read(), source_data[:min(4 * MI, size)])

            canary.close()
            self.assertEqual(os.listdir(temp.scratch), [])
        finally:
            if canary is not None:
                canary.close()
            candidate.close()
            reference.close()
            temp.cleanup()

    def test_size_one_byte(self):
        self.run_size(1)

    def test_size_one_mib(self):
        self.run_size(MI)

    def test_size_128_mib(self):
        self.run_size(128 * MI)


class LegacyProbeHeldHeadersTests(unittest.TestCase):
    """The original Probe must still finish sampling when only 200 headers
    arrive and the (declared, large) body is withheld."""

    def test_probe_ends_at_headers_for_held_body(self):
        entered = threading.Event()
        release = threading.Event()

        class HeldHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_GET(self):  # noqa: N802
                entered.set()
                self.send_response(200)
                self.send_header("ETag", '"held"')
                self.send_header("Content-Length", str(80 * MI))
                self.end_headers()
                release.wait(15)

        server = ThreadingHTTPServer(("127.0.0.1", 0), HeldHandler)
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.01},
            daemon=True)
        thread.start()
        try:
            with Probe("127.0.0.1", server.server_address[1], [0],
                       slots=1, path="/obj", timeout=5) as probe:
                probe.tick(0)
                self.assertTrue(entered.wait(10))
                results = probe.drain()
            self.assertEqual(len(results), 1)
            self.assertEqual(results[0].outcome, "http")
            self.assertEqual(results[0].status, 200)
            self.assertIsNotNone(results[0].service_ns)
        finally:
            release.set()
            server.shutdown()
            thread.join(5)
            server.server_close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
