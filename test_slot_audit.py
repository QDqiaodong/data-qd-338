"""Tests for the offline :class:`SlotAudit` ledger reconciliation.

Covers the exact one-slot acceptance scenario from the task statement
(including shuffled records, a duplicated completion, the receive-tick
amendment that flips index 1 to a missed send, and a conflicting completion
that rejects the whole audit), the validation/cleanup matrix, a hand-computed
multi-slot allocation case and a deterministic brute-force randomized oracle.

The true two-million-plan / six-million-observation acceptance is exercised
out of tree under ``ulimit -v 65536``; the randomized cases here stay small so
the module suite remains quick.
"""

import os
import random
import shutil
import struct
import tempfile
import unittest

from probe import SlotAudit

PLAN_RECORD = struct.Struct("<IB")
OBS_RECORD = struct.Struct("<IIBH")


class TempRun:
    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="slot-audit-test-")
        self.plan = os.path.join(self.root, "plan.bin")
        self.observations = os.path.join(self.root, "observations.bin")
        self.scratch = os.path.join(self.root, "scratch")
        os.mkdir(self.scratch)

    def cleanup(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def write_plan(self, ticks, reported):
        with open(self.plan, "wb") as f:
            for tick, report in zip(ticks, reported):
                f.write(PLAN_RECORD.pack(tick, report))

    def write_observations(self, rows):
        with open(self.observations, "wb") as f:
            for index, tick, kind, status in rows:
                f.write(OBS_RECORD.pack(index, tick, kind, status))

    def scratch_files(self):
        return sorted(os.listdir(self.scratch))


def acceptance_observations(receive0_tick=1, *, conflict=None):
    """Shuffled acceptance rows with one exact duplicate completion."""
    events = {
        0: (receive0_tick, 3, 200),
        3: (2, 4, 200),
        6: (4, 5, 200),
    }
    rows = []
    for index, (recv, comp, status) in events.items():
        rows.append((index, recv, 0, 0))
        rows.append((index, comp, 1, status))
    rows.reverse()  # deterministic shuffle (completions first for idx 0)
    rows.append((0, 3, 1, 200))  # exact duplicate of identity 0's completion
    if conflict is not None:
        rows.append(conflict)
    return rows


class AcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.run = TempRun()
        self.ticks = [0, 1, 2, 2, 3, 4, 4]
        self.reported = [1, 0, 1, 0, 0, 0, 1]
        self.run.write_plan(self.ticks, self.reported)
        self.run.write_observations(acceptance_observations())

    def tearDown(self):
        self.run.cleanup()

    def test_exact_acceptance_ledger_and_judgments(self):
        with SlotAudit(self.run.plan, self.run.observations,
                       self.run.scratch, slots=1) as audit:
            self.assertIsNone(audit.observed(2))
            self.assertEqual(audit.observed(3), (2, 4, 200))
            self.assertEqual(audit.observed(0), (1, 3, 200))
            self.assertEqual(audit.observed(6), (4, 5, 200))

            self.assertEqual(audit.review(0, 256), (
                (0, 0, 1, 0, 1),   # reported sent, expected slot -> ok
                (1, 1, 0, 1, 0),   # one earlier sample active -> waits
                (2, 2, 1, 1, 0),   # reported=1 but no slot -> false send
                (3, 2, 0, 1, 0),
                (4, 3, 0, 1, 0),   # still waiting for a slot
                (5, 4, 0, 0, 1),   # reported=0 but slot free -> missed
                (6, 4, 1, 0, 0),   # later plan entry loses the slot -> false send
            ))

            # Arbitrary-start pages are identical slices of the full page.
            full = audit.review(0, 256)
            self.assertEqual(audit.review(2, 3), full[2:5])
            self.assertEqual(audit.review(6, 1), full[6:7])
            self.assertEqual(audit.review(7, 4), ())
            # The scratch ledger exists while the context is open and is the
            # only temporary file.
            self.assertEqual(len(self.run.scratch_files()), 1)
            self.assertTrue(
                self.run.scratch_files()[0].startswith("slot-audit-ledger-"))

        self.assertEqual(self.run.scratch_files(), [])

    def test_receive_amendment_flips_index_one_to_missed(self):
        self.run.write_observations(
            acceptance_observations(receive0_tick=2))
        with SlotAudit(self.run.plan, self.run.observations,
                       self.run.scratch, slots=1) as audit:
            rows = {row[0]: row for row in audit.review(0, 256)}
            self.assertEqual(audit.observed(0), (2, 3, 200))
            # idx 0 is no longer active at batch tick 1, so idx 1 wins the
            # single slot despite reported=0: a missed send.
            self.assertEqual(rows[1], (1, 1, 0, 0, 1))
            self.assertEqual(rows[2], (2, 2, 1, 1, 0))
            self.assertEqual(rows[4], (4, 3, 0, 1, 0))
            self.assertEqual(rows[5], (5, 4, 0, 0, 1))
            self.assertEqual(rows[6], (6, 4, 1, 0, 0))
        self.assertEqual(self.run.scratch_files(), [])

    def test_conflicting_completion_rejects_and_cleans(self):
        self.run.write_observations(
            acceptance_observations(
                conflict=(0, 99, 1, 200)))  # same identity/event, other tick
        with self.assertRaises(ValueError):
            SlotAudit(self.run.plan, self.run.observations,
                      self.run.scratch, slots=1)
        self.assertEqual(self.run.scratch_files(), [])

    def test_conflicting_status_rejects_and_cleans(self):
        self.run.write_observations(
            acceptance_observations(conflict=(3, 4, 1, 500)))
        with self.assertRaises(ValueError):
            SlotAudit(self.run.plan, self.run.observations,
                      self.run.scratch, slots=1)
        self.assertEqual(self.run.scratch_files(), [])

    def test_failed_context_construction_leaves_no_temp_files(self):
        # Malformed observations (truncated record) must reject and clean.
        with open(self.run.observations, "wb") as f:
            f.write(OBS_RECORD.pack(0, 0, 0, 0)[:7])
        with self.assertRaises(ValueError):
            with SlotAudit(self.run.plan, self.run.observations,
                           self.run.scratch, slots=1):
                pass
        self.assertEqual(self.run.scratch_files(), [])


class MultiSlotAllocationTests(unittest.TestCase):
    def setUp(self):
        self.run = TempRun()
        # Batches: T=0 -> indices 0,1; T=1 -> 2,3; T=2 -> 4.
        self.run.write_plan([0, 0, 1, 1, 2], [1, 0, 1, 1, 0])
        rows = [
            (0, 0, 0, 0), (0, 5, 1, 200),   # long-lived earlier sample
            (2, 1, 0, 0), (2, 2, 1, 200),   # completes exactly at T=2
            (3, 1, 0, 0), (3, 10, 1, 201),  # still running at T=2
            (4, 2, 0, 0), (4, 3, 1, 200),
        ]
        self.run.write_observations(rows)

    def tearDown(self):
        self.run.cleanup()

    def _rows(self, slots):
        with SlotAudit(self.run.plan, self.run.observations,
                       self.run.scratch, slots=slots) as audit:
            return audit.review(0, 256)

    def test_one_slot(self):
        self.assertEqual(self._rows(1), (
            (0, 0, 1, 0, 1),
            (1, 0, 0, 0, 0),
            (2, 1, 1, 1, 0),
            (3, 1, 1, 1, 0),
            (4, 2, 0, 2, 0),
        ))

    def test_two_slots(self):
        self.assertEqual(self._rows(2), (
            (0, 0, 1, 0, 1),
            (1, 0, 0, 0, 1),
            (2, 1, 1, 1, 1),
            (3, 1, 1, 1, 0),
            (4, 2, 0, 2, 0),
        ))

    def test_four_slots(self):
        self.assertEqual(self._rows(4), (
            (0, 0, 1, 0, 1),
            (1, 0, 0, 0, 1),
            (2, 1, 1, 1, 1),
            (3, 1, 1, 1, 1),
            (4, 2, 0, 2, 1),
        ))

    def test_observed_independent_of_reported(self):
        # Index 1 was never observed and reported 0; index 2 is observed even
        # though... here reported=1.  Add a reported=0 observed identity via
        # the same file: index 4 is reported 0 and observed.
        with SlotAudit(self.run.plan, self.run.observations,
                       self.run.scratch, slots=1) as audit:
            self.assertIsNone(audit.observed(1))
            self.assertEqual(audit.observed(4), (2, 3, 200))


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.run = TempRun()
        self.run.write_plan([0, 1, 2], [1, 0, 1])
        self.run.write_observations([])

    def tearDown(self):
        self.run.cleanup()

    def test_slots_must_be_strict_int_1_to_4(self):
        for bad in (0, 5, -1, 1.0, 2.0, True, False, "1", None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                SlotAudit(self.run.plan, self.run.observations,
                          self.run.scratch, slots=bad)
        # A successful audit still leaves the scratch dir clean after exit.
        with SlotAudit(self.run.plan, self.run.observations,
                       self.run.scratch, slots=4) as audit:
            self.assertEqual(audit.review(0, 1), ((0, 0, 1, 0, 1),))
        self.assertEqual(self.run.scratch_files(), [])

    def test_observed_argument_validation(self):
        with SlotAudit(self.run.plan, self.run.observations,
                       self.run.scratch, slots=1) as audit:
            for bad in (True, False, -1, 3, 1.0, "0", None):
                with self.assertRaises(ValueError, msg=repr(bad)):
                    audit.observed(bad)
            self.assertIsNone(audit.observed(0))

    def test_review_argument_validation(self):
        with SlotAudit(self.run.plan, self.run.observations,
                       self.run.scratch, slots=1) as audit:
            bad_calls = [
                (-1, 1), (4, 1), (True, 1), (False, 1), (0, 0), (0, 257),
                (0, 1.0), (0, True), ("0", 1), (0, "2"), (0, None),
                (1.0, 1),
            ]
            for start, limit in bad_calls:
                with self.assertRaises(ValueError,
                                       msg=f"start={start!r} limit={limit!r}"):
                    audit.review(start, limit)
            self.assertEqual(audit.review(3, 256), ())
            self.assertEqual(len(audit.review(0, 256)), 3)
            self.assertEqual(len(audit.review(0, 1)), 1)

    def test_missing_scratch_and_inputs(self):
        with self.assertRaises(ValueError):
            SlotAudit(self.run.plan, self.run.observations,
                      os.path.join(self.run.root, "no-scratch"), slots=1)
        with self.assertRaises(ValueError):
            SlotAudit(os.path.join(self.run.root, "missing-plan"),
                      self.run.observations, self.run.scratch, slots=1)
        with self.assertRaises(ValueError):
            SlotAudit(self.run.plan, os.path.join(self.run.root, "missing-obs"),
                      self.run.scratch, slots=1)
        self.assertEqual(self.run.scratch_files(), [])

    def test_input_format_and_value_rejections(self):
        # Each case: name -> (plan_rows|None, plan_bytes|None,
        #                    obs_rows|None, obs_bytes|None).
        # ``None`` for a payload means "use the default valid file"; an empty
        # list means an empty file.
        default_plan = ([(0, 1), (1, 0)], None)
        # A payload of ``("sparse", length)`` creates a sparse file (no large
        # in-memory buffer), keeping the module runnable under the 64 MiB
        # address-space limit.
        cases = [
            ("empty plan", [], None, [], None),
            ("truncated plan", None, PLAN_RECORD.pack(0, 1)[:3], [], None),
            ("plan length not record multiple", None, b"\x00" * 6, [], None),
            ("plan over cap", None, ("sparse", 5 * (2_000_001)), [], None),
            ("decreasing plan", [(5, 1), (4, 1)], None, [], None),
            ("plan tick too large", [(2_000_001, 1)], None, [], None),
            ("reported illegal", [(0, 2)], None, [], None),
            ("reported 255", [(0, 255)], None, [], None),
            ("truncated observations", default_plan[0], None,
             None, OBS_RECORD.pack(0, 0, 0, 0)[:7]),
            ("observation length not record multiple", default_plan[0], None,
             None, b"\x00" * 12),
            ("observations over cap", default_plan[0], None,
             None, ("sparse", 11 * (6_000_001))),
            ("unknown identity", default_plan[0], None,
             [(2, 0, 0, 0), (2, 9, 1, 200)], None),
            ("observation tick too large", default_plan[0], None,
             [(0, 2_000_001, 0, 0), (0, 2_000_002, 1, 200)], None),
            ("bad kind", default_plan[0], None, [(0, 0, 2, 0)], None),
            ("receive status nonzero", default_plan[0], None,
             [(0, 0, 0, 200), (0, 5, 1, 200)], None),
            ("completion status low", default_plan[0], None,
             [(0, 0, 0, 0), (0, 5, 1, 99)], None),
            ("completion status high", default_plan[0], None,
             [(0, 0, 0, 0), (0, 5, 1, 600)], None),
            ("receive before plan", [(10, 1)], None,
             [(0, 9, 0, 0), (0, 12, 1, 200)], None),
            ("completion equals receive", [(0, 1)], None,
             [(0, 3, 0, 0), (0, 3, 1, 200)], None),
            ("completion before receive", [(0, 1)], None,
             [(0, 5, 0, 0), (0, 2, 1, 200)], None),
            ("only receive", default_plan[0], None, [(0, 0, 0, 0)], None),
            ("only completion", default_plan[0], None, [(0, 5, 1, 200)], None),
            ("conflicting receive", default_plan[0], None,
             [(0, 0, 0, 0), (0, 1, 0, 0), (0, 5, 1, 200)], None),
            ("conflicting completion tick", default_plan[0], None,
             [(0, 0, 0, 0), (0, 5, 1, 200), (0, 6, 1, 200)], None),
            ("conflicting completion status", default_plan[0], None,
             [(0, 0, 0, 0), (0, 5, 1, 200), (0, 5, 1, 500)], None),
        ]
        for name, plan_rows, plan_payload, obs_rows, obs_payload in cases:
            run = TempRun()
            try:
                if isinstance(plan_payload, tuple) and plan_payload[0] == "sparse":
                    with open(run.plan, "wb") as f:
                        f.truncate(plan_payload[1])
                elif plan_payload is not None:
                    with open(run.plan, "wb") as f:
                        f.write(plan_payload)
                elif plan_rows is not None:
                    run.write_plan(
                        [row[0] for row in plan_rows],
                        [row[1] for row in plan_rows])
                else:
                    run.write_plan(*default_plan)

                if isinstance(obs_payload, tuple) and obs_payload[0] == "sparse":
                    with open(run.observations, "wb") as f:
                        f.truncate(obs_payload[1])
                elif obs_payload is not None:
                    with open(run.observations, "wb") as f:
                        f.write(obs_payload)
                elif obs_rows is not None:
                    run.write_observations(obs_rows)
                else:
                    run.write_observations([])

                with self.assertRaises(ValueError, msg=name):
                    SlotAudit(run.plan, run.observations, run.scratch, slots=1)
                self.assertEqual(run.scratch_files(), [], msg=name)
            finally:
                run.cleanup()


class RandomizedOracleTests(unittest.TestCase):
    def test_many_random_plans_match_brute_force(self):
        rng = random.Random(20261208)
        for trial in range(120):
            run = TempRun()
            try:
                n = rng.randint(1, 80)
                plan, tick = [], 0
                for _ in range(n):
                    tick += rng.choice([0, 0, 1, 1, 2])
                    plan.append(min(tick, 40))
                reported = [rng.randint(0, 1) for _ in range(n)]
                obs_by_index = {}
                rows = []
                for i in range(n):
                    if rng.random() < 0.75:
                        recv = plan[i] + rng.randint(0, 4)
                        comp = min(2_000_000, recv + rng.randint(1, 6))
                        status = rng.choice([100, 200, 204, 404, 599])
                        obs_by_index[i] = (recv, comp, status)
                        rows.append((i, recv, 0, 0))
                        rows.append((i, comp, 1, status))
                        if rng.random() < 0.5:
                            if rng.random() < 0.5:
                                rows.append((i, recv, 0, 0))
                            else:
                                rows.append((i, comp, 1, status))
                rng.shuffle(rows)
                run.write_plan(plan, reported)
                run.write_observations(rows)
                slots = rng.randint(1, 4)

                # Independent brute-force oracle.
                batches = []
                for i, t in enumerate(plan):
                    if not batches or batches[-1][0] != t:
                        batches.append((t, []))
                    batches[-1][1].append(i)
                want = []
                for batch_id, (t, indices) in enumerate(batches):
                    active = 0
                    for earlier in range(batch_id):
                        for i in batches[earlier][1]:
                            obs = obs_by_index.get(i)
                            if obs is not None and obs[0] <= t < obs[1]:
                                active += 1
                    quota = max(0, slots - active)
                    for pos, i in enumerate(indices):
                        want.append(
                            (i, plan[i], reported[i], active,
                             1 if pos < quota else 0))
                want = tuple(want)

                with SlotAudit(run.plan, run.observations, run.scratch,
                               slots=slots) as audit:
                    self.assertEqual(audit.review(0, 256), want,
                                     msg=f"trial {trial} slots={slots}")
                    for i, expected_obs in obs_by_index.items():
                        self.assertEqual(audit.observed(i), expected_obs,
                                         msg=f"trial {trial} index {i}")
                    start = rng.randint(0, n)
                    limit = rng.randint(1, 256)
                    self.assertEqual(audit.review(start, limit),
                                     want[start:start + limit],
                                     msg=f"trial {trial} page {start},{limit}")
                self.assertEqual(run.scratch_files(), [])
            finally:
                run.cleanup()


if __name__ == "__main__":
    unittest.main(verbosity=2)
