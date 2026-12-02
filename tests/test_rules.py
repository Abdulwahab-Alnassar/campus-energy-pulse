"""Focused tests of Python transformation rules."""

import unittest
from datetime import date

from energy.rules import classify, parse_line, timestamp, validate


class RulesTest(unittest.TestCase):
    def setUp(self):
        self.fields = {
            "event_id": "test", "meter_id": "M01", "interval_start": "2026-11-23T07:00:00Z",
            "received_at": "2026-11-23T07:20:00Z", "kwh": 0, "revision": 1,
        }
        self.meters = {"M01": "B01"}
        self.start, self.end = date(2026, 11, 23), date(2026, 11, 24)
        self.clock = "2026-11-23T08:00:00Z"

    def test_validation(self):
        for changes, expected in (
            ({}, None), ({"revision": None}, "missing_required:revision"),
            ({"kwh": -4}, "negative_kwh"), ({"kwh": float("nan")}, "invalid_kwh"),
            ({"kwh": False}, "invalid_kwh"), ({"meter_id": "?"}, "unknown_meter"),
            ({"interval_start": "2026-11-23T07:01:00Z"}, "unaligned_interval"),
            ({"interval_start": "2026-11-23T07:00:00"}, "invalid_timestamp"),
            ({"received_at": "2026-11-23T07:14:00Z"}, "invalid_receive_time"),
            ({"received_at": "2026-11-23T08:00:01Z"}, "invalid_receive_time"),
            ({"interval_start": "2026-11-22T07:00:00Z"}, "interval_outside_observation_days"),
            ({"revision": 0}, "invalid_revision"),
        ):
            with self.subTest(changes=changes):
                self.assertEqual(
                    validate({**self.fields, **changes}, self.meters, self.start, self.end, timestamp(self.clock)),
                    expected,
                )

    def test_immutable_revision(self):
        alternate_zone = {**self.fields, "event_id": "repeat-reading", "interval_start": "2026-11-23T10:00:00+03:00"}
        events = [self.fields, self.fields, alternate_zone, {**alternate_zone, "event_id": "conflict", "kwh": 4},
                  {**self.fields, "event_id": "invalid-revision-2", "revision": 2, "kwh": -1},
                  parse_line("invalid json")]
        plan = classify(
            [{"event": event, "source_line": line} for line, event in enumerate(events, 1)],
            [], set(), self.meters, self.start, self.end, {"batch_id": "sample", "available_at": self.clock},
        )
        self.assertEqual(plan["current_updates"][0]["kwh"], 0)
        self.assertEqual(plan["report"]["duplicates"], 2)
        self.assertEqual([row["reason"] for row in plan["quarantine"]], [
            "revision_conflict", "negative_kwh", "invalid_json_object",
        ])


if __name__ == "__main__":
    unittest.main()
