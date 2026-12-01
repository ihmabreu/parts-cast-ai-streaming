from datetime import datetime, timedelta, timezone
import json
import random
import unittest

from producer.producer import PARTS, apply_usage, historical_usage, live_usage
from producer.producer import SCHEMAS


class ProducerTests(unittest.TestCase):
    def test_historical_usage_has_expected_parts_and_event_time(self):
        now = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
        rows = list(historical_usage(10, now))
        self.assertEqual(len(rows), 10 * len(PARTS))
        self.assertEqual(rows[0]["event_time"], now - timedelta(minutes=11))
        self.assertEqual({row["part_id"] for row in rows}, {part["part_id"] for part in PARTS})
        self.assertTrue(all(row["quantity"] > 0 for row in rows))

    def test_spike_is_only_injected_for_brake_pad_after_threshold(self):
        iterator = live_usage(spike_after=1, interval_seconds=0, rng=random.Random(42))
        rows = [next(iterator) for _ in range(4)]
        brake_rows = [row for row in rows if row["part_id"] == "brake-pad-kit"]
        self.assertEqual(brake_rows[0]["quantity"], 2)
        self.assertGreater(brake_rows[1]["quantity"], 2)

    def test_spike_count_limits_spiked_events(self):
        iterator = live_usage(spike_after=0, interval_seconds=0, rng=random.Random(42), spike_count=2)
        brake_rows = [row for row in (next(iterator) for _ in range(12)) if row["part_id"] == "brake-pad-kit"]
        self.assertEqual([row["quantity"] > 2 for row in brake_rows], [True, True, False, False])

    def test_apply_usage_depletes_stock_without_going_negative(self):
        stock = {"brake-pad-kit": 5, "oil-filter": 3}
        self.assertEqual(apply_usage(stock, {"part_id": "brake-pad-kit", "quantity": 2}), 3)
        self.assertEqual(apply_usage(stock, {"part_id": "brake-pad-kit", "quantity": 10}), 0)
        self.assertEqual(stock, {"brake-pad-kit": 0, "oil-filter": 3})

    def test_avro_schemas_are_valid_json_records(self):
        for schema_path in SCHEMAS.glob("*.avsc"):
            schema = json.loads(schema_path.read_text(encoding="utf-8"))
            self.assertEqual(schema["type"], "record", schema_path.name)
            self.assertTrue(schema["fields"], schema_path.name)


if __name__ == "__main__":
    unittest.main()
