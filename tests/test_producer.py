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

    @staticmethod
    def _spiked(rows):
        return [row["part_id"] for row in rows if row["quantity"] >= 8]

    def test_no_spikes_before_threshold(self):
        iterator = live_usage(spike_after=6, interval_seconds=0, rng=random.Random(1), spike_count=3)
        self.assertEqual(self._spiked(next(iterator) for _ in range(6)), [])

    def test_spikes_cover_every_part_once_before_repeating(self):
        for seed in range(10):
            iterator = live_usage(spike_after=0, interval_seconds=0, rng=random.Random(seed), spike_count=3)
            spiked = self._spiked(next(iterator) for _ in range(30))
            self.assertCountEqual(spiked, [part["part_id"] for part in PARTS], f"seed {seed}")

    def test_spike_order_changes_with_seed(self):
        orders = set()
        for seed in range(10):
            iterator = live_usage(spike_after=0, interval_seconds=0, rng=random.Random(seed), spike_count=3)
            orders.add(tuple(self._spiked(next(iterator) for _ in range(30))))
        self.assertGreater(len(orders), 1)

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
