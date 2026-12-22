import csv
from pathlib import Path
import unittest
from src.orchestration_model import apply_events, latest_per_order, summarize, validate_event

DATA = Path(__file__).resolve().parents[1] / 'data'

def load(name):
    with (DATA / name).open(newline='', encoding='utf-8') as handle:
        return list(csv.DictReader(handle))

class JobModelTests(unittest.TestCase):
    def setUp(self):
        self.day1 = load('orders_batch_2026_12_01.csv')
        self.day2 = load('orders_batch_2026_12_02.csv')

    def test_input_files_have_all_fields(self):
        for event in self.day1 + self.day2:
            self.assertEqual(validate_event(event)['order_id'], event['order_id'])

    def test_latest_event_wins_within_batch(self):
        events = latest_per_order(self.day1)
        self.assertEqual(events['O-102']['event_id'], 'E-005')

    def test_idempotent_replay(self):
        first = apply_events({}, self.day1)
        self.assertEqual(first, apply_events(first, self.day1))

    def test_newer_update_wins_over_stale_event(self):
        combined = apply_events(apply_events({}, self.day1), self.day2)
        self.assertEqual(combined['O-101']['order_amount'], '78.00')
        self.assertEqual(combined, apply_events(combined, self.day1))

    def test_cancellation_is_soft_delete(self):
        current = apply_events(apply_events({}, self.day1), self.day2)
        self.assertTrue(current['O-103']['is_deleted'])
        self.assertNotIn('O-103', [r['order_id'] for r in current.values() if not r['is_deleted']])

    def test_region_summaries(self):
        current = apply_events(apply_events({}, self.day1), self.day2)
        self.assertEqual(summarize(current), {
            'east': {'active_orders': 2, 'active_revenue': '103.00'},
            'west': {'active_orders': 2, 'active_revenue': '190.00'},
        })

    def test_bad_region_rejected(self):
        event = dict(self.day1[0], region='central')
        with self.assertRaises(ValueError):
            validate_event(event)

    def test_cross_region_key_conflict_rejected(self):
        current = apply_events({}, self.day1)
        event = dict(self.day2[0], order_id='O-101', region='west', event_id='E-900')
        with self.assertRaises(ValueError):
            apply_events(current, [event])

    def test_negative_amount_rejected(self):
        event = dict(self.day1[0], order_amount='-4')
        with self.assertRaises(ValueError):
            validate_event(event)

if __name__ == '__main__':
    unittest.main()
