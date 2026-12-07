"""Packet-only tests for summarize.py's input validation."""
import json
import tempfile
import unittest
from pathlib import Path

from summarize import summarize


def packet(rounds=2, small_mib=2, large_mib=4, seed=7):
    """Build one complete metadata-plus-arms packet with zero measured reads."""
    meta = {'rounds': rounds, 'seed': seed, 'small_mib': small_mib, 'large_mib': large_mib,
            'samples': 10, 'rows': 8}
    rows = []
    for rnd in range(1, rounds + 1):
        trial_seed = seed + (rnd - 1) * 1021
        for pair in ('AA', 'AB'):
            arms = ('comparison', 'control') if (rnd + (pair == 'AB')) % 2 == 0 else ('control', 'comparison')
            for order, arm in enumerate(arms, 1):
                capacity = large_mib if (pair, arm) == ('AB', 'comparison') else small_mib
                rows.append({
                    'round': rnd, 'pair': pair, 'arm': arm, 'order': order,
                    'seed': trial_seed, 'capacity_mib': capacity, 'exit_code': 0,
                    'measured': {'seed': trial_seed, 'capacity_mib': capacity, 'samples': 10,
                                 'rows': 8, 'hit_probes': 9, 'miss_probes': 1, 'read_bytes': 0,
                                 'p50_ns': 100, 'p99_ns': 1000},
                    'open': {'sst_bytes': 64, 'sst_resident_bytes': 64, 'available_kib': 4096},
                    'warm': {'sst_bytes': 64, 'sst_resident_bytes': 64, 'segmented_bytes': 32,
                             'overflow_bytes': 0, 'available_kib': 4096},
                    'end': {'sst_bytes': 64, 'sst_resident_bytes': 64, 'rss_kib': 128,
                            'peak_kib': 256, 'available_kib': 4096},
                })
    return meta, rows


def first_arm(rows, pair, arm):
    return next(r for r in rows if r['pair'] == pair and r['arm'] == arm)


class SummarizeValidationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'packet.jsonl'

    def write(self, meta, rows):
        with self.path.open('w') as out:
            for value in [{'metadata': meta}, *rows]:
                out.write(json.dumps(value) + '\n')
        return self.path

    def assert_rejected(self, mutate):
        meta, rows = packet()
        mutate(meta, rows)
        with self.assertRaises(ValueError):
            summarize(self.write(meta, rows), 0, 4)

    def test_valid_zero_read_packet_is_accepted(self):
        meta, rows = packet()
        self.assertTrue(all(r['measured']['read_bytes'] == 0 for r in rows))
        result = summarize(self.write(meta, rows), 0, 4)
        self.assertEqual((result['rows'], result['small_mib'], result['large_mib']), (8, 2, 4))

    def test_wrong_order_and_invalid_gauges_rejected(self):
        def swap(meta, rows):
            a, b = first_arm(rows, 'AB', 'control'), first_arm(rows, 'AB', 'comparison')
            a['order'], b['order'] = b['order'], a['order']
        self.assert_rejected(swap)
        for phase, field in (('warm', 'segmented_bytes'), ('warm', 'overflow_bytes'),
                             ('warm', 'sst_resident_bytes'), ('end', 'rss_kib'),
                             ('end', 'peak_kib'), ('open', 'available_kib')):
            for value in (-1, 1.5, True):
                with self.subTest(phase=phase, field=field, value=value):
                    self.assert_rejected(lambda meta, rows: rows[0][phase].__setitem__(field, value))

    def test_equal_capacities_rejected(self):
        def mutate(meta, rows):
            # Keep every arm consistent with the metadata so only the ordering
            # invariant can reject the packet.
            meta['large_mib'] = meta['small_mib']
            for row in rows:
                row['capacity_mib'] = meta['small_mib']
                row['measured']['capacity_mib'] = meta['small_mib']
        self.assert_rejected(mutate)

    def test_reversed_capacities_rejected(self):
        def mutate(meta, rows):
            meta['small_mib'], meta['large_mib'] = meta['large_mib'], meta['small_mib']
            for row in rows:
                capacity = (meta['large_mib'] if (row['pair'], row['arm']) == ('AB', 'comparison')
                            else meta['small_mib'])
                row['capacity_mib'] = capacity
                row['measured']['capacity_mib'] = capacity
        self.assert_rejected(mutate)

    def test_zero_small_capacity_rejected(self):
        def mutate(meta, rows):
            meta['small_mib'] = 0
            for row in rows:
                if row['capacity_mib'] == 2:
                    row['capacity_mib'] = 0
                    row['measured']['capacity_mib'] = 0
        self.assert_rejected(mutate)

    def test_negative_capacity_rejected(self):
        def mutate(meta, rows):
            meta['large_mib'] = -4
            for row in rows:
                if row['capacity_mib'] == 4:
                    row['capacity_mib'] = -4
                    row['measured']['capacity_mib'] = -4
        self.assert_rejected(mutate)

    def test_boolean_capacity_is_not_an_integer(self):
        def mutate(meta, rows):
            meta['small_mib'] = True
            for row in rows:
                if row['capacity_mib'] == 2:
                    row['capacity_mib'] = True
                    row['measured']['capacity_mib'] = True
        self.assert_rejected(mutate)

    def test_boolean_latency_is_not_a_measurement(self):
        def mutate(meta, rows):
            rows[0]['measured']['p99_ns'] = True
        self.assert_rejected(mutate)

    def test_failed_arm_reports_the_unsuccessful_trial(self):
        def mutate(meta, rows):
            row = rows[0]
            row['exit_code'] = 1
            del row['measured']
            del row['warm']
            del row['end']
        meta, rows = packet()
        mutate(meta, rows)
        with self.assertRaisesRegex(ValueError, r"unsuccessful result for round 1 AA control"):
            summarize(self.write(meta, rows), 0, 4)

    def test_zero_reference_p99_rejected(self):
        def mutate(meta, rows):
            first_arm(rows, 'AB', 'control')['measured']['p99_ns'] = 0
        self.assert_rejected(mutate)

    def test_negative_candidate_p99_rejected(self):
        def mutate(meta, rows):
            first_arm(rows, 'AB', 'comparison')['measured']['p99_ns'] = -1
        self.assert_rejected(mutate)

    def test_lone_negative_read_count_rejected(self):
        def mutate(meta, rows):
            self.assertTrue(all(r['measured']['read_bytes'] == 0 for r in rows))
            rows[0]['measured']['read_bytes'] = -1
        self.assert_rejected(mutate)

    def test_nonpositive_p50_rejected(self):
        def mutate(meta, rows):
            rows[0]['measured']['p50_ns'] = 0
        self.assert_rejected(mutate)

    def test_negative_hit_probes_rejected(self):
        def mutate(meta, rows):
            rows[0]['measured']['hit_probes'] = -1
        self.assert_rejected(mutate)

    def test_negative_miss_probes_rejected(self):
        def mutate(meta, rows):
            rows[0]['measured']['miss_probes'] = -1
        self.assert_rejected(mutate)

    def test_zero_probe_total_rejected(self):
        def mutate(meta, rows):
            rows[0]['measured'].update(hit_probes=0, miss_probes=0)
        self.assert_rejected(mutate)

    def test_zero_warm_sst_bytes_rejected(self):
        def mutate(meta, rows):
            rows[0]['warm']['sst_bytes'] = 0
        self.assert_rejected(mutate)

    def test_zero_end_sst_bytes_rejected(self):
        def mutate(meta, rows):
            rows[0]['end']['sst_bytes'] = 0
        self.assert_rejected(mutate)


if __name__ == '__main__':
    unittest.main()
