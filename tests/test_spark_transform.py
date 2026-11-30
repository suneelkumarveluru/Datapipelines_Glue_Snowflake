import importlib.util
import json
from pathlib import Path
import unittest

from src.glue_orders_job import deduplicate, transform


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'install requirements-dev.txt for Spark tests')
class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').appName('orders-tests')
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.ansi.enabled', 'false')
                     .config('spark.sql.legacy.timeParserPolicy', 'CORRECTED')
                     .config('spark.sql.shuffle.partitions', '2').getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_sample_batch(self):
        path = Path('data/batch_date=2026-01-01/orders.jsonl')
        raw = self.spark.createDataFrame([(line, str(path)) for line in path.read_text().splitlines()],
                                         ['value', 'source_file'])
        result = transform(raw)
        self.assertEqual(result.filter("reason != ''").count(), 1)
        orders = {row.order_id: row for row in deduplicate(result.filter("reason = ''")).collect()}
        self.assertEqual(len(orders), 3)
        self.assertEqual(orders['O-100'].status, 'PAID')
        self.assertEqual(str(orders['O-101'].amount), '29.99')
        self.assertEqual(len(orders['O-100'].row_hash), 64)

    def test_malformed_and_impossible_date(self):
        invalid = {'order_id': 'O-1', 'customer_id': 'C-1', 'amount': '1.00',
                   'currency': 'USD', 'status': 'PAID', 'updated_at': '2026-02-30T00:00:00Z'}
        raw = self.spark.createDataFrame([('{bad', 'sample'), (json.dumps(invalid), 'sample')],
                                         ['value', 'source_file'])
        reasons = [r.reason for r in transform(raw).select('reason').collect()]
        self.assertIn('INVALID_JSON', reasons[0])
        self.assertIn('INVALID_TIMESTAMP', reasons[1])


if __name__ == '__main__':
    unittest.main()
