import importlib.util
import json
from pathlib import Path
import unittest
from retail_pipeline.spark_transform import transform, deduplicate


@unittest.skipUnless(importlib.util.find_spec('pyspark'),'PySpark not installed')
class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').appName('retail-cdc-tests')
          .config('spark.sql.session.timeZone','UTC').config('spark.sql.ansi.enabled','false')
          .config('spark.sql.legacy.timeParserPolicy','CORRECTED').config('spark.sql.shuffle.partitions','2')
          .getOrCreate())

    @classmethod
    def tearDownClass(cls): cls.spark.stop()

    def sample(self, batch, entity):
        p = Path(__file__).resolve().parents[1] / 'sample_data' / batch / entity / 'events.jsonl'
        return self.spark.createDataFrame([(s, str(p)) for s in p.read_text().splitlines()], ['raw_json','source_key'])

    def test_all_entities_are_accepted_in_initial_batch(self):
        from retail_pipeline.contracts import ENTITIES
        for entity in ENTITIES:
            with self.subTest(entity=entity):
                rows = transform(self.sample('b001',entity),entity).filter("reason != ''").count()
                self.assertEqual(rows,0)

    def test_duplicate_and_invalid_item(self):
        annotated = transform(self.sample('b002','order_items'),'order_items')
        self.assertEqual(annotated.filter("reason != ''").count(),1)
        self.assertEqual(deduplicate(annotated.filter("reason = ''")).count(),2)
        self.assertIn('INVALID_QUANTITY',annotated.filter("reason != ''").first().reason)

    def test_customer_email_never_in_silver_payload(self):
        row = transform(self.sample('b001','customers'),'customers').first()
        payload = json.loads(row.payload_json)
        self.assertNotIn('email', payload)
        self.assertEqual(len(payload['email_sha256']),64)

    def test_delete_requires_key_only(self):
        row = transform(self.sample('b003','order_items'),'order_items').first()
        self.assertEqual(row.reason,'')
        self.assertEqual(row.business_key,'O2:1')
        self.assertEqual(json.loads(row.payload_json), {'order_id':'O2','line_id':'1'})

    def test_malformed_json(self):
        raw = self.spark.createDataFrame([('{broken','source')],['raw_json','source_key'])
        self.assertIn('INVALID_JSON',transform(raw,'orders').first().reason)
