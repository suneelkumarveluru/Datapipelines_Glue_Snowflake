import json
import unittest
from unittest.mock import MagicMock
from retail_pipeline.contracts import parse_manifest, quality_gate, verify_objects, run_prefix


def sample():
    return {'schema_version': 1, 'batch_id': 'b001', 'files': [{
        'entity': 'orders', 'key': 'bronze/batch_id=b001/orders/events.jsonl',
        'rows': 2, 'size': 20, 'etag': '"' + 'a'*32 + '"'}]}


def parse(doc):
    return parse_manifest(json.dumps(doc).encode(), 'b001')


class ContractTests(unittest.TestCase):
    def test_manifest(self):
        m = parse(sample())
        self.assertEqual(m.files[0].rows, 2)
        self.assertEqual(len(m.digest), 64)

    def test_manifest_rejects_duplicate_keys(self):
        doc = sample(); doc['files'] *= 2
        with self.assertRaises(ValueError): parse(doc)

    def test_manifest_rejects_cross_batch(self):
        doc = sample(); doc['files'][0]['key'] = 'bronze/batch_id=other/orders/events.jsonl'
        with self.assertRaises(ValueError): parse(doc)

    def test_manifest_rejects_unknown_entity_and_nonpositive_rows(self):
        for field, value in [('entity','unknown'), ('rows',0), ('rows',True), ('etag','invalid'), ('size',-1)]:
            with self.subTest(field=field, value=value):
                doc = sample(); doc['files'][0][field] = value
                with self.assertRaises(ValueError): parse(doc)

    def test_prefix(self):
        self.assertEqual(run_prefix('b001', 'a'*32), 'batch_id=b001/run_id='+'a'*32)
        with self.assertRaises(ValueError): run_prefix('../bad', 'a'*32)

    def test_head_checks(self):
        s3 = MagicMock(); m = parse(sample())
        s3.head_object.return_value = {'ETag': m.files[0].etag, 'ContentLength': 20}
        verify_objects(s3,'bucket',m)
        s3.head_object.return_value['ContentLength'] = 21
        with self.assertRaises(ValueError): verify_objects(s3,'bucket',m)

    def test_quality_count_and_threshold(self):
        quality_gate(4,4,1,.25)
        for params in [(4,3,0,.25),(4,4,2,.25),(4,4,4,.9),(4,4,0,1)]:
            with self.assertRaises(ValueError): quality_gate(*params)
