import unittest
from unittest.mock import MagicMock
from retail_pipeline.contracts import Manifest
from retail_pipeline.warehouse import load_events

MANIFEST = Manifest('b001', (), 'b'*64)
METRICS = {'orders': {'expected': 3,'raw': 3,'rejected': 1,'staged': 2}}


def mock_connection(orphans=0, prior_changed=0, stage_count=2):
    conn = MagicMock(); cur = conn.cursor.return_value
    cur.fetchall.return_value = [('orders', stage_count, stage_count)]
    cur.fetchone.side_effect = [(prior_changed,), (orphans,)]
    cur.rowcount = 2
    return conn, cur


class WarehouseTests(unittest.TestCase):
    def test_atomic_publish(self):
        conn, cur = mock_connection()
        result = load_events(conn, MANIFEST, 'a'*32, METRICS)
        self.assertEqual(result, {'inserted': 2, 'orphans': 0})
        statements = [x.args[0].strip() for x in cur.execute.call_args_list]
        self.assertEqual(statements[-1], 'COMMIT')
        self.assertTrue(any(s.startswith('MERGE INTO CDC_EVENTS') for s in statements))
        self.assertTrue(any(s.startswith('INSERT INTO RETAIL_ENTITY_METRICS') for s in statements))

    def test_orphans_rollback(self):
        conn, cur = mock_connection(orphans=1)
        with self.assertRaises(RuntimeError): load_events(conn, MANIFEST, 'a'*32, METRICS)
        cur.execute.assert_called_with('ROLLBACK')

    def test_count_mismatch_prevents_begin(self):
        conn, cur = mock_connection(stage_count=1)
        with self.assertRaises(RuntimeError): load_events(conn, MANIFEST, 'a'*32, METRICS)
        self.assertFalse(any(x.args[0]=='BEGIN' for x in cur.execute.call_args_list))

    def test_changed_manifest_rolls_back(self):
        conn, cur = mock_connection(prior_changed=1)
        with self.assertRaises(RuntimeError): load_events(conn, MANIFEST, 'a'*32, METRICS)
        cur.execute.assert_called_with('ROLLBACK')

    def test_allowed_orphans(self):
        conn, cur = mock_connection(orphans=1)
        self.assertEqual(load_events(conn, MANIFEST,'a'*32,METRICS,max_orphans=1)['orphans'],1)
