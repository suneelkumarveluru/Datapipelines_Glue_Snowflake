import unittest
from unittest.mock import MagicMock

from src.glue_orders_job import batch_path, quality_gate, load_snowflake


class ContractTests(unittest.TestCase):
    def test_batch_path_validation(self):
        self.assertEqual(batch_path('2026-01-01', 'a' * 32),
                         'batch_date=2026-01-01/run_id=' + 'a' * 32)
        for value in ('2026-02-30', '../../etc', '2026-1-01'):
            with self.assertRaises(ValueError):
                batch_path(value, 'a' * 32)
        with self.assertRaises(ValueError):
            batch_path('2026-01-01', '../evil')

    def test_quality_gate(self):
        quality_gate(5, 1, .25)
        quality_gate(4, 1, .25)
        for args in ((0, 0, .25), (4, 4, .25), (5, 2, .25), (5, 0, 1)):
            with self.assertRaises(ValueError):
                quality_gate(*args)

    def test_load_and_commit(self):
        conn = MagicMock()
        cur = conn.cursor.return_value
        cur.fetchone.return_value = (3, 3)
        load_snowflake(conn, '2026-01-01', 'a' * 32,
                       {'raw': 5, 'rejected': 1, 'valid': 4, 'deduplicated': 3})
        statements = [call.args[0].strip() for call in cur.execute.call_args_list]
        self.assertTrue(any(s.startswith('COPY INTO') for s in statements))
        self.assertTrue(any(s.startswith('MERGE INTO') for s in statements))
        self.assertEqual(statements[-1], 'COMMIT')
        cur.close.assert_called_once()

    def test_reconciliation_failure_prevents_merge(self):
        conn = MagicMock()
        cur = conn.cursor.return_value
        cur.fetchone.return_value = (2, 2)
        with self.assertRaises(RuntimeError):
            load_snowflake(conn, '2026-01-01', 'a' * 32,
                           {'raw': 5, 'rejected': 1, 'valid': 4, 'deduplicated': 3})
        self.assertFalse(any('MERGE INTO' in c.args[0] for c in cur.execute.call_args_list))

    def test_audit_failure_rolls_back(self):
        conn = MagicMock()
        cur = conn.cursor.return_value
        cur.fetchone.return_value = (3, 3)
        def execute(statement, *args):
            if statement.strip().startswith('INSERT INTO PIPELINE_RUNS'):
                raise RuntimeError('audit failure')
        cur.execute.side_effect = execute
        with self.assertRaises(RuntimeError):
            load_snowflake(conn, '2026-01-01', 'a' * 32,
                           {'raw': 5, 'rejected': 1, 'valid': 4, 'deduplicated': 3})
        cur.execute.assert_called_with('ROLLBACK')


if __name__ == '__main__':
    unittest.main()
